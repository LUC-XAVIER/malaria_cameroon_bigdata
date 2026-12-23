"""Tests du framework d'ingestion (T09)."""

from __future__ import annotations

import hashlib
import http.server
import json
import threading
from pathlib import Path

import pytest

from malaria_ingest.__main__ import main
from malaria_ingest.bronze import BronzeRun, new_run_id
from malaria_ingest.config import load_config
from malaria_ingest.connectors import Connector, available, create, register
from malaria_ingest.errors import (BronzeWriteError, ConfigError, DownloadError,
                                   SourceNotFoundError)
from malaria_ingest.runner import ingest_source

CONTENU = b"annee,cas\n2022,7269036\n"


# --- serveur HTTP local pour tester http_file sans Internet ---------------------------

class _Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path.startswith("/data/cas.csv"):
            self.send_response(200)
            self.send_header("Content-Length", str(len(CONTENU)))
            self.end_headers()
            self.wfile.write(CONTENU)
        else:
            self.send_error(404, "Not Found")

    def log_message(self, *args):
        pass


@pytest.fixture(scope="module")
def http_url():
    srv = http.server.HTTPServer(("127.0.0.1", 0), _Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{srv.server_port}"
    srv.shutdown()


def write_yaml(tmp_path: Path, text: str) -> Path:
    p = tmp_path / "sources.yaml"
    p.write_text(text, encoding="utf-8")
    return p


# --- registre ---------------------------------------------------------------------------

def test_connecteurs_enregistres():
    assert {"local_file", "http_file"} <= set(available())


def test_connecteur_inconnu_message_explicite():
    with pytest.raises(ConfigError, match=r"connecteur inconnu : 'ftp_file'.*local_file"):
        create("ftp_file", "src", {})


def test_nouveau_connecteur_par_decorateur(tmp_path):
    @register
    class Dummy(Connector):
        type = "dummy_test"

        def fetch(self, bronze):
            return [bronze.write_stream("x.txt", [b"ok"], origin="memoire")]

    stored = create("dummy_test", "src", {}).fetch(BronzeRun(tmp_path, "src", "r1"))
    assert stored[0].path.read_bytes() == b"ok"


def test_option_manquante_ou_inconnue():
    with pytest.raises(ConfigError, match="obligatoire.*path"):
        create("local_file", "src", {})
    with pytest.raises(ConfigError, match="inconnue.*urll"):
        create("http_file", "src", {"url": "https://x.org/a.csv", "urll": "typo"})


# --- Bronze -----------------------------------------------------------------------------

def test_rangement_bronze_et_empreinte(tmp_path):
    f = BronzeRun(tmp_path, "who", "run-1").write_stream("a.csv", [CONTENU[:5], CONTENU[5:]], origin="test")
    assert f.path == tmp_path / "who" / "run-1" / "a.csv"
    assert f.path.read_bytes() == CONTENU
    assert f.sha256 == hashlib.sha256(CONTENU).hexdigest()
    assert f.size_bytes == len(CONTENU)
    assert not list(f.path.parent.glob("*.part"))


@pytest.mark.parametrize("bad", ["../evil", "a/b", "", "..", "/abs", "a b"])
def test_identifiants_dangereux_refuses(tmp_path, bad):
    with pytest.raises(BronzeWriteError):
        BronzeRun(tmp_path, "who", bad)
    with pytest.raises(BronzeWriteError):
        BronzeRun(tmp_path, "who", "r1").write_stream(bad, [b"x"], origin="t")


def test_aucun_fichier_partiel_si_le_flux_echoue(tmp_path):
    def flux():
        yield b"debut"
        raise RuntimeError("coupure")

    with pytest.raises(RuntimeError):
        BronzeRun(tmp_path, "who", "r1").write_stream("a.csv", flux(), origin="t")
    assert list((tmp_path / "who" / "r1").iterdir()) == []


def test_run_id_par_defaut_valide(tmp_path):
    BronzeRun(tmp_path, "who", new_run_id())


# --- local_file ---------------------------------------------------------------------------

def test_local_file_copie(tmp_path):
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "CMHR81.zip").write_bytes(b"zip")
    (tmp_path / "in" / "CMKR81.zip").write_bytes(b"zip2")
    c = create("local_file", "dhs", {"path": str(tmp_path / "in" / "CM*.zip")})
    stored = c.fetch(BronzeRun(tmp_path / "bronze", "dhs", "r1"))
    assert [f.path.name for f in stored] == ["CMHR81.zip", "CMKR81.zip"]
    assert (tmp_path / "bronze" / "dhs" / "r1" / "CMKR81.zip").read_bytes() == b"zip2"


def test_local_file_absent(tmp_path):
    c = create("local_file", "dhs", {"path": str(tmp_path / "rien*.zip")})
    with pytest.raises(SourceNotFoundError, match=r"\[dhs\] aucun fichier"):
        c.fetch(BronzeRun(tmp_path, "dhs", "r1"))


# --- http_file ----------------------------------------------------------------------------

def test_http_file_telecharge(tmp_path, http_url):
    c = create("http_file", "who", {"url": f"{http_url}/data/cas.csv", "params": {"pays": "CMR"}})
    [f] = c.fetch(BronzeRun(tmp_path, "who", "r1"))
    assert f.path == tmp_path / "who" / "r1" / "cas.csv"
    assert f.path.read_bytes() == CONTENU
    assert f.origin.endswith("/data/cas.csv?pays=CMR")


def test_http_file_404_explicite(tmp_path, http_url):
    c = create("http_file", "who", {"url": f"{http_url}/absent.csv"})
    with pytest.raises(DownloadError, match=r"\[who\] .*HTTP 404"):
        c.fetch(BronzeRun(tmp_path, "who", "r1"))
    assert not (tmp_path / "who" / "r1" / "absent.csv").exists()


def test_http_file_erreur_reseau(tmp_path):
    c = create("http_file", "who", {"url": "http://127.0.0.1:9/x.csv", "timeout_seconds": 2,
                                    "retries": {"max_retries": 0}})
    with pytest.raises(DownloadError, match=r"\[who\]"):
        c.fetch(BronzeRun(tmp_path, "who", "r1"))


def test_http_file_url_invalide():
    with pytest.raises(ConfigError, match="http"):
        create("http_file", "who", {"url": "ftp://x.org/a.csv"})


# --- YAML et ligne de commande ------------------------------------------------------------

def test_yaml_choisit_le_connecteur(tmp_path, http_url):
    (tmp_path / "local.csv").write_bytes(b"x")
    cfg = load_config(write_yaml(tmp_path, f"""
bronze_root: {tmp_path / 'bronze'}
sources:
  web:
    connector: http_file
    options: {{url: "{http_url}/data/cas.csv", filename: who.csv}}
  disque:
    connector: local_file
    options: {{path: "{(tmp_path / 'local.csv').as_posix()}"}}
"""))
    assert ingest_source(cfg, "web", "r1")[0].path == tmp_path / "bronze" / "web" / "r1" / "who.csv"
    assert ingest_source(cfg, "disque", "r1")[0].path == tmp_path / "bronze" / "disque" / "r1" / "local.csv"


@pytest.mark.parametrize("yaml_text, message", [
    ("sources: {}", "au moins une source"),
    ("sources:\n  s1: {options: {}}", "'connector' est obligatoire"),
    ("sources:\n  s1: {connector: x, option: {}}", "clé\\(s\\) inconnue\\(s\\)"),
    ("sources:\n  s1: {connector: x, licence: CC BY, citation: X, autre: 1}", "inconnue.*autre"),
    ("sources:\n  '../s': {connector: local_file}", "source_id invalide"),
    ("sources: [", "YAML invalide"),
])
def test_yaml_invalide(tmp_path, yaml_text, message):
    with pytest.raises(ConfigError, match=message):
        load_config(write_yaml(tmp_path, yaml_text))


def test_cli(tmp_path, http_url, capsys):
    cfg = write_yaml(tmp_path, f"""
bronze_root: {(tmp_path / 'bronze').as_posix()}
sources:
  ok: {{connector: http_file, options: {{url: "{http_url}/data/cas.csv"}}}}
  ko: {{connector: http_file, options: {{url: "{http_url}/absent.csv"}}}}
""")
    assert main(["--config", str(cfg), "--source", "ok", "--run-id", "r1"]) == 0
    ligne = json.loads(capsys.readouterr().out)
    assert ligne["run_id"] == "r1" and ligne["sha256"] == hashlib.sha256(CONTENU).hexdigest()

    assert main(["--config", str(cfg), "--all", "--run-id", "r2"]) == 1
    assert "HTTP 404" in capsys.readouterr().err

    assert main(["--config", str(cfg), "--source", "inexistante"]) == 2

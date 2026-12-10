"""Tests du connecteur REST, des reprises et du manifeste (T10)."""

from __future__ import annotations

import http.server
import json
import threading
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pytest

from malaria_ingest.__main__ import main
from malaria_ingest.bronze import BronzeRun
from malaria_ingest.config import load_config
from malaria_ingest.connectors import create
from malaria_ingest.errors import ConfigError, DownloadError
from malaria_ingest.runner import ingest_source

ITEMS = [{"id": i} for i in range(1, 8)]  # 7 enregistrements
NO_WAIT = {"max_retries": 3, "backoff_seconds": 0}


class _Api(http.server.BaseHTTPRequestHandler):
    calls: dict[str, int] = {}
    seen_headers: list[dict] = []

    def _json(self, body, status=200, headers=None):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        u = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(u.query).items()}
        _Api.calls[u.path] = _Api.calls.get(u.path, 0) + 1
        _Api.seen_headers.append(dict(self.headers))
        n = _Api.calls[u.path]

        if u.path == "/odata":  # pagination par lien suivant (3 par page)
            skip = int(q.get("skip", 0))
            body = {"value": ITEMS[skip:skip + 3]}
            if skip + 3 < len(ITEMS):
                body["@odata.nextLink"] = f"/odata?skip={skip + 3}"
            return self._json(body)
        if u.path == "/pages":  # numéro de page, comme l'API DHS
            page, per = int(q["page"]), int(q["perpage"])
            total = -(-len(ITEMS) // per)
            return self._json({"TotalPages": total, "Data": ITEMS[(page - 1) * per: page * per]})
        if u.path == "/offset":
            off, lim = int(q["offset"]), int(q["limit"])
            return self._json({"items": ITEMS[off:off + lim]})
        if u.path == "/flaky":  # 503, puis 429 avec Retry-After, puis succès
            if n == 1:
                return self._json({"err": "busy"}, 503)
            if n == 2:
                return self._json({"err": "slow down"}, 429, {"Retry-After": "0"})
            return self._json({"value": ITEMS})
        if u.path == "/down":
            return self._json({"err": "panne"}, 500)
        if u.path == "/secure":
            ok = (self.headers.get("Authorization") == "Bearer s3cret" or q.get("apiKey") == "s3cret")
            return self._json({"value": ITEMS} if ok else {"err": "auth"}, 200 if ok else 401)
        if u.path == "/html":
            data = b"<html>pas du json</html>"
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return
        self._json({"err": "absent"}, 404)

    def log_message(self, *args):
        pass


@pytest.fixture(scope="module")
def api():
    srv = http.server.HTTPServer(("127.0.0.1", 0), _Api)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{srv.server_port}"
    srv.shutdown()


@pytest.fixture(autouse=True)
def reset_calls():
    _Api.calls.clear()
    _Api.seen_headers.clear()


def run(tmp_path, api, source: dict, source_id="src", run_id="r1"):
    """Écrit un YAML d'une source, lance l'ingestion et renvoie (fichiers, manifeste, erreur)."""
    source = json.loads(json.dumps(source).replace("API", api))
    cfg_path = tmp_path / "s.yaml"
    cfg_path.write_text(json.dumps({"bronze_root": str(tmp_path / "bronze"), "sources": {source_id: source}}),
                        encoding="utf-8")
    error, files = None, []
    try:
        files = ingest_source(load_config(cfg_path), source_id, run_id)
    except Exception as exc:  # noqa: BLE001
        error = exc
    manifest_path = tmp_path / "bronze" / source_id / run_id / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.exists() else None
    return files, manifest, error


def records(files):
    return [r for f in files for r in json.loads(Path(f.path).read_text())[
        "value" if "value" in json.loads(Path(f.path).read_text()) else
        "Data" if "Data" in json.loads(Path(f.path).read_text()) else "items"]]


# --- pagination -------------------------------------------------------------------------

def test_pagination_next_link(tmp_path, api):
    files, m, err = run(tmp_path, api, {"connector": "rest_api", "options": {
        "url": "API/odata", "items_key": "value", "pagination": {"type": "next_link"}}})
    assert err is None
    assert [f.path.name for f in files] == ["src_p0001.json", "src_p0002.json", "src_p0003.json"]
    assert records(files) == ITEMS
    assert m["totals"]["records"] == 7 and m["status"] == "success"


def test_pagination_numero_de_page_style_dhs(tmp_path, api):
    files, m, err = run(tmp_path, api, {"connector": "rest_api", "options": {
        "url": "API/pages", "items_key": "Data",
        "pagination": {"type": "page_number", "page_param": "page", "size_param": "perpage",
                       "size": 3, "total_pages_key": "TotalPages"}}})
    assert err is None and len(files) == 3 and records(files) == ITEMS
    assert [f["page"] for f in m["files"]] == [1, 2, 3]


def test_pagination_offset(tmp_path, api):
    files, m, err = run(tmp_path, api, {"connector": "rest_api", "options": {
        "url": "API/offset", "items_key": "items", "pagination": {"type": "offset", "limit": 3}}})
    assert err is None and records(files) == ITEMS and len(files) == 3


def test_max_pages_garde_fou(tmp_path, api):
    _, m, err = run(tmp_path, api, {"connector": "rest_api", "options": {
        "url": "API/odata", "items_key": "value", "pagination": {"type": "next_link"}, "max_pages": 2}})
    assert isinstance(err, DownloadError) and "max_pages=2" in str(err)
    assert m["status"] == "failed" and m["totals"]["files"] == 2  # les pages déjà écrites sont tracées


# --- reprises et échec final ---------------------------------------------------------------

def test_reprises_tracees(tmp_path, api):
    files, m, err = run(tmp_path, api, {"connector": "rest_api", "options": {
        "url": "API/flaky", "items_key": "value", "retries": NO_WAIT}})
    assert err is None and len(files) == 1
    assert [a["outcome"] for a in m["attempts"]] == ["retry", "retry", "ok"]
    assert [a["status"] for a in m["attempts"]] == [503, 429, 200]
    assert m["totals"]["http_retries"] == 2


def test_echec_final_trace_dans_le_manifeste(tmp_path, api):
    _, m, err = run(tmp_path, api, {"connector": "rest_api", "options": {
        "url": "API/down", "retries": {"max_retries": 2, "backoff_seconds": 0}}})
    assert isinstance(err, DownloadError)
    assert "échec définitif après 3 tentative(s)" in str(err) and "#1 HTTP 500" in str(err)
    assert m["status"] == "failed" and m["error"].startswith("DownloadError")
    assert [a["outcome"] for a in m["attempts"]] == ["retry", "retry", "failed"]
    assert m["files"] == []


def test_404_non_repris(tmp_path, api):
    _, m, err = run(tmp_path, api, {"connector": "rest_api", "options": {"url": "API/rien", "retries": NO_WAIT}})
    assert isinstance(err, DownloadError) and len(m["attempts"]) == 1


def test_reponse_non_json(tmp_path, api):
    _, m, err = run(tmp_path, api, {"connector": "rest_api", "options": {"url": "API/html"}})
    assert isinstance(err, DownloadError) and "non JSON" in str(err)
    assert m["status"] == "failed" and m["totals"]["files"] == 1  # le brut est gardé pour diagnostic


def test_http_file_beneficie_des_reprises(tmp_path, api):
    files, m, err = run(tmp_path, api, {"connector": "http_file", "options": {
        "url": "API/flaky", "filename": "f.json", "retries": NO_WAIT}})
    assert err is None and m["totals"]["http_retries"] == 2


# --- authentification ---------------------------------------------------------------------

def test_auth_bearer_depuis_env(tmp_path, api, monkeypatch):
    monkeypatch.setenv("TEST_TOKEN", "s3cret")
    files, m, err = run(tmp_path, api, {"connector": "rest_api", "options": {
        "url": "API/secure", "auth": {"type": "bearer", "token_env": "TEST_TOKEN"}}})
    assert err is None
    assert "s3cret" not in json.dumps(m)  # le secret n'apparaît jamais dans le manifeste


def test_auth_query_masquee(tmp_path, api, monkeypatch):
    monkeypatch.setenv("TEST_KEY", "s3cret")
    files, m, err = run(tmp_path, api, {"connector": "rest_api", "options": {
        "url": "API/secure", "auth": {"type": "query", "name": "apiKey", "value_env": "TEST_KEY"}}})
    assert err is None
    assert "s3cret" not in json.dumps(m) and "apiKey=%2A%2A%2A" in m["files"][0]["origin"]


def test_auth_variable_absente(tmp_path, monkeypatch):
    monkeypatch.delenv("ABSENTE", raising=False)
    c = create("rest_api", "src", {"url": "https://x.org", "auth": {"type": "bearer", "token_env": "ABSENTE"}})
    with pytest.raises(ConfigError, match="variable d'environnement 'ABSENTE'"):
        c.fetch(BronzeRun(tmp_path, "src", "r1"))


@pytest.mark.parametrize("opts, message", [
    ({"pagination": {"type": "cursor"}}, "pagination.type"),
    ({"pagination": {"type": "offset"}}, "items_key"),
    ({"pagination": {"type": "page_number"}}, "total_pages_key"),
    ({"pagination": {"type": "next_link", "taille": 3}}, "inconnue"),
    ({"auth": {"type": "bearer", "token": "en-clair"}}, "token_env"),
    ({"retries": {"essais": 3}}, "retries"),
])
def test_configuration_rest_invalide(opts, message):
    with pytest.raises(ConfigError, match=message):
        create("rest_api", "src", {"url": "https://x.org", **opts})


# --- manifeste et empreintes ---------------------------------------------------------------

def test_manifeste_complet(tmp_path, api):
    files, m, err = run(tmp_path, api, {"connector": "rest_api", "licence": "CC BY 4.0", "citation": "Test",
                                        "options": {"url": "API/odata", "items_key": "value",
                                                    "pagination": {"type": "next_link"}}})
    assert m["licence"] == "CC BY 4.0" and m["citation"] == "Test"
    assert m["sha256_verified"] is True and m["run_id"] == "r1" and m["connector"] == "rest_api"
    assert {f["sha256"] for f in m["files"]} == {f.sha256 for f in files}
    assert m["started_at"] <= m["finished_at"]


def test_verify_detecte_une_alteration(tmp_path, api, capsys):
    files, _, _ = run(tmp_path, api, {"connector": "rest_api", "options": {"url": "API/flaky",
                                                                           "retries": NO_WAIT}})
    run_dir = str(files[0].path.parent)
    assert main(["--verify", run_dir]) == 0
    files[0].path.write_text('{"value": "falsifié"}')
    assert main(["--verify", run_dir]) == 1
    assert "empreinte différente" in capsys.readouterr().err


def test_nom_manifeste_reserve(tmp_path):
    from malaria_ingest.errors import BronzeWriteError
    with pytest.raises(BronzeWriteError, match="réservé"):
        BronzeRun(tmp_path, "s", "r").write_stream("manifest.json", [b"x"], origin="t")

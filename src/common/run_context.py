"""Création et propagation de l'identifiant d'une exécution du pipeline.

Ce module n'importe pas Airflow : il peut être utilisé par les DAGs, les jobs
Spark et les notebooks. Le dictionnaire retourné peut être passé via XCom.
"""
from __future__ import annotations

import os
import sys
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from uuid import uuid4


def create_run_id(*, now: datetime | None = None) -> str:
    """Crée un identifiant UTC unique, triable et lisible."""
    moment = now or datetime.now(timezone.utc)
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise ValueError("now doit contenir un fuseau horaire")
    moment = moment.astimezone(timezone.utc)
    return f"{moment:%Y%m%dT%H%M%S%fZ}-{uuid4().hex[:8]}"


@dataclass(frozen=True, **({"slots": True} if sys.version_info >= (3, 10) else {}))
class RunContext:
    run_id: str
    dag_run_id: str | None
    git_commit: str | None
    started_at: str

    def to_dict(self) -> dict[str, str | None]:
        """Format sérialisable JSON/XCom à transmettre aux tâches aval."""
        return asdict(self)


def create_run_context(
    *,
    dag_run_id: str | None = None,
    git_commit: str | None = None,
    now: datetime | None = None,
) -> RunContext:
    """Crée le contexte au début d'un run; le commit peut venir de GIT_COMMIT."""
    moment = now or datetime.now(timezone.utc)
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise ValueError("now doit contenir un fuseau horaire")
    moment = moment.astimezone(timezone.utc)
    resolved_commit = git_commit or os.getenv("GIT_COMMIT") or None
    return RunContext(
        run_id=create_run_id(now=moment),
        dag_run_id=dag_run_id,
        git_commit=resolved_commit,
        started_at=moment.isoformat(timespec="microseconds").replace("+00:00", "Z"),
    )


def context_from_airflow(context: dict[str, object]) -> RunContext:
    """Réutilise le run_id fourni ou crée le contexte du démarrage du DAG.

    Les tâches aval peuvent réutiliser le dictionnaire poussé dans XCom par
    la tâche Airflow start_run.
    """
    params = context.get("params")
    params = params if isinstance(params, dict) else {}
    supplied_run_id = params.get("run_id")
    dag_run = context.get("dag_run")
    dag_run_id = getattr(dag_run, "run_id", None)
    git_commit = os.getenv("GIT_COMMIT") or None

    task_instance = context.get("ti")
    xcom_pull = getattr(task_instance, "xcom_pull", None)
    if callable(xcom_pull):
        upstream = xcom_pull(task_ids="start_run")
        if isinstance(upstream, dict):
            upstream_run_id = upstream.get("run_id")
            if isinstance(upstream_run_id, str) and upstream_run_id.strip():
                return RunContext(
                    run_id=upstream_run_id.strip(),
                    dag_run_id=(
                        upstream.get("dag_run_id")
                        if isinstance(upstream.get("dag_run_id"), str)
                        else dag_run_id if isinstance(dag_run_id, str) else None
                    ),
                    git_commit=(
                        upstream.get("git_commit")
                        if isinstance(upstream.get("git_commit"), str)
                        else git_commit
                    ),
                    started_at=(
                        upstream.get("started_at")
                        if isinstance(upstream.get("started_at"), str)
                        else datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
                    ),
                )

    if isinstance(supplied_run_id, str) and supplied_run_id.strip():
        started_at = datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
        return RunContext(
            run_id=supplied_run_id.strip(),
            dag_run_id=dag_run_id if isinstance(dag_run_id, str) else None,
            git_commit=git_commit,
            started_at=started_at,
        )

    return create_run_context(
        dag_run_id=dag_run_id if isinstance(dag_run_id, str) else None,
        git_commit=git_commit,
    )


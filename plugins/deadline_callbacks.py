"""Callbacks for DeadlineAlert. They live in plugins/ because the executor must be able to import them."""

import logging

log = logging.getLogger(__name__)


def log_missed_deadline(**kwargs) -> None:
    context = kwargs.get("context", {})
    # dag_run here is the REST API's run model, so the run id is under "dag_run_id".
    dag_run = context.get("dag_run", {})
    # A real deployment would page someone here, e.g. with SlackWebhookNotifier.
    log.warning(
        "DEADLINE MISSED: dag=%s run=%s %s",
        dag_run.get("dag_id"),
        dag_run.get("dag_run_id"),
        kwargs.get("message", ""),
    )

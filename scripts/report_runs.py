"""Show the recent runs of all jobs and pipelines, with the tasks that failed (ADR 0008).

Place in the flow: none. Run it by hand, from any computer with a login to the workspace:

    python scripts/report_runs.py --days 2

Steps:
1. Ask the Jobs API for the runs since that day, with their tasks.
2. Ask the Pipelines API for the last updates of every pipeline.
3. Print one line per run or update: name, start, minutes, result, and the tasks that failed.

Why not the system tables: they are some hours behind. The API shows what is running now.

The same question can be asked in three ways. The SDK and the CLI both call the REST API:
- SDK:  WorkspaceClient().jobs.list_runs(start_time_from=...)
- CLI:  databricks jobs list-runs --limit 5
- REST: databricks api get "/api/2.2/jobs/runs/list?limit=5"

Exam §4: REST API, CLI and SDK for monitoring jobs and pipelines, Jobs API.
"""

import argparse
from collections.abc import Iterable, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

# A task that did not run because of a choice in the job is not a failure.
FINE = {None, "SUCCESS", "EXCLUDED", "SUCCESS_WITH_FAILURES"}


def line(name: str, start: int, minutes: float | None, result: str, failed: Iterable[str]) -> str:
    """One line of the report. The API gives times as milliseconds since 1970, in UTC."""
    started = datetime.fromtimestamp(start / 1000, UTC)
    duration = "    -" if minutes is None else f"{minutes:5.1f}"
    failures = f"  failed: {', '.join(failed)}" if failed else ""
    return f"{started:%Y-%m-%d %H:%M}  {duration} min  {result:<16} {name}{failures}"


def job_line(run: dict[str, Any]) -> str:
    """The line for one job run. A run that is still busy has no result yet, only a state."""
    state = run.get("state", {})
    end = run.get("end_time")  # 0 or missing while the run is busy
    failed = [
        task["task_key"]
        for task in run.get("tasks", [])
        if task.get("state", {}).get("result_state") not in FINE
    ]
    return line(
        run.get("run_name", "?"),
        run["start_time"],
        (end - run["start_time"]) / 60000 if end else None,
        state.get("result_state") or state.get("life_cycle_state", "?"),
        failed,
    )


def job_runs(client: Any, since: int) -> Iterator[str]:  # noqa: ANN401
    # expand_tasks: without it, the answer has no tasks, and we could not name the one that failed.
    # The SDK asks for the next page by itself. With the REST API, we would have to follow
    # next_page_token.
    for run in client.jobs.list_runs(start_time_from=since, expand_tasks=True):
        yield job_line(run.as_dict())


def pipeline_updates(client: Any, since: int) -> Iterator[str]:  # noqa: ANN401
    # The list of pipelines holds only the state of the last few updates, which is enough here. The
    # API has no end time for an update: that is in query 5 of src/explorations/monitoring.sql.
    for pipeline in client.pipelines.list_pipelines():
        for update in pipeline.latest_updates or []:
            start = int(datetime.fromisoformat(update.creation_time).timestamp() * 1000)
            if start >= since:
                yield line(f"pipeline {pipeline.name}", start, None, update.state.value, [])


def main() -> None:
    parser = argparse.ArgumentParser(description="Show recent runs of jobs and pipelines.")
    parser.add_argument("--days", type=int, default=1, help="how many days to look back")
    days = parser.parse_args().days
    # Imported here, so that the unit tests do not need a login. Without arguments, the client uses
    # the same login as the CLI.
    from databricks.sdk import WorkspaceClient

    client = WorkspaceClient()
    since = int((datetime.now(UTC) - timedelta(days=days)).timestamp() * 1000)
    # The date comes first in each line, so sorting the text sorts by time.
    for text in sorted([*job_runs(client, since), *pipeline_updates(client, since)], reverse=True):
        print(text)


if __name__ == "__main__":
    main()

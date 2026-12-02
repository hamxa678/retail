"""Restart-on-schema-change helper for Auto Loader and Delta streaming sources.

With ``cloudFiles.schemaEvolutionMode = addNewColumns`` Auto Loader *stops* the
stream when it sees a new column, after recording the new schema. Likewise a
stream reading a Delta table stops when that table's schema grows. In both cases
the documented fix is simply to restart; on restart the new schema is used.
In production a job retry policy does this; here we do it in-process so one
job run gets through a drift event.
"""

from __future__ import annotations

from collections.abc import Callable

_SCHEMA_CHANGE_MARKERS = (
    "UnknownFieldException",
    "UNKNOWN_FIELD_EXCEPTION",
    "DELTA_SCHEMA_CHANGED",
    "DIFFERENT_DELTA_TABLE_READ_BY_STREAMING_SOURCE",
    "schema change",
    "Schema change",
)


def is_schema_change_error(exc: BaseException) -> bool:
    msg = f"{type(exc).__name__}: {exc}"
    return any(m in msg for m in _SCHEMA_CHANGE_MARKERS)


def run_with_schema_retry(run_once: Callable[[], None], attempts: int = 3, log: Callable[[str], None] = print) -> int:
    """Call ``run_once`` until it succeeds; retry only on schema-change errors.

    Returns the number of attempts used. Any other error is re-raised at once.
    """
    for attempt in range(1, attempts + 1):
        try:
            run_once()
            return attempt
        except Exception as exc:
            if not is_schema_change_error(exc) or attempt == attempts:
                raise
            log(f"Schema change detected (attempt {attempt}/{attempts}); restarting stream with evolved schema.")
    raise AssertionError("unreachable")

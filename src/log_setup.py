"""Structured logging for the command line (ingest.py): one JSON object per line.

Every line has time (UTC), level, logger and message. Fields passed with extra= are added as their own
keys, so a run can be followed by run_id, source and counts, for example:

    log.info("run finished", extra={"run_id": 42, "source": "usgs_realtime", "new": 3})
    {"time": "2026-11-30T02:10:00.123Z", "level": "INFO", "logger": "src.load", "message": "run finished",
     "run_id": 42, "source": "usgs_realtime", "new": 3}

LOG_FORMAT=text switches back to plain lines for reading in a terminal. Airflow tasks keep Airflow's own
log handlers (one file per DAG run, task and try); the extra fields are ignored there.
"""

import json
import logging
import os
from datetime import datetime, timezone

# Attributes every LogRecord has; anything else on a record came from extra=
_STANDARD = set(vars(logging.makeLogRecord({}))) | {"message", "asctime", "taskName"}


class JsonFormatter(logging.Formatter):
    def format(self, record):
        entry = {
            "time": datetime.fromtimestamp(record.created, timezone.utc).isoformat(timespec="milliseconds")
                    .replace("+00:00", "Z"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        entry.update({key: value for key, value in vars(record).items() if key not in _STANDARD})
        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry, default=str, ensure_ascii=False)


def configure(level=logging.INFO, fmt=None):
    """Log to stderr as JSON lines (default) or plain text (LOG_FORMAT=text)."""
    handler = logging.StreamHandler()
    if (fmt or os.environ.get("LOG_FORMAT", "json")).lower() == "text":
        handler.setFormatter(logging.Formatter("%(levelname)s %(name)s: %(message)s"))
    else:
        handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=level, handlers=[handler], force=True)

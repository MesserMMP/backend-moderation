import json
import logging
from datetime import UTC, datetime
from pathlib import Path

logger = logging.getLogger(__name__)
AUDIT_FILE = Path("logs/predictions.jsonl")


def record_prediction(item_id: int, result: bool, endpoint: str) -> None:
    record = {
        "timestamp": datetime.now(UTC).isoformat(),
        "item_id": item_id,
        "result": result,
        "endpoint": endpoint,
    }
    try:
        AUDIT_FILE.parent.mkdir(parents=True, exist_ok=True)
        with AUDIT_FILE.open("a", encoding="utf-8") as log:
            log.write(json.dumps(record) + "\n")
    except OSError:
        logger.exception("Could not write prediction audit for item %s", item_id)

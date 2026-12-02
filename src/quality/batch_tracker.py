
import json
from datetime import datetime, timezone
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parents[2]

REGISTRY_DIR = BASE_DIR / "logs" / "batch_registry"
REGISTRY_FILE = REGISTRY_DIR / "batch_status.json"


def get_timestamp():
    return datetime.now(timezone.utc).isoformat()


def load_registry():
    REGISTRY_DIR.mkdir(parents=True, exist_ok=True)

    if not REGISTRY_FILE.exists() or REGISTRY_FILE.stat().st_size == 0:
        return {}

    with open(REGISTRY_FILE, "r", encoding="utf-8") as file:
        return json.load(file)


def save_registry(registry):
    REGISTRY_DIR.mkdir(parents=True, exist_ok=True)

    temp_file = REGISTRY_FILE.with_suffix(".tmp")

    with open(temp_file, "w", encoding="utf-8") as file:
        json.dump(registry, file, indent=4)

    temp_file.replace(REGISTRY_FILE)


def initialize_batch(batch_id):
    registry = load_registry()

    if batch_id not in registry:
        timestamp = get_timestamp()

        registry[batch_id] = {
            "batch_id": batch_id,
            "status": "CREATED",
            "current_stage": None,
            "completed_stages": [],
            "failed_stage": None,
            "start_time": timestamp,
            "end_time": None,
            "updated_at": timestamp,
            "stage_history": []
        }

        save_registry(registry)

    return registry[batch_id]


def update_batch_status(batch_id, status, stage=None):
    registry = load_registry()

    if batch_id not in registry:
        raise KeyError(f"Batch not found: {batch_id}")

    batch = registry[batch_id]
    batch["status"] = status
    batch["updated_at"] = get_timestamp()

    if stage is not None:
        batch["current_stage"] = stage

    if status == "SUCCESS":
        batch["current_stage"] = None
        batch["failed_stage"] = None
        batch["end_time"] = get_timestamp()

    elif status == "FAILED":
        batch["end_time"] = get_timestamp()

    elif status in ("RUNNING", "RESUMING"):
        batch["end_time"] = None

    save_registry(registry)

    return batch


def start_stage(batch_id, stage):
    registry = load_registry()

    if batch_id not in registry:
        raise KeyError(f"Batch not found: {batch_id}")

    batch = registry[batch_id]
    timestamp = get_timestamp()

    batch["status"] = "RUNNING"
    batch["current_stage"] = stage
    batch["failed_stage"] = None
    batch["end_time"] = None
    batch["updated_at"] = timestamp

    batch["stage_history"].append({
        "stage": stage,
        "status": "STARTED",
        "started_at": timestamp
    })

    save_registry(registry)


def complete_stage(batch_id, stage):
    registry = load_registry()

    if batch_id not in registry:
        raise KeyError(f"Batch not found: {batch_id}")

    batch = registry[batch_id]
    timestamp = get_timestamp()

    if stage not in batch["completed_stages"]:
        batch["completed_stages"].append(stage)

    batch["current_stage"] = None
    batch["failed_stage"] = None
    batch["status"] = "RUNNING"
    batch["updated_at"] = timestamp

    batch["stage_history"].append({
        "stage": stage,
        "status": "SUCCESS",
        "completed_at": timestamp
    })

    save_registry(registry)


def fail_stage(batch_id, stage, error):
    registry = load_registry()

    if batch_id not in registry:
        raise KeyError(f"Batch not found: {batch_id}")

    batch = registry[batch_id]
    timestamp = get_timestamp()

    batch["status"] = "FAILED"
    batch["current_stage"] = stage
    batch["failed_stage"] = stage
    batch["updated_at"] = timestamp
    batch["end_time"] = timestamp

    batch["stage_history"].append({
        "stage": stage,
        "status": "FAILED",
        "error": str(error),
        "failed_at": timestamp
    })

    save_registry(registry)


def resume_batch(batch_id):
    registry = load_registry()

    if batch_id not in registry:
        raise KeyError(f"Batch not found: {batch_id}")

    batch = registry[batch_id]

    if batch["status"] != "FAILED":
        raise ValueError(
            f"Cannot resume batch with status: {batch['status']}"
        )

    timestamp = get_timestamp()

    batch["status"] = "RESUMING"
    batch["end_time"] = None
    batch["updated_at"] = timestamp

    batch["stage_history"].append({
        "stage": batch["failed_stage"],
        "status": "RESUME_REQUESTED",
        "resumed_at": timestamp
    })

    save_registry(registry)

    return batch

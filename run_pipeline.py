
import argparse
import json
import subprocess
import sys
import time

from datetime import datetime
from pathlib import Path

from src.quality.batch_tracker import (
    initialize_batch,
    start_stage,
    update_batch_status,
    complete_stage,
    fail_stage,
    load_registry
)


# =========================================================
# CONFIGURATION
# =========================================================

BASE_DIR = Path(__file__).resolve().parent

PYTHON = sys.executable

MAX_RETRIES = 2
RETRY_DELAY = 10
STAGE_TIMEOUT = 1800

LOG_DIR = BASE_DIR / "logs" / "pipeline"
REPORT_DIR = BASE_DIR / "logs" / "reports"

LOG_DIR.mkdir(parents=True, exist_ok=True)
REPORT_DIR.mkdir(parents=True, exist_ok=True)

BATCH_ID = None
PIPELINE_LOG = None
PIPELINE_REPORT = None


# =========================================================
# COMMAND-LINE ARGUMENTS
# =========================================================

def parse_arguments():

    parser = argparse.ArgumentParser(
        description="RetailPulse Data Engineering Pipeline"
    )

    parser.add_argument(
        "--resume",
        type=str,
        default=None,
        help="Resume a previously failed batch using its batch ID"
    )

    return parser.parse_args()


# =========================================================
# PIPELINE STAGES
# =========================================================

STAGES = [
    {
        "name": "Ingestion",
        "script": "src/ingestion/ingest.py",
        "batch_aware": True
    },
    {
        "name": "Source Validation",
        "script": "src/quality/source_validator.py",
        "batch_aware": True
    },
    {
        "name": "Integrity Validation",
        "script": "src/quality/integrity_validator.py",
        "batch_aware": True
    },
    {
        "name": "Quality Engine",
        "script": "src/quality/quality_engine.py",
        "batch_aware": True
    },
    {
        "name": "Bronze Ingestion",
        "script": "src/bronze/bronze_ingestion.py",
        "batch_aware": True
    },
    {
        "name": "Silver Transformations",
        "script": "src/silver/silver_transformations.py",
        "batch_aware": True
    },
    {
        "name": "Gold Transformations",
        "script": "src/gold/gold_transformations.py",
        "batch_aware": True
    },
    {
        "name": "Monthly Analytics",
        "script": "src/gold/monthly_sales_analytics.py",
        "batch_aware": True
    },
    {
        "name": "Product Analytics",
        "script": "src/gold/product_analytics.py",
        "batch_aware": True
    },
    {
        "name": "Gold Reconciliation",
        "script": "src/quality/validate_gold.py",
        "batch_aware": True
    }
]


# =========================================================
# RESUME VALIDATION
# =========================================================

def validate_resume(batch_id):

    registry = load_registry()

    if batch_id not in registry:
        raise ValueError(
            f"Batch ID not found: {batch_id}"
        )

    batch = registry[batch_id]

    if batch["status"] != "FAILED":
        raise ValueError(
            f"Cannot resume batch with status: {batch['status']}. "
            "Only FAILED batches can be resumed."
        )

    completed_stages = batch["completed_stages"]

    known_stages = [
        stage["name"] for stage in STAGES
    ]

    for stage in completed_stages:

        if stage not in known_stages:
            raise ValueError(
                f"Unknown completed stage in registry: {stage}"
            )

    return batch


def get_remaining_stages(batch):

    completed_stages = set(
        batch["completed_stages"]
    )

    return [
        stage
        for stage in STAGES
        if stage["name"] not in completed_stages
    ]


# =========================================================
# LOGGING
# =========================================================

def log(message):

    timestamp = datetime.now().strftime(
        "%Y-%m-%d %H:%M:%S"
    )

    formatted_message = f"[{timestamp}] {message}"

    print(formatted_message, flush=True)

    with open(
        PIPELINE_LOG,
        "a",
        encoding="utf-8"
    ) as file:

        file.write(formatted_message + "\n")


# =========================================================
# FAILURE CLASSIFICATION
# =========================================================

def is_retryable_failure(result):

    error_message = str(result.stderr).lower()

    retryable_errors = [
        "timeout",
        "temporarily unavailable",
        "temporary failure",
        "connection reset",
        "connection refused",
        "resource temporarily unavailable",
        "service unavailable",
        "connection timed out"
    ]

    return any(
        error in error_message
        for error in retryable_errors
    )


# =========================================================
# STAGE EXECUTION
# =========================================================

def run_stage(stage, stage_number, total_stages):

    stage_name = stage["name"]

    script_path = BASE_DIR / stage["script"]

    command = [PYTHON, str(script_path)]

    if stage["batch_aware"]:
        command.append(BATCH_ID)

    log("=" * 70)

    log(
        f"[{stage_number:02d}/{total_stages}] "
        f"STARTING: {stage_name}"
    )

    log(f"Script: {stage['script']}")
    log(f"Batch ID: {BATCH_ID}")

    start_time = time.time()

    result = None
    attempts = 0

    # =====================================================
    # EXECUTION WITH RETRIES
    # =====================================================

    for attempt in range(1, MAX_RETRIES + 2):

        attempts = attempt

        log(
            f"Attempt {attempt}/{MAX_RETRIES + 1}: "
            f"{stage_name}"
        )

        try:

            result = subprocess.run(
                command,
                cwd=BASE_DIR,
                capture_output=True,
                text=True,
                timeout=STAGE_TIMEOUT
            )

        except subprocess.TimeoutExpired as exc:

            result = subprocess.CompletedProcess(
                args=command,
                returncode=1,
                stdout=exc.stdout or "",
                stderr=(
                    f"TIMEOUT: Stage exceeded "
                    f"{STAGE_TIMEOUT} seconds."
                )
            )

            log(f"TIMEOUT: {stage_name}")

        except Exception as exc:

            result = subprocess.CompletedProcess(
                args=command,
                returncode=1,
                stdout="",
                stderr=f"Execution exception: {str(exc)}"
            )

            log(
                f"EXCEPTION WHILE EXECUTING "
                f"{stage_name}"
            )

            log(str(exc))

        # -------------------------------------------------
        # SUCCESS
        # -------------------------------------------------

        if result.returncode == 0:

            log(
                f"{stage_name} succeeded "
                f"on attempt {attempt}"
            )

            break

        # -------------------------------------------------
        # RETRY CLASSIFICATION
        # -------------------------------------------------

        if not is_retryable_failure(result):

            log(
                f"NON-RETRYABLE FAILURE: "
                f"{stage_name}"
            )

            log(
                "Stopping retries. "
                "Manual investigation required."
            )

            break

        # -------------------------------------------------
        # RETRY
        # -------------------------------------------------

        if attempt <= MAX_RETRIES:

            log(
                f"{stage_name} failed "
                f"on attempt {attempt}"
            )

            log(
                f"Retrying in {RETRY_DELAY} seconds..."
            )

            time.sleep(RETRY_DELAY)

        else:

            log(
                f"{stage_name} failed "
                f"after {attempt} attempts"
            )

    duration = time.time() - start_time

    # =====================================================
    # CAPTURE STDOUT
    # =====================================================

    if result.stdout:

        log(f"--- {stage_name} OUTPUT ---")

        for line in str(result.stdout).rstrip().splitlines():
            log(line)

    # =====================================================
    # CAPTURE STDERR
    # =====================================================

    if result.stderr:

        log(f"--- {stage_name} STDERR ---")

        for line in str(result.stderr).rstrip().splitlines():
            log(line)

    # =====================================================
    # STAGE RESULT
    # =====================================================

    if result.returncode == 0:

        status = "PASS"

        log(
            f"[{stage_number:02d}/{total_stages}] "
            f"{stage_name} : PASS | "
            f"Attempts: {attempts} | "
            f"Duration: {duration:.2f} seconds"
        )

    else:

        status = "FAIL"

        log(
            f"[{stage_number:02d}/{total_stages}] "
            f"{stage_name} : FAIL | "
            f"Attempts: {attempts} | "
            f"Exit Code: {result.returncode} | "
            f"Duration: {duration:.2f} seconds"
        )

    log("=" * 70)

    return {
        "stage": stage_name,
        "script": stage["script"],
        "status": status,
        "attempts": attempts,
        "duration_seconds": round(duration, 2),
        "exit_code": result.returncode,
        "command": command
    }


# =========================================================
# MAIN PIPELINE
# =========================================================

def main():

    global BATCH_ID
    global PIPELINE_LOG
    global PIPELINE_REPORT

    args = parse_arguments()

    # -----------------------------------------------------
    # RESUME PROTECTION
    # -----------------------------------------------------

    if args.resume:

        try:

            batch = validate_resume(args.resume)

            remaining_stages = get_remaining_stages(batch)

            print(
                f"Batch validated: {args.resume}"
            )

            print(
                f"Completed stages: "
                f"{len(batch['completed_stages'])}"
            )

            print(
                f"Remaining stages: "
                f"{len(remaining_stages)}"
            )

            print(
                "Actual resume execution is not enabled yet. "
                "No pipeline stages were executed."
            )

            return 2

        except ValueError as exc:

            print(f"RESUME VALIDATION FAILED: {exc}")

            return 2

    # -----------------------------------------------------
    # GENERATE NEW BATCH
    # -----------------------------------------------------

    BATCH_ID = datetime.now().strftime(
        "batch_%Y%m%d_%H%M%S"
    )

    PIPELINE_LOG = (
        LOG_DIR / f"{BATCH_ID}_pipeline.log"
    )

    PIPELINE_REPORT = (
        REPORT_DIR / f"{BATCH_ID}_pipeline_report.json"
    )

    pipeline_start = time.time()

    pipeline_start_time = datetime.now().isoformat()

    stage_results = []

    initialize_batch(BATCH_ID)

    update_batch_status(
        BATCH_ID,
        "RUNNING"
    )

    # =====================================================
    # PIPELINE HEADER
    # =====================================================

    log("=" * 70)
    log("RETAILPULSE DATA PLATFORM")
    log("MASTER PIPELINE EXECUTION")
    log("=" * 70)

    log(f"Batch ID: {BATCH_ID}")
    log(f"Python: {PYTHON}")
    log(f"Project Directory: {BASE_DIR}")
    log(f"Pipeline Log: {PIPELINE_LOG}")

    total_stages = len(STAGES)

    # =====================================================
    # EXECUTE PIPELINE
    # =====================================================

    for index, stage in enumerate(STAGES, start=1):

        start_stage(
            BATCH_ID,
            stage["name"]
        )

        result = run_stage(
            stage=stage,
            stage_number=index,
            total_stages=total_stages
        )

        stage_results.append(result)

        if result["status"] == "PASS":

            complete_stage(
                BATCH_ID,
                result["stage"]
            )

        else:

            fail_stage(
                BATCH_ID,
                result["stage"],
                f"Stage failed with exit code {result['exit_code']}"
            )

        # -------------------------------------------------
        # FAIL FAST
        # -------------------------------------------------

        if result["status"] == "FAIL":

            log("PIPELINE FAILURE DETECTED")

            log(f"Failed Stage: {result['stage']}")

            log(
                "Downstream stages will not be executed."
            )

            break

    # =====================================================
    # FINAL STATUS
    # =====================================================

    total_duration = time.time() - pipeline_start

    failed_stages = [
        stage
        for stage in stage_results
        if stage["status"] == "FAIL"
    ]

    completed_stages = len(stage_results)

    if failed_stages:

        pipeline_status = "FAILED"

    elif completed_stages == total_stages:

        pipeline_status = "SUCCESS"

    else:

        pipeline_status = "INCOMPLETE"

    pipeline_end_time = datetime.now().isoformat()

    update_batch_status(
        BATCH_ID,
        pipeline_status
    )

    # =====================================================
    # EXECUTION REPORT
    # =====================================================

    report = {
        "pipeline_name": "RetailPulse Data Platform",
        "batch_id": BATCH_ID,
        "status": pipeline_status,
        "start_time": pipeline_start_time,
        "end_time": pipeline_end_time,
        "total_duration_seconds": round(total_duration, 2),
        "total_stages": total_stages,
        "completed_stages": completed_stages,
        "passed_stages": sum(
            1
            for stage in stage_results
            if stage["status"] == "PASS"
        ),
        "failed_stages": len(failed_stages),
        "stages": stage_results,
        "pipeline_log": str(PIPELINE_LOG)
    }

    with open(
        PIPELINE_REPORT,
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            report,
            file,
            indent=4
        )

    # =====================================================
    # FINAL SUMMARY
    # =====================================================

    log("")

    log("=" * 70)
    log("PIPELINE EXECUTION SUMMARY")
    log("=" * 70)

    log(f"Batch ID          : {BATCH_ID}")
    log(f"Pipeline Status   : {pipeline_status}")

    log(
        f"Stages Completed  : "
        f"{completed_stages}/{total_stages}"
    )

    log(f"Stages Passed     : {report['passed_stages']}")
    log(f"Stages Failed     : {report['failed_stages']}")

    log(
        f"Total Duration    : "
        f"{total_duration:.2f} seconds"
    )

    log(f"Pipeline Report   : {PIPELINE_REPORT}")
    log(f"Pipeline Log      : {PIPELINE_LOG}")

    log("=" * 70)

    if pipeline_status == "SUCCESS":

        log(
            "RETAILPULSE PIPELINE COMPLETED SUCCESSFULLY!"
        )

        return 0

    else:

        log("RETAILPULSE PIPELINE FAILED!")

        return 1


# =========================================================
# ENTRY POINT
# =========================================================

if __name__ == "__main__":

    exit_code = main()

    sys.exit(exit_code)

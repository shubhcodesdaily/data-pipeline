import subprocess
import sys
import time
from collections import deque
from datetime import datetime

from pipeline.alerts import send_alert
from pipeline.run_log import RunLog

PY = sys.executable  # the same Python (and virtualenv) that started this script

PIPELINES = {
    "olist": [
        ("Load Olist CSVs", [PY, "-m", "sources.csv_source"]),
        ("Fetch exchange rates", [PY, "-m", "sources.frankfurter_source"]),
        ("Run quality checks", [PY, "-m", "pipeline.run_quality"]),
        ("Build enriched table", [PY, "-m", "pipeline.transform"]),
        ("Publish gold views", [PY, "-m", "pipeline.publish_gold", "olist"]),
        ("Export to Parquet", [PY, "-m", "pipeline.export_parquet"]),
    ],
    "nhs": [
        ("Fetch new NHS files", [PY, "-m", "sources.nhs_fetch"]),
    ],
    "fx": [
        ("Fetch exchange rates", [PY, "-m", "sources.frankfurter_source"]),
        ("Run quality checks", [PY, "-m", "pipeline.run_quality"]),
    ],

    "nhs_ae": [
        ("Load NHS monthly files", [PY, "-m", "sources.nhs_source"]),
        ("Run NHS quality checks", [PY, "-m", "pipeline.run_quality", "nhs_ae"]),
        ("Build NHS gold table", [PY, "-m", "pipeline.nhs_gold"]),
        ("Build NHS outlook", [PY, "-m", "pipeline.nhs_forecast"]),
        ("Publish gold views", [PY, "-m", "pipeline.publish_gold", "nhs_ae"]),
    ],
}


def log(message):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {message}")


def run_step(command):
    """Run one step, print its output live, and keep the last 15 lines."""
    tail = deque(maxlen=15)
    process = subprocess.Popen(
        command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1
    )
    for line in process.stdout:
        print(line, end="")
        tail.append(line.rstrip())
    return process.wait(), "\n".join(tail)


def run_pipeline(name, steps=None):
    steps = steps if steps is not None else PIPELINES[name]
    run = RunLog(name)
    start = time.time()
    log(f"Run {run.run_id} ({name}) started")

    for step_name, command in steps:
        log(f"Starting: {step_name}")
        step_started = datetime.now()
        step_start = time.time()
        exit_code, tail = run_step(command)
        elapsed = time.time() - step_start

        if exit_code != 0:
            run.step(step_name, step_started, "failed", elapsed, exit_code, tail)
            run.finish("failed", failed_step=step_name)
            log(f"FAILED: {step_name} after {elapsed:.1f}s. Stopping.")
            send_alert(
                f"{name} run FAILED at: {step_name}",
                f"Run {run.run_id} stopped at step '{step_name}' "
                f"(exit code {exit_code}, after {elapsed:.1f}s).\n\n"
                f"Last output:\n{tail}",
            )
            return exit_code

        run.step(step_name, step_started, "success", elapsed, exit_code, tail)
        log(f"Done: {step_name} in {elapsed:.1f}s")

    run.finish("success")
    log(f"Run {run.run_id} complete in {time.time() - start:.1f}s")
    return 0


if __name__ == "__main__":
    pipeline_name = sys.argv[1] if len(sys.argv) > 1 else "olist"
    if pipeline_name not in PIPELINES:
        print(f"Unknown pipeline '{pipeline_name}'. Choose from: {', '.join(PIPELINES)}")
        sys.exit(2)
    sys.exit(run_pipeline(pipeline_name))
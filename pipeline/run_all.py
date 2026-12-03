import subprocess
import sys
import time
from datetime import datetime

STEPS = [
    ("Load Olist CSVs", ["python3", "-m", "sources.csv_source"]),
    ("Fetch exchange rates", ["python3", "-m", "sources.frankfurter_source"]),
    ("Build enriched table", ["python3", "-m", "pipeline.transform"]),
    ("Run quality checks", ["python3", "-m", "pipeline.run_quality"]),
    ("Export to Parquet", ["python3", "-m", "pipeline.export_parquet"]),
]


def log(message):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {message}")


def run_pipeline():
    start = time.time()
    for name, command in STEPS:
        log(f"Starting: {name}")
        step_start = time.time()
        result = subprocess.run(command)
        elapsed = time.time() - step_start
        if result.returncode != 0:
            log(f"FAILED: {name} after {elapsed:.1f}s. Stopping.")
            sys.exit(result.returncode)
        log(f"Done: {name} in {elapsed:.1f}s")
    log(f"Pipeline complete in {time.time() - start:.1f}s")


if __name__ == "__main__":
    run_pipeline()
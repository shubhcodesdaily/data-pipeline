import os
from datetime import datetime

import psycopg2
from dotenv import load_dotenv

DDL = """
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id      TEXT PRIMARY KEY,
    pipeline    TEXT NOT NULL,
    started_at  TIMESTAMP NOT NULL,
    finished_at TIMESTAMP,
    status      TEXT NOT NULL,
    duration_s  NUMERIC(10, 1),
    failed_step TEXT
);
CREATE TABLE IF NOT EXISTS pipeline_step_runs (
    run_id      TEXT NOT NULL,
    step_name   TEXT NOT NULL,
    started_at  TIMESTAMP NOT NULL,
    status      TEXT NOT NULL,
    duration_s  NUMERIC(10, 1),
    exit_code   INTEGER,
    output_tail TEXT
);
"""


class RunLog:
    """Writes one row per run and one row per step to PostgreSQL.

    If the database is unreachable the pipeline still runs: logging is
    best effort and never the reason a run fails.
    """

    def __init__(self, pipeline):
        load_dotenv()
        self.pipeline = pipeline
        self.started = datetime.now()
        self.run_id = self.started.strftime("%Y%m%d-%H%M%S")
        self.conn = None
        try:
            self.conn = psycopg2.connect(os.getenv("DB_URL"))
            self._execute(DDL)
            self._execute(
                "INSERT INTO pipeline_runs (run_id, pipeline, started_at, status) "
                "VALUES (%s, %s, %s, 'running')",
                (self.run_id, pipeline, self.started),
            )
        except Exception as exc:
            print(f"[run_log] database unavailable, this run will not be logged: {exc}")
            self.conn = None

    def _execute(self, sql, params=None):
        with self.conn, self.conn.cursor() as cur:  # commits on success
            cur.execute(sql, params)

    def step(self, name, started, status, duration_s, exit_code, output_tail):
        if not self.conn:
            return
        try:
            self._execute(
                "INSERT INTO pipeline_step_runs (run_id, step_name, started_at, status, "
                "duration_s, exit_code, output_tail) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                (self.run_id, name, started, status, round(duration_s, 1),
                 exit_code, output_tail),
            )
        except Exception as exc:
            print(f"[run_log] could not log step '{name}': {exc}")

    def finish(self, status, failed_step=None):
        if not self.conn:
            return
        finished = datetime.now()
        try:
            self._execute(
                "UPDATE pipeline_runs SET finished_at = %s, status = %s, "
                "duration_s = %s, failed_step = %s WHERE run_id = %s",
                (finished, status, round((finished - self.started).total_seconds(), 1),
                 failed_step, self.run_id),
            )
            self.conn.close()
        except Exception as exc:
            print(f"[run_log] could not finish run log: {exc}")
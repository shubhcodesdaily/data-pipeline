"""One-command health report: python3 -m pipeline.health

Reads the run log and quality tables the pipelines already write, and prints
what an on-call engineer wants to know: did it run, did it work, is the data fresh.
"""
import os
from datetime import date, timedelta

import psycopg2
from dotenv import load_dotenv

load_dotenv()

# How old the newest month of data may be before we call it stale.
# NHS publishes each month ~6 weeks after month end, so 4 months is the limit.
NHS_MAX_AGE_DAYS = 120


def success_rate(statuses):
    """Percent of runs with status 'success'. None if there are no runs."""
    if not statuses:
        return None
    return 100.0 * sum(1 for s in statuses if s == "success") / len(statuses)


def freshness_status(latest, today, max_age_days):
    """('fresh' | 'STALE' | 'no data', age in days) for the newest data date."""
    if latest is None:
        return "no data", None
    age = (today - latest).days
    return ("fresh" if age <= max_age_days else "STALE"), age


def age_label(seconds):
    """Turn seconds into '5 min ago', '3 h ago' or '2 days ago'."""
    if seconds is None:
        return "never"
    if seconds < 3600:
        return f"{int(seconds // 60)} min ago"
    if seconds < 86400:
        return f"{int(seconds // 3600)} h ago"
    return f"{int(seconds // 86400)} days ago"


def _query(cur, sql):
    """Run a query; on any error return None so one missing table never kills the report."""
    try:
        cur.execute(sql)
        return cur.fetchall()
    except Exception as exc:
        cur.connection.rollback()
        print(f"  (could not read this section: {str(exc).splitlines()[0]})")
        return None


def _title(text):
    print(f"\n== {text} ==")


def report(db_url):
    conn = psycopg2.connect(db_url)
    cur = conn.cursor()
    print("PIPELINE HEALTH REPORT")

    _title("Last 10 runs")
    rows = _query(cur, """
        SELECT run_id, pipeline, status, ROUND(duration_s::numeric, 1), COALESCE(failed_step, '')
        FROM pipeline_runs ORDER BY started_at DESC LIMIT 10""")
    for run_id, pipeline, status, dur, failed in rows or []:
        extra = f"  failed at: {failed}" if failed else ""
        print(f"  {run_id}  {pipeline:<7} {status:<8} {dur}s{extra}")
    if rows == []:
        print("  no runs recorded yet")

    _title("Success rate and last success (per pipeline)")
    rows = _query(cur, """
        SELECT pipeline,
               COUNT(*),
               COUNT(*) FILTER (WHERE status = 'success'),
               EXTRACT(EPOCH FROM now() - MAX(finished_at) FILTER (WHERE status = 'success'))
        FROM pipeline_runs GROUP BY pipeline ORDER BY pipeline""")
    for pipeline, total, ok, since in rows or []:
        rate = success_rate(["success"] * ok + ["failed"] * (total - ok))
        print(f"  {pipeline:<7} {ok}/{total} succeeded ({rate:.0f}%)  last success: {age_label(since)}")

    _title("Average step duration")
    rows = _query(cur, """
        SELECT r.pipeline, s.step_name, ROUND(AVG(s.duration_s)::numeric, 1), COUNT(*)
        FROM pipeline_step_runs s JOIN pipeline_runs r USING (run_id)
        WHERE s.status = 'success'
        GROUP BY r.pipeline, s.step_name ORDER BY r.pipeline, 3 DESC""")
    for pipeline, step, avg, n in rows or []:
        print(f"  {pipeline:<7} {step:<28} {avg}s  (over {n} runs)")

    _title("Data freshness")
    rows = _query(cur, "SELECT MAX(period_start) FROM nhs_ae_monthly")
    if rows is not None:
        latest = rows[0][0]
        state, age = freshness_status(latest, date.today(), NHS_MAX_AGE_DAYS)
        detail = f"latest month {latest}, {age} days old (limit {NHS_MAX_AGE_DAYS})" if age is not None else ""
        print(f"  NHS A&E  {state:<7} {detail}")

    _title("Quality failures and warnings (latest 10)")
    rows = _query(cur, """
        SELECT run_id, rule_name, rejected_count, status FROM dq_results
        WHERE status <> 'pass' ORDER BY run_id DESC, rule_name LIMIT 10""")
    for run_id, rule, n, status in rows or []:
        print(f"  {run_id}  {rule:<34} {n} rows  {status}")
    if rows == []:
        print("  none - every recorded rule check passed")

    cur.close()
    conn.close()


if __name__ == "__main__":
    report(os.getenv("DB_URL"))
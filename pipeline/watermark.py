def get_watermark(cur, source, fallback_sql=None):
    """Return the last loaded value for a source, or a fallback if it has never run."""
    cur.execute("SELECT last_value FROM etl_watermarks WHERE source_name = %s", (source,))
    row = cur.fetchone()
    if row:
        return row[0]
    if fallback_sql:
        cur.execute(fallback_sql)
        return cur.fetchone()[0]
    return None


def set_watermark(cur, source, value):
    """Record how far a source has been loaded. Commit with the data it describes."""
    cur.execute(
        "INSERT INTO etl_watermarks (source_name, last_value, updated_at) VALUES (%s, %s, NOW()) "
        "ON CONFLICT (source_name) DO UPDATE SET last_value = EXCLUDED.last_value, updated_at = NOW()",
        (source, value),
    )
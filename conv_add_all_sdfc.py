from __future__ import annotations

import json
import pandas as pd
import psycopg2

PG_HOST="localhost"; PG_PORT=5432; PG_DB="Convergencia"; PG_USER="postgres"; PG_PASS="admin"

SCHEMA_TABLE_SDFC = "sdfc_detections.resume"
SDFC_ID_COL = "id"
SDFC_TS_COL = "start_ts_utc"


def query_df(conn, sql: str, params=None) -> pd.DataFrame:
    with conn.cursor() as cur:
        cur.execute(sql, params or ())
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
    return pd.DataFrame(rows, columns=cols)


def main():
    conn = psycopg2.connect(host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASS)
    conn.autocommit = False
    try:
        schema, table = SCHEMA_TABLE_SDFC.split(".", 1)
        sql = f'''
        SELECT
          "{SDFC_ID_COL}"::text AS src_id,
          "{SDFC_TS_COL}" AT TIME ZONE 'UTC' AS ts_utc
        FROM "{schema}"."{table}"
        WHERE "{SDFC_TS_COL}" IS NOT NULL
          AND NOT EXISTS (
            SELECT 1
            FROM convergencia.event_source es
            WHERE es.src_kind = 'sdfc'
              AND es.src_id = "{SDFC_ID_COL}"::text
          )
        ORDER BY "{SDFC_TS_COL}";
        '''
        df = query_df(conn, sql)
        df["ts_utc"] = pd.to_datetime(df["ts_utc"], utc=True, errors="coerce")
        df = df.dropna(subset=["ts_utc"])

        with conn.cursor() as cur:
            cur.execute("SELECT COALESCE(MAX(event_id), 0) FROM convergencia.eventos;")
            base = cur.fetchone()[0] or 0

            n = 0
            for k, r in enumerate(df.to_dict("records"), start=1):
                event_id = base + k
                t = r["ts_utc"].to_pydatetime()
                payload = {"sdfc": [{"id": r["src_id"], "ts": r["ts_utc"].isoformat()}]}
                counts = {"total": 1, "sdfc": 1, "osci": 0}

                cur.execute(
                    """
                    INSERT INTO convergencia.eventos
                      (event_id, event_time_utc, event_kind, tmin_utc, tmax_utc, span_ms, counts, payload)
                    VALUES
                      (%s, %s, 'sdfc', %s, %s, 0, %s::jsonb, %s::jsonb)
                    """,
                    (event_id, t, t, t, json.dumps(counts), json.dumps(payload)),
                )
                cur.execute(
                    "INSERT INTO convergencia.event_source (src_kind, src_id, event_id) VALUES ('sdfc', %s, %s)",
                    (r["src_id"], event_id),
                )
                n += 1

        conn.commit()
        print(f"OK: adicionados {n} eventos sdfc (incremental).")

    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()
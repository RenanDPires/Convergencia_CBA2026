from __future__ import annotations

import pandas as pd
import psycopg2

# ======= EDITE AQUI: conexão com Postgres =======
PG_HOST = "localhost"
PG_PORT = 5432
PG_DB   = "Convergencia"
PG_USER = "postgres"
PG_PASS = "admin"
# ===============================================

THRESH = pd.Timedelta(seconds=2)

# Relações (schema.tabela)
SCHEMA_TABLE_SDFC = "sdfc_detections.resume"
SCHEMA_TABLE_OSCI = "osc_detections.resume"

# Colunas
SDFC_ID_COL = "id"
SDFC_TS_COL = "start_ts_utc"

OSCI_ID_COL = "id"
OSCI_TS_COL = "stem_dt"


def query_df(conn, sql: str, params=None) -> pd.DataFrame:
    with conn.cursor() as cur:
        cur.execute(sql, params or ())
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
    return pd.DataFrame(rows, columns=cols)


def fetch_markers(conn, schema_table: str, id_col: str, ts_col: str, kind: str) -> pd.DataFrame:
    schema, table = schema_table.split(".", 1)
    sql = f'''
    SELECT
      "{id_col}"::text AS src_id,
      "{ts_col}" AT TIME ZONE 'UTC' AS ts_utc
    FROM "{schema}"."{table}"
    WHERE "{ts_col}" IS NOT NULL
    ORDER BY "{ts_col}";
    '''
    df = query_df(conn, sql)
    df["kind"] = kind
    df["ts_utc"] = pd.to_datetime(df["ts_utc"], utc=True, errors="coerce")
    df = df.dropna(subset=["ts_utc"])
    return df[["kind", "src_id", "ts_utc"]]


def cluster_by_gap(df: pd.DataFrame, max_gap: pd.Timedelta) -> list[list[pd.Series]]:
    df = df.sort_values("ts_utc").reset_index(drop=True)
    if df.empty:
        return []

    clusters = []
    cur = [df.iloc[0]]

    for i in range(1, len(df)):
        prev = df.iloc[i - 1]["ts_utc"]
        now  = df.iloc[i]["ts_utc"]
        if (now - prev) <= max_gap:
            cur.append(df.iloc[i])
        else:
            clusters.append(cur)
            cur = [df.iloc[i]]
    clusters.append(cur)
    return clusters


def main():
    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASS
    )
    try:
        # sanity
        with conn.cursor() as cur:
            cur.execute("select 1;")
            cur.fetchone()

        df_sdfc = fetch_markers(conn, SCHEMA_TABLE_SDFC, SDFC_ID_COL, SDFC_TS_COL, "sdfc")
        df_osci = fetch_markers(conn, SCHEMA_TABLE_OSCI, OSCI_ID_COL, OSCI_TS_COL, "osci")

        df_all = pd.concat([df_sdfc, df_osci], ignore_index=True).sort_values("ts_utc").reset_index(drop=True)

        clusters = cluster_by_gap(df_all, THRESH)

        out = []
        for idx, items in enumerate(clusters, start=1):
            cdf = pd.DataFrame(items)
            if len(cdf) < 2:
                continue

            sdfc = cdf[cdf["kind"] == "sdfc"][["src_id", "ts_utc"]].to_dict("records")
            osci = cdf[cdf["kind"] == "osci"][["src_id", "ts_utc"]].to_dict("records")

            # >>> só convergência real (tem os dois lados)
            if not (len(sdfc) >= 1 and len(osci) >= 1):
                continue

            tmin = cdf["ts_utc"].min()
            tmax = cdf["ts_utc"].max()

            out.append({
                "cluster": idx,
                "tmin_utc": tmin.isoformat(),
                "tmax_utc": tmax.isoformat(),
                "span_ms": int((tmax - tmin).total_seconds() * 1000),
                "counts": {"total": int(len(cdf)), "sdfc": int(len(sdfc)), "osci": int(len(osci))},
                "sdfc": [{"id": r["src_id"], "ts": r["ts_utc"].isoformat()} for r in sdfc],
                "osci": [{"id": r["src_id"], "ts": r["ts_utc"].isoformat()} for r in osci],
            })

        for d in out:
            print(d)

        print(f"\nTotal clusters convergentes (sdfc+osci): {len(out)}")

    finally:
        conn.close()


if __name__ == "__main__":
    main()
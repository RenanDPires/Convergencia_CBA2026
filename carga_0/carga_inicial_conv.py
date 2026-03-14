from __future__ import annotations

import json
import pandas as pd
import psycopg2

# ======= Conexão com Postgres =======
PG_HOST = "localhost"
PG_PORT = 5432
PG_DB   = "Convergencia"
PG_USER = "postgres"
PG_PASS = "admin"
# ===============================================

THRESH = pd.Timedelta(seconds=1)
THRESH_SOLO = pd.Timedelta(seconds=1)

SCHEMA_TABLE_SDFC = "sdfc_detections.resume"
SCHEMA_TABLE_OSCI = "osc_detections.resume"

SDFC_ID_COL = "id"
SDFC_TS_COL = "start_ts_utc"

OSCI_ID_COL = "id"
OSCI_TS_COL = "stem_dt"

# Coluna de trigger sobre canal digital (alarm ou trip)
OSCI_TRIG_COL = "flh_comut_triggered"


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


def fetch_osci_triggered(conn) -> pd.DataFrame:
    schema, table = SCHEMA_TABLE_OSCI.split(".", 1)
    sql = f'''
    SELECT
      "{OSCI_ID_COL}"::text AS src_id,
      "{OSCI_TS_COL}" AT TIME ZONE 'UTC' AS ts_utc
    FROM "{schema}"."{table}"
    WHERE "{OSCI_TS_COL}" IS NOT NULL
      AND "{OSCI_TRIG_COL}" IS TRUE
    ORDER BY "{OSCI_TS_COL}";
    '''
    df = query_df(conn, sql)
    df["kind"] = "osci"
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


def build_conv_events(df_sdfc: pd.DataFrame, df_osci: pd.DataFrame) -> list[dict]:
    df_all = pd.concat([df_sdfc, df_osci], ignore_index=True).sort_values("ts_utc").reset_index(drop=True)
    clusters = cluster_by_gap(df_all, THRESH)

    out = []
    for idx, items in enumerate(clusters, start=1):
        cdf = pd.DataFrame(items)
        if len(cdf) < 2:
            continue

        sdfc = cdf[cdf["kind"] == "sdfc"][["src_id", "ts_utc"]].to_dict("records")
        osci = cdf[cdf["kind"] == "osci"][["src_id", "ts_utc"]].to_dict("records")

        # só convergência real (tem os dois lados)
        if not (len(sdfc) >= 1 and len(osci) >= 1):
            continue

        tmin = cdf["ts_utc"].min()
        tmax = cdf["ts_utc"].max()

        out.append({
            "event_kind": "conv",
            "event_time_utc": tmin,
            "tmin_utc": tmin,
            "tmax_utc": tmax,
            "span_ms": int((tmax - tmin).total_seconds() * 1000),
            "counts": {"total": int(len(cdf)), "sdfc": int(len(sdfc)), "osci": int(len(osci))},
            "payload": {
                "cluster": idx,
                "tmin_utc": tmin.isoformat(),
                "tmax_utc": tmax.isoformat(),
                "span_ms": int((tmax - tmin).total_seconds() * 1000),
                "counts": {"total": int(len(cdf)), "sdfc": int(len(sdfc)), "osci": int(len(osci))},
                "sdfc": [{"id": r["src_id"], "ts": r["ts_utc"].isoformat()} for r in sdfc],
                "osci": [{"id": r["src_id"], "ts": r["ts_utc"].isoformat()} for r in osci],
            },
            "sources": (
                [("sdfc", r["src_id"]) for r in sdfc] +
                [("osci", r["src_id"]) for r in osci]
            ),
        })
    return out


def build_osci_trig_events_clustered(df_osci_trig: pd.DataFrame, max_gap: pd.Timedelta) -> list[dict]:
    clusters = cluster_by_gap(df_osci_trig.sort_values("ts_utc").reset_index(drop=True), max_gap)

    out = []
    for idx, items in enumerate(clusters, start=1):
        cdf = pd.DataFrame(items)
        tmin = cdf["ts_utc"].min()
        tmax = cdf["ts_utc"].max()

        osci = cdf[["src_id", "ts_utc"]].to_dict("records")

        out.append({
            "event_kind": "osci_trig",
            "event_time_utc": tmin,   # ordenação
            "tmin_utc": tmin,
            "tmax_utc": tmax,
            "span_ms": int((tmax - tmin).total_seconds() * 1000),
            "counts": {"total": int(len(cdf)), "sdfc": 0, "osci": int(len(cdf))},
            "payload": {
                "tmin_utc": tmin.isoformat(),
                "tmax_utc": tmax.isoformat(),
                "trigger": OSCI_TRIG_COL,
                "osci": [{"id": r["src_id"], "ts": r["ts_utc"].isoformat()} for r in osci],
            },
            "sources": [("osci", r["src_id"]) for r in osci],
        })
    return out


def build_sdfc_events_clustered(df_sdfc: pd.DataFrame, max_gap: pd.Timedelta) -> list[dict]:
    clusters = cluster_by_gap(df_sdfc.sort_values("ts_utc").reset_index(drop=True), max_gap)

    out = []
    for idx, items in enumerate(clusters, start=1):
        cdf = pd.DataFrame(items)
        tmin = cdf["ts_utc"].min()
        tmax = cdf["ts_utc"].max()

        sdfc = cdf[["src_id", "ts_utc"]].to_dict("records")

        out.append({
            "event_kind": "sdfc",
            "event_time_utc": tmin,
            "tmin_utc": tmin,
            "tmax_utc": tmax,
            "span_ms": int((tmax - tmin).total_seconds() * 1000),
            "counts": {"total": int(len(cdf)), "sdfc": int(len(cdf)), "osci": 0},
            "payload": {
                "tmin_utc": tmin.isoformat(),
                "tmax_utc": tmax.isoformat(),
                "sdfc": [{"id": r["src_id"], "ts": r["ts_utc"].isoformat()} for r in sdfc],
            },
            "sources": [("sdfc", r["src_id"]) for r in sdfc],
        })
    return out


def main():
    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASS
    )
    conn.autocommit = False
    try:
        df_sdfc = fetch_markers(conn, SCHEMA_TABLE_SDFC, SDFC_ID_COL, SDFC_TS_COL, "sdfc")
        df_osci = fetch_markers(conn, SCHEMA_TABLE_OSCI, OSCI_ID_COL, OSCI_TS_COL, "osci")
        df_osci_trig = fetch_osci_triggered(conn)

        # 1) CONV (sdfc+osci)
        ev_conv = build_conv_events(df_sdfc, df_osci)

        # 2) DEDUPE EM MEMÓRIA (ids consumidos por convergência)
        used_sdfc_ids: set[str] = set()
        used_osci_ids: set[str] = set()
        for e in ev_conv:
            for (k, sid) in e["sources"]:
                if k == "sdfc":
                    used_sdfc_ids.add(sid)
                elif k == "osci":
                    used_osci_ids.add(sid)

        # 3) OSCI_TRIGGERED (cluster) sem osci que já caiu em conv
        df_osci_trig_free = df_osci_trig[~df_osci_trig["src_id"].isin(used_osci_ids)].copy()
        ev_osci_trig = build_osci_trig_events_clustered(df_osci_trig_free, THRESH_SOLO)

        # Atualiza set de osci usados (pra não “repetir” dentro do pipeline)
        for e in ev_osci_trig:
            for (k, sid) in e["sources"]:
                if k == "osci":
                    used_osci_ids.add(sid)

        # 4) SDFC (cluster) sem sdfc que já caiu em conv
        df_sdfc_free = df_sdfc[~df_sdfc["src_id"].isin(used_sdfc_ids)].copy()
        ev_sdfc = build_sdfc_events_clustered(df_sdfc_free, THRESH_SOLO)

        # 5) Junta tudo e ordena
        all_events = ev_conv + ev_osci_trig + ev_sdfc
        prio = {"conv": 0, "osci_trig": 1, "sdfc": 2}
        all_events.sort(key=lambda e: (e["event_time_utc"], prio.get(e["event_kind"], 99)))

        # 6) Limpa somente eventos (primeira carga)
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE convergencia.eventos, convergencia.eventos_consulta_openplot;")

        # 7) Insere sequencial por ordem de tempo (sem event_source)
        with conn.cursor() as cur:
            for i, e in enumerate(all_events, start=1):
                cur.execute(
                    """
                    INSERT INTO convergencia.eventos
                      (event_id, event_time_utc, event_kind, tmin_utc, tmax_utc, span_ms, counts, payload)
                    VALUES
                      (%s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb)
                    """,
                    (
                        i,
                        e["event_time_utc"].to_pydatetime(),
                        e["event_kind"],
                        e["tmin_utc"].to_pydatetime(),
                        e["tmax_utc"].to_pydatetime(),
                        e["span_ms"],
                        json.dumps(e["counts"]),
                        json.dumps(e["payload"]),
                    ),
                )

        conn.commit()
        print(f"OK: inseridos {len(all_events)} eventos (ids 1..{len(all_events)})")
        print(f"  conv:       {len(ev_conv)}")
        print(f"  osci_trig:  {len(ev_osci_trig)}")
        print(f"  sdfc:       {len(ev_sdfc)}")

    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

if __name__ == "__main__":
    main()
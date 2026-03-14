from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Dict, List, Tuple, Any, Optional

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

# Janela para "anexar" osci secundárias aos eventos primários
SECONDARY_PAD = pd.Timedelta(seconds=1)

# Corte temporal para comparar o cenário pré novos arquivos na base.
# Quando definido, somente OSCI com created_at anterior a este instante entram no processamento.
OSCI_CREATED_AT_COL = "created_at"
OSCI_CREATED_AT_BEFORE_UTC = datetime(2026, 3, 15, tzinfo=timezone.utc)

SCHEMA_TABLE_SDFC = "sdfc_detections.resume"
SCHEMA_TABLE_OSCI = "osc_detections.resume"

SDFC_ID_COL = "id"
SDFC_TS_COL = "start_ts_utc"

OSCI_ID_COL = "id"
OSCI_TS_COL = "stem_dt"

# Triggers digitais (primárias para gerar eventos osci_trig)
OSCI_FLH_COL  = "flh_comut_triggered"
OSCI_TRIP_COL = "trip_ind_triggered"


def query_df(conn, sql: str, params=None) -> pd.DataFrame:
    with conn.cursor() as cur:
        cur.execute(sql, params or ())
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
    return pd.DataFrame(rows, columns=cols)


def build_created_before_clause(column_name: str, created_before: Optional[datetime]) -> Tuple[str, Tuple[Any, ...]]:
    if created_before is None:
        return "", ()
    return f'\n      AND "{column_name}" < %s', (created_before,)


def fetch_markers(
    conn,
    schema_table: str,
    id_col: str,
    ts_col: str,
    kind: str,
    created_before_col: Optional[str] = None,
    created_before: Optional[datetime] = None,
) -> pd.DataFrame:
    schema, table = schema_table.split(".", 1)
    created_before_sql = ""
    params: Tuple[Any, ...] = ()
    if created_before_col is not None:
        created_before_sql, params = build_created_before_clause(created_before_col, created_before)

    sql = f'''
    SELECT
      "{id_col}"::text AS src_id,
      "{ts_col}" AT TIME ZONE 'UTC' AS ts_utc
    FROM "{schema}"."{table}"
    WHERE "{ts_col}" IS NOT NULL
      {created_before_sql}
    ORDER BY "{ts_col}";
    '''
    df = query_df(conn, sql, params)
    df["kind"] = kind
    df["ts_utc"] = pd.to_datetime(df["ts_utc"], utc=True, errors="coerce")
    df = df.dropna(subset=["ts_utc"])
    return df[["kind", "src_id", "ts_utc"]]


def fetch_osci_triggered(conn) -> pd.DataFrame:
    """
    OSCI primárias (iniciam evento osci_trig):
      - flh_comut_triggered OR trip_ind_triggered
    """
    schema, table = SCHEMA_TABLE_OSCI.split(".", 1)
    created_before_sql, params = build_created_before_clause(OSCI_CREATED_AT_COL, OSCI_CREATED_AT_BEFORE_UTC)
    sql = f'''
    SELECT
        "{OSCI_ID_COL}"::text AS src_id,
        "{OSCI_TS_COL}" AT TIME ZONE 'UTC' AS ts_utc
    FROM "{schema}"."{table}"
    WHERE "{OSCI_TS_COL}" IS NOT NULL
        {created_before_sql}
        AND (COALESCE("{OSCI_FLH_COL}", false) IS TRUE OR COALESCE("{OSCI_TRIP_COL}", false) IS TRUE)
    ORDER BY "{OSCI_TS_COL}";
    '''
    df = query_df(conn, sql, params)
    df["kind"] = "osci"
    df["ts_utc"] = pd.to_datetime(df["ts_utc"], utc=True, errors="coerce")
    df = df.dropna(subset=["ts_utc"])
    return df[["kind", "src_id", "ts_utc"]]


def fetch_osci_secondary(conn) -> pd.DataFrame:
    """
    OSCI secundárias (NÃO iniciam eventos):
      - flh_comut_triggered == false AND trip_ind_triggered == false
    Elas serão anexadas aos eventos primários quando caírem dentro da janela do evento.
    """
    schema, table = SCHEMA_TABLE_OSCI.split(".", 1)
    created_before_sql, params = build_created_before_clause(OSCI_CREATED_AT_COL, OSCI_CREATED_AT_BEFORE_UTC)
    sql = f'''
    SELECT
        "{OSCI_ID_COL}"::text AS src_id,
        "{OSCI_TS_COL}" AT TIME ZONE 'UTC' AS ts_utc
    FROM "{schema}"."{table}"
    WHERE "{OSCI_TS_COL}" IS NOT NULL
        {created_before_sql}
        AND COALESCE("{OSCI_FLH_COL}", false) IS FALSE
        AND COALESCE("{OSCI_TRIP_COL}", false) IS FALSE
    ORDER BY "{OSCI_TS_COL}";
    '''
    df = query_df(conn, sql, params)
    df["ts_utc"] = pd.to_datetime(df["ts_utc"], utc=True, errors="coerce")
    df = df.dropna(subset=["ts_utc"])
    return df[["src_id", "ts_utc"]]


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
    """
    Convergência: SDFC + qualquer OSCI (trigger ou não).
    Observação: osci sem trigger entram aqui sim (podem contribuir para conv),
    mas não iniciam eventos sozinhas fora de conv.
    """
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
            "event_time_utc": tmin,
            "tmin_utc": tmin,
            "tmax_utc": tmax,
            "span_ms": int((tmax - tmin).total_seconds() * 1000),
            "counts": {"total": int(len(cdf)), "sdfc": 0, "osci": int(len(cdf))},
            "payload": {
                "tmin_utc": tmin.isoformat(),
                "tmax_utc": tmax.isoformat(),
                "trigger": f"{OSCI_FLH_COL} OR {OSCI_TRIP_COL}",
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


def enrich_events_with_osci_secondary(
    events: List[dict],
    df_osci_secondary: pd.DataFrame,
    pad: pd.Timedelta = pd.Timedelta(seconds=1),
    affect_matching: bool = False,
) -> int:
    """
    Anexa OSCI sem trigger aos eventos primários (conv/osci_trig/sdfc) se cair no intervalo:
      [tmin - pad, tmax + pad]

    - Salva em payload["osci_secondary"]
    - Adiciona counts["osci_secondary"]
    - Por padrão NÃO afeta matching incremental (affect_matching=False):
        não adiciona em sources.
      Se quiser que afete matching, ligue affect_matching=True.
    """
    if not events or df_osci_secondary is None or df_osci_secondary.empty:
        return 0

    sec = df_osci_secondary.sort_values("ts_utc").reset_index(drop=True)
    added_total = 0

    for e in events:
        tmin = e.get("tmin_utc")
        tmax = e.get("tmax_utc")
        if tmin is None or tmax is None:
            continue

        t0 = pd.Timestamp(tmin).tz_convert("UTC") - pad
        t1 = pd.Timestamp(tmax).tz_convert("UTC") + pad

        m = (sec["ts_utc"] >= t0) & (sec["ts_utc"] <= t1)
        if not m.any():
            continue

        rows = sec.loc[m, ["src_id", "ts_utc"]]

        payload = e.get("payload") if isinstance(e.get("payload"), dict) else {}
        prim_ids = set()
        if isinstance(payload.get("osci"), list):
            for r in payload["osci"]:
                if isinstance(r, dict) and "id" in r:
                    prim_ids.add(str(r["id"]))

        sec_list = []
        for _, r in rows.iterrows():
            sid = str(r["src_id"])
            if sid in prim_ids:
                continue
            sec_list.append({"id": sid, "ts": r["ts_utc"].isoformat()})

        if not sec_list:
            continue

        if "payload" not in e or not isinstance(e["payload"], dict):
            e["payload"] = {}
        e["payload"]["osci_secondary"] = sec_list

        if "counts" not in e or not isinstance(e["counts"], dict):
            e["counts"] = {}
        e["counts"]["osci_secondary"] = len(sec_list)

        if affect_matching:
            srcs = e.get("sources") or []
            src_set = set(srcs)
            for it in sec_list:
                src_set.add(("osci", it["id"]))
            e["sources"] = list(src_set)

        added_total += len(sec_list)

    return added_total


# -------------------------
# Incremental: match & update
# -------------------------
def _payload_sources(payload: Any) -> List[Tuple[str, str]]:
    if not isinstance(payload, dict):
        return []
    out: List[Tuple[str, str]] = []
    sdfc = payload.get("sdfc")
    if isinstance(sdfc, list):
        for r in sdfc:
            if isinstance(r, dict) and "id" in r:
                out.append(("sdfc", str(r["id"])))
    osci = payload.get("osci")
    if isinstance(osci, list):
        for r in osci:
            if isinstance(r, dict) and "id" in r:
                out.append(("osci", str(r["id"])))
    return out


def _as_utc(dt: Any) -> Optional[datetime]:
    if dt is None:
        return None
    if isinstance(dt, datetime):
        return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    try:
        d = pd.to_datetime(dt, utc=True, errors="coerce")
        if pd.isna(d):
            return None
        return d.to_pydatetime()
    except Exception:
        return None


def _sorted_payload_records(items: Any) -> list[dict]:
    if not isinstance(items, list):
        return []

    normalized: list[dict] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        normalized.append({
            "id": None if item.get("id") is None else str(item.get("id")),
            "ts": None if item.get("ts") is None else str(item.get("ts")),
        })

    normalized.sort(key=lambda item: ((item["ts"] or ""), (item["id"] or "")))
    return normalized


def canonicalize_counts(counts: Any) -> dict:
    if not isinstance(counts, dict):
        return {}
    return {str(key): counts[key] for key in sorted(counts.keys(), key=str)}


def canonicalize_payload(payload: Any) -> dict:
    if not isinstance(payload, dict):
        return {}

    normalized = dict(payload)

    # cluster é identificador efêmero do processamento e não deve dirigir update do evento persistido.
    normalized.pop("cluster", None)

    for key in ("sdfc", "osci", "osci_secondary"):
        if key in normalized:
            normalized[key] = _sorted_payload_records(normalized.get(key))

    if "counts" in normalized:
        normalized["counts"] = canonicalize_counts(normalized.get("counts"))

    return normalized


def canonicalize_event_for_storage(event: dict) -> dict:
    normalized = dict(event)
    normalized["counts"] = canonicalize_counts(event.get("counts"))
    normalized["payload"] = canonicalize_payload(event.get("payload"))
    return normalized


def fetch_existing_events(conn) -> Dict[int, dict]:
    """Retorna {event_id: {event_time_utc, tmin_utc, tmax_utc, event_kind, sources(set)}}"""
    sql = """
    SELECT event_id, event_time_utc, tmin_utc, tmax_utc, event_kind, payload
    FROM convergencia.eventos
    ORDER BY event_id;
    """
    df = query_df(conn, sql)
    out: Dict[int, dict] = {}
    for _, r in df.iterrows():
        eid = int(r["event_id"])
        payload = r["payload"]
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except Exception:
                payload = {}
        srcs = set(_payload_sources(payload))
        out[eid] = {
            "event_time_utc": _as_utc(r["event_time_utc"]),
            "tmin_utc": _as_utc(r["tmin_utc"]),
            "tmax_utc": _as_utc(r["tmax_utc"]),
            "event_kind": str(r["event_kind"]) if r["event_kind"] is not None else None,
            "sources": srcs,
        }
    return out


def assign_event_ids_incremental(
    new_events: List[dict],
    existing: Dict[int, dict],
    temporal_pad: pd.Timedelta = pd.Timedelta(seconds=1),
) -> Tuple[List[Tuple[int, dict, bool]], int]:
    """
    Matching por fontes (sdfc/osci IDs):

    - Se um evento novo compartilha qualquer source com evento existente => UPDATE (mantém event_id)
        - Se não compartilha, tenta encaixe temporal por sobreposição de janela [tmin,tmax]
            (com tolerância temporal_pad) => UPDATE (mantém event_id)
        - Se não encaixar temporalmente => INSERT com event_id novo (max(event_id)+1)
    """
    src_to_eids: Dict[Tuple[str, str], set[int]] = {}
    for eid, info in existing.items():
        for s in info["sources"]:
            src_to_eids.setdefault(s, set()).add(eid)

    max_existing_id = max(existing.keys(), default=0)
    next_new_id = max_existing_id + 1

    def best_overlap_score(e: dict) -> int:
        new_srcs = set(e.get("sources") or [])
        cands = set()
        for s in new_srcs:
            cands |= src_to_eids.get(s, set())
        if not cands:
            return 0
        return max(len(new_srcs & existing[c]["sources"]) for c in cands)

    prio = {"conv": 0, "osci_trig": 1, "sdfc": 2}
    new_events_sorted = sorted(
        new_events,
        key=lambda e: (-best_overlap_score(e), e["event_time_utc"], prio.get(e["event_kind"], 99)),
    )

    used_existing: set[int] = set()
    assignments: List[Tuple[int, dict, bool]] = []

    for e in new_events_sorted:
        new_srcs = set(e.get("sources") or [])
        e_tmin = _as_utc(e.get("tmin_utc"))
        e_tmax = _as_utc(e.get("tmax_utc"))
        e_tcenter = _as_utc(e.get("event_time_utc"))
        cands = set()
        for s in new_srcs:
            cands |= src_to_eids.get(s, set())

        best_eid: Optional[int] = None
        if cands:
            scored = []
            for eid in cands:
                if eid in used_existing:
                    continue
                overlap = len(new_srcs & existing[eid]["sources"])
                t_old = existing[eid]["event_time_utc"]
                t_new = e["event_time_utc"]
                if t_old is not None and t_new is not None:
                    tdiff = abs((t_new.to_pydatetime().replace(tzinfo=timezone.utc) - t_old).total_seconds())
                else:
                    tdiff = 10**18
                scored.append((overlap, -tdiff, -eid, eid))
            if scored:
                scored.sort(reverse=True)
                best_eid = scored[0][-1]

        # Fallback temporal: novo evento sem source em comum pode realimentar
        # evento existente se houver sobreposição de janela temporal.
        if best_eid is None and e_tmin is not None and e_tmax is not None:
            pad_s = float(temporal_pad.total_seconds())
            temporal_scored = []
            for eid, info in existing.items():
                if eid in used_existing:
                    continue

                x_tmin = info.get("tmin_utc")
                x_tmax = info.get("tmax_utc")
                if x_tmin is None or x_tmax is None:
                    continue

                overlap_s = (min(e_tmax, x_tmax) - max(e_tmin, x_tmin)).total_seconds()
                if overlap_s < -pad_s:
                    continue

                # Penaliza mismatch de tipo, mas permite atualização quando temporalmente aderente.
                kind_bonus = 1 if info.get("event_kind") == e.get("event_kind") else 0

                if e_tcenter is not None and info.get("event_time_utc") is not None:
                    center_diff = abs((e_tcenter - info["event_time_utc"]).total_seconds())
                else:
                    center_diff = 10**18

                temporal_scored.append((kind_bonus, overlap_s, -center_diff, -eid, eid))

            if temporal_scored:
                temporal_scored.sort(reverse=True)
                best_eid = temporal_scored[0][-1]

        if best_eid is not None:
            used_existing.add(best_eid)
            assignments.append((best_eid, e, True))
        else:
            assignments.append((next_new_id, e, False))
            next_new_id += 1

    assignments.sort(key=lambda t: (t[1]["event_time_utc"], prio.get(t[1]["event_kind"], 99), t[0]))
    return assignments, next_new_id


def upsert_events(conn, assignments: List[Tuple[int, dict, bool]]) -> Tuple[int, int]:
    """
    UPDATE/INSERT em convergencia.eventos.
    UPDATE só quando houver mudança real (IS DISTINCT FROM) e conta via RETURNING.
    """
    n_upd = 0
    n_ins = 0

    SQL_UPDATE = """
    UPDATE convergencia.eventos
       SET event_time_utc = %s,
           event_kind     = %s,
           tmin_utc        = %s,
           tmax_utc        = %s,
           span_ms         = %s,
           counts          = %s::jsonb,
                     payload         = %s::jsonb,
                     updated_at      = now()
     WHERE event_id       = %s
       AND (
            event_time_utc IS DISTINCT FROM %s OR
            event_kind     IS DISTINCT FROM %s OR
            tmin_utc       IS DISTINCT FROM %s OR
            tmax_utc       IS DISTINCT FROM %s OR
            span_ms        IS DISTINCT FROM %s OR
            counts         IS DISTINCT FROM %s::jsonb OR
            payload        IS DISTINCT FROM %s::jsonb
       )
     RETURNING 1;
    """

    SQL_INSERT = """
    INSERT INTO convergencia.eventos
            (event_id, event_time_utc, event_kind, tmin_utc, tmax_utc, span_ms, counts, payload, updated_at)
    VALUES
            (%s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, now())
    RETURNING 1;
    """

    with conn.cursor() as cur:
        for eid, e, is_update in assignments:
            normalized_event = canonicalize_event_for_storage(e)

            p_event_time = normalized_event["event_time_utc"].to_pydatetime()
            p_tmin = normalized_event["tmin_utc"].to_pydatetime()
            p_tmax = normalized_event["tmax_utc"].to_pydatetime()
            p_kind = normalized_event["event_kind"]
            p_span = normalized_event["span_ms"]
            p_counts = json.dumps(normalized_event["counts"], sort_keys=True)
            p_payload = json.dumps(normalized_event["payload"], sort_keys=True)

            if is_update:
                cur.execute(
                    SQL_UPDATE,
                    (
                        p_event_time, p_kind, p_tmin, p_tmax, p_span, p_counts, p_payload, eid,
                        p_event_time, p_kind, p_tmin, p_tmax, p_span, p_counts, p_payload,
                    ),
                )
                if cur.fetchone() is not None:
                    n_upd += 1
            else:
                cur.execute(
                    SQL_INSERT,
                    (eid, p_event_time, p_kind, p_tmin, p_tmax, p_span, p_counts, p_payload),
                )
                if cur.fetchone() is not None:
                    n_ins += 1

    return n_upd, n_ins


def main():
    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASS
    )
    conn.autocommit = False
    try:
        if OSCI_CREATED_AT_BEFORE_UTC is not None:
            print(f"Filtro OSCI ativo: {OSCI_CREATED_AT_COL} < {OSCI_CREATED_AT_BEFORE_UTC.isoformat()}")

        df_sdfc = fetch_markers(conn, SCHEMA_TABLE_SDFC, SDFC_ID_COL, SDFC_TS_COL, "sdfc")
        df_osci_all = fetch_markers(
            conn,
            SCHEMA_TABLE_OSCI,
            OSCI_ID_COL,
            OSCI_TS_COL,
            "osci",
            created_before_col=OSCI_CREATED_AT_COL,
            created_before=OSCI_CREATED_AT_BEFORE_UTC,
        )

        # OSCI primárias (trig) e secundárias (sem trig)
        df_osci_trig = fetch_osci_triggered(conn)
        df_osci_sec = fetch_osci_secondary(conn)

        # 1) CONV (sdfc + qualquer osci)
        ev_conv = build_conv_events(df_sdfc, df_osci_all)

        # 2) DEDUPE EM MEMÓRIA (ids consumidos por conv)
        used_sdfc_ids: set[str] = set()
        used_osci_ids: set[str] = set()
        for e in ev_conv:
            for (k, sid) in e["sources"]:
                if k == "sdfc":
                    used_sdfc_ids.add(sid)
                elif k == "osci":
                    used_osci_ids.add(sid)

        # 3) OSCI_TRIGGERED (cluster) sem osci já usada em conv
        df_osci_trig_free = df_osci_trig[~df_osci_trig["src_id"].isin(used_osci_ids)].copy()
        ev_osci_trig = build_osci_trig_events_clustered(df_osci_trig_free, THRESH_SOLO)

        for e in ev_osci_trig:
            for (k, sid) in e["sources"]:
                if k == "osci":
                    used_osci_ids.add(sid)

        # 4) SDFC (cluster) sem sdfc já usada em conv
        df_sdfc_free = df_sdfc[~df_sdfc["src_id"].isin(used_sdfc_ids)].copy()
        ev_sdfc = build_sdfc_events_clustered(df_sdfc_free, THRESH_SOLO)

        # 5) Junta eventos primários
        all_events = ev_conv + ev_osci_trig + ev_sdfc

        # 5.1) Enriquecer com OSCI secundárias (não iniciam evento, só entram em evidência)
        n_sec = enrich_events_with_osci_secondary(
            all_events,
            df_osci_sec,
            pad=SECONDARY_PAD,
            affect_matching=False,  # mantém matching só com fontes primárias
        )
        print(f"Enriquecimento: osci_secondary adicionadas={n_sec}")

        # 5.2) Ordena
        prio = {"conv": 0, "osci_trig": 1, "sdfc": 2}
        all_events.sort(key=lambda e: (e["event_time_utc"], prio.get(e["event_kind"], 99)))

        # 6) INCREMENTAL
        existing = fetch_existing_events(conn)
        assignments, next_id = assign_event_ids_incremental(all_events, existing)
        n_upd, n_ins = upsert_events(conn, assignments)

        conn.commit()

        print(f"OK: eventos processados={len(assignments)} | updates={n_upd} | inserts={n_ins}")
        print(f"  conv:       {len(ev_conv)}")
        print(f"  osci_trig:  {len(ev_osci_trig)}")
        print(f"  sdfc:       {len(ev_sdfc)}")
        print(f"  osci_sec(db): {len(df_osci_sec)} | osci_trig(db): {len(df_osci_trig)} | osci_all(db): {len(df_osci_all)}")
        if existing:
            print(f"  max event_id existente: {max(existing.keys())} | próximo id: {next_id}")
        else:
            print(f"  tabela estava vazia | próximo id: {next_id}")

    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()
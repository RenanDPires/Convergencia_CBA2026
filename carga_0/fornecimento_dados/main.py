# main.py
from __future__ import annotations

import psycopg2
import psycopg2.extras

from openplot.busca_openplot import handle_event_openplot_mif
from osci.busca_osci import handle_event as handle_event_osci


# ======= Conexão com Postgres =======
PG_HOST = "localhost"
PG_PORT = 5432
PG_DB   = "Convergencia"
PG_USER = "postgres"
PG_PASS = "admin"
# ===================================

# ======= Carga_0 params (OpenPlot) =======
OPENPLOT_MIN_BEFORE = 1
OPENPLOT_MIN_AFTER  = 1
# ========================================

# Kinds
OPENPLOT_KINDS = {"sdfc"}      # dispara OpenPlot
OSCI_ONLY_KIND = "osci_trig"   # só osci
CONV_KIND      = "conv"        # ambas


def get_conn():
    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASS,
    )


def list_eventos(conn, limit: int = 100) -> list[dict]:
    sql = """
    SELECT
      event_id,
      event_time_utc,
      event_kind,
      tmin_utc,
      tmax_utc,
      span_ms,
      counts,
      payload
    FROM convergencia.eventos
    ORDER BY event_id DESC
    LIMIT %s;
    """
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(sql, (limit,))
        return cur.fetchall()


def dispatch(conn, row: dict) -> None:
    event_id = row.get("event_id")
    kind = (row.get("event_kind") or "").strip().lower()

    print(
        f"\n[event_id={event_id}] kind={kind} "
        f"time={row.get('event_time_utc')} span_ms={row.get('span_ms')}"
    )

    if kind == CONV_KIND:
        handle_event_openplot_mif(
            conn,
            row,
            minutes_before=OPENPLOT_MIN_BEFORE,
            minutes_after=OPENPLOT_MIN_AFTER,
        )
        handle_event_osci(row)
        return

    if kind == OSCI_ONLY_KIND:
        # handle_event_osci(row)
        return

    if kind in OPENPLOT_KINDS:
        handle_event_openplot_mif(
            conn,
            row,
            minutes_before=OPENPLOT_MIN_BEFORE,
            minutes_after=OPENPLOT_MIN_AFTER,
        )
        return

    print(f"  [WARN] kind desconhecido: {kind} (sem dispatch)")


def main():
    limit = 10

    try:
        conn = get_conn()
    except Exception as e:
        raise SystemExit(f"Falha ao conectar no Postgres: {e}")

    try:
        rows = list_eventos(conn, limit=limit)
        print(f"Total linhas lidas: {len(rows)}")

        for row in rows:
            try:
                dispatch(conn, row)
            except Exception as e:
                conn.rollback()  # <<< essencial após qualquer erro SQL
                print(f"  [ERRO] event_id={row.get('event_id')}: {e}")

    finally:
        conn.close()


if __name__ == "__main__":
    main()
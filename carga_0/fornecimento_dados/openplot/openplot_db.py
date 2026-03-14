from __future__ import annotations

import json
from typing import Any, List, Optional

import psycopg2.extras


def get_mif_templates(conn) -> List[dict]:
    sql = """
    SELECT template_id, dominio, nome, xml_query, descricao, versao, enabled
    FROM convergencia.openplot_template
    WHERE dominio = 'MIF'
      AND COALESCE(enabled, false) = true
    ORDER BY template_id ASC;
    """
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(sql)
        return cur.fetchall()


def get_consulta_by_event_source(conn, event_id: int, source: str) -> Optional[dict]:
    """
    Retorna a consulta já existente para (event_id, meta.source).
    Pega a mais recente (consulta_id DESC).
    """
    sql = """
    SELECT
      consulta_id,
      openplot_run_id::text AS openplot_run_id,
      status::text          AS status,
      progress              AS progress,
      meta
    FROM convergencia.eventos_consulta_openplot
    WHERE event_id = %s
      AND meta->>'source' = %s
    ORDER BY consulta_id DESC
    LIMIT 1;
    """
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(sql, (event_id, source))
        return cur.fetchone()


def insert_consulta_openplot(
    conn,
    event_id: int,
    run_id: str,
    openplot_url: str,
    openplot_user: str,
    status: str = "queued",
    progress: int = 0,
    message: Optional[str] = None,
    error: Optional[str] = None,
    meta: Optional[dict] = None,
) -> int:
    """
    Insere a relação evento->consulta. Retorna consulta_id.
    """
    sql = """
    INSERT INTO convergencia.eventos_consulta_openplot
      (event_id, openplot_run_id, openplot_url, openplot_user,
       status, progress, message, error, created_at, last_polled_at, meta)
    VALUES
      (%s, %s::uuid, %s, %s,
       %s, %s, %s, %s, now(), now(), %s::jsonb)
    RETURNING consulta_id;
    """
    meta_json = json.dumps(meta or {}, ensure_ascii=False)
    with conn.cursor() as cur:
        cur.execute(
            sql,
            (event_id, run_id, openplot_url, openplot_user,
             status, progress, message, error, meta_json)
        )
        return int(cur.fetchone()[0])


def update_consulta_openplot_poll(
    conn,
    consulta_id: int,
    status: Optional[str] = None,
    progress: Optional[int] = None,
    message: Optional[str] = None,
    error: Optional[str] = None,
    started_at: bool = False,
    finished_at: bool = False,
) -> int:
    """
    Atualiza SOMENTE se o status atual no DB estiver em ('queued','running').
    Retorna rowcount (0 => não atualizou porque já finalizou no DB).
    """
    sets = ["last_polled_at = now()"]
    params: list[Any] = []

    if status is not None:
        sets.append("status = %s")
        params.append(status)

    if progress is not None:
        sets.append("progress = %s")
        params.append(progress)

    if message is not None:
        sets.append("message = %s")
        params.append(message)

    if error is not None:
        sets.append("error = %s")
        params.append(error)

    if started_at:
        sets.append("started_at = COALESCE(started_at, now())")

    if finished_at:
        sets.append("finished_at = COALESCE(finished_at, now())")

    sql = f"""
    UPDATE convergencia.eventos_consulta_openplot
    SET {", ".join(sets)}
    WHERE consulta_id = %s
      AND status IN ('queued','running');
    """
    params.append(consulta_id)

    with conn.cursor() as cur:
        cur.execute(sql, params)
        return int(cur.rowcount)
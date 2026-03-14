from __future__ import annotations

import time
from datetime import datetime
from typing import Any, Dict, Optional
from urllib.parse import quote_plus

from .openplot_client import OpenPlotClient, OpenPlotConfig
from . import openplot_db


# --- config OpenPlot ---
CFG = OpenPlotConfig(
    base_url="https://unacerbic-clarine-machinely.ngrok-free.dev",
    user_txt_path="carga_0/fornecimento_dados/openplot/user.txt",
    pmus=["all"],
)

_client = OpenPlotClient(CFG)

# polling (carga_0)
POLL_INTERVAL_S = 3
POLL_MAX_SECONDS = 180  # segurança: 3 min; ajuste se quiser


def _extract_run_id(start_resp: Dict[str, Any]) -> str:
    print(f"extract_run_id: {start_resp}")
    for k in ("run_id", "id", "search_id", "uuid", "jobId"):
        if k in start_resp and start_resp[k]:
            return str(start_resp[k])

    data = start_resp.get("data") or {}
    for k in ("run_id", "id", "search_id", "uuid"):
        if k in data and data[k]:
            return str(data[k])

    raise ValueError(f"Não consegui extrair run_id da resposta: {start_resp}")


def _extract_label(start_resp: Dict[str, Any]) -> str:
    print(f"extract_label: {start_resp}")
    for k in ("label",):
        if k in start_resp and start_resp[k]:
            return str(start_resp[k])

    data = start_resp.get("data") or {}
    for k in ("label",):
        if k in data and data[k]:
            return str(data[k])

    raise ValueError(f"Não consegui extrair label da resposta: {start_resp}")


def _extract_status_fields(
    status_resp: Dict[str, Any]
) -> tuple[Optional[str], Optional[int], Optional[str], Optional[str]]:
    status = status_resp.get("status") or (status_resp.get("data") or {}).get("status")
    progress = status_resp.get("progress") or (status_resp.get("data") or {}).get("progress")
    message = status_resp.get("message") or (status_resp.get("data") or {}).get("message")
    error = status_resp.get("error") or (status_resp.get("data") or {}).get("error")

    status_norm = str(status).lower() if status is not None else None
    print(f"status retornado: {status_norm} | progress={progress}")

    if progress is not None:
        try:
            progress = int(progress)
        except Exception:
            progress = None

    return (status_norm, progress, message, error)


def build_openplot_process_url(base_url: str, label: str, job_id: str) -> str:
    base = base_url.rstrip("/")
    nome = quote_plus(label)
    nome_exibido = quote_plus(f"{label} - id: {job_id} ")
    return f"{base}/processar-busca?nome={nome}&nomeExibido={nome_exibido}&id={quote_plus(job_id)}"


def handle_event_openplot_mif(conn, row: dict, minutes_before: int = 1, minutes_after: int = 1) -> None:
    """
    - Para cada template:
        * se já existe (event_id, source):
            - se status no DB for queued/running -> entra em pending (para atualizar até status final)
            - senão -> ignora
        * se não existe:
            - inicia busca, insere no DB, entra em pending
    - Depois faz polling EM LOTE (rodadas) para todos os pendentes.
    """
    event_id = int(row["event_id"])
    event_time = row.get("event_time_utc")

    if not isinstance(event_time, datetime):
        raise ValueError(f"event_time_utc inválido no event_id={event_id}: {event_time!r}")

    templates = openplot_db.get_mif_templates(conn)
    if not templates:
        print(f"  [openplot] event_id={event_id}: nenhum template MIF enabled=true")
        return

    print(f"  [openplot] event_id={event_id}: templates={len(templates)}")

    # Carrega configs 1x
    configs_map = _client.get_configs()

    # Lista de consultas pendentes para polling (consulta_id, run_id)
    pending: list[tuple[int, str]] = []

    # 1) VARRE TODOS OS TEMPLATES (não bloqueia aqui)
    for t in templates:
        source = t["xml_query"]
        template_id = t["template_id"]

        existing = openplot_db.get_consulta_by_event_source(conn, event_id=event_id, source=source)
        if existing:
            db_status = (existing.get("status") or "").lower()
            consulta_id = int(existing["consulta_id"])
            run_id = str(existing["openplot_run_id"] or "")

            print(f"  [DBG] template_id={template_id} source={source} existing=True status={db_status} run_id={run_id}")

            if db_status in ("queued", "running"):
                if not run_id:
                    print(f"    [WARN] consulta_id={consulta_id} sem openplot_run_id; não dá pra pollar.")
                    continue
                pending.append((consulta_id, run_id))
            else:
                # já finalizado no DB -> não faz nada
                pass

            continue

        # não existe: cria nova
        res_max = configs_map.get(source)
        if res_max is None:
            print(f"    [WARN] source não encontrado em /configs: {source} (usando default 60)")
            res_max = 60

        print(f"  [openplot] iniciando busca: template_id={template_id} source={source} res_max={res_max}")

        start_resp = _client.start_search_all(
            source=source,
            event_time_utc=event_time,
            configs_map=configs_map,
            minutes_before=minutes_before,
            minutes_after=minutes_after,
            default_res=60,
        )
        run_id = _extract_run_id(start_resp)
        label = _extract_label(start_resp)

        consulta_id = openplot_db.insert_consulta_openplot(
            conn=conn,
            event_id=event_id,
            run_id=run_id,
            openplot_url=build_openplot_process_url(CFG.base_url, label, run_id),
            openplot_user=_client.username,
            status="queued",
            progress=0,
            message=f"template_id={template_id} source={source} res_max={res_max}",
            error=None,
            meta={"template_id": template_id, "source": source},
        )
        conn.commit()

        pending.append((consulta_id, run_id))
        print(f"    -> consulta_id={consulta_id} run_id={run_id} (adicionada em pending)")

    # 2) POLLING EM LOTE (rodadas) para todos os pendentes
    if not pending:
        print(f"  [openplot] event_id={event_id}: nada pendente para polling.")
        return

    print(f"  [openplot] event_id={event_id}: iniciando polling em lote ({len(pending)} pendentes)")
    started = time.time()

    while pending:
        still_pending: list[tuple[int, str]] = []

        for consulta_id, run_id in pending:
            status_resp = _client.get_search_status(run_id)
            status, progress, message, error = _extract_status_fields(status_resp)

            is_finished = status is not None and status not in ("queued", "running")

            affected = openplot_db.update_consulta_openplot_poll(
                conn=conn,
                consulta_id=consulta_id,
                status=status,
                progress=progress,
                message=message,
                error=error,
                started_at=True,
                finished_at=is_finished,
            )
            conn.commit()

            # Se não atualizou, o DB já não está queued/running -> não insiste
            if affected == 0:
                print(f"    [poll skip] consulta_id={consulta_id}: DB já não está queued/running.")
                continue

            if is_finished:
                print(f"    [poll end] consulta_id={consulta_id} status={status} progress={progress}")
                continue

            still_pending.append((consulta_id, run_id))

        pending = still_pending

        if not pending:
            print(f"  [openplot] event_id={event_id}: polling finalizado (tudo saiu de queued/running).")
            break

        if (time.time() - started) > POLL_MAX_SECONDS:
            print(f"  [openplot] event_id={event_id}: poll timeout (ainda restam {len(pending)} pendentes).")
            break

        time.sleep(POLL_INTERVAL_S)
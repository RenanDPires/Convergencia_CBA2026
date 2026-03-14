# busca_osci.py
from __future__ import annotations


def handle_event(row: dict) -> None:
    """
    Carga_0: placeholder.
    Aqui vai a lógica de buscar oscilografia (osci_trig) (DB/serviço/etc).
    """
    event_id = row.get("event_id")
    payload = row.get("payload") or {}

    # Exemplo comum: payload['osci'] = [{id, ts}, ...]
    osci_items = payload.get("osci", [])
    print(f"  [osci] event_id={event_id} | itens_osci={len(osci_items)}")

    # TODO: implementar sua busca real
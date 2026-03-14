from __future__ import annotations

import csv
import importlib.util
import json
import sys
import types
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
MODULE_PATH = ROOT / "carga_0" / "carga_inicial_conv_incremental.py"
PRE_CSV = ROOT / "eventos_conv_pre_att_14032026.csv"
POS_CSV = ROOT / "eventos_conv_pos_att_14032026.csv"


def _load_module():
    sys.modules.setdefault("pandas", types.SimpleNamespace(Timedelta=lambda *args, **kwargs: None, DataFrame=object))
    sys.modules.setdefault("psycopg2", types.SimpleNamespace())

    spec = importlib.util.spec_from_file_location("carga_inicial_conv_incremental", MODULE_PATH)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Nao foi possivel carregar modulo em {MODULE_PATH}")

    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _load_csv(path: Path) -> dict[str, dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    return {row["event_id"]: row for row in rows}


class IncrementalEventUpdateTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.module = _load_module()
        cls.pre = _load_csv(PRE_CSV)
        cls.pos = _load_csv(POS_CSV)

    def _semantic_change_columns(self, event_id: str) -> list[str]:
        before = self.pre[event_id]
        after = self.pos[event_id]

        changed: list[str] = []
        scalar_columns = [
            "event_time_utc",
            "event_kind",
            "tmin_utc",
            "tmax_utc",
            "span_ms",
            "created_at",
        ]

        for column in scalar_columns:
            if before[column] != after[column]:
                changed.append(column)

        if self.module.canonicalize_counts(json.loads(before["counts"])) != self.module.canonicalize_counts(json.loads(after["counts"])):
            changed.append("counts")

        if self.module.canonicalize_payload(json.loads(before["payload"])) != self.module.canonicalize_payload(json.loads(after["payload"])):
            changed.append("payload")

        return changed

    def test_semantic_update_cases_from_snapshot(self) -> None:
        expected = {
            "141": ["counts", "payload"],
            "142": ["event_time_utc", "event_kind", "tmin_utc", "tmax_utc", "span_ms", "counts", "payload"],
            "144": ["event_kind", "tmax_utc", "span_ms", "counts", "payload"],
        }

        for event_id, expected_columns in expected.items():
            with self.subTest(event_id=event_id):
                self.assertEqual(self._semantic_change_columns(event_id), expected_columns)

    def test_cosmetic_cases_do_not_trigger_semantic_update(self) -> None:
        cosmetic_event_ids = [
            "46", "56", "63", "64", "65", "67", "74", "79", "80", "105", "106", "107",
            "112", "114", "120", "124", "125", "128", "129", "131", "133", "135", "136",
        ]

        for event_id in cosmetic_event_ids:
            with self.subTest(event_id=event_id):
                self.assertEqual(self._semantic_change_columns(event_id), [])

    def test_new_events_remain_new(self) -> None:
        expected_new_ids = [str(event_id) for event_id in range(145, 154)]
        actual_new_ids = sorted(set(self.pos) - set(self.pre), key=int)
        self.assertEqual(actual_new_ids, expected_new_ids)


if __name__ == "__main__":
    unittest.main()
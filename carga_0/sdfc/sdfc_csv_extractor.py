# -*- coding: utf-8 -*-
from __future__ import annotations

import re
from pathlib import Path
from datetime import datetime, timedelta, timezone
from typing import Optional, Tuple

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values, Json

ROOT = Path(r"C:\Users\renan\OneDrive\Documentos\LabPlan\CBA_2026\SDFC_old")

# ======= EDITE AQUI: conexão com Postgres =======
PG_HOST = "localhost"
PG_PORT = 5432
PG_DB   = "Convergencia"
PG_USER = "postgres"
PG_PASS = "admin"
# ===============================================

SCHEMA_TABLE = "sdfc_detections.resume"

CSV_PATTERN = re.compile(
    r"^\d{4}_\d{2}_(?P<source>.+?)_(?:pmu_)?(?P<event_type>.+?)\.csv$",
    re.IGNORECASE
)

# -------------------------
# Helpers de normalização
# -------------------------
def strip_accents(s: str) -> str:
    repl = str.maketrans({
        "á":"a","à":"a","â":"a","ã":"a","ä":"a",
        "é":"e","ê":"e","è":"e","ë":"e",
        "í":"i","ì":"i","î":"i","ï":"i",
        "ó":"o","ò":"o","ô":"o","õ":"o","ö":"o",
        "ú":"u","ù":"u","û":"u","ü":"u",
        "ç":"c",
        "Á":"a","À":"a","Â":"a","Ã":"a","Ä":"a",
        "É":"e","Ê":"e","È":"e","Ë":"e",
        "Í":"i","Ì":"i","Î":"i","Ï":"i",
        "Ó":"o","Ò":"o","Ô":"o","Õ":"o","Ö":"o",
        "Ú":"u","Ù":"u","Û":"u","Ü":"u",
        "Ç":"c",
        "�":"",  # caractere de substituição
    })
    return str(s).translate(repl)

def norm_header(s: str) -> str:
    s = strip_accents(str(s))
    s = s.strip().lower()
    s = re.sub(r"\s+", " ", s)
    s = s.replace("[", " ").replace("]", " ")
    s = re.sub(r"\s+", " ", s).strip()
    return s

def infer_source_event(filename: str) -> Tuple[str, str]:
    m = CSV_PATTERN.match(filename)
    if not m:
        return ("unknown", "unknown")
    return (m.group("source"), m.group("event_type"))

def read_csv_smart(path: Path) -> pd.DataFrame:
    encodings = ["utf-8-sig", "utf-8", "cp1252", "latin1"]
    last_err = None
    for enc in encodings:
        try:
            return pd.read_csv(path, dtype=str, encoding=enc)
        except Exception as e:
            last_err = e
    raise last_err  # type: ignore

def pick_col_contains(df: pd.DataFrame, keywords_any: list[str]) -> Optional[str]:
    norm_map = {norm_header(c): c for c in df.columns}
    for norm_name, orig in norm_map.items():
        for kw in keywords_any:
            if kw in norm_name:
                return orig
    return None

def parse_dt_utc(date_txt: str, time_txt: str) -> datetime:
    date_txt = str(date_txt).strip()
    time_txt = str(time_txt).strip()

    for fmt in ("%d/%m/%Y %H:%M:%S.%f", "%d/%m/%Y %H:%M:%S"):
        try:
            dt = datetime.strptime(f"{date_txt} {time_txt}", fmt)
            return dt.replace(tzinfo=timezone.utc)
        except ValueError:
            pass
    raise ValueError(f"Data/hora inválidas: date={date_txt!r} time={time_txt!r}")

# -------------------------
# inferir sub_id a partir do pmu_name
# -------------------------
def infer_sub_id(pmu_name: str) -> Optional[str]:
    s = str(pmu_name).upper()
    if "MGEST" in s:
        return "SE_MGEST"
    if "RJTRIO" in s:
        return "SE_RJTRIO"
    return None

def load_csv_rows(csv_path: Path) -> list[tuple]:
    df = read_csv_smart(csv_path)

    c_date = pick_col_contains(df, ["data", "date"])
    c_pmu  = pick_col_contains(df, ["pmu"])
    c_ini  = pick_col_contains(df, ["inicio", "incio", "start"])
    c_fim  = pick_col_contains(df, ["fim", "end"])
    c_per  = pick_col_contains(df, ["periodo", "perodo", "period", "duracao", "duracao"])

    missing = [name for name, col in {
        "Data": c_date, "PMU": c_pmu, "Inicio": c_ini, "Fim": c_fim
    }.items() if col is None]
    if missing:
        cols_norm = [norm_header(c) for c in df.columns]
        raise RuntimeError(
            f"{csv_path.name}: colunas faltando: {missing}. "
            f"Colunas encontradas: {list(df.columns)} | norm={cols_norm}"
        )

    source, event_type = infer_source_event(csv_path.name)

    rows = []
    for _, r in df.iterrows():
        pmu_name = str(r[c_pmu]).strip()
        if not pmu_name:
            continue

        sub_id = infer_sub_id(pmu_name)

        start_dt = parse_dt_utc(r[c_date], r[c_ini])
        end_dt0  = parse_dt_utc(r[c_date], r[c_fim])

        end_dt = end_dt0 + timedelta(days=1) if end_dt0 < start_dt else end_dt0

        per_txt = (str(r[c_per]).strip() if c_per and pd.notna(r[c_per]) else None)

        rows.append((
            source,
            event_type,
            pmu_name,
            sub_id,
            start_dt,
            end_dt,
            per_txt,
            Json({}),   # attrs
        ))
    return rows

# -------------------------
# INSERT-only: mantém existentes intactos; insere só novos
# -------------------------
INSERT_ONLY_SQL = f"""
INSERT INTO {SCHEMA_TABLE}
  (source, event_type, pmu_name, sub_id, start_ts_utc, end_ts_utc, period_text, attrs)
VALUES %s
ON CONFLICT (source, event_type, pmu_name, start_ts_utc, end_ts_utc)
DO NOTHING
RETURNING 1
"""

def main() -> None:
    csv_files = sorted(ROOT.rglob("*.csv"))
    if not csv_files:
        print(f"Nenhum CSV encontrado em: {ROOT}")
        return

    total_files = 0
    total_rows_read = 0
    total_inserted = 0
    total_errs = 0

    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PASS
    )
    conn.autocommit = False

    try:
        with conn.cursor() as cur:
            for csv_path in csv_files:
                try:
                    rows = load_csv_rows(csv_path)
                    if not rows:
                        print(f"[OK] {csv_path.name}: 0 linhas")
                        total_files += 1
                        continue

                    # execute_values com RETURNING: em versões recentes do psycopg2,
                    # dá pra usar fetch=True; pra máxima compatibilidade, fazemos fetch via cursor.
                    execute_values(cur, INSERT_ONLY_SQL, rows, page_size=2000)
                    inserted_here = 0
                    try:
                        ret = cur.fetchall()
                        inserted_here = len(ret)
                    except Exception:
                        # fallback (caso o driver não permita fetch em algum cenário)
                        inserted_here = 0

                    conn.commit()

                    total_files += 1
                    total_rows_read += len(rows)
                    total_inserted += inserted_here
                    print(f"[OK] {csv_path.name}: lidas {len(rows)} | inseridas {inserted_here} | ignoradas {len(rows) - inserted_here}")

                except Exception as e:
                    conn.rollback()
                    total_errs += 1
                    print(f"[ERRO] {csv_path.name}: {e}")

    finally:
        conn.close()

    print(
        f"\nConcluído: {total_files} arquivos OK | "
        f"{total_rows_read} linhas lidas | "
        f"{total_inserted} novas inseridas | "
        f"{total_errs} arquivos com erro"
    )

if __name__ == "__main__":
    main()
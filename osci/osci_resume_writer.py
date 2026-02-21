#!/usr/bin/env python3
# -*- coding: utf-8 -*-

from __future__ import annotations
import json
import re
from datetime import datetime
from zoneinfo import ZoneInfo
from typing import Optional

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

# ==========================
# Config PG (ajuste se quiser)
# ==========================
DB_HOST = "localhost"
DB_PORT = 5432
DB_NAME = "Convergencia"
DB_USER = "postgres"
DB_PASS = "admin"

SCHEMA = "Osc_Detections"
TABLE = "resume"

UTC = ZoneInfo("UTC")
_STEM_TS_RE = re.compile(r"-(\d{8})-(\d{6,9})-OSC", re.IGNORECASE)


def get_pg_engine() -> Engine:
    return create_engine(
        "postgresql+psycopg2://",
        connect_args=dict(
            host=DB_HOST,
            port=DB_PORT,
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASS,
            passfile="NUL",  # Windows
        ),
        pool_pre_ping=True,
        future=True,
    )


def stem_to_utc_dt(stem: str):
    if stem is None:
        return pd.NaT
    m = _STEM_TS_RE.search(str(stem))
    if not m:
        return pd.NaT

    ymd, hmsx = m.group(1), m.group(2)

    year = int(ymd[0:4])
    month = int(ymd[4:6])
    day = int(ymd[6:8])

    hour = int(hmsx[0:2])
    minute = int(hmsx[2:4])
    second = int(hmsx[4:6])

    ms = int(hmsx[6:9]) if len(hmsx) >= 9 else 0

    try:
        return datetime(year, month, day, hour, minute, second, ms * 1000, tzinfo=UTC)
    except Exception:
        return pd.NaT


def _to_json_str(v) -> str:
    """Converte list/dict/str em JSON string. Para NaN/None -> []"""
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return "[]"
    if isinstance(v, (list, dict)):
        return json.dumps(v, ensure_ascii=False)
    s = str(v).strip()
    if not s:
        return "[]"
    # se já parece json, retorna como está
    if (s.startswith("[") and s.endswith("]")) or (s.startswith("{") and s.endswith("}")):
        return s
    # fallback: transforma string simples em lista unitária
    return json.dumps([s], ensure_ascii=False)


def _dt_or_none(x):
    """Converte Timestamp/str/datetime -> datetime tz-aware em UTC, ou None (inclusive para NaT)."""
    if x is None:
        return None
    try:
        if pd.isna(x):  # pega NaT, NaN, None
            return None
    except Exception:
        pass

    ts = pd.to_datetime(x, errors="coerce", utc=True)
    if pd.isna(ts):
        return None
    return ts.to_pydatetime()


def write_resume(df_unico: pd.DataFrame, engine: Optional[Engine] = None) -> int:
    """
    Recebe df_unico e faz UPSERT em "Osc_Detections".resume.
    Retorna quantidade de linhas processadas.
    """
    if df_unico is None or df_unico.empty:
        return 0

    df = df_unico.copy()

    # -------- Validações de colunas esperadas --------
    required = [
        "sub_id", "ied_id", "stem",
        "directory", "present",
        "flh_comut_triggered", "flh_comut_first_dt",
        "trip_ind_triggered", "trip_ind_first_dt",
    ]

    # digital_rows_json é preferível; se não existir mas houver digital_rows, cria
    if "digital_rows_json" not in df.columns:
        if "digital_rows" in df.columns:
            df["digital_rows_json"] = df["digital_rows"].apply(_to_json_str)
        else:
            df["digital_rows_json"] = "[]"

    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(f"df_unico faltando colunas: {missing}. Colunas atuais: {list(df.columns)}")

    # stem_dt: se não existir, calcula; se existir, normaliza
    if "stem_dt" not in df.columns:
        df["stem_dt"] = df["stem"].apply(stem_to_utc_dt)
    df["stem_dt"] = pd.to_datetime(df["stem_dt"], errors="coerce", utc=True)

    # normaliza tipos
    df["flh_comut_triggered"] = df["flh_comut_triggered"].astype("boolean").fillna(False).astype(bool)
    df["trip_ind_triggered"] = df["trip_ind_triggered"].astype("boolean").fillna(False).astype(bool)

    # present e digital_rows_json -> json string
    df["present_json"] = df["present"].apply(_to_json_str)
    df["digital_rows_json"] = df["digital_rows_json"].apply(_to_json_str)

    # datetimes -> python datetime / None
    df["stem_dt_py"] = df["stem_dt"].apply(_dt_or_none)
    df["flh_dt_py"] = df["flh_comut_first_dt"].apply(_dt_or_none)
    df["trip_dt_py"] = df["trip_ind_first_dt"].apply(_dt_or_none)

    # -------- Persistência (UPSERT) --------
    engine = engine or get_pg_engine()

    sql = text(f"""
        INSERT INTO "{SCHEMA}".{TABLE}
          (sub_id, ied_id, stem, stem_dt, directory, present,
           flh_comut_triggered, flh_comut_first_dt,
           trip_ind_triggered, trip_ind_first_dt,
           digital_rows)
        VALUES
          (:sub_id, :ied_id, :stem, :stem_dt, :directory, CAST(:present AS jsonb),
           :flh_trig, :flh_dt,
           :trip_trig, :trip_dt,
           CAST(:digital_rows AS jsonb))
        ON CONFLICT (sub_id, ied_id, stem) DO UPDATE SET
          stem_dt = EXCLUDED.stem_dt,
          directory = EXCLUDED.directory,
          present = EXCLUDED.present,
          flh_comut_triggered = EXCLUDED.flh_comut_triggered,
          flh_comut_first_dt  = EXCLUDED.flh_comut_first_dt,
          trip_ind_triggered  = EXCLUDED.trip_ind_triggered,
          trip_ind_first_dt   = EXCLUDED.trip_ind_first_dt,
          digital_rows = EXCLUDED.digital_rows
    """)

    rows = []
    for _, r in df.iterrows():
        rows.append({
            "sub_id": str(r["sub_id"]),
            "ied_id": str(r["ied_id"]),
            "stem": str(r["stem"]),

            # aqui garante None em vez de NaT/Timestamp
            "stem_dt": _dt_or_none(r.get("stem_dt")),

            "directory": None if pd.isna(r["directory"]) else str(r["directory"]),
            "present": r["present_json"],

            "flh_trig": bool(r["flh_comut_triggered"]),
            "flh_dt": _dt_or_none(r.get("flh_comut_first_dt")),

            "trip_trig": bool(r["trip_ind_triggered"]),
            "trip_dt": _dt_or_none(r.get("trip_ind_first_dt")),

            "digital_rows": r["digital_rows_json"],
        })
    
    # executa em chunks (seguro para muitos registros)
    chunk = 2000
    with engine.begin() as conn:
        for i in range(0, len(rows), chunk):
            conn.execute(sql, rows[i:i+chunk])

    return len(rows)
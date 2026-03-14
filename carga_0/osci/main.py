import osci_integra as integra
import osci_digital as digital
import osci_resume_writer as resume
from datetime import datetime
from zoneinfo import ZoneInfo
import pandas as pd
import re
import json

# Import de DFs das tabelas integra e digital
df_integra = integra.main()
df_digital = digital.main()

di = df_integra.copy()
dd = df_digital.copy()

# dt do stem
UTC = ZoneInfo("America/Sao_Paulo")  # ajustar se quiser outra timezone
_STEM_TS_RE = re.compile(r"-(\d{8})-(\d{6,9})-OSC", re.IGNORECASE)

def stem_to_utc_dt(stem: str):
    if stem is None:
        return pd.NaT
    m = _STEM_TS_RE.search(str(stem))
    if not m:
        return pd.NaT

    ymd, hmsx = m.group(1), m.group(2)

    year  = int(ymd[0:4])
    month = int(ymd[4:6])
    day   = int(ymd[6:8])

    hour   = int(hmsx[0:2])
    minute = int(hmsx[2:4])
    second = int(hmsx[4:6])

    # se vier com milissegundos (9 dígitos)
    ms = int(hmsx[6:9]) if len(hmsx) >= 9 else 0

    try:
        return datetime(year, month, day, hour, minute, second, ms * 1000, tzinfo=UTC)
    except Exception:
        return pd.NaT

# --- Normalizações ---
dd["first_rise_dt"] = pd.to_datetime(dd["first_rise_dt"], errors="coerce", utc=True)
dd["n_rises"] = pd.to_numeric(dd["n_rises"], errors="coerce").fillna(0).astype(int)
dd["channel_index"] = pd.to_numeric(dd["channel_index"], errors="coerce").astype("Int64")

# Normaliza "nome" para conseguir detectar prefixos mesmo quando vem "3|FLH COMUT ..."
def _norm_channel_name(x) -> str:
    if x is None or (isinstance(x, float) and pd.isna(x)):
        return ""
    s = str(x).strip()

    # se vier "N|ALGUMA COISA", pega o que vem depois do pipe
    if "|" in s:
        s = s.split("|", 1)[1].strip()

    # compacta espaços e uppercase
    s = " ".join(s.split()).upper()

    # --- Canonicalização de sinônimos ---
    # Tudo que começar com "FALHA COMUT" vira "FLH COMUT"
    if s.startswith("FALHA COMUT"):
        s = "FLH COMUT" + s[len("FALHA COMUT"):]

    return s

dd["channel_norm"] = dd["channel_name"].apply(_norm_channel_name)

# --- Agregação: 1 linha por stem ---
def _first_trigger_dt_for_prefix(g: pd.DataFrame, prefix: str):
    # considera trigado se n_rises > 0 (e dt não nulo)
    cand = g[(g["channel_norm"].str.startswith(prefix, na=False)) & (g["n_rises"] > 0)]
    if cand.empty:
        return (False, pd.NaT)
    dt = cand["first_rise_dt"].min()
    return (pd.notna(dt), dt)

def _pack_group(g: pd.DataFrame) -> pd.Series:
    g2 = g.sort_values(["channel_index"], na_position="last")

    # "todo": lista completa dos canais
    digital_rows = []
    for _, r in g2.iterrows():
        fr = r["first_rise_dt"]
        digital_rows.append(
            {
                "channel_index": (None if pd.isna(r["channel_index"]) else int(r["channel_index"])),
                "channel_name": (None if pd.isna(r["channel_name"]) else str(r["channel_name"])),
                "first_rise_dt": (fr.isoformat() if pd.notna(fr) else None),
                "n_rises": int(r["n_rises"]),
            }
        )

    flh_trig, flh_dt = _first_trigger_dt_for_prefix(g2, "FLH COMUT")
    trip_trig, trip_dt = _first_trigger_dt_for_prefix(g2, "TRIP IND")

    return pd.Series(
        {
            "flh_comut_triggered": bool(flh_trig),
            "flh_comut_first_dt": flh_dt,
            "trip_ind_triggered": bool(trip_trig),
            "trip_ind_first_dt": trip_dt,
            "digital_rows": digital_rows,
        }
    )

try:
    agg = dd.groupby("stem", as_index=False).apply(_pack_group, include_groups=False).reset_index(drop=True)
except TypeError:
    agg = dd.groupby("stem", as_index=False).apply(_pack_group).reset_index(drop=True)

df_unico = di.merge(agg, on="stem", how="left")

# JSON pronto p/ salvar/consultar rápido
df_unico["digital_rows_json"] = df_unico["digital_rows"].apply(
    lambda v: json.dumps(v, ensure_ascii=False) if isinstance(v, list) else "[]"
)


df_unico["stem_dt"] = df_unico["stem"].apply(stem_to_utc_dt)
df_unico["stem_dt"] = pd.to_datetime(df_unico["stem_dt"], errors="coerce", utc=True)

# Remove a lista python e deixa só o JSON
df_unico = df_unico.drop(columns=["digital_rows"])

# Escrita no banco SQL
n = resume.write_resume(df_unico)  # usa as configs do próprio arquivo
print("Linhas gravadas/upsert no banco SQL:", n)

# ----------------------------
# Reordenar colunas: sub_id, ied_id, stem primeiro
# ----------------------------
required = ["sub_id", "ied_id", "stem"]
missing = [c for c in required if c not in df_unico.columns]
if missing:
    raise ValueError(f"df_unico não tem as colunas esperadas {missing}. "
                     f"Colunas atuais: {list(df_unico.columns)}")


first_cols = ["sub_id", "ied_id", "stem", "stem_dt"]
other_cols = [c for c in df_unico.columns if c not in first_cols]
df_unico = df_unico[first_cols + other_cols]

# Exemplo de visualização rápida
cols_show = [
    "sub_id", "ied_id", "stem",
    "directory", "present",
    "flh_comut_triggered", "flh_comut_first_dt",
    "trip_ind_triggered", "trip_ind_first_dt",
]


# (opcional) salvar
df_unico.to_csv("osc_unificada_por_stem.csv", index=False, encoding="utf-8")
print("\nGerado: osc_unificada_por_stem.csv")
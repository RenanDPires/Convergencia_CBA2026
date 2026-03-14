from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Optional


import requests


@dataclass(frozen=True)
class OpenPlotConfig:
    base_url: str                      # "https://....ngrok-free.dev"
    user_txt_path: str                 # "carga_0/fornecimento_dados/user.txt"
    pmus: Optional[list[str]] = None   # default ["all"]


class OpenPlotClient:
    def __init__(self, cfg: OpenPlotConfig, timeout_s: int = 30):
        self.cfg = cfg
        self.timeout_s = timeout_s
        self._session = requests.Session()

        # Windows/proxy: evita que proxies do ambiente/sistema interceptem e devolvam HTML/vazio
        self._session.trust_env = False

        self._token: Optional[str] = None
        self._username: Optional[str] = None

    # ---------- util ----------

    def _safe_json(self, r: requests.Response, where: str) -> dict:
        try:
            return r.json()
        except Exception as e:
            body = (r.text or "")[:600].replace("\n", "\\n")
            raise RuntimeError(
                f"[OpenPlot] Resposta não-JSON em {where}. "
                f"HTTP {r.status_code}. Body(600)='{body}'"
            ) from e

    # ---------- credenciais / login ----------

    @staticmethod
    def load_credentials(user_txt_path: str) -> dict:
        p = Path(user_txt_path)
        raw = p.read_text(encoding="utf-8").lstrip("\ufeff").strip()
        if not raw:
            raise RuntimeError(f"[OpenPlot] Arquivo de credenciais vazio: {p.resolve()}")

        try:
            data = json.loads(raw)
        except json.JSONDecodeError as e:
            raise RuntimeError(
                f"[OpenPlot] user.txt NÃO é JSON válido em {p.resolve()} | erro={e} | "
                f"primeiros 120 chars={raw[:120]!r}"
            ) from e

        if "username" not in data or "password" not in data:
            raise ValueError(f"{p.resolve()} precisa conter 'username' e 'password'.")
        return data

    @property
    def username(self) -> str:
        if not self._username:
            creds = self.load_credentials(self.cfg.user_txt_path)
            self._username = str(creds["username"])
        return self._username

    def login(self) -> None:
        creds = self.load_credentials(self.cfg.user_txt_path)
        self._username = str(creds["username"])

        url = self.cfg.base_url.rstrip("/") + "/api/v1/auth/login"
        payload = {"username": creds["username"], "password": creds["password"]}

        print(f"[OpenPlot] LOGIN -> POST {url} (user={self._username})")
        r = self._session.post(url, json=payload, timeout=self.timeout_s)
        print(f"[OpenPlot] LOGIN <- HTTP {r.status_code}")

        if r.status_code >= 400:
            print("[OpenPlot] LOGIN error body(800):", (r.text or "")[:800])

        r.raise_for_status()
        data = self._safe_json(r, "POST /api/v1/auth/login")

        token = (
            data.get("token")
            or data.get("access_token")
            or (data.get("data") or {}).get("token")
            or (data.get("data") or {}).get("access_token")
        )
        if not token:
            raise RuntimeError(f"[OpenPlot] Login OK, mas token não encontrado. Resposta: {data}")

        self._token = token
        self._session.headers.update({"Authorization": f"Bearer {token}"})
        print("[OpenPlot] LOGIN OK (token set)")

    def _ensure_login(self) -> None:
        if not self._token:
            self.login()

    # ---------- tempo ----------

    @staticmethod
    def to_utc(dt: datetime) -> datetime:
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)

    @staticmethod
    def round_to_nearest_second(dt: datetime) -> datetime:
        dt = OpenPlotClient.to_utc(dt)
        add = 1 if dt.microsecond >= 500_000 else 0
        return dt.replace(microsecond=0) + timedelta(seconds=add)

    @staticmethod
    def floor_to_minute(dt: datetime) -> datetime:
        dt = OpenPlotClient.to_utc(dt)
        return dt.replace(second=0, microsecond=0)

    @staticmethod
    def minute_window(dt: datetime) -> tuple[datetime, datetime]:
        """
        Janela de 1 minuto alinhada no minuto:
        from = HH:MM:00.000Z
        to   = HH:MM:59.999Z
        """
        start = OpenPlotClient.floor_to_minute(dt)
        end = start + timedelta(seconds=59, milliseconds=999)
        return start, end

    @staticmethod
    def fmt_iso_z(dt: datetime, ms: int) -> str:
        dt = OpenPlotClient.to_utc(dt).replace(microsecond=ms * 1000)
        return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{ms:03d}Z"

    @staticmethod
    def build_label(from_dt: datetime, to_dt: datetime, resolution: str, source: str) -> str:
        f = OpenPlotClient.to_utc(from_dt)
        t = OpenPlotClient.to_utc(to_dt)
        return f"{f:%Y%m%d_%H%M%S}_{t:%H%M%S}_{resolution}_{source}"

    # ---------- API ----------


    def get_configs(self) -> Dict[str, int]:
        """
        GET /api/v1/configs
        Retorna dict: { nome: resolucao_maxima }
        """
        self._ensure_login()

        url = self.cfg.base_url.rstrip("/") + "/api/v1/configs"
        print(f"[OpenPlot] CONFIGS -> GET {url}")
        r = self._session.get(url, timeout=self.timeout_s)
        print(f"[OpenPlot] CONFIGS <- HTTP {r.status_code}")

        if r.status_code >= 400:
            print("[OpenPlot] CONFIGS error body(800):", (r.text or "")[:800])

        r.raise_for_status()
        data = self._safe_json(r, "GET /api/v1/configs")

        arquivos = (data.get("data") or {}).get("arquivos") or []
        out: Dict[str, int] = {}
        for a in arquivos:
            nome = a.get("nome")
            res = a.get("resolucao_maxima")
            if nome and res is not None:
                try:
                    out[str(nome)] = int(res)
                except Exception:
                    pass

        print(f"[OpenPlot] CONFIGS OK: {len(out)} arquivos")
        return out

    def get_max_resolution_for_source(self, source: str, configs_map: Dict[str, int], default_res: int = 60) -> int:
        """
        Busca resolucao_maxima para o 'source' (xml_query).
        """
        return int(configs_map.get(source, default_res))

    def start_search_all(
        self,
        source: str,
        event_time_utc: datetime,
        configs_map: Dict[str, int],
        minutes_before: int = 1,
        minutes_after: int = 1,
        default_res: int = 60,
    ) -> Dict[str, Any]:
        """
        POST /api/v1/search/all
        source = xml_query
        resolution = resolucao_maxima obtida via /configs

        OBS: janela alinhada em 1 minuto (00.000Z..59.999Z), como no exemplo esperado.
        """
        self._ensure_login()

        instante_central = self.round_to_nearest_second(event_time_utc)

        # >>> alinhado no minuto (igual ao esperado)
        from_dt, to_dt = self.minute_window(instante_central)

        res_max = self.get_max_resolution_for_source(source, configs_map, default_res=default_res)

        payload = {
            "source": source,
            "from": self.fmt_iso_z(from_dt, 0),
            "to": self.fmt_iso_z(to_dt, 999),
            "resolution": str(res_max),
            "pmus": self.cfg.pmus or ["all"],
            "label": self.build_label(from_dt, to_dt, str(res_max), source),
        }

        url = self.cfg.base_url.rstrip("/") + "/api/v1/search/all"
        print(f"[OpenPlot] SEARCH -> POST {url}")
        print(f"[OpenPlot]        source={source} res={res_max} pmus={'all' if payload['pmus']==['all'] else len(payload['pmus'])}")
        print(f"[OpenPlot]        window: {payload['from']} .. {payload['to']}")
        print(f"[OpenPlot]        label : {payload['label']}")

        r = self._session.post(url, json=payload, timeout=self.timeout_s)
        print(f"[OpenPlot] SEARCH <- HTTP {r.status_code}")

        if r.status_code >= 400:
            print("[OpenPlot] SEARCH error body(800):", (r.text or "")[:800])

        r.raise_for_status()
        return self._safe_json(r, "POST /api/v1/search/all")

    def get_search_status(self, run_id: str) -> Dict[str, Any]:
        """
        GET /api/v1/search/{run_id}
        """
        self._ensure_login()

        url = self.cfg.base_url.rstrip("/") + f"/api/v1/search/{run_id}"
        print(f"[OpenPlot] STATUS -> GET {url}")
        r = self._session.get(url, timeout=self.timeout_s)
        print(f"[OpenPlot] STATUS <- HTTP {r.status_code}")

        if r.status_code >= 400:
            print("[OpenPlot] STATUS error body(800):", (r.text or "")[:800])

        r.raise_for_status()
        return self._safe_json(r, f"GET /api/v1/search/{run_id}")
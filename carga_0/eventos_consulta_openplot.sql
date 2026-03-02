-- Opcional: enum de status
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_type WHERE typname = 'openplot_run_status') THEN
    CREATE TYPE openplot_run_status AS ENUM (
      'queued',        -- enfileirada no OpenPlot
      'running',       -- executando
      'succeeded',     -- finalizou ok
      'failed',        -- finalizou com erro
      'canceled',      -- cancelada
      'unknown'        -- ainda não consultado / não mapeado
    );
  END IF;
END$$;

CREATE TABLE IF NOT EXISTS convergencia.evento_consulta_openplot (
  consulta_id       bigserial PRIMARY KEY,

  event_id          bigint NOT NULL
    REFERENCES convergencia.eventos(event_id)
    ON DELETE CASCADE,

  -- GUID run openplot
  openplot_run_id   uuid NULL,

  -- Link clicável (aponta para UI ou endpoint)
  openplot_url      text NOT NULL,

  -- Usuário usado no OpenPlot (service account / login)
  openplot_user     text NOT NULL,

  status            openplot_run_status NOT NULL DEFAULT 'queued',
  progress          integer NULL CHECK (progress BETWEEN 0 AND 100),

  message           text NULL,
  error             text NULL,

  created_at        timestamptz NOT NULL DEFAULT now(),
  started_at        timestamptz NULL,
  finished_at       timestamptz NULL,

  -- útil pra auditoria do “poll”
  last_polled_at    timestamptz NULL,

  -- opcional: payload/metadata da consulta (janela, pmus, etc.)
  meta              jsonb NOT NULL DEFAULT '{}'::jsonb
);

-- Índices 
CREATE INDEX IF NOT EXISTS ix_evt_consulta_event_id
  ON convergencia.evento_consulta_openplot(event_id);

CREATE INDEX IF NOT EXISTS ix_evt_consulta_status
  ON convergencia.evento_consulta_openplot(status);

CREATE INDEX IF NOT EXISTS ix_evt_consulta_run_id
  ON convergencia.evento_consulta_openplot(openplot_run_id);
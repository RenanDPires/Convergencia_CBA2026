CREATE SCHEMA IF NOT EXISTS sdfc_detections;

CREATE TABLE IF NOT EXISTS sdfc_detections.resume (
  id           bigserial PRIMARY KEY,

  source       text NOT NULL,        -- ex: pdc_sep
  event_type   text NOT NULL,        -- ex: commutation_failure
  pmu_name     text NOT NULL,

  start_ts_utc timestamptz NOT NULL,
  end_ts_utc   timestamptz NOT NULL,

  duration_ms  integer GENERATED ALWAYS AS
    (GREATEST(0, (extract(epoch from (end_ts_utc - start_ts_utc)) * 1000)::int)) STORED,

  period_text  text,                 -- opcional: string do CSV
  attrs        jsonb NOT NULL DEFAULT '{}'::jsonb,

  created_at   timestamptz NOT NULL DEFAULT now(),

  CONSTRAINT ck_resume_time CHECK (end_ts_utc >= start_ts_utc)
);

-- evita duplicar o mesmo evento por PMU
CREATE UNIQUE INDEX IF NOT EXISTS uq_resume_nodup
  ON sdfc_detections.resume (source, event_type, pmu_name, start_ts_utc, end_ts_utc);

-- filtros por tempo
CREATE INDEX IF NOT EXISTS ix_resume_time
  ON sdfc_detections.resume (start_ts_utc);

-- filtros por PMU + tempo
CREATE INDEX IF NOT EXISTS ix_resume_pmu_time
  ON sdfc_detections.resume (pmu_name, start_ts_utc);

-- consulta por interseção de janela
CREATE INDEX IF NOT EXISTS ix_resume_range
  ON sdfc_detections.resume
  USING gist (tstzrange(start_ts_utc, end_ts_utc, '[]'));
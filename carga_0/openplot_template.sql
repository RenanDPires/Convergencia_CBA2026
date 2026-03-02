CREATE TABLE IF NOT EXISTS convergencia.openplot_template (
  template_id    bigserial PRIMARY KEY,
  dominio        text NOT NULL CHECK (dominio IN ('MIF','SEP')),
  nome           text NOT NULL,
  xml_query      text NOT NULL,     -- ou bytea, ou path; mas text costuma bastar
  descricao      text NULL,
  versao         integer NOT NULL DEFAULT 1,
  enabled        boolean NOT NULL DEFAULT true,
  created_at     timestamptz NOT NULL DEFAULT now(),
  UNIQUE (dominio, nome, versao)
);

CREATE INDEX IF NOT EXISTS ix_template_dominio_enabled
  ON convergencia.openplot_template(dominio, enabled);
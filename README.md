# CBA 2026 - Pipeline de Convergencia (OSCI + SDFC)

## 1. Objetivo
Este projeto consolida eventos de OSCI e SDFC em uma tabela de eventos de convergencia, permitindo:
- deteccao de convergencia temporal entre fontes;
- classificacao de eventos em conv, osci_trig e sdfc;
- realimentacao incremental dos mesmos eventos quando dados atrasados chegam;
- disparo de rotinas de fornecimento (OpenPlot e busca de oscilografia) a partir dos eventos consolidados.

## 2. Visao Tecnica do Fluxo
Ordem logica de processamento:
1. Atualiza resume OSCI em osc_detections.resume a partir das tabelas analiticas de oscilografia.
2. Atualiza resume SDFC em sdfc_detections.resume a partir de arquivos CSV.
3. Gera eventos consolidados em convergencia.eventos.
4. Executa fornecimento por evento (OpenPlot para certos kinds e busca de osci para outros).

## 3. Estrutura Relevante
- carga_0/osci/main.py
- carga_0/sdfc/sdfc_csv_extractor.py
- carga_0/carga_inicial_conv.py
- carga_0/carga_inicial_conv_incremental.py
- carga_0/fornecimento_dados/main.py
- carga_0/sdfc/init_sdfc_detections.sql
- carga_0/osci/init_osc_detections.sql
- carga_0/eventos_consulta_openplot.sql
- carga_0/openplot_template.sql

## 4. Pre-requisitos
- Python 3.10+ (recomendado 3.11).
- PostgreSQL acessivel localmente (ou ajuste de host/porta em cada script).
- Dependencias Python:
  - pandas
  - psycopg2-binary
  - SQLAlchemy
  - requests

Instalacao sugerida:

pip install pandas psycopg2-binary SQLAlchemy requests

## 5. Preparacao de Banco
### 5.1. Schemas e tabelas de resume
Executar:
- carga_0/osci/init_osc_detections.sql
- carga_0/sdfc/init_sdfc_detections.sql

### 5.2. Tabelas de OpenPlot e metadados
Executar:
- carga_0/openplot_template.sql
- carga_0/eventos_consulta_openplot.sql

Observacao:
- O codigo usa a tabela convergencia.eventos_consulta_openplot (plural) para persistencia de consultas OpenPlot.
- O SQL fornecido cria convergencia.evento_consulta_openplot (singular).
- Garanta consistencia do nome no seu banco (ajustando SQL ou codigo) antes da etapa de fornecimento.

### 5.3. Tabela convergencia.eventos
O pipeline de carga inicial/incremental exige a tabela convergencia.eventos com, no minimo, as colunas:
- event_id
- event_time_utc
- event_kind
- tmin_utc
- tmax_utc
- span_ms
- counts (jsonb)
- payload (jsonb)
- created_at
- updated_at

## 6. Etapas de Execucao
### Etapa A - Atualizar resume de OSCI
Fonte:
- Leitura de osci.analysis_osc_integras e osci.analysis_digital_triggers no banco oscilografias_v0.

Comando:
1. Entrar em carga_0/osci
2. Executar:

python main.py

Resultado esperado:
- upsert/insert em osc_detections.resume (via osci_resume_writer.py)
- arquivo de apoio osc_unificada_por_stem.csv

### Etapa B - Atualizar resume de SDFC
Fonte:
- CSVs em caminho definido na constante ROOT de carga_0/sdfc/sdfc_csv_extractor.py.

Comando:
1. Entrar em carga_0/sdfc
2. Executar:

python sdfc_csv_extractor.py

Resultado esperado:
- inserts em sdfc_detections.resume (ON CONFLICT DO NOTHING)

### Etapa B.1 - Reset de eventos para repetir teste
Comando:
1. Entrar em carga_0
2. Executar:

python reset_eventos.py

Comportamento tecnico:
- detecta quais tabelas de evento existem no schema convergencia;
- faz TRUNCATE com RESTART IDENTITY nas tabelas encontradas;
- remove os eventos e as consultas OpenPlot relacionadas para permitir nova carga do zero.

### Etapa C - Carga inicial de eventos (primeira execucao)
Comando:
1. Entrar em carga_0
2. Executar:

python carga_inicial_conv.py

Comportamento tecnico:
- le resumes de OSCI/SDFC;
- monta clusters por proximidade temporal;
- classifica eventos em conv, osci_trig e sdfc;
- faz TRUNCATE de convergencia.eventos e convergencia.eventos_consulta_openplot;
- reinsere eventos em ordem temporal com event_id sequencial.

Use esta etapa para bootstrap de ambiente.

### Etapa D - Carga incremental com realimentacao
Comando:
1. Entrar em carga_0
2. Executar:

python carga_inicial_conv_incremental.py

Comportamento tecnico:
- reconstroi eventos candidatos com base nos resumes atuais;
- considera apenas OSCI com created_at anterior a 2026-03-14T00:00:00+00:00;
- faz matching por fontes (ids de sdfc/osci dentro do payload);
- se houver sobreposicao de fontes, atualiza o mesmo event_id (realimentacao);
- se nao houver correspondencia, cria novo event_id;
- atualiza updated_at quando ocorre UPDATE com mudanca real;
- no INSERT inicializa updated_at com now().

Esta e a etapa recomendada para operacao recorrente.

### Etapa E - Fornecimento por evento
Comando:
1. Entrar em carga_0/fornecimento_dados
2. Executar:

python main.py

Comportamento tecnico:
- le ultimos eventos de convergencia.eventos;
- kind conv: dispara OpenPlot e busca osci;
- kind osci_trig: fluxo de osci (atualmente placeholder em busca_osci.py);
- kind sdfc: dispara OpenPlot.

## 7. Parametrizacoes Criticas
Antes de rodar em outro ambiente, ajustar:
- credenciais/host de Postgres em:
  - carga_0/reset_eventos.py
  - carga_0/osci/osci_integra.py
  - carga_0/osci/osci_digital.py
  - carga_0/osci/osci_resume_writer.py
  - carga_0/sdfc/sdfc_csv_extractor.py
  - carga_0/carga_inicial_conv.py
  - carga_0/carga_inicial_conv_incremental.py
  - carga_0/fornecimento_dados/main.py
- corte temporal da OSCI em carga_0/carga_inicial_conv_incremental.py:
  - constante OSCI_CREATED_AT_BEFORE_UTC
- caminho dos CSVs SDFC (constante ROOT) em carga_0/sdfc/sdfc_csv_extractor.py
- configuracao do OpenPlot em carga_0/fornecimento_dados/openplot/busca_openplot.py:
  - base_url
  - user_txt_path
  - pmus
- credenciais OpenPlot em carga_0/fornecimento_dados/openplot/user.txt, no formato JSON:

{
  "username": "seu_usuario",
  "password": "sua_senha"
}

## 8. Validacoes Operacionais
Consultas uteis apos execucao:

- Contagem de eventos por tipo:
SELECT event_kind, count(*) FROM convergencia.eventos GROUP BY event_kind;

- Ultimos eventos atualizados (realimentacao):
SELECT event_id, event_kind, created_at, updated_at
FROM convergencia.eventos
ORDER BY updated_at DESC
LIMIT 20;

- Status de consultas OpenPlot:
SELECT status, count(*)
FROM convergencia.eventos_consulta_openplot
GROUP BY status;

## 9. Erros Comuns
- ModuleNotFoundError por execucao fora da pasta correta:
  - Rode cada script a partir do diretorio onde ele esta (ou ajuste PYTHONPATH/pacotizacao).
- Tabela de consultas OpenPlot com nome divergente (singular/plural):
  - Unificar o nome no banco e no codigo.
- Sem novos inserts em resumes:
  - Pode ser comportamento esperado por ON CONFLICT DO NOTHING.
- Falha de login OpenPlot:
  - Validar JSON de user.txt e conectividade com base_url.

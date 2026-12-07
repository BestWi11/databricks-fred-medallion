# Pipeline Medallion — API FRED (Databricks Free Edition + Asset Bundles)

Projeto completo de Engenharia de Dados levando séries econômicas públicas da **API do FRED (Federal Reserve Economic Data)** da extração JSON até a camada **Gold** no **Databricks Free Edition (Serverless)**, orquestrado via **Databricks Asset Bundles (`databricks.yml`)** e versionado com histórico incremental no GitHub.

---

## 1. API Escolhida e Segurança da Chave

- **Fonte:** [FRED API (Federal Reserve Bank of St. Louis)](https://fred.stlouisfed.org/docs/api/fred/)
- **Endpoints utilizados:**
  - `GET /fred/series` — metadados da série (`title`, `units`, `frequency`, `last_updated`, `observation_start`, `observation_end`).
  - `GET /fred/series/observations` — série histórica em JSON com paginação por `limit` (até `100.000` registros/pedido; configurado para `5.000` por página no Job para exercitar paginação real), `offset`, total oficial informado no campo `count`, datas em `YYYY-MM-DD` e campo nativo de revisão/vintage `realtime_start`.
- **Segurança (Requisito 10):** A API exige `api_key`. A chave **não existe em nenhum arquivo nem no histórico Git**. Em tempo de execução, o notebook de Landing lê a credencial exclusivamente via:
  ```python
  api_key = dbutils.secrets.get(scope=secret_scope, key=secret_key)
  ```
  e sanitiza URLs/mensagens de erro antes de qualquer log.

### Parâmetro Natural de Fatiamento (`series_id`)

| `series_id` | Descrição | Frequência | Papel na Análise |
| :--- | :--- | :--- | :--- |
| **`DEXBZUS`** | Taxa de câmbio BRL/USD (*Brazilian Reals to One U.S. Dollar*) | Diária | Variável principal de câmbio (contém `'.'` real em feriados dos EUA) |
| **`FEDFUNDS`** | Taxa efetiva de juros básicos dos EUA (*Federal Funds Effective Rate*) | Mensal | Regime de política monetária americana |
| **`CPIAUCSL`** | Índice de preços ao consumidor dos EUA (*Consumer Price Index*) | Mensal | Referência de inflação americana (acumulada em 12 meses) |

---

## 2. Perguntas de Negócio

1. **Evolução anual das séries (`fred_resumo_anual_series`):**
   > *Como evoluíram a média, os extremos, a amplitude, a volatilidade (desvio padrão) e a variação anual do câmbio USD/BRL, da taxa Fed Funds e do CPI desde 1995?*
2. **Câmbio vs. regimes de juros e inflação dos EUA (`fred_cambio_vs_juros_eua_mensal`):**
   > *Como o câmbio médio mensal USD/BRL e sua variação mês a mês se comportaram frente aos diferentes patamares da taxa de juros americana (Fed Funds) e à inflação americana em 12 meses (CPI)?*

---

## 3. Desenho das Camadas (Unity Catalog + DAG do Job)

- **Catálogo:** `fred_macro`
- **Schemas:** `bronze`, `silver`, `gold`
- **Volume:** `fred_macro.bronze.landing` (`/Volumes/fred_macro/bronze/landing`)

```mermaid
flowchart LR
    API["API FRED (JSON + count + realtime_start)"] --> L1["01_landing_extracao.py (DEXBZUS / FEDFUNDS / CPIAUCSL)"]
    L1 -->|"Volume /Volumes/fred_macro/bronze/landing/fred/{series_id}/extract_date=..."| B1["02_bronze_ingestao.py (parametrizado por series_id)"]
    B1 -->|"fred_macro.bronze.fred_{series_id}"| S["03_silver_transformacao.py -> fred_macro.silver.fred_observacoes"]
    S -->|"MERGE idempotente + 4 regras de DQ"| G["04_gold_agregacoes.py"]
    G --> G1["fred_macro.gold.fred_resumo_anual_series"]
    G --> G2["fred_macro.gold.fred_cambio_vs_juros_eua_mensal"]
```

### Orquestração no `databricks.yml` (`resources/fred_medallion_job.yml`)

```text
setup_catalogo
  ├── landing_dexbzus  ──► bronze_dexbzus  ──┐
  ├── landing_fedfunds ──► bronze_fedfunds ──┼──► silver_observacoes ──► gold_indicadores
  └── landing_cpiaucsl ──► bronze_cpiaucsl ──┘
```

- **Job Serverless (Free Edition):** sem `new_cluster` ou `job_clusters`.
- **Reuso parametrizado:** as 3 tasks de Landing apontam para o mesmo [01_landing_extracao.py](notebooks/01_landing_extracao.py) e as 3 tasks de Bronze apontam para o mesmo [02_bronze_ingestao.py](notebooks/02_bronze_ingestao.py), variando apenas o parâmetro `series_id`. Tanto a pasta da Landing quanto a tabela Bronze são derivadas automaticamente do parâmetro.

---

## 4. Decisões de Engenharia (Silver e Gold)

### 4.1 Landing ([01_landing_extracao.py](notebooks/01_landing_extracao.py))
- Grava os arquivos `metadata.json`, `observations_page_001.json`, ..., e `manifest.json` em `/Volumes/{catalog}/bronze/landing/fred/{series_id}/extract_date={YYYY-MM-DD}/`.
- Limpa os arquivos `.json` da partição do dia antes de gravar novamente (idempotência por dia de extração).
- **Conferência contra a API:** após salvar no Volume, relê todas as páginas gravadas em disco e valida `assert disk_verified_count == api_reported_count`.

### 4.2 Bronze ([02_bronze_ingestao.py](notebooks/02_bronze_ingestao.py))
- Preserva os dados originais como `STRING` bruta (`observation_date_raw`, `value_raw`, `realtime_start_raw`, `realtime_end_raw`), sem conversão antecipada — isso evita erro de `CAST` em ANSI SQL quando o FRED envia `'.'` em feriados e garante rastreabilidade integral.
- Captura `_metadata.file_path` e `_metadata.file_modification_time` (compatível com Spark Connect / Serverless, sem `sparkContext` ou `input_file_name()`).
- Valida `assert bronze_count == manifest["api_reported_count"]`.

### 4.3 Silver ([03_silver_transformacao.py](notebooks/03_silver_transformacao.py))
- **Contrato explícito:** `CREATE TABLE IF NOT EXISTS fred_macro.silver.fred_observacoes` em Delta com tipos definidos (`DATE`, `DOUBLE`, `BOOLEAN`, `TIMESTAMP`, `STRING`) e `COMMENT` em **todas as 16 colunas** e na tabela.
- **Conversão segura em ANSI SQL:** usa `TRY_CAST(trim(value_raw) AS DOUBLE)` em vez de `CAST`, impedindo falha quando `value_raw = '.'`.
- **Grão:** `1 linha por (series_id, observation_date)`.
- **Chave do `MERGE`:** `(series_id, observation_date)`.
- **Versão do `MERGE` e Idempotência:** utiliza o campo nativo **`realtime_start`** do FRED (data da revisão/vintage da observação) combinado com **`row_hash`** (SHA-256 dos campos de negócio e DQ).
  - O `WHEN MATCHED` só atualiza quando `source.realtime_start > target.realtime_start` **ou** (`source.realtime_start = target.realtime_start AND source.row_hash <> target.row_hash`).
  - Na 2ª execução consecutiva sem mudanças na origem, o `DESCRIBE HISTORY` comprova `numTargetRowsInserted = 0` e `numTargetRowsUpdated = 0`.
- **Decisão de Escopo:** mantém observações com `observation_date >= '1995-01-01'` (início do Plano Real e da série `DEXBZUS`, evitando comparar séries americanas de 1947/1954 com um período em que o câmbio em Real não existia). O notebook registra e exibe a contagem exata por série de `linhas_bronze`, `linhas_fora_escopo_pre_corte` e `linhas_no_escopo`.

### 4.4 Regras de Data Quality na Silver (Baseadas nos Dados Reais)

| Regra | O que verifica no dado real | Ação escrita e executada no notebook |
| :--- | :--- | :--- |
| **DQ-01 · Integridade da chave** | `series_id`, `observation_date`, `realtime_start` ou `realtime_end` nulos, ou chave `(series_id, observation_date)` duplicada | **Faz o Job falhar (`raise ValueError`)** — viola o contrato de grão da Silver. |
| **DQ-02 · Feriado / ausência oficial do FRED** | `valor_bruto = '.'` (ocorre na série diária `DEXBZUS` em feriados bancários dos EUA; dado real da API, não erro de carga) | **Permanece na Silver com marcação** (`dq_flag = 'FERIADO_SEM_COTACAO'`, `is_valid_value = false`, `valor = NULL`), mantendo auditoria sem distorcer médias na Gold. |
| **DQ-03 · Data futura** | `observation_date > current_date()` | **Sai da Silver** (filtrada antes do `MERGE`, com contagem exibida no relatório de DQ). |
| **DQ-04 · Domínio numérico plausível** | `valor_bruto != '.'` com `valor IS NULL`, ou `valor <= 0` para `DEXBZUS`/`CPIAUCSL`, ou `valor < 0` para `FEDFUNDS` | **Permanece na Silver com marcação** (`dq_flag = 'VALOR_NAO_NUMERICO'` ou `'FORA_DA_FAIXA'`, `is_valid_value = false`), preservando rastreabilidade sem entrar nos cálculos da Gold. |

### 4.5 Gold ([04_gold_agregacoes.py](notebooks/04_gold_agregacoes.py))
- Ambas as tabelas são criadas com `CREATE OR REPLACE TABLE ... COMMENT` e `COMMENT` em cada coluna, filtrando `is_valid_value = TRUE` para os cálculos e preservando colunas de soma/contagem exatas para reconciliação:
  1. `fred_macro.gold.fred_resumo_anual_series`: reconcilia `SUM(qtd_observacoes_validas)`, `SUM(qtd_feriados_sem_cotacao)` e `SUM(soma_valor)` contra `fred_macro.silver.fred_observacoes` (`assert diff == 0`).
  2. `fred_macro.gold.fred_cambio_vs_juros_eua_mensal`: reconcilia `SUM(qtd_dias_cotacao_validos)` e `SUM(soma_cambio_brl_usd)` contra `fred_macro.silver.fred_observacoes WHERE series_id = 'DEXBZUS' AND is_valid_value = TRUE` (`assert diff == 0`).

---

## 5. Como Reproduzir e Executar no Databricks Free Edition

### Passo 1 — Cadastrar a chave do FRED no Databricks Secrets (sem gravar em arquivos)

```bash
databricks secrets create-scope fred_secrets -p dev
databricks secrets put-secret fred_secrets api_key -p dev
```
*(Cole sua chave do FRED quando o terminal solicitar no prompt interativo, ou use `--string-value` tomando cuidado para limpar o histórico do shell.)*

### Passo 2 — Conectar o repositório no Databricks via Git Folder

```bash
databricks repos create https://github.com/BestWi11/databricks-fred-medallion.git github --path /Workspace/Users/<seu_email>/databricks-fred-medallion -p dev
```
*(Ou pela UI do Databricks: **Workspace → Create → Git folder** informando a URL do repositório.)*

### Passo 3 — Validar, fazer Deploy e Executar o Job via Asset Bundle

```bash
databricks bundle validate -p dev
databricks bundle deploy -p dev
databricks bundle run fred_medallion_job -p dev
```

### Passo 4 — Comprovar Idempotência (2ª execução)

Execute o Job novamente e verifique na saída da célula 6 do notebook `03_silver_transformacao.py` (`DESCRIBE HISTORY`) que o segundo `MERGE` alterou **0 linhas** (`numTargetRowsInserted = 0`, `numTargetRowsUpdated = 0`):

```bash
databricks bundle run fred_medallion_job -p dev
```

---

## 6. Estrutura do Repositório

```text
.
├── .gitignore
├── README.md
├── databricks.yml
├── resources/
│   └── fred_medallion_job.yml
└── notebooks/
    ├── 00_setup_catalogo.py
    ├── 01_landing_extracao.py
    ├── 02_bronze_ingestao.py
    ├── 03_silver_transformacao.py
    └── 04_gold_agregacoes.py
```

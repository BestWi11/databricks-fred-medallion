# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver — Contrato, Escopo, Data Quality e MERGE Idempotente
# MAGIC
# MAGIC **Grão contratado:** `1 linha por (series_id, observation_date)`.
# MAGIC
# MAGIC **Chave de negócio (`MERGE`):** `(series_id, observation_date)`.
# MAGIC
# MAGIC **Critério de versão (`MERGE`):** `realtime_start` (data de revisão/vintage oficial da API FRED) combinado com `row_hash` (SHA-256 dos atributos de valor, metadados e qualidade). Assim:
# MAGIC - Uma revisão oficial mais recente (`source.realtime_start > target.realtime_start`) atualiza o registro.
# MAGIC - Se `realtime_start` for igual, apenas mudanças reais de conteúdo (`source.row_hash <> target.row_hash`) disparam `UPDATE`.
# MAGIC - Em uma 2ª execução idempotente sem alterações na fonte, o `MERGE` altera **0 linhas**.
# MAGIC
# MAGIC **Decisão de escopo:** manter observações a partir de `1995-01-01` (parâmetro `start_date`, marco do Plano Real e início da série `DEXBZUS`), garantindo comparabilidade histórica entre câmbio BRL/USD e os indicadores dos EUA.

# COMMAND ----------

from functools import reduce
import re

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "fred_macro", "Catálogo no Unity Catalog")
dbutils.widgets.text("series_ids", "DEXBZUS,FEDFUNDS,CPIAUCSL", "Séries Bronze consolidadas na Silver")
dbutils.widgets.text("start_date", "1995-01-01", "Data mínima de escopo (YYYY-MM-DD)")

catalog = dbutils.widgets.get("catalog").strip()
series_ids_raw = dbutils.widgets.get("series_ids").strip()
start_date = dbutils.widgets.get("start_date").strip()

if not re.fullmatch(r"[a-zA-Z0-9_]+", catalog):
    raise ValueError(f"Catálogo inválido: '{catalog}'")
if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", start_date):
    raise ValueError(f"start_date inválida: '{start_date}'. Use YYYY-MM-DD.")

series_list = [s.strip().upper() for s in series_ids_raw.split(",") if s.strip()]
if not series_list:
    raise ValueError("Nenhuma série informada em series_ids.")
for sid in series_list:
    if not re.fullmatch(r"[A-Z0-9_]+", sid):
        raise ValueError(f"series_id inválido: '{sid}'")

silver_table = f"{catalog}.silver.fred_observacoes"
print(f"Tabela Silver contrato: {silver_table}")
print(f"Séries de entrada: {series_list} | Escopo start_date >= {start_date}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Contrato Explícito da Tabela Silver (`CREATE TABLE IF NOT EXISTS` + `COMMENT` em todas as colunas)

# COMMAND ----------

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {silver_table} (
        series_id STRING NOT NULL COMMENT 'Código identificador da série econômica na API FRED (parte da chave primária lógica).',
        observation_date DATE NOT NULL COMMENT 'Data de referência da observação econômica (parte da chave primária lógica).',
        valor DOUBLE COMMENT 'Valor numérico convertido com TRY_CAST; NULL quando dq_flag indica ausência oficial (.) ou erro de formato.',
        valor_bruto STRING NOT NULL COMMENT 'Representação textual original retornada pela API FRED (preserva "." em feriados).',
        realtime_start DATE NOT NULL COMMENT 'Data de início da revisão/vintage na API FRED (critério de versão do MERGE).',
        realtime_end DATE NOT NULL COMMENT 'Data final de vigência da revisão na API FRED.',
        series_title STRING COMMENT 'Título oficial da série econômica conforme metadados do FRED.',
        series_units STRING COMMENT 'Unidade de medida da série econômica (ex.: Brazilian Reals to One U.S. Dollar, Percent).',
        series_frequency STRING COMMENT 'Periodicidade da série na API FRED (ex.: Daily, Monthly).',
        series_last_updated STRING COMMENT 'Timestamp da última atualização reportada pelo endpoint /fred/series.',
        is_valid_value BOOLEAN NOT NULL COMMENT 'Indicador booleano se o valor numérico é válido para agregações analíticas na Gold.',
        dq_flag STRING NOT NULL COMMENT 'Resultado da auditoria de Data Quality (OK, FERIADO_SEM_COTACAO, FORA_DA_FAIXA, VALOR_NAO_NUMERICO).',
        row_hash STRING NOT NULL COMMENT 'Hash SHA-256 dos campos de negócio e DQ usado para garantir idempotência no MERGE.',
        source_file STRING COMMENT 'Caminho completo do arquivo JSON na Landing que originou o registro.',
        ingested_at TIMESTAMP COMMENT 'Timestamp UTC da ingestão na camada Bronze.',
        silver_updated_at TIMESTAMP NOT NULL COMMENT 'Timestamp UTC da gravação/atualização do registro na camada Silver.'
    )
    USING DELTA
    COMMENT 'Observações econômicas padronizadas e validadas da API FRED no grão (series_id, observation_date).'
    """
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Leitura das Tabelas Bronze e Perfilamento Real dos Dados

# COMMAND ----------

bronze_dfs = [spark.table(f"{catalog}.bronze.fred_{sid.lower()}") for sid in series_list]
bronze_union_df = reduce(DataFrame.unionByName, bronze_dfs)

# Perfilamento dos dados reais antes de escrever regras ou filtrar escopo
profile_df = (
    bronze_union_df.groupBy("series_id", "series_frequency", "series_units")
    .agg(
        F.count("*").alias("total_linhas_bronze"),
        F.min("observation_date_raw").alias("data_min_raw"),
        F.max("observation_date_raw").alias("data_max_raw"),
        F.sum(F.when(F.col("value_raw") == ".", 1).otherwise(0)).alias("qtd_ponto_feriado"),
        F.min(F.expr("try_cast(value_raw as double)")).alias("min_numerico"),
        F.max(F.expr("try_cast(value_raw as double)")).alias("max_numerico"),
    )
    .orderBy("series_id")
)

print("Perfilamento real dos dados brutos na Bronze:")
display(profile_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Conversão Segura de Tipos e Decisão de Escopo (com Contagem Explícita)

# COMMAND ----------

typed_df = bronze_union_df.select(
    F.trim(F.col("series_id")).alias("series_id"),
    F.to_date(F.trim(F.col("observation_date_raw")), "yyyy-MM-dd").alias("observation_date"),
    F.expr("try_cast(trim(value_raw) as double)").alias("valor"),
    F.trim(F.col("value_raw")).alias("valor_bruto"),
    F.to_date(F.trim(F.col("realtime_start_raw")), "yyyy-MM-dd").alias("realtime_start"),
    F.to_date(F.trim(F.col("realtime_end_raw")), "yyyy-MM-dd").alias("realtime_end"),
    F.col("series_title"),
    F.col("series_units"),
    F.col("series_frequency"),
    F.col("series_last_updated"),
    F.col("source_file"),
    F.col("ingested_at"),
)

scope_cutoff_col = F.lit(start_date).cast("date")

scope_audit_df = (
    typed_df.groupBy("series_id")
    .agg(
        F.count("*").alias("linhas_bronze"),
        F.sum(F.when(F.col("observation_date") < scope_cutoff_col, 1).otherwise(0)).alias(
            "linhas_fora_escopo_pre_corte"
        ),
        F.sum(F.when(F.col("observation_date") >= scope_cutoff_col, 1).otherwise(0)).alias(
            "linhas_no_escopo"
        ),
    )
    .orderBy("series_id")
)

print(
    f"Decisão de escopo: manter apenas observation_date >= {start_date} "
    "(alinhamento com o Plano Real e início da série DEXBZUS)."
)
display(scope_audit_df)

totals_scope = scope_audit_df.agg(
    F.sum("linhas_bronze").alias("linhas_bronze"),
    F.sum("linhas_fora_escopo_pre_corte").alias("linhas_fora_escopo_pre_corte"),
    F.sum("linhas_no_escopo").alias("linhas_no_escopo"),
).collect()[0]

assert int(totals_scope["linhas_bronze"]) == (
    int(totals_scope["linhas_fora_escopo_pre_corte"]) + int(totals_scope["linhas_no_escopo"])
), "Inconsistência na reconciliação de contagem do escopo."

print(
    f"Resumo escopo total: Bronze={totals_scope['linhas_bronze']} | "
    f"Descartadas (< {start_date})={totals_scope['linhas_fora_escopo_pre_corte']} | "
    f"Mantidas no escopo={totals_scope['linhas_no_escopo']}"
)

scoped_df = typed_df.filter(F.col("observation_date") >= scope_cutoff_col)
total_scoped_count = scoped_df.count()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Regras de Data Quality na Silver (Baseadas no Dado Real)
# MAGIC
# MAGIC | Regra | Condição | Ação Definida |
# MAGIC | :--- | :--- | :--- |
# MAGIC | **DQ-01 · Integridade da chave** | `series_id IS NULL`, `observation_date IS NULL`, `realtime_start IS NULL` ou chave `(series_id, observation_date)` duplicada | **FALHA O JOB** (`raise ValueError`) — quebra o contrato de grão. |
# MAGIC | **DQ-02 · Feriado / ausência oficial FRED** | `valor_bruto = '.'` (padrão real em `DEXBZUS` nos feriados dos EUA) | **FICA COM MARCA** (`dq_flag = 'FERIADO_SEM_COTACAO'`, `is_valid_value = false`, `valor = NULL`). |
# MAGIC | **DQ-03 · Data futura** | `observation_date > current_date()` | **SAI DA SILVER** (removida antes do `MERGE`), pois observações históricas não podem ser futuras. |
# MAGIC | **DQ-04 · Domínio numérico plausível** | `valor_bruto != '.'` e (`valor IS NULL` ou `valor <= 0` em `DEXBZUS`/`CPIAUCSL`, ou `valor < 0` em `FEDFUNDS`) | **FICA COM MARCA** (`dq_flag = 'VALOR_NAO_NUMERICO'` ou `'FORA_DA_FAIXA'`, `is_valid_value = false`), preservando auditoria sem distorcer a Gold. |

# COMMAND ----------

# DQ-01: Integridade da chave (nulos e duplicidade)
null_key_violations = scoped_df.filter(
    F.col("series_id").isNull()
    | F.col("observation_date").isNull()
    | F.col("realtime_start").isNull()
    | F.col("realtime_end").isNull()
).count()

duplicate_key_violations = (
    scoped_df.groupBy("series_id", "observation_date")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

dq01_violations = null_key_violations + duplicate_key_violations

# DQ-02: Marcador oficial "." do FRED
dq02_violations = scoped_df.filter(F.col("valor_bruto") == ".").count()

# DQ-03: Data no futuro
dq03_violations = scoped_df.filter(F.col("observation_date") > F.current_date()).count()

# DQ-04: Domínio numérico plausível por série
non_numeric_violations = scoped_df.filter(
    (F.col("valor_bruto") != ".") & F.col("valor").isNull()
).count()

out_of_range_condition = (
    (F.col("series_id").isin("DEXBZUS", "CPIAUCSL") & (F.col("valor") <= 0.0))
    | ((F.col("series_id") == "FEDFUNDS") & (F.col("valor") < 0.0))
)
out_of_range_violations = scoped_df.filter(
    F.col("valor").isNotNull() & out_of_range_condition
).count()
dq04_violations = non_numeric_violations + out_of_range_violations

dq_report = [
    {
        "regra": "DQ-01",
        "descricao": "Chave (series_id, observation_date) e realtime_start sem nulos e sem duplicidade",
        "linhas_violadas": int(dq01_violations),
        "percentual_escopo": round((dq01_violations / total_scoped_count) * 100, 4) if total_scoped_count else 0.0,
        "acao_definida": "FAZ_O_JOB_FALHAR (se > 0)",
    },
    {
        "regra": "DQ-02",
        "descricao": "Sinalizacao oficial de feriado / sem cotacao no FRED (valor_bruto = '.')",
        "linhas_violadas": int(dq02_violations),
        "percentual_escopo": round((dq02_violations / total_scoped_count) * 100, 4) if total_scoped_count else 0.0,
        "acao_definida": "FICA_COM_MARCA (FERIADO_SEM_COTACAO, is_valid_value=false)",
    },
    {
        "regra": "DQ-03",
        "descricao": "Data de observacao maior que a data atual (observation_date > current_date())",
        "linhas_violadas": int(dq03_violations),
        "percentual_escopo": round((dq03_violations / total_scoped_count) * 100, 4) if total_scoped_count else 0.0,
        "acao_definida": "SAI_DA_SILVER (filtrada antes do MERGE)",
    },
    {
        "regra": "DQ-04",
        "descricao": "Dominio numerico plausivel (DEXBZUS/CPIAUCSL > 0; FEDFUNDS >= 0; nao numerico)",
        "linhas_violadas": int(dq04_violations),
        "percentual_escopo": round((dq04_violations / total_scoped_count) * 100, 4) if total_scoped_count else 0.0,
        "acao_definida": "FICA_COM_MARCA (FORA_DA_FAIXA / VALOR_NAO_NUMERICO, is_valid_value=false)",
    },
]

print("Relatório de Data Quality (baseado nos dados reais no escopo):")
display(spark.createDataFrame(dq_report))

if dq01_violations > 0:
    raise ValueError(
        f"DQ-01 falhou: {null_key_violations} linhas com chave/versão nula e "
        f"{duplicate_key_violations} chaves duplicadas encontradas."
    )

# Aplica DQ-03 (remove futuras) e marca DQ-02 / DQ-04
silver_staged_df = (
    scoped_df.filter(F.col("observation_date") <= F.current_date())
    .withColumn(
        "dq_flag",
        F.when(F.col("valor_bruto") == ".", F.lit("FERIADO_SEM_COTACAO"))
        .when(F.col("valor").isNull(), F.lit("VALOR_NAO_NUMERICO"))
        .when(out_of_range_condition, F.lit("FORA_DA_FAIXA"))
        .otherwise(F.lit("OK")),
    )
    .withColumn("is_valid_value", F.col("dq_flag") == F.lit("OK"))
    .withColumn(
        "row_hash",
        F.sha2(
            F.concat_ws(
                "||",
                F.coalesce(F.col("valor_bruto"), F.lit("")),
                F.coalesce(F.col("realtime_end").cast("string"), F.lit("")),
                F.coalesce(F.col("series_title"), F.lit("")),
                F.coalesce(F.col("series_units"), F.lit("")),
                F.coalesce(F.col("series_frequency"), F.lit("")),
                F.col("dq_flag"),
                F.col("is_valid_value").cast("string"),
            ),
            256,
        ),
    )
    .withColumn("silver_updated_at", F.current_timestamp())
)

expected_staged_count = silver_staged_df.count()
assert expected_staged_count == (total_scoped_count - dq03_violations)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. MERGE Idempotente por Chave `(series_id, observation_date)` e Versão (`realtime_start` + `row_hash`)

# COMMAND ----------

silver_staged_df.createOrReplaceTempView("staged_fred_silver")

spark.sql(
    f"""
    MERGE INTO {silver_table} AS target
    USING staged_fred_silver AS source
    ON target.series_id = source.series_id
       AND target.observation_date = source.observation_date
    WHEN MATCHED AND (
        source.realtime_start > target.realtime_start
        OR (
            source.realtime_start = target.realtime_start
            AND source.row_hash <> target.row_hash
        )
    ) THEN
        UPDATE SET
            target.valor = source.valor,
            target.valor_bruto = source.valor_bruto,
            target.realtime_start = source.realtime_start,
            target.realtime_end = source.realtime_end,
            target.series_title = source.series_title,
            target.series_units = source.series_units,
            target.series_frequency = source.series_frequency,
            target.series_last_updated = source.series_last_updated,
            target.is_valid_value = source.is_valid_value,
            target.dq_flag = source.dq_flag,
            target.row_hash = source.row_hash,
            target.source_file = source.source_file,
            target.ingested_at = source.ingested_at,
            target.silver_updated_at = source.silver_updated_at
    WHEN NOT MATCHED THEN
        INSERT (
            series_id,
            observation_date,
            valor,
            valor_bruto,
            realtime_start,
            realtime_end,
            series_title,
            series_units,
            series_frequency,
            series_last_updated,
            is_valid_value,
            dq_flag,
            row_hash,
            source_file,
            ingested_at,
            silver_updated_at
        )
        VALUES (
            source.series_id,
            source.observation_date,
            source.valor,
            source.valor_bruto,
            source.realtime_start,
            source.realtime_end,
            source.series_title,
            source.series_units,
            source.series_frequency,
            source.series_last_updated,
            source.is_valid_value,
            source.dq_flag,
            source.row_hash,
            source.source_file,
            source.ingested_at,
            source.silver_updated_at
        )
    """
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Evidência do MERGE e Conferência Final da Silver

# COMMAND ----------

history_df = (
    spark.sql(f"DESCRIBE HISTORY {silver_table}")
    .filter(F.col("operation") == "MERGE")
    .select(
        "version",
        "timestamp",
        "operation",
        F.col("operationMetrics.numSourceRows").alias("numSourceRows"),
        F.col("operationMetrics.numTargetRowsInserted").alias("numTargetRowsInserted"),
        F.col("operationMetrics.numTargetRowsUpdated").alias("numTargetRowsUpdated"),
        F.col("operationMetrics.numTargetRowsDeleted").alias("numTargetRowsDeleted"),
        F.col("operationMetrics.numTargetRowsMatchedUpdated").alias("numTargetRowsMatchedUpdated"),
    )
    .orderBy(F.col("version").desc())
    .limit(5)
)

print("Histórico dos últimos MERGEs na Silver (2ª execução sem alteração mostra 0 linhas inseridas/atualizadas):")
display(history_df)

silver_scope_count = (
    spark.table(silver_table)
    .filter(
        F.col("series_id").isin(series_list)
        & (F.col("observation_date") >= scope_cutoff_col)
    )
    .count()
)
assert silver_scope_count == expected_staged_count, (
    f"Divergência Silver: esperado={expected_staged_count}, gravado={silver_scope_count}"
)

print(
    f"[OK] Silver {silver_table}: {silver_scope_count} linhas no escopo atual "
    f"(distribuição por série e dq_flag abaixo)."
)
display(
    spark.table(silver_table)
    .groupBy("series_id", "dq_flag", "is_valid_value")
    .count()
    .orderBy("series_id", "dq_flag")
)

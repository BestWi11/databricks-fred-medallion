# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze — Ingestão Parametrizada (Landing → Delta Bronze)
# MAGIC
# MAGIC **Notebook único parametrizado por `series_id`:**
# MAGIC - Tanto o diretório da Landing quanto o nome da tabela Bronze são derivados automaticamente de `catalog` e `series_id`.
# MAGIC - Preserva os campos de negócio como `STRING` bruta (incluindo valores `"."` do FRED em feriados), evitando perda de sinalização ou falha de cast precoce.
# MAGIC - Adiciona metadados de linhagem (`_metadata.file_path`, `ingested_at`, `series_last_updated`) e confere a contagem da tabela Bronze contra o `manifest.json` da Landing.

# COMMAND ----------

import json
from pathlib import Path
import re

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "fred_macro", "Catálogo no Unity Catalog")
dbutils.widgets.text("series_id", "DEXBZUS", "Código da série FRED (fatia)")

catalog = dbutils.widgets.get("catalog").strip()
series_id_clean = dbutils.widgets.get("series_id").strip().upper()

if not re.fullmatch(r"[a-zA-Z0-9_]+", catalog):
    raise ValueError(f"Catálogo inválido: '{catalog}'")
if not re.fullmatch(r"[A-Z0-9_]+", series_id_clean):
    raise ValueError(f"series_id inválido: '{series_id_clean}'")

# Caminhos e tabela destino derivados exclusivamente dos parâmetros
landing_base_dir = Path(f"/Volumes/{catalog}/bronze/landing/fred/{series_id_clean}")
if not landing_base_dir.exists():
    raise FileNotFoundError(
        f"Diretório de landing não encontrado para {series_id_clean}: {landing_base_dir}"
    )

partition_dirs = sorted(
    [p for p in landing_base_dir.iterdir() if p.is_dir() and p.name.startswith("extract_date=")]
)
if not partition_dirs:
    raise FileNotFoundError(
        f"Nenhuma partição extract_date=* encontrada em {landing_base_dir}"
    )

latest_landing_dir = partition_dirs[-1]
bronze_table = f"{catalog}.bronze.fred_{series_id_clean.lower()}"

print(f"Série: {series_id_clean}")
print(f"Landing selecionada: {latest_landing_dir}")
print(f"Tabela Bronze destino: {bronze_table}")

# COMMAND ----------

manifest_path = latest_landing_dir / "manifest.json"
metadata_path = latest_landing_dir / "metadata.json"

if not manifest_path.exists() or not metadata_path.exists():
    raise FileNotFoundError(
        f"manifest.json ou metadata.json ausentes em {latest_landing_dir}"
    )

manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
metadata_payload = json.loads(metadata_path.read_text(encoding="utf-8"))
series_meta = metadata_payload.get("seriess", [{}])[0]

page_glob = str(latest_landing_dir / "observations_page_*.json")

raw_pages_df = (
    spark.read.option("multiLine", "true")
    .json(page_glob)
    .select(
        F.explode(F.col("observations")).alias("obs"),
        F.col("_metadata.file_path").alias("source_file"),
        F.col("_metadata.file_modification_time").alias("source_file_modified_at"),
    )
)

bronze_df = raw_pages_df.select(
    F.lit(series_id_clean).cast("string").alias("series_id"),
    F.col("obs.date").cast("string").alias("observation_date_raw"),
    F.col("obs.value").cast("string").alias("value_raw"),
    F.col("obs.realtime_start").cast("string").alias("realtime_start_raw"),
    F.col("obs.realtime_end").cast("string").alias("realtime_end_raw"),
    F.lit(series_meta.get("title")).cast("string").alias("series_title"),
    F.lit(series_meta.get("units")).cast("string").alias("series_units"),
    F.lit(series_meta.get("frequency")).cast("string").alias("series_frequency"),
    F.lit(series_meta.get("last_updated")).cast("string").alias("series_last_updated"),
    F.lit(manifest.get("extract_date")).cast("string").alias("extract_date"),
    F.col("source_file").cast("string").alias("source_file"),
    F.col("source_file_modified_at").cast("timestamp").alias("source_file_modified_at"),
    F.current_timestamp().alias("ingested_at"),
)

(
    bronze_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(bronze_table)
)

table_comment = (
    f"Camada Bronze bruta da série FRED {series_id_clean} "
    f"({series_meta.get('title', 'Sem título')}), ingerida a partir da Landing."
).replace("'", "''")

spark.sql(f"COMMENT ON TABLE {bronze_table} IS '{table_comment}'")

# COMMAND ----------

# Conferência obrigatória Bronze vs Landing
bronze_count = spark.table(bronze_table).count()
expected_count = int(manifest["api_reported_count"])

assert bronze_count == expected_count, (
    f"Divergência Bronze vs Landing para {series_id_clean}: "
    f"Bronze={bronze_count}, Landing(API count)={expected_count}."
)

print(
    f"[OK] Bronze {bronze_table}: {bronze_count} linhas carregadas "
    f"(conferido contra manifest api_reported_count={expected_count})."
)
display(spark.table(bronze_table).limit(10))

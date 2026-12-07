# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup do Catálogo no Unity Catalog
# MAGIC
# MAGIC Prepara a infraestrutura lógica no Unity Catalog de forma **idempotente**:
# MAGIC - Catálogo próprio (`fred_macro` por padrão)
# MAGIC - Schemas `bronze`, `silver` e `gold`
# MAGIC - Volume gerenciado `bronze.landing` (`/Volumes/{catalog}/bronze/landing`)

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "fred_macro", "Catálogo no Unity Catalog")
catalog = dbutils.widgets.get("catalog").strip()

if not re.fullmatch(r"[a-zA-Z0-9_]+", catalog):
    raise ValueError(
        f"Nome de catálogo inválido: '{catalog}'. Use apenas letras, números e '_'."
    )

print(f"Preparando Unity Catalog: {catalog}")

# COMMAND ----------

spark.sql(
    f"""
    CREATE CATALOG IF NOT EXISTS {catalog}
    COMMENT 'Catálogo do pipeline Medallion com séries econômicas da API FRED (USD/BRL, Fed Funds e CPI).'
    """
)

schemas = {
    "bronze": "Camada Bronze e Volume Landing com dados crus da API FRED.",
    "silver": "Camada Silver com contrato explícito, tipos padronizados, MERGE idempotente e regras de Data Quality.",
    "gold": "Camada Gold com tabelas analíticas prontas para responder às perguntas de negócio.",
}

for schema_name, comment in schemas.items():
    spark.sql(
        f"""
        CREATE SCHEMA IF NOT EXISTS {catalog}.{schema_name}
        COMMENT '{comment}'
        """
    )

spark.sql(
    f"""
    CREATE VOLUME IF NOT EXISTS {catalog}.bronze.landing
    COMMENT 'Volume de aterrissagem para os arquivos JSON brutos e manifestos extraídos da API FRED.'
    """
)

# COMMAND ----------

print(f"Schemas disponíveis em {catalog}:")
display(spark.sql(f"SHOW SCHEMAS IN {catalog}"))

print(f"Volumes disponíveis em {catalog}.bronze:")
display(spark.sql(f"SHOW VOLUMES IN {catalog}.bronze"))

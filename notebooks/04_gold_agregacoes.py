# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold — Tabelas Analíticas e Conferência contra a Silver
# MAGIC
# MAGIC Constrói duas tabelas na camada Gold com `CREATE OR REPLACE TABLE` + `COMMENT`, cada uma respondendo a uma pergunta de negócio e validada por reconciliação matemática contra `{catalog}.silver.fred_observacoes`:
# MAGIC 1. **`fred_resumo_anual_series`** — Evolução anual (média, mínimo, máximo, amplitude, volatilidade e variação anual) de cada série econômica.
# MAGIC 2. **`fred_cambio_vs_juros_eua_mensal`** — Comportamento mensal do câmbio USD/BRL (`DEXBZUS`) frente aos regimes de juros (`FEDFUNDS`) e inflação (`CPIAUCSL`) nos EUA.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "fred_macro", "Catálogo no Unity Catalog")
catalog = dbutils.widgets.get("catalog").strip()

if not re.fullmatch(r"[a-zA-Z0-9_]+", catalog):
    raise ValueError(f"Catálogo inválido: '{catalog}'")

silver_table = f"{catalog}.silver.fred_observacoes"
gold_anual_table = f"{catalog}.gold.fred_resumo_anual_series"
gold_mensal_table = f"{catalog}.gold.fred_cambio_vs_juros_eua_mensal"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Gold 1 — `{catalog}.gold.fred_resumo_anual_series`
# MAGIC **Pergunta de negócio:** *Como evoluíram a média, os extremos, a amplitude, a volatilidade e a variação anual do câmbio USD/BRL, da taxa Fed Funds e do CPI desde 1995?*

# COMMAND ----------

spark.sql(
    f"""
    CREATE OR REPLACE TABLE {gold_anual_table}
    COMMENT 'Resumo anual das séries econômicas do FRED (média, extremos, volatilidade e variação YoY) com colunas de reconciliação contra a Silver.'
    AS
    WITH base_anual AS (
        SELECT
            series_id,
            MAX(series_title) AS series_title,
            MAX(series_units) AS series_units,
            YEAR(observation_date) AS ano,
            COUNT(CASE WHEN is_valid_value THEN 1 END) AS qtd_observacoes_validas,
            COUNT(CASE WHEN dq_flag = 'FERIADO_SEM_COTACAO' THEN 1 END) AS qtd_feriados_sem_cotacao,
            COALESCE(SUM(CASE WHEN is_valid_value THEN valor ELSE 0.0 END), 0.0) AS soma_valor,
            AVG(CASE WHEN is_valid_value THEN valor END) AS media_valor,
            MIN(CASE WHEN is_valid_value THEN valor END) AS valor_minimo,
            MAX(CASE WHEN is_valid_value THEN valor END) AS valor_maximo,
            STDDEV_SAMP(CASE WHEN is_valid_value THEN valor END) AS desvio_padrao_valor
        FROM {silver_table}
        GROUP BY series_id, YEAR(observation_date)
    ),
    com_variacao AS (
        SELECT
            series_id,
            series_title,
            series_units,
            ano,
            qtd_observacoes_validas,
            qtd_feriados_sem_cotacao,
            soma_valor,
            ROUND(media_valor, 4) AS media_valor,
            ROUND(valor_minimo, 4) AS valor_minimo,
            ROUND(valor_maximo, 4) AS valor_maximo,
            ROUND(valor_maximo - valor_minimo, 4) AS amplitude_anual,
            ROUND(desvio_padrao_valor, 4) AS desvio_padrao_valor,
            ROUND(
                LAG(media_valor) OVER (PARTITION BY series_id ORDER BY ano),
                4
            ) AS media_ano_anterior,
            ROUND(
                CASE
                    WHEN LAG(media_valor) OVER (PARTITION BY series_id ORDER BY ano) IS NULL
                         OR LAG(media_valor) OVER (PARTITION BY series_id ORDER BY ano) = 0
                    THEN NULL
                    ELSE (
                        (media_valor - LAG(media_valor) OVER (PARTITION BY series_id ORDER BY ano))
                        / LAG(media_valor) OVER (PARTITION BY series_id ORDER BY ano)
                    ) * 100.0
                END,
                2
            ) AS variacao_anual_pct,
            CURRENT_TIMESTAMP() AS atualizado_em
        FROM base_anual
    )
    SELECT *
    FROM com_variacao
    ORDER BY series_id, ano
    """
)

gold_anual_col_comments = {
    "series_id": "Código identificador da série econômica na API FRED.",
    "series_title": "Título oficial da série econômica.",
    "series_units": "Unidade de medida da série econômica.",
    "ano": "Ano calendário da agregação.",
    "qtd_observacoes_validas": "Quantidade de observações válidas (is_valid_value = true) no ano.",
    "qtd_feriados_sem_cotacao": "Quantidade de dias marcados como feriado/sem cotação (.) no ano.",
    "soma_valor": "Soma exata dos valores válidos no ano (usada na reconciliação com a Silver).",
    "media_valor": "Média aritmética dos valores válidos no ano.",
    "valor_minimo": "Menor valor válido registrado no ano.",
    "valor_maximo": "Maior valor válido registrado no ano.",
    "amplitude_anual": "Diferença entre valor_maximo e valor_minimo no ano.",
    "desvio_padrao_valor": "Desvio padrão amostral no ano (proxy de volatilidade).",
    "media_ano_anterior": "Média anual do ano imediatamente anterior para a mesma série.",
    "variacao_anual_pct": "Variação percentual da média anual frente ao ano anterior.",
    "atualizado_em": "Timestamp UTC da geração da tabela Gold.",
}

for col_name, col_comment in gold_anual_col_comments.items():
    safe_comment = col_comment.replace("'", "''")
    spark.sql(f"ALTER TABLE {gold_anual_table} ALTER COLUMN {col_name} COMMENT '{safe_comment}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Conferência Gold 1 vs Silver (`fred_resumo_anual_series`)

# COMMAND ----------

recon_gold1 = spark.sql(
    f"""
    WITH s AS (
        SELECT
            COUNT(CASE WHEN is_valid_value THEN 1 END) AS silver_qtd_validas,
            COUNT(CASE WHEN dq_flag = 'FERIADO_SEM_COTACAO' THEN 1 END) AS silver_qtd_feriados,
            COALESCE(SUM(CASE WHEN is_valid_value THEN valor ELSE 0.0 END), 0.0) AS silver_soma
        FROM {silver_table}
    ),
    g AS (
        SELECT
            COALESCE(SUM(qtd_observacoes_validas), 0) AS gold_qtd_validas,
            COALESCE(SUM(qtd_feriados_sem_cotacao), 0) AS gold_qtd_feriados,
            COALESCE(SUM(soma_valor), 0.0) AS gold_soma
        FROM {gold_anual_table}
    )
    SELECT
        s.silver_qtd_validas,
        g.gold_qtd_validas,
        (g.gold_qtd_validas - s.silver_qtd_validas) AS diff_qtd_validas,
        s.silver_qtd_feriados,
        g.gold_qtd_feriados,
        (g.gold_qtd_feriados - s.silver_qtd_feriados) AS diff_qtd_feriados,
        s.silver_soma,
        g.gold_soma,
        ABS(g.gold_soma - s.silver_soma) AS diff_abs_soma
    FROM s CROSS JOIN g
    """
).collect()[0]

display(spark.createDataFrame([recon_gold1.asDict()]))

assert recon_gold1["diff_qtd_validas"] == 0, "Divergência na quantidade válida entre Silver e Gold 1."
assert recon_gold1["diff_qtd_feriados"] == 0, "Divergência na quantidade de feriados entre Silver e Gold 1."
assert recon_gold1["diff_abs_soma"] < 1e-6, (
    f"Divergência na soma entre Silver e Gold 1: {recon_gold1['diff_abs_soma']}"
)
print("[OK] Conferência Gold 1 vs Silver aprovada com diferença zero.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Gold 2 — `{catalog}.gold.fred_cambio_vs_juros_eua_mensal`
# MAGIC **Pergunta de negócio:** *Como o câmbio mensal USD/BRL (`DEXBZUS`) e sua variação mensal se comportaram frente aos diferentes regimes de juros dos EUA (`FEDFUNDS`) e da inflação americana (`CPIAUCSL`)?*

# COMMAND ----------

spark.sql(
    f"""
    CREATE OR REPLACE TABLE {gold_mensal_table}
    COMMENT 'Visão mensal cruzando câmbio USD/BRL (DEXBZUS), taxa de juros dos EUA (FEDFUNDS) e inflação americana 12m (CPIAUCSL).'
    AS
    WITH cambio_mensal AS (
        SELECT
            DATE_TRUNC('MONTH', observation_date)::DATE AS ano_mes,
            COUNT(*) AS qtd_dias_cotacao_validos,
            SUM(valor) AS soma_cambio_brl_usd,
            AVG(valor) AS cambio_medio_raw,
            MIN(valor) AS cambio_min_brl_usd,
            MAX(valor) AS cambio_max_brl_usd,
            STDDEV_SAMP(valor) AS volatilidade_cambio_mensal
        FROM {silver_table}
        WHERE series_id = 'DEXBZUS'
          AND is_valid_value = TRUE
        GROUP BY DATE_TRUNC('MONTH', observation_date)::DATE
    ),
    juros_mensal AS (
        SELECT
            DATE_TRUNC('MONTH', observation_date)::DATE AS ano_mes,
            AVG(valor) AS taxa_juros_eua_pct
        FROM {silver_table}
        WHERE series_id = 'FEDFUNDS'
          AND is_valid_value = TRUE
        GROUP BY DATE_TRUNC('MONTH', observation_date)::DATE
    ),
    cpi_mensal AS (
        SELECT
            DATE_TRUNC('MONTH', observation_date)::DATE AS ano_mes,
            AVG(valor) AS indice_cpi_eua
        FROM {silver_table}
        WHERE series_id = 'CPIAUCSL'
          AND is_valid_value = TRUE
        GROUP BY DATE_TRUNC('MONTH', observation_date)::DATE
    ),
    cpi_com_yoy AS (
        SELECT
            ano_mes,
            indice_cpi_eua,
            CASE
                WHEN LAG(indice_cpi_eua, 12) OVER (ORDER BY ano_mes) IS NULL
                     OR LAG(indice_cpi_eua, 12) OVER (ORDER BY ano_mes) = 0
                THEN NULL
                ELSE (
                    (indice_cpi_eua - LAG(indice_cpi_eua, 12) OVER (ORDER BY ano_mes))
                    / LAG(indice_cpi_eua, 12) OVER (ORDER BY ano_mes)
                ) * 100.0
            END AS inflacao_eua_12m_pct
        FROM cpi_mensal
    )
    SELECT
        c.ano_mes,
        YEAR(c.ano_mes) AS ano,
        MONTH(c.ano_mes) AS mes,
        c.qtd_dias_cotacao_validos,
        c.soma_cambio_brl_usd,
        ROUND(c.cambio_medio_raw, 4) AS cambio_medio_brl_usd,
        ROUND(c.cambio_min_brl_usd, 4) AS cambio_min_brl_usd,
        ROUND(c.cambio_max_brl_usd, 4) AS cambio_max_brl_usd,
        ROUND(c.volatilidade_cambio_mensal, 4) AS volatilidade_cambio_mensal,
        ROUND(
            CASE
                WHEN LAG(c.cambio_medio_raw) OVER (ORDER BY c.ano_mes) IS NULL
                     OR LAG(c.cambio_medio_raw) OVER (ORDER BY c.ano_mes) = 0
                THEN NULL
                ELSE (
                    (c.cambio_medio_raw - LAG(c.cambio_medio_raw) OVER (ORDER BY c.ano_mes))
                    / LAG(c.cambio_medio_raw) OVER (ORDER BY c.ano_mes)
                ) * 100.0
            END,
            2
        ) AS variacao_cambio_mom_pct,
        ROUND(j.taxa_juros_eua_pct, 2) AS taxa_juros_eua_pct,
        CASE
            WHEN j.taxa_juros_eua_pct IS NULL THEN 'Sem dado mensal'
            WHEN j.taxa_juros_eua_pct < 2.0 THEN 'Baixo (<2%)'
            WHEN j.taxa_juros_eua_pct < 4.5 THEN 'Moderado (2% a 4,5%)'
            ELSE 'Alto (>=4,5%)'
        END AS regime_juros_eua,
        ROUND(p.indice_cpi_eua, 3) AS indice_cpi_eua,
        ROUND(p.inflacao_eua_12m_pct, 2) AS inflacao_eua_12m_pct,
        CURRENT_TIMESTAMP() AS atualizado_em
    FROM cambio_mensal AS c
    LEFT JOIN juros_mensal AS j
        ON c.ano_mes = j.ano_mes
    LEFT JOIN cpi_com_yoy AS p
        ON c.ano_mes = p.ano_mes
    ORDER BY c.ano_mes
    """
)

gold_mensal_col_comments = {
    "ano_mes": "Primeiro dia do mês de referência da agregação.",
    "ano": "Ano calendário.",
    "mes": "Mês numérico (1 a 12).",
    "qtd_dias_cotacao_validos": "Quantidade de dias úteis com cotação USD/BRL válida no mês.",
    "soma_cambio_brl_usd": "Soma exata das cotações diárias USD/BRL no mês (reconciliação com Silver).",
    "cambio_medio_brl_usd": "Cotação média mensal BRL/USD.",
    "cambio_min_brl_usd": "Menor cotação diária BRL/USD no mês.",
    "cambio_max_brl_usd": "Maior cotação diária BRL/USD no mês.",
    "volatilidade_cambio_mensal": "Desvio padrão amostral das cotações diárias no mês.",
    "variacao_cambio_mom_pct": "Variação percentual da média do câmbio frente ao mês anterior.",
    "taxa_juros_eua_pct": "Taxa efetiva mensal dos Fed Funds (% a.a.).",
    "regime_juros_eua": "Classificação do patamar de juros dos EUA (Baixo, Moderado ou Alto).",
    "indice_cpi_eua": "Índice de preços ao consumidor dos EUA (CPIAUCSL).",
    "inflacao_eua_12m_pct": "Inflação acumulada em 12 meses do CPI americano (%).",
    "atualizado_em": "Timestamp UTC da geração da tabela Gold.",
}

for col_name, col_comment in gold_mensal_col_comments.items():
    safe_comment = col_comment.replace("'", "''")
    spark.sql(f"ALTER TABLE {gold_mensal_table} ALTER COLUMN {col_name} COMMENT '{safe_comment}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Conferência Gold 2 vs Silver (`fred_cambio_vs_juros_eua_mensal`)

# COMMAND ----------

recon_gold2 = spark.sql(
    f"""
    WITH s AS (
        SELECT
            COUNT(*) AS silver_qtd_dexbzus,
            COALESCE(SUM(valor), 0.0) AS silver_soma_dexbzus
        FROM {silver_table}
        WHERE series_id = 'DEXBZUS'
          AND is_valid_value = TRUE
    ),
    g AS (
        SELECT
            COALESCE(SUM(qtd_dias_cotacao_validos), 0) AS gold_qtd_dexbzus,
            COALESCE(SUM(soma_cambio_brl_usd), 0.0) AS gold_soma_dexbzus
        FROM {gold_mensal_table}
    )
    SELECT
        s.silver_qtd_dexbzus,
        g.gold_qtd_dexbzus,
        (g.gold_qtd_dexbzus - s.silver_qtd_dexbzus) AS diff_qtd_dexbzus,
        s.silver_soma_dexbzus,
        g.gold_soma_dexbzus,
        ABS(g.gold_soma_dexbzus - s.silver_soma_dexbzus) AS diff_abs_soma_dexbzus
    FROM s CROSS JOIN g
    """
).collect()[0]

display(spark.createDataFrame([recon_gold2.asDict()]))

assert recon_gold2["diff_qtd_dexbzus"] == 0, "Divergência na contagem de DEXBZUS entre Silver e Gold 2."
assert recon_gold2["diff_abs_soma_dexbzus"] < 1e-6, (
    f"Divergência na soma de DEXBZUS entre Silver e Gold 2: {recon_gold2['diff_abs_soma_dexbzus']}"
)
print("[OK] Conferência Gold 2 vs Silver aprovada com diferença zero.")

print("\nPrévia da Gold 2 por regime de juros dos EUA:")
display(
    spark.sql(
        f"""
        SELECT
            regime_juros_eua,
            COUNT(*) AS meses_observados,
            ROUND(AVG(cambio_medio_brl_usd), 4) AS media_cambio_brl_usd,
            ROUND(AVG(volatilidade_cambio_mensal), 4) AS media_volatilidade_mensal,
            ROUND(AVG(inflacao_eua_12m_pct), 2) AS media_inflacao_eua_12m_pct
        FROM {gold_mensal_table}
        GROUP BY regime_juros_eua
        ORDER BY media_cambio_brl_usd
        """
    )
)

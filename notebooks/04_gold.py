# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold: duas tabelas, duas perguntas
# MAGIC
# MAGIC | Tabela | Pergunta | Grão |
# MAGIC |---|---|---|
# MAGIC | `gold.clima_mensal` | Como temperatura e chuva variam mês a mês em cada capital? | um mês em uma capital |
# MAGIC | `gold.extremos_por_cidade` | Quantos dias de calor extremo e de chuva forte cada capital teve, e quando foram os piores? | uma capital |
# MAGIC
# MAGIC As duas são recriadas do zero a cada execução (`CREATE OR REPLACE`): a Gold é sempre
# MAGIC uma consequência da Silver, nunca acumula.
# MAGIC
# MAGIC **Dias com flag:** entram nas contagens de dias (o dia aconteceu). Nas médias e somas,
# MAGIC medida nula fica fora sozinha (`avg` e `sum` ignoram nulo).

# COMMAND ----------

dbutils.widgets.text("catalogo", "clima")
catalogo = dbutils.widgets.get("catalogo")
SILVER = f"{catalogo}.silver.clima_diario"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. `gold.clima_mensal`

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {catalogo}.gold.clima_mensal
COMMENT 'Pergunta: como temperatura e chuva variam mês a mês em cada capital? Grão: um mês em uma capital.'
AS
SELECT
    cidade,
    CAST(date_trunc('month', data) AS DATE)   AS mes,
    count(*)                                  AS dias,
    round(avg(temp_max_c), 1)                 AS temp_max_media_c,
    round(avg(temp_min_c), 1)                 AS temp_min_media_c,
    max(temp_max_c)                           AS temp_max_absoluta_c,
    min(temp_min_c)                           AS temp_min_absoluta_c,
    sum(precipitacao_mm)                      AS chuva_total_mm,
    count_if(precipitacao_mm >= 1)            AS dias_com_chuva
FROM {SILVER}
GROUP BY cidade, date_trunc('month', data)
""")

comentarios_mensal = {
    "cidade": "Capital (sao_paulo, manaus, porto_alegre).",
    "mes": "Primeiro dia do mês.",
    "dias": "Dias do mês presentes na Silver, com ou sem flag.",
    "temp_max_media_c": "Média das máximas diárias do mês, em °C.",
    "temp_min_media_c": "Média das mínimas diárias do mês, em °C.",
    "temp_max_absoluta_c": "Maior máxima diária do mês, em °C.",
    "temp_min_absoluta_c": "Menor mínima diária do mês, em °C.",
    "chuva_total_mm": "Chuva acumulada no mês, em mm (sem arredondar, para fechar com a Silver).",
    "dias_com_chuva": "Dias com pelo menos 1 mm de chuva (limiar usual de dia chuvoso).",
}


def comentar(tabela, comentarios):
    # Aspas simples no texto quebrariam o SQL: são escapadas antes.
    for coluna, texto in comentarios.items():
        texto = texto.replace("'", "\\'")
        spark.sql(f"ALTER TABLE {tabela} ALTER COLUMN {coluna} COMMENT '{texto}'")


comentar(f"{catalogo}.gold.clima_mensal", comentarios_mensal)

display(spark.sql(f"SELECT * FROM {catalogo}.gold.clima_mensal ORDER BY cidade, mes"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. `gold.extremos_por_cidade`
# MAGIC
# MAGIC Limiares: **35 °C** de máxima (calor extremo) e **50 mm** em um dia (chuva forte),
# MAGIC valores usados pelo INMET em avisos meteorológicos.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {catalogo}.gold.extremos_por_cidade
COMMENT 'Pergunta: quantos dias de calor extremo e de chuva forte cada capital teve, e quando foram os piores? Grão: uma capital.'
AS
SELECT
    cidade,
    count(*)                                  AS dias_no_ano,
    count_if(temp_max_c >= 35)                AS dias_calor_35c,
    count_if(precipitacao_mm >= 50)           AS dias_chuva_50mm,
    max(temp_max_c)                           AS temp_max_ano_c,
    max_by(data, temp_max_c)                  AS dia_mais_quente,
    min(temp_min_c)                           AS temp_min_ano_c,
    min_by(data, temp_min_c)                  AS dia_mais_frio,
    max(precipitacao_mm)                      AS chuva_max_dia_mm,
    max_by(data, precipitacao_mm)             AS dia_mais_chuvoso
FROM {SILVER}
GROUP BY cidade
""")

comentarios_extremos = {
    "cidade": "Capital (sao_paulo, manaus, porto_alegre).",
    "dias_no_ano": "Dias da capital presentes na Silver.",
    "dias_calor_35c": "Dias com máxima de 35 °C ou mais.",
    "dias_chuva_50mm": "Dias com 50 mm de chuva ou mais.",
    "temp_max_ano_c": "Maior máxima do ano, em °C.",
    "dia_mais_quente": "Dia da maior máxima.",
    "temp_min_ano_c": "Menor mínima do ano, em °C.",
    "dia_mais_frio": "Dia da menor mínima.",
    "chuva_max_dia_mm": "Maior chuva em um único dia, em mm.",
    "dia_mais_chuvoso": "Dia da maior chuva.",
}
comentar(f"{catalogo}.gold.extremos_por_cidade", comentarios_extremos)

display(spark.sql(f"SELECT * FROM {catalogo}.gold.extremos_por_cidade ORDER BY cidade"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Conferência Gold × Silver
# MAGIC
# MAGIC As somas da Gold têm que reproduzir a Silver exatamente. Se alguma não bater, o
# MAGIC notebook falha e o Job fica vermelho.

# COMMAND ----------

conferencia = spark.sql(f"""
SELECT 'clima_mensal: dias'           AS checagem,
       (SELECT sum(dias) FROM {catalogo}.gold.clima_mensal)                 AS gold,
       (SELECT count(*) FROM {SILVER})                                      AS silver
UNION ALL
SELECT 'clima_mensal: chuva (mm, 1 casa)',
       (SELECT round(sum(chuva_total_mm), 1) FROM {catalogo}.gold.clima_mensal),
       (SELECT round(sum(precipitacao_mm), 1) FROM {SILVER})
UNION ALL
SELECT 'clima_mensal: dias com chuva',
       (SELECT sum(dias_com_chuva) FROM {catalogo}.gold.clima_mensal),
       (SELECT count_if(precipitacao_mm >= 1) FROM {SILVER})
UNION ALL
SELECT 'extremos: dias',
       (SELECT sum(dias_no_ano) FROM {catalogo}.gold.extremos_por_cidade),
       (SELECT count(*) FROM {SILVER})
UNION ALL
SELECT 'extremos: dias >= 35 °C',
       (SELECT sum(dias_calor_35c) FROM {catalogo}.gold.extremos_por_cidade),
       (SELECT count_if(temp_max_c >= 35) FROM {SILVER})
""")
display(conferencia)

falhas = [r["checagem"] for r in conferencia.collect() if r["gold"] != r["silver"]]
assert not falhas, f"Gold não bate com a Silver em: {falhas}"
print("✓ Todas as somas da Gold batem com a Silver")

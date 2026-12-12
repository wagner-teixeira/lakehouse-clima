# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver com contrato: Bronze → `silver.clima_diario`
# MAGIC
# MAGIC | Decisão | Valor | Por quê |
# MAGIC |---|---|---|
# MAGIC | **Grão** | um dia em uma capital | é a menor unidade que a API entrega (`daily`) |
# MAGIC | **Chave** | `(cidade, data)` | estável: o mesmo dia da mesma cidade é sempre a mesma linha, em qualquer extração |
# MAGIC | **Versão** | `extraido_em` (horário da extração, do nome do arquivo) | a reanálise ERA5 é revisada nos dias mais recentes; a extração mais nova é a melhor informação |
# MAGIC | **Escopo** | as 3 capitais, todos os dias do ano, **nenhuma linha removida** | um dia com medida nula continua sendo um dia; ele ganha um flag e a Gold decide |
# MAGIC | **Tipos** | `DATE`, `DOUBLE`, `TIMESTAMP` explícitos | a Bronze tem tipos inferidos; aqui o contrato é escrito |
# MAGIC
# MAGIC **MERGE:** casa por `(cidade, data)`. Atualiza só quando a origem tem **versão mais nova
# MAGIC e algum valor diferente**; insere o que não existe. Sem nada novo, toca 0 linhas.
# MAGIC Re-extrair o mesmo dado (versão nova, valores iguais) também toca 0 linhas.

# COMMAND ----------

dbutils.widgets.text("catalogo", "clima")
dbutils.widgets.text("ano", "2025")
catalogo = dbutils.widgets.get("catalogo")
ano = int(dbutils.widgets.get("ano"))

CIDADES = ["sao_paulo", "manaus", "porto_alegre"]
DESTINO = f"{catalogo}.silver.clima_diario"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Contrato: schema explícito, com comentário em cada coluna

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {DESTINO} (
    cidade           STRING        NOT NULL COMMENT 'Capital, em snake_case: sao_paulo, manaus, porto_alegre. Parte da chave.',
    data             DATE          NOT NULL COMMENT 'Dia da medição, no fuso America/Sao_Paulo. Parte da chave.',
    temp_max_c       DOUBLE                 COMMENT 'Temperatura máxima do dia a 2 m, em °C (temperature_2m_max).',
    temp_min_c       DOUBLE                 COMMENT 'Temperatura mínima do dia a 2 m, em °C (temperature_2m_min).',
    precipitacao_mm  DOUBLE                 COMMENT 'Chuva acumulada no dia, em mm (precipitation_sum).',
    vento_max_kmh    DOUBLE                 COMMENT 'Rajada máxima do vento a 10 m, em km/h (wind_speed_10m_max).',
    latitude         DOUBLE                 COMMENT 'Latitude do ponto de grade que a API usou (pode diferir da pedida).',
    longitude        DOUBLE                 COMMENT 'Longitude do ponto de grade que a API usou.',
    extraido_em      TIMESTAMP     NOT NULL COMMENT 'Horário UTC da extração que gerou esta versão da linha. Versão do MERGE.',
    dq_flags         ARRAY<STRING> NOT NULL COMMENT 'Regras de qualidade violadas pela linha (vazio = nenhuma). Ver seção 4.',
    _source_file     STRING                 COMMENT 'Arquivo da landing de onde a linha veio.',
    CONSTRAINT pk_clima_diario PRIMARY KEY (cidade, data)
)
COMMENT 'Clima diário de 3 capitais brasileiras (Open-Meteo, ERA5). Grão: um dia em uma capital.'
TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Grão: de uma linha por resposta para uma linha por dia
# MAGIC
# MAGIC Cada linha da Bronze tem 365 dias em arrays paralelos (`daily.time[i]` é o dia de
# MAGIC `daily.temperature_2m_max[i]`). `posexplode` abre `daily.time` e guarda a posição,
# MAGIC que indexa os outros arrays.

# COMMAND ----------

from functools import reduce
from pyspark.sql import Window
from pyspark.sql import functions as F

bronze = reduce(
    lambda a, b: a.unionByName(b),
    [spark.table(f"{catalogo}.bronze.open_meteo_{c}") for c in CIDADES],
)

d = F.col("daily")
dias = (
    bronze.select("cidade", "latitude", "longitude", "daily", "_extraido_em", "_source_file",
                  F.posexplode("daily.time").alias("pos", "dia"))
    .select(
        F.col("cidade").cast("string").alias("cidade"),
        F.to_date("dia", "yyyy-MM-dd").alias("data"),
        d["temperature_2m_max"][F.col("pos")].cast("double").alias("temp_max_c"),
        d["temperature_2m_min"][F.col("pos")].cast("double").alias("temp_min_c"),
        d["precipitation_sum"][F.col("pos")].cast("double").alias("precipitacao_mm"),
        d["wind_speed_10m_max"][F.col("pos")].cast("double").alias("vento_max_kmh"),
        F.col("latitude").cast("double").alias("latitude"),
        F.col("longitude").cast("double").alias("longitude"),
        F.col("_extraido_em").alias("extraido_em"),
        F.col("_source_file"),
    )
)

linhas_bronze = bronze.count()
dias_na_bronze = bronze.select(F.sum(F.size("daily.time"))).first()[0]
linhas_explodidas = dias.count()
print(f"Bronze: {linhas_bronze} resposta(s) com {dias_na_bronze} dias no total")
print(f"Depois do explode: {linhas_explodidas} linhas")
assert linhas_explodidas == dias_na_bronze, "o explode perdeu ou criou dias"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Versão: fica a extração mais recente de cada (cidade, data)
# MAGIC
# MAGIC Se a mesma capital foi extraída mais de uma vez, a Bronze tem o mesmo dia repetido,
# MAGIC uma vez por extração. A janela mantém só a linha de `extraido_em` mais novo.

# COMMAND ----------

janela = Window.partitionBy("cidade", "data").orderBy(F.col("extraido_em").desc())
ultima_versao = dias.withColumn("rn", F.row_number().over(janela)).filter("rn = 1").drop("rn")

versoes_descartadas = linhas_explodidas - ultima_versao.count()
print(f"Versões antigas descartadas: {versoes_descartadas}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Qualidade: quatro regras, cada uma com contagem e consequência
# MAGIC
# MAGIC | # | Regra | De onde vem | O que acontece com a linha |
# MAGIC |---|---|---|---|
# MAGIC | R1 | `temp_max_c >= temp_min_c` | máxima menor que mínima é fisicamente impossível | **falha o Job** |
# MAGIC | R2 | cada capital tem todos os dias do ano | a extração pede o ano inteiro; faltar dia é erro de carga | **falha o Job** |
# MAGIC | R3 | nenhuma das 4 medidas é nula | a reanálise pode não ter valor em algum dia | **flag** `medida_nula`, a linha fica |
# MAGIC | R4 | temperaturas entre -10 e 45 °C; chuva entre 0 e 500 mm; vento entre 0 e 200 km/h | recordes brasileiros: 44,8 °C (2023) e cerca de -14 °C; nenhuma capital passa disso | **flag** `fora_da_faixa`, a linha fica |
# MAGIC
# MAGIC Por que R3 e R4 são flag e não remoção: o dia aconteceu. Apagar a linha faria a Gold
# MAGIC contar menos dias do que o ano tem. A Gold escolhe se usa ou não um dia com flag.

# COMMAND ----------

import calendar

medidas = ["temp_max_c", "temp_min_c", "precipitacao_mm", "vento_max_kmh"]

r3_nula = reduce(lambda a, b: a | b, [F.col(m).isNull() for m in medidas])
r4_faixa = (
    ~F.col("temp_max_c").between(-10, 45) | ~F.col("temp_min_c").between(-10, 45)
    | ~F.col("precipitacao_mm").between(0, 500) | ~F.col("vento_max_kmh").between(0, 200)
)
# coalesce: comparação com nulo dá nulo; nulo já é coberto pela R3.
r4_faixa = F.coalesce(r4_faixa, F.lit(False))

com_flags = ultima_versao.withColumn(
    "dq_flags",
    F.filter(
        F.array(F.when(r3_nula, F.lit("medida_nula")), F.when(r4_faixa, F.lit("fora_da_faixa"))),
        lambda x: x.isNotNull(),
    ),
)

dias_esperados = 366 if calendar.isleap(ano) else 365
r1 = com_flags.filter(F.col("temp_max_c") < F.col("temp_min_c")).count()
por_cidade = {r["cidade"]: r["n"] for r in com_flags.groupBy("cidade").agg(F.count("*").alias("n")).collect()}
r2 = sum(abs(por_cidade.get(c, 0) - dias_esperados) for c in CIDADES)
r3 = com_flags.filter(F.array_contains("dq_flags", "medida_nula")).count()
r4 = com_flags.filter(F.array_contains("dq_flags", "fora_da_faixa")).count()

relatorio = [
    ("R1 temp_max >= temp_min", r1, "falha o Job"),
    ("R2 todos os dias do ano", r2, "falha o Job"),
    ("R3 nenhuma medida nula", r3, "flag medida_nula"),
    ("R4 dentro da faixa física", r4, "flag fora_da_faixa"),
]
display(spark.createDataFrame(relatorio, "regra string, linhas_que_violam long, consequencia string"))
print("Dias por cidade:", por_cidade)

if r1 > 0:
    display(com_flags.filter(F.col("temp_max_c") < F.col("temp_min_c")))
    raise ValueError(f"R1 violada em {r1} linha(s): máxima menor que mínima. MERGE não executado.")
if r2 > 0:
    raise ValueError(f"R2 violada: esperava {dias_esperados} dias por cidade, encontrei {por_cidade}. MERGE não executado.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. MERGE com condição de versão

# COMMAND ----------

colunas = spark.table(DESTINO).columns
com_flags.select(*colunas).createOrReplaceTempView("src_clima_diario")

valores_mudaram = " OR ".join(
    f"NOT (t.{c} <=> s.{c})"
    for c in ["temp_max_c", "temp_min_c", "precipitacao_mm", "vento_max_kmh", "latitude", "longitude", "dq_flags"]
)

SQL_MERGE = f"""
MERGE INTO {DESTINO} AS t
USING src_clima_diario AS s
ON t.cidade = s.cidade AND t.data = s.data
WHEN MATCHED AND s.extraido_em > t.extraido_em AND ({valores_mudaram}) THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
"""


def rodar_merge():
    m = spark.sql(SQL_MERGE).first().asDict()
    return {k: m.get(k, 0) for k in ["num_affected_rows", "num_inserted_rows", "num_updated_rows"]}


primeiro = rodar_merge()
print("MERGE:", primeiro)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Idempotência: o mesmo MERGE de novo tem que tocar 0 linhas
# MAGIC
# MAGIC A origem é a mesma; nada é mais novo do que o que acabou de entrar.

# COMMAND ----------

segundo = rodar_merge()
print("Segundo MERGE:", segundo)
assert segundo["num_affected_rows"] == 0, f"MERGE não é idempotente: {segundo}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Conferência Silver × Bronze

# COMMAND ----------

display(spark.sql(f"""
    SELECT cidade,
           count(*)                                  AS linhas,
           count(DISTINCT data)                      AS dias_distintos,
           min(data)                                 AS primeiro_dia,
           max(data)                                 AS ultimo_dia,
           count_if(size(dq_flags) > 0)              AS linhas_com_flag
    FROM {DESTINO}
    GROUP BY cidade
    ORDER BY cidade
"""))
total_silver = spark.table(DESTINO).count()
print(f"Silver: {total_silver} linhas | Bronze depois da versão: {linhas_explodidas - versoes_descartadas} dias")
assert total_silver == linhas_explodidas - versoes_descartadas, "Silver não bate com a Bronze"

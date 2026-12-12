# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze parametrizada: landing → `bronze.open_meteo_<cidade>`
# MAGIC
# MAGIC Um único notebook para todas as capitais. O widget **`cidade`** (a fatia da API)
# MAGIC decide três coisas ao mesmo tempo:
# MAGIC
# MAGIC | O quê | Valor |
# MAGIC |---|---|
# MAGIC | pasta lida na landing | `.../landing/open_meteo/cidade=<cidade>/` |
# MAGIC | tabela gravada | `<catalogo>.bronze.open_meteo_<cidade>` |
# MAGIC | checkpoint | `.../checkpoints/open_meteo_<cidade>` |
# MAGIC
# MAGIC Checkpoint e tabela separados por cidade: as três tasks de Bronze rodam em paralelo
# MAGIC no Job, e um checkpoint compartilhado daria `LOCATION_OVERLAP` (o erro do desafio 2).
# MAGIC
# MAGIC **Grão:** uma linha por arquivo da landing = uma resposta da API (uma cidade, um ano,
# MAGIC uma extração). Os 365 dias continuam dentro de `daily`, em arrays. Nada é convertido aqui.
# MAGIC
# MAGIC **Sem duplicatas:** o Auto Loader guarda no checkpoint quais arquivos já leu. Rodar de
# MAGIC novo sem arquivo novo acrescenta 0 linhas.

# COMMAND ----------

dbutils.widgets.text("catalogo", "clima")
dbutils.widgets.dropdown("cidade", "sao_paulo", ["sao_paulo", "manaus", "porto_alegre"])

catalogo = dbutils.widgets.get("catalogo")
cidade = dbutils.widgets.get("cidade")

origem = f"/Volumes/{catalogo}/bronze/landing/open_meteo/cidade={cidade}/"
tabela = f"{catalogo}.bronze.open_meteo_{cidade}"
checkpoint = f"/Volumes/{catalogo}/bronze/checkpoints/open_meteo_{cidade}"
print(origem, "→", tabela)

# COMMAND ----------

from pyspark.sql import functions as F

fluxo = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("multiLine", "true")  # cada arquivo é um único objeto JSON
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaLocation", f"{checkpoint}/_schema")
    .option("cloudFiles.partitionColumns", "ano")  # vem do nome da pasta ano=2025
    .load(origem)
    .withColumn("cidade", F.lit(cidade))
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
    # O horário da extração está no nome do arquivo: é a versão do dado.
    .withColumn(
        "_extraido_em",
        F.to_timestamp(F.regexp_extract("_metadata.file_path", r"extraido_em=(\d{8}T\d{6})Z\.json", 1), "yyyyMMdd'T'HHmmss"),
    )
)

(
    fluxo.writeStream
    .option("checkpointLocation", checkpoint)
    .trigger(availableNow=True)
    .toTable(tabela)
    .awaitTermination()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Conferência Bronze × landing
# MAGIC
# MAGIC Uma linha por arquivo, e em cada linha os arrays com o mesmo número de dias.
# MAGIC `_extraido_em` nulo indicaria um arquivo com nome fora do padrão.

# COMMAND ----------

display(spark.sql(f"""
    SELECT _source_file,
           _extraido_em,
           size(daily.time)               AS dias,
           size(daily.temperature_2m_max) AS dias_temp_max,
           size(daily.precipitation_sum)  AS dias_chuva,
           _rescued_data
    FROM {tabela}
    ORDER BY _extraido_em
"""))

linhas = spark.table(tabela).count()
print(f"{tabela}: {linhas} linha(s)")

# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup do catálogo
# MAGIC
# MAGIC Cria a estrutura do projeto no Unity Catalog:
# MAGIC
# MAGIC | Objeto | Para quê |
# MAGIC |---|---|
# MAGIC | catálogo `clima` | o projeto inteiro |
# MAGIC | schemas `bronze`, `silver`, `gold` | uma camada cada |
# MAGIC | volume `bronze.landing` | os arquivos JSON exatamente como a API respondeu |
# MAGIC | volume `bronze.checkpoints` | a memória do Auto Loader (o que já foi lido) |
# MAGIC
# MAGIC Tudo com `IF NOT EXISTS`: rodar de novo não muda nada. Por isso este notebook
# MAGIC é a primeira task do Job.
# MAGIC
# MAGIC Se o Free Edition não deixar criar o catálogo, rode o Job com `catalogo = workspace`.

# COMMAND ----------

dbutils.widgets.text("catalogo", "clima")
catalogo = dbutils.widgets.get("catalogo")

# COMMAND ----------

# O catálogo vem sozinho primeiro: schemas e volumes dependem dele.
if catalogo != "workspace":
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalogo}")

for schema in ["bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.{schema}")

for volume in ["landing", "checkpoints"]:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalogo}.bronze.{volume}")

display(spark.sql(f"SHOW SCHEMAS IN {catalogo}"))
display(spark.sql(f"SHOW VOLUMES IN {catalogo}.bronze"))

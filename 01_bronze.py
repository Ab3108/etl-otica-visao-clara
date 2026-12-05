# Databricks notebook source
# Databricks notebook source
from pyspark.sql import functions as F

CATALOGO = "otica_visao_clara"
SCHEMA   = "projeto_final"
VOLUME   = f"/Volumes/{CATALOGO}/{SCHEMA}/dados_brutos"

spark.sql(f"USE CATALOG {CATALOGO}")
spark.sql(f"USE SCHEMA {SCHEMA}")

# ------------------------------------------
# 1. INGESTÃO EM LOTE (BATCH) DOS CADASTROS
# ------------------------------------------
df_produtos = (
    spark.read.format("csv")
    .option("header", "true")
    .option("encoding", "UTF-8")
    .option("inferSchema", "true")
    .load(f"{VOLUME}/cadastros/produtos.csv")
    .withColumn("arquivo_origem", F.col("_metadata.file_path"))
    .withColumn("data_ingestao", F.current_timestamp())
)
df_produtos.write.mode("overwrite").saveAsTable("produtos_bronze")

df_cli_loja = (
    spark.read.format("csv")
    .option("header", "true")
    .option("encoding", "UTF-8")
    .load(f"{VOLUME}/cadastros/clientes_loja.csv")
    .withColumn("arquivo_origem", F.col("_metadata.file_path"))
    .withColumn("data_ingestao", F.current_timestamp())
)
df_cli_loja.write.mode("overwrite").saveAsTable("clientes_loja_bronze")

df_cli_app = (
    spark.read.format("json")
    .option("encoding", "UTF-8")
    .load(f"{VOLUME}/cadastros/clientes_app.json")
    .withColumn("arquivo_origem", F.col("_metadata.file_path"))
    .withColumn("data_ingestao", F.current_timestamp())
)
df_cli_app.write.mode("overwrite").saveAsTable("clientes_app_bronze")

# ------------------------------------------
# 2. INGESTÃO STREAMING COM AUTO LOADER
# ------------------------------------------
# Fonte 1: Vendas da Loja (vírgula, ponto decimal)
stream_loja = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("sep", ",")
    .option("pathGlobFilter", "loja_*.csv")
    .option("cloudFiles.schemaLocation", f"{VOLUME}/controle/schemas/vendas_loja")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("rescuedDataColumn", "_rescued_data")
    .load(f"{VOLUME}/entrada")
    .withColumn("arquivo_origem", F.col("_metadata.file_path"))
    .withColumn("data_ingestao", F.current_timestamp())
)

q_loja = (
    stream_loja.writeStream
    .option("checkpointLocation", f"{VOLUME}/controle/checkpoints/vendas_loja")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable("vendas_loja_bronze")
)
q_loja.awaitTermination()

# Fonte 2: Vendas do App (ponto e vírgula, vírgula decimal)
stream_app = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("sep", ";")
    .option("pathGlobFilter", "app_*.csv")
    .option("cloudFiles.schemaLocation", f"{VOLUME}/controle/schemas/vendas_app")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("rescuedDataColumn", "_rescued_data")
    .load(f"{VOLUME}/entrada")
    .withColumn("arquivo_origem", F.col("_metadata.file_path"))
    .withColumn("data_ingestao", F.current_timestamp())
)

q_app = (
    stream_app.writeStream
    .option("checkpointLocation", f"{VOLUME}/controle/checkpoints/vendas_app")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable("vendas_app_bronze")
)
q_app.awaitTermination()
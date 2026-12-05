# Databricks notebook source
# Databricks notebook source
from pyspark.sql import functions as F

CATALOGO = "otica_visao_clara"
SCHEMA   = "projeto_final"

spark.sql(f"USE CATALOG {CATALOGO}")
spark.sql(f"USE SCHEMA {SCHEMA}")

df_vendas   = spark.table("vendas_silver")
df_clientes = spark.table("clientes_silver")

# ------------------------------------------
# 1. GOLD FATURAMENTO POR DIA
# ------------------------------------------
df_gold_dia = (
    df_vendas
    .withColumn("data_venda", F.to_date("data_hora"))
    .groupBy("data_venda", "canal")
    .agg(
        F.countDistinct("venda_id").alias("qtd_pedidos"),
        F.sum("quantidade").alias("itens_vendidos"),
        F.sum("valor_total").cast("decimal(10,2)").alias("faturamento_total")
    )
    .orderBy("data_venda", "canal")
)
df_gold_dia.write.mode("overwrite").saveAsTable("gold_faturamento_dia")

# ------------------------------------------
# 2. GOLD GASTO POR CLIENTE (ANONIMIZADA COM SK)
# ------------------------------------------
df_gold_cliente = (
    df_vendas
    .filter(F.col("cpf_cliente").isNotNull())
    .join(df_clientes, df_vendas["cpf_cliente"] == df_clientes["cpf"], "inner")
    .groupBy("cliente_sk", "nivel")
    .agg(
        F.countDistinct("venda_id").alias("total_pedidos"),
        F.sum("quantidade").alias("total_itens"),
        F.sum("valor_total").cast("decimal(10,2)").alias("total_gasto"),
        F.round(F.sum("valor_total") / F.countDistinct("venda_id"), 2).alias("ticket_medio")
    )
    .orderBy(F.col("total_gasto").desc())
)
df_gold_cliente.write.mode("overwrite").saveAsTable("gold_gasto_cliente")
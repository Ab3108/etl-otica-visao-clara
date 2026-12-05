# Databricks notebook source
# Databricks notebook source
from pyspark.sql import functions as F

CATALOGO = "otica_visao_clara"
SCHEMA   = "projeto_final"

spark.sql(f"USE CATALOG {CATALOGO}")
spark.sql(f"USE SCHEMA {SCHEMA}")

df_silver = spark.table("vendas_silver")
df_prod   = spark.table("produtos_silver")
df_quar   = spark.table("vendas_quarentena")

# 1. COMPLETUDE (Bloqueante)
nulos_criticos = df_silver.filter(
    F.col("item_id").isNull() | F.col("venda_id").isNull() |
    F.col("data_hora").isNull() | F.col("produto_id").isNull() |
    F.col("quantidade").isNull() | F.col("preco_unit").isNull()
).count()
assert nulos_criticos == 0, f"ERRO DE COMPLETUDE: {nulos_criticos} registros com campos obrigatórios nulos!"

# 2. VALIDADE (Bloqueante)
valores_invalidos = df_silver.filter((F.col("quantidade") <= 0) | (F.col("preco_unit") <= 0)).count()
assert valores_invalidos == 0, f"ERRO DE VALIDADE: {valores_invalidos} registros com quantidade ou preço <= 0!"

# 3. UNICIDADE (Bloqueante)
total_linhas = df_silver.count()
itens_distintos = df_silver.select("item_id").distinct().count()
assert total_linhas == itens_distintos, f"ERRO DE UNICIDADE: {total_linhas} linhas para {itens_distintos} item_id distintos!"

# 4. CONSISTÊNCIA (Bloqueante)
orfaos = df_silver.join(df_prod, "produto_id", "left_anti").count()
assert orfaos == 0, f"ERRO DE CONSISTÊNCIA: {orfaos} vendas com produto_id fora do cadastro!"

# 5. PONTUALIDADE / VOLUME DE QUARENTENA (Alerta não bloqueante)
qtd_quarentena = df_quar.count()
if qtd_quarentena > 0:
    print(f"ALERTA DE QUALIDADE: Existem {qtd_quarentena} registros retidos na tabela vendas_quarentena.")

# 6. CHECK CONSTRAINTS NA TABELA SILVER
spark.sql("ALTER TABLE vendas_silver DROP CONSTRAINT IF EXISTS chk_quantidade_positiva")
spark.sql("ALTER TABLE vendas_silver ADD CONSTRAINT chk_quantidade_positiva CHECK (quantidade > 0)")

spark.sql("ALTER TABLE vendas_silver DROP CONSTRAINT IF EXISTS chk_preco_positivo")
spark.sql("ALTER TABLE vendas_silver ADD CONSTRAINT chk_preco_positivo CHECK (preco_unit > 0)")

print("Todos os testes de qualidade passaram com sucesso!")
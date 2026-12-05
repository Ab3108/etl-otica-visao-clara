# Databricks notebook source
# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

CATALOGO = "otica_visao_clara"
SCHEMA   = "projeto_final"

spark.sql(f"USE CATALOG {CATALOGO}")
spark.sql(f"USE SCHEMA {SCHEMA}")

# ------------------------------------------
# 1. PRODUTOS SILVER
# ------------------------------------------
df_prod_silver = (
    spark.table("produtos_bronze")
    .select(
        F.trim(F.col("produto_id")).alias("produto_id"),
        F.trim(F.col("descricao")).alias("descricao"),
        F.trim(F.col("categoria")).alias("categoria"),
        F.col("preco_tabela").cast("decimal(10,2)").alias("preco_tabela")
    )
    .dropDuplicates(["produto_id"])
)
df_prod_silver.write.mode("overwrite").saveAsTable("produtos_silver")

# ------------------------------------------
# 2. CLIENTES SILVER (UNIÃO E DESEMPATE)
# ------------------------------------------
df_c_loja = (
    spark.table("clientes_loja_bronze")
    .select(
        F.regexp_replace(F.col("cpf"), r"\D", "").alias("cpf"),
        F.trim(F.col("nome")).alias("nome"),
        F.lower(F.trim(F.col("email"))).alias("email"),
        F.trim(F.col("telefone")).alias("telefone"),
        F.upper(F.trim(F.col("nivel"))).alias("nivel"),
        F.lit("loja").alias("origem")
    )
)

df_c_app = (
    spark.table("clientes_app_bronze")
    .select(
        F.regexp_replace(F.col("cpf"), r"\D", "").alias("cpf"),
        F.trim(F.col("nome")).alias("nome"),
        F.lower(F.trim(F.col("email"))).alias("email"),
        F.lit(None).cast("string").alias("telefone"),
        F.upper(F.trim(F.col("plano"))).alias("nivel"),
        F.lit("app").alias("origem")
    )
)

w_cli = Window.partitionBy("cpf").orderBy(F.length("nome").desc(), F.col("origem").asc())

df_clientes_silver = (
    df_c_loja.unionByName(df_c_app)
    .withColumn("telefone", F.first("telefone", ignorenulls=True).over(Window.partitionBy("cpf")))
    .withColumn("email", F.first("email", ignorenulls=True).over(Window.partitionBy("cpf")))
    .withColumn("rn", F.row_number().over(w_cli))
    .filter(F.col("rn") == 1)
    .drop("rn", "origem")
    .withColumn("cliente_sk", F.sha2(F.col("cpf"), 256))
)
df_clientes_silver.write.mode("overwrite").saveAsTable("clientes_silver")

# ------------------------------------------
# 3. PADRONIZAÇÃO DAS VENDAS (LOJA + APP)
# ------------------------------------------
df_v_loja = spark.table("vendas_loja_bronze")
if "cupom" not in df_v_loja.columns:
    df_v_loja = df_v_loja.withColumn("cupom", F.lit(None).cast("string"))

df_v_loja_pad = df_v_loja.select(
    F.trim(F.col("item_id")).alias("item_id"),
    F.trim(F.col("venda_id")).alias("venda_id"),
    F.to_timestamp(F.col("data_hora"), "yyyy-MM-dd HH:mm:ss").alias("data_hora"),
    F.trim(F.col("produto_id")).alias("produto_id"),
    F.col("quantidade").cast("int").alias("quantidade"),
    F.col("preco_unit").cast("decimal(10,2)").alias("preco_unit"),
    F.when(F.trim(F.col("cpf_cliente")) == "", None)
     .otherwise(F.regexp_replace(F.col("cpf_cliente"), r"\D", "")).alias("cpf_cliente"),
    F.trim(F.col("cupom")).alias("cupom"),
    F.lit("loja").alias("canal"),
    F.col("arquivo_origem"),
    F.col("data_ingestao")
)

df_v_app = spark.table("vendas_app_bronze")
df_v_app_pad = df_v_app.select(
    F.trim(F.col("cod_item")).alias("item_id"),
    F.trim(F.col("pedido")).alias("venda_id"),
    F.to_timestamp(F.col("dt_pedido"), "dd/MM/yyyy HH:mm").alias("data_hora"),
    F.trim(F.col("sku")).alias("produto_id"),
    F.col("qtd").cast("int").alias("quantidade"),
    F.regexp_replace(F.col("valor_unit"), ",", ".").cast("decimal(10,2)").alias("preco_unit"),
    F.when(F.trim(F.col("cpf")) == "", None)
     .otherwise(F.regexp_replace(F.col("cpf"), r"\D", "")).alias("cpf_cliente"),
    F.lit(None).cast("string").alias("cupom"),
    F.lit("app").alias("canal"),
    F.col("arquivo_origem"),
    F.col("data_ingestao")
)

df_vendas_unificadas = df_v_loja_pad.unionByName(df_v_app_pad)

w_item = Window.partitionBy("item_id").orderBy(F.col("data_ingestao").asc(), F.col("arquivo_origem").asc())
df_vendas_dedup = (
    df_vendas_unificadas
    .withColumn("rn", F.row_number().over(w_item))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

# ------------------------------------------
# 4. SEPARAÇÃO: QUARENTENA VS VÁLIDAS
# ------------------------------------------
df_com_prod = df_vendas_dedup.join(
    df_prod_silver.select(F.col("produto_id").alias("prod_cadastrado")),
    df_vendas_dedup["produto_id"] == F.col("prod_cadastrado"),
    "left"
)

cond_campos_nulos = (
    F.col("item_id").isNull() | F.col("venda_id").isNull() |
    F.col("data_hora").isNull() | F.col("produto_id").isNull() |
    F.col("quantidade").isNull() | F.col("preco_unit").isNull()
)
cond_qtd_invalida   = F.col("quantidade") <= 0
cond_preco_invalido = F.col("preco_unit") <= 0
cond_prod_inexiste  = F.col("prod_cadastrado").isNull()

df_classificada = df_com_prod.withColumn(
    "motivo_quarentena",
    F.when(cond_campos_nulos, "campos obrigatórios ausentes")
     .when(cond_qtd_invalida, "quantidade <= 0")
     .when(cond_preco_invalido, "preço <= 0")
     .when(cond_prod_inexiste, "produto fora do cadastro")
     .otherwise(None)
)

df_quarentena = df_classificada.filter(F.col("motivo_quarentena").isNotNull()).drop("prod_cadastrado")
df_quarentena.write.mode("overwrite").saveAsTable("vendas_quarentena")

df_validas = (
    df_classificada
    .filter(F.col("motivo_quarentena").isNull())
    .drop("prod_cadastrado", "motivo_quarentena")
    .withColumn("valor_total", (F.col("quantidade") * F.col("preco_unit")).cast("decimal(10,2)"))
)

if not spark.catalog.tableExists("vendas_silver"):
    df_validas.write.format("delta").saveAsTable("vendas_silver")
else:
    delta_silver = DeltaTable.forName(spark, "vendas_silver")
    (
        delta_silver.alias("alvo")
        .merge(df_validas.alias("origem"), "alvo.item_id = origem.item_id")
        .whenNotMatchedInsertAll()
        .execute()
    )
# Databricks notebook source
caminho_orders = (
    "abfss://datalake@stolistfiapdev02.dfs.core.windows.net/"
    "bronze/olist/orders/"
)

display(
    spark.read
    .format("parquet")
    .load(caminho_orders)
    .limit(5)
)

# COMMAND ----------

# Configurações do projeto
catalogo = "olist_dev"

caminho_bronze = (
    "abfss://datalake@stolistfiapdev02.dfs.core.windows.net/"
    "bronze/olist"
)

tabelas = [
    "customers",
    "geolocation",
    "order_items",
    "order_payments",
    "order_reviews",
    "orders",
    "products",
    "sellers",
    "category_translation",
]

# Cria os esquemas caso ainda não existam
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalogo}`.`bronze`")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalogo}`.`silver`")

resumo = []

for tabela in tabelas:
    nome_completo = f"{catalogo}.bronze.{tabela}"
    caminho = f"{caminho_bronze}/{tabela}/"

    # Registra os arquivos Parquet existentes no Unity Catalog
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS `{catalogo}`.`bronze`.`{tabela}`
        USING PARQUET
        LOCATION '{caminho}'
    """)

    # Confirma a leitura e conta os registros
    quantidade = spark.table(nome_completo).count()

    resumo.append((nome_completo, quantidade))

    print(f"{nome_completo}: {quantidade:,} registros")

# Exibe a contagem das nove tabelas
df_resumo = spark.createDataFrame(
    resumo,
    schema="tabela STRING, quantidade_linhas LONG"
)

display(df_resumo.orderBy("tabela"))

# Exibe uma amostra da tabela de pedidos pelo nome catalogado
display(
    spark.table("olist_dev.bronze.orders").limit(10)
)
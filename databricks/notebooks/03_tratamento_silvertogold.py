# Databricks notebook source
# MAGIC %md
# MAGIC 02 - TRANSFORMAÇÃO GOLD

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

storage_account_name = "stolistfiapdev02"
container_name = "datalake"

silver_path = (
    f"abfss://{container_name}@"
    f"{storage_account_name}.dfs.core.windows.net/silver/olist"
)

gold_path = (
    f"abfss://{container_name}@"
    f"{storage_account_name}.dfs.core.windows.net/gold/olist"
)

print("Silver:", silver_path)
print("Gold:", gold_path)

display(dbutils.fs.ls(silver_path))

# COMMAND ----------

# MAGIC %md
# MAGIC LEITURA DA SILVER

# COMMAND ----------

df_orders = spark.read.format("delta").load(
    f"{silver_path}/orders"
)

df_items = spark.read.format("delta").load(
    f"{silver_path}/order_items"
)

df_payments = spark.read.format("delta").load(
    f"{silver_path}/payments"
)

df_reviews = spark.read.format("delta").load(
    f"{silver_path}/reviews"
)

df_customers = spark.read.format("delta").load(
    f"{silver_path}/customers"
)

df_products = spark.read.format("delta").load(
    f"{silver_path}/products"
)

df_sellers = spark.read.format("delta").load(
    f"{silver_path}/sellers"
)

df_geo = spark.read.format("delta").load(
    f"{silver_path}/geolocation"
)

df_categories = spark.read.format("delta").load(
    f"{silver_path}/categories"
)

print("✅ Silver carregada.")

# COMMAND ----------

# MAGIC %md
# MAGIC dCLIENTE <br>
# MAGIC GRÃO: 1 LINHA = 1 CLIENTE REAL<br>
# MAGIC CHAVE: customer_unique_id

# COMMAND ----------

window_cliente = (
    Window
    .partitionBy("customer_unique_id")
    .orderBy(F.col("customer_id").asc())
)

df_dCliente = (
    df_customers
    .withColumn(
        "rn",
        F.row_number().over(window_cliente)
    )
    .withColumn(
        "qtd_customer_ids",
        F.count("customer_id").over(
            Window.partitionBy("customer_unique_id")
        )
    )
    .filter(F.col("rn") == 1)
    .select(
        F.col("customer_unique_id").alias("sk_cliente"),

        F.col("customer_zip_code_prefix")
            .alias("sk_cep_cliente"),

        F.col("customer_city")
            .alias("cidade_cliente"),

        F.col("customer_state")
            .alias("uf_cliente"),

        F.col("qtd_customer_ids")
    )
)

(
    df_dCliente.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{gold_path}/dCliente")
)

print(f"✅ dCliente: {df_dCliente.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC dPRODUTO <br>
# MAGIC GRÃO: 1 LINHA = 1 PRODUTO

# COMMAND ----------

df_dProduto = (
    df_products.alias("p")

    .join(
        df_categories.alias("c"),
        F.col("p.product_category_name") ==
        F.col("c.product_category_name"),
        "left"
    )

    .select(
        F.col("p.product_id")
            .alias("sk_produto"),

        # Categoria para análise
        F.coalesce(
            F.col("c.product_category_name_english"),
            F.col("p.product_category_name"),
            F.lit("sem_categoria")
        ).alias("categoria_produto"),

        # Categoria original
        F.col("p.product_category_name")
            .alias("categoria_produto_original"),

        F.when(
            F.col("c.product_category_name_english").isNotNull(),
            F.lit("Traduzida")
        )
        .when(
            F.col("p.product_category_name").isNotNull(),
            F.lit("Sem tradução")
        )
        .otherwise(
            F.lit("Sem categoria")
        )
        .alias("status_categoria"),

        # Características
        F.col("p.product_name_length"),
        F.col("p.product_description_length"),
        F.col("p.product_photos_qty"),

        # Peso
        F.col("p.product_weight_g"),

        (
            F.col("p.product_weight_g") / 1000
        ).alias("product_weight_kg"),

        # Dimensões
        F.col("p.product_length_cm"),
        F.col("p.product_height_cm"),
        F.col("p.product_width_cm"),

        # Volume
        (
            F.col("p.product_length_cm") *
            F.col("p.product_height_cm") *
            F.col("p.product_width_cm")
        ).alias("volume_cm3")
    )

    .dropDuplicates(["sk_produto"])
)

(
    df_dProduto.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{gold_path}/dProduto")
)

print(f"✅ dProduto: {df_dProduto.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC dVENDEDOR <br>
# MAGIC GRÃO: 1 LINHA = 1 VENDEDOR

# COMMAND ----------

df_dVendedor = (
    df_sellers
    .select(
        F.col("seller_id")
            .alias("sk_vendedor"),

        F.col("seller_zip_code_prefix")
            .alias("sk_cep_vendedor"),

        F.col("seller_city")
            .alias("cidade_vendedor"),

        F.col("seller_state")
            .alias("uf_vendedor")
    )
    .dropDuplicates(["sk_vendedor"])
)

(
    df_dVendedor.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{gold_path}/dVendedor")
)

print(f"✅ dVendedor: {df_dVendedor.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC dLOCALIDADE <br>
# MAGIC GRÃO: 1 LINHA = 1 PREFIXO DE CEP

# COMMAND ----------

df_dLocalidade = (
    df_geo
    .groupBy("geolocation_zip_code_prefix")
    .agg(
        F.avg("latitude")
            .alias("latitude"),

        F.avg("longitude")
            .alias("longitude"),

        F.first(
            "geolocation_city",
            ignorenulls=True
        ).alias("cidade"),

        F.first(
            "geolocation_state",
            ignorenulls=True
        ).alias("uf"),

        F.count("*")
            .alias("qtd_registros_geo")
    )

    .select(
        F.col("geolocation_zip_code_prefix")
            .alias("sk_cep"),

        "latitude",
        "longitude",
        "cidade",
        "uf",
        "qtd_registros_geo"
    )
)

(
    df_dLocalidade.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{gold_path}/dLocalidade")
)

print(f"✅ dLocalidade: {df_dLocalidade.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC dCALENDARIO

# COMMAND ----------

df_datas = (
    df_orders
    .select(
        F.to_date(
            "order_purchase_timestamp"
        ).alias("data")
    )

    .union(
        df_orders.select(
            F.to_date(
                "order_approved_at"
            ).alias("data")
        )
    )

    .union(
        df_orders.select(
            F.to_date(
                "order_delivered_carrier_date"
            ).alias("data")
        )
    )

    .union(
        df_orders.select(
            F.to_date(
                "order_delivered_customer_date"
            ).alias("data")
        )
    )

    .union(
        df_orders.select(
            F.to_date(
                "order_estimated_delivery_date"
            ).alias("data")
        )
    )

    .filter(F.col("data").isNotNull())
)


# COMMAND ----------

# MAGIC %md
# MAGIC DATA MÍNIMA E MÁXIMA

# COMMAND ----------

data_min = df_datas.agg(
    F.min("data")
).first()[0]

data_max = df_datas.agg(
    F.max("data")
).first()[0]

# COMMAND ----------

# MAGIC %md
# MAGIC CRIAÇÃO DO CALENDÁRIO

# COMMAND ----------

df_dCalendario = (
    spark.sql(
        f"""
        SELECT explode(
            sequence(
                to_date('{data_min}'),
                to_date('{data_max}'),
                interval 1 day
            )
        ) AS data
        """
    )

    .select(
        "data",

        # Chave da dimensão
        F.date_format(
            "data",
            "yyyyMMdd"
        ).cast("int").alias("sk_data"),

        # Ano
        F.year("data").alias("ano"),

        # Número do mês
        F.month("data").alias("mes"),

        # Nome do mês em português
        F.when(F.month("data") == 1, "Janeiro")
         .when(F.month("data") == 2, "Fevereiro")
         .when(F.month("data") == 3, "Março")
         .when(F.month("data") == 4, "Abril")
         .when(F.month("data") == 5, "Maio")
         .when(F.month("data") == 6, "Junho")
         .when(F.month("data") == 7, "Julho")
         .when(F.month("data") == 8, "Agosto")
         .when(F.month("data") == 9, "Setembro")
         .when(F.month("data") == 10, "Outubro")
         .when(F.month("data") == 11, "Novembro")
         .when(F.month("data") == 12, "Dezembro")
         .alias("nome_mes"),

        # Dia do mês
        F.dayofmonth("data").alias("dia"),

        # 1 = Segunda-feira ... 7 = Domingo
        F.weekday("data").alias("_dia_semana_zero"),

        # Semana do ano
        F.weekofyear("data").alias("semana_ano"),

        # Trimestre
        F.quarter("data").alias("trimestre"),

        # Ano-mês
        F.date_format(
            "data",
            "yyyy-MM"
        ).alias("ano_mes")
    )

    # ========================================================
    # DIA DA SEMANA
    # ========================================================

    .withColumn(
        "dia_semana",
        F.col("_dia_semana_zero") + 1
    )

    .withColumn(
        "nome_dia_semana",
        F.when(F.col("dia_semana") == 1, "Segunda-feira")
         .when(F.col("dia_semana") == 2, "Terça-feira")
         .when(F.col("dia_semana") == 3, "Quarta-feira")
         .when(F.col("dia_semana") == 4, "Quinta-feira")
         .when(F.col("dia_semana") == 5, "Sexta-feira")
         .when(F.col("dia_semana") == 6, "Sábado")
         .when(F.col("dia_semana") == 7, "Domingo")
    )

    # ========================================================
    # FIM DE SEMANA
    # ========================================================

    .withColumn(
        "fim_de_semana",
        F.col("dia_semana").isin(6, 7)
    )

    # Coluna auxiliar não precisa ir para Gold
    .drop("_dia_semana_zero")
)

# COMMAND ----------

# MAGIC %md
# MAGIC GRAVAÇÃO GOLD

# COMMAND ----------

(
    df_dCalendario.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{gold_path}/dCalendario")
)

print(f"✅ dCalendario: {df_dCalendario.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC AGREGAÇÃO DOS ITENS POR PEDIDO

# COMMAND ----------

df_items_pedido = (
    df_items
    .groupBy("order_id")
    .agg(
        F.count("*")
            .alias("qtd_itens"),

        F.sum("price")
            .alias("valor_produtos"),

        F.sum("freight_value")
            .alias("valor_frete")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC AGREGAÇÃO DOS PAGAMENTOS POR PEDIDO

# COMMAND ----------

df_payments_pedido = (
    df_payments
    .groupBy("order_id")
    .agg(
        F.sum("payment_value")
            .alias("valor_pago"),

        F.count("*")
            .alias("qtd_pagamentos"),

        F.max("payment_installments")
            .alias("maior_numero_parcelas"),

        F.sum(
            F.when(
                F.col("payment_installments_valido"),
                1
            ).otherwise(0)
        ).alias("qtd_pagamentos_parcelamento_valido")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC fPEDIDOS <br>
# MAGIC GRÃO: 1 LINHA = 1 PEDIDO

# COMMAND ----------

df_fPedidos = (
    df_orders.alias("o")

    .join(
        df_customers.alias("c"),
        F.col("o.customer_id") ==
        F.col("c.customer_id"),
        "left"
    )

    .join(
        df_items_pedido.alias("i"),
        F.col("o.order_id") ==
        F.col("i.order_id"),
        "left"
    )

    .join(
        df_payments_pedido.alias("p"),
        F.col("o.order_id") ==
        F.col("p.order_id"),
        "left"
    )

    .select(
        F.col("o.order_id")
            .alias("id_pedido"),

        F.col("c.customer_unique_id")
            .alias("sk_cliente"),

        F.col("c.customer_zip_code_prefix")
            .alias("sk_cep_cliente"),

        F.col("o.order_status")
            .alias("status_pedido"),

        F.to_date(
            "o.order_purchase_timestamp"
        ).alias("data_compra"),

        F.to_date(
            "o.order_approved_at"
        ).alias("data_aprovacao"),

        F.to_date(
            "o.order_delivered_carrier_date"
        ).alias("data_envio"),

        F.to_date(
            "o.order_delivered_customer_date"
        ).alias("data_entrega"),

        F.to_date(
            "o.order_estimated_delivery_date"
        ).alias("data_entrega_estimada"),

        F.coalesce(
            F.col("i.qtd_itens"),
            F.lit(0)
        ).alias("qtd_itens"),

        F.coalesce(
            F.col("i.valor_produtos"),
            F.lit(0.0)
        ).alias("valor_produtos"),

        F.coalesce(
            F.col("i.valor_frete"),
            F.lit(0.0)
        ).alias("valor_frete"),

        F.coalesce(
            F.col("p.valor_pago"),
            F.lit(0.0)
        ).alias("valor_pago"),

        F.coalesce(
            F.col("p.qtd_pagamentos"),
            F.lit(0)
        ).alias("qtd_pagamentos"),

        F.coalesce(
            F.col("p.maior_numero_parcelas"),
            F.lit(0)
        ).alias("maior_numero_parcelas")
    )

    .withColumn(
        "valor_total",
        F.col("valor_produtos") +
        F.col("valor_frete")
    )

    .withColumn(
        "pagamento_divergente",
        F.abs(
            F.col("valor_pago") -
            F.col("valor_total")
        ) > F.lit(0.01)
    )
)

(
    df_fPedidos.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{gold_path}/fPedidos")
)

print(f"✅ fPedidos: {df_fPedidos.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC fVENDAS <br>
# MAGIC GRÃO: 1 LINHA = 1 ITEM DE PEDIDO

# COMMAND ----------

df_fVendas = (
    df_items.alias("i")

    .join(
        df_orders.alias("o"),
        F.col("i.order_id") ==
        F.col("o.order_id"),
        "inner"
    )

    .join(
        df_customers.alias("c"),
        F.col("o.customer_id") ==
        F.col("c.customer_id"),
        "inner"
    )

    .select(
        F.col("i.order_id")
            .alias("id_pedido"),

        F.col("i.order_item_id")
            .alias("id_item_pedido"),

        F.col("c.customer_unique_id")
            .alias("sk_cliente"),

        F.col("i.product_id")
            .alias("sk_produto"),

        F.col("i.seller_id")
            .alias("sk_vendedor"),

        F.col("c.customer_zip_code_prefix")
            .alias("sk_cep_cliente"),

        F.col("o.order_status")
            .alias("status_pedido"),

        F.to_date(
            "o.order_purchase_timestamp"
        ).alias("data_compra"),

        F.to_date(
            "o.order_approved_at"
        ).alias("data_aprovacao"),

        F.to_date(
            "o.order_delivered_customer_date"
        ).alias("data_entrega"),

        F.to_date(
            "o.order_estimated_delivery_date"
        ).alias("data_entrega_estimada"),

        F.col("i.shipping_limit_date")
            .alias("data_limite_envio"),

        F.col("i.price")
            .alias("valor_produto"),

        F.col("i.freight_value")
            .alias("valor_frete")
    )

    .withColumn(
        "valor_total_item",
        F.col("valor_produto") +
        F.col("valor_frete")
    )
)

(
    df_fVendas.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{gold_path}/fVendas")
)

print(f"✅ fVendas: {df_fVendas.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC fPAGAMENTOS <br>
# MAGIC GRÃO: 1 LINHA = 1 REGISTRO DE PAGAMENTO

# COMMAND ----------

df_fPagamentos = (
    df_payments.alias("p")

    .join(
        df_orders.alias("o"),
        F.col("p.order_id") ==
        F.col("o.order_id"),
        "left"
    )

    .join(
        df_customers.alias("c"),
        F.col("o.customer_id") ==
        F.col("c.customer_id"),
        "left"
    )

    .select(
        F.col("p.order_id")
            .alias("id_pedido"),

        F.col("p.payment_sequential")
            .alias("sequencia_pagamento"),

        F.col("c.customer_unique_id")
            .alias("sk_cliente"),

        F.col("p.payment_type")
            .alias("tipo_pagamento"),

        F.col("p.payment_installments")
            .alias("qtd_parcelas"),

        F.col("p.payment_installments_valido")
            .alias("parcelamento_valido"),

        F.col("p.payment_value")
            .alias("valor_pagamento"),

        F.to_date(
            "o.order_purchase_timestamp"
        ).alias("data_compra")
    )
)

(
    df_fPagamentos.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{gold_path}/fPagamentos")
)

print(f"✅ fPagamentos: {df_fPagamentos.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC fAVALIACOES <br>
# MAGIC GRÃO: 1 LINHA = 1 AVALIAÇÃO

# COMMAND ----------

df_fAvaliacoes = (
    df_reviews.alias("r")

    .join(
        df_orders.alias("o"),
        F.col("r.order_id") ==
        F.col("o.order_id"),
        "left"
    )

    .join(
        df_customers.alias("c"),
        F.col("o.customer_id") ==
        F.col("c.customer_id"),
        "left"
    )

    .select(
        F.col("r.review_id")
            .alias("id_avaliacao"),

        F.col("r.order_id")
            .alias("id_pedido"),

        F.col("c.customer_unique_id")
            .alias("sk_cliente"),

        F.col("o.order_status")
            .alias("status_pedido"),

        F.col("r.review_score")
            .alias("nota_avaliacao"),

        F.col("r.review_comment_title")
            .alias("titulo_avaliacao"),

        F.col("r.review_comment_message")
            .alias("comentario_avaliacao"),

        F.to_date(
            "r.review_creation_date"
        ).alias("data_avaliacao"),

        F.col("r.review_creation_date")
            .alias("timestamp_avaliacao"),

        F.col("r.review_answer_timestamp")
            .alias("timestamp_resposta")
    )

    .withColumn(
        "possui_comentario",
        F.when(
            F.col("comentario_avaliacao").isNull() |
            (F.trim(F.col("comentario_avaliacao")) == ""),
            False
        ).otherwise(True)
    )

    .withColumn(
        "possui_resposta",
        F.when(
            F.col("timestamp_resposta").isNotNull(),
            True
        ).otherwise(False)
    )

    .withColumn(
        "tempo_resposta_horas",
        F.when(
            F.col("timestamp_resposta").isNotNull(),
            (
                F.unix_timestamp(
                    "timestamp_resposta"
                )
                -
                F.unix_timestamp(
                    "timestamp_avaliacao"
                )
            ) / 3600
        )
    )

    .dropDuplicates(["id_avaliacao"])
)

(
    df_fAvaliacoes.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{gold_path}/fAvaliacoes")
)

print(f"✅ fAvaliacoes: {df_fAvaliacoes.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC fENTREGAS <br>
# MAGIC GRÃO: 1 LINHA = 1 PEDIDO

# COMMAND ----------

df_fEntregas = (
    df_orders.alias("o")

    .join(
        df_customers.alias("c"),
        F.col("o.customer_id") ==
        F.col("c.customer_id"),
        "left"
    )

    .select(
        F.col("o.order_id")
            .alias("id_pedido"),

        F.col("c.customer_unique_id")
            .alias("sk_cliente"),

        F.col("c.customer_zip_code_prefix")
            .alias("sk_cep_cliente"),

        F.col("o.order_status")
            .alias("status_pedido"),

        F.to_date(
            "o.order_purchase_timestamp"
        ).alias("data_compra"),

        F.to_date(
            "o.order_approved_at"
        ).alias("data_aprovacao"),

        F.to_date(
            "o.order_delivered_carrier_date"
        ).alias("data_envio"),

        F.to_date(
            "o.order_delivered_customer_date"
        ).alias("data_entrega"),

        F.to_date(
            "o.order_estimated_delivery_date"
        ).alias("data_entrega_estimada")
    )

    .withColumn(
        "dias_compra_aprovacao",
        F.datediff(
            "data_aprovacao",
            "data_compra"
        )
    )

    .withColumn(
        "dias_ate_envio",
        F.datediff(
            "data_envio",
            "data_compra"
        )
    )

    .withColumn(
        "dias_entrega",
        F.when(
            F.col("data_entrega").isNotNull(),
            F.datediff(
                "data_entrega",
                "data_compra"
            )
        )
    )

    .withColumn(
        "dias_atraso_entrega",
        F.when(
            F.col("data_entrega").isNotNull(),
            F.datediff(
                "data_entrega",
                "data_entrega_estimada"
            )
        )
    )

    .withColumn(
        "entrega_atrasada",
        F.when(
            F.col("dias_atraso_entrega") > 0,
            True
        )
        .when(
            F.col("data_entrega").isNotNull(),
            False
        )
    )
)

(
    df_fEntregas.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(f"{gold_path}/fEntregas")
)

print(f"✅ fEntregas: {df_fEntregas.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC VALIDAÇÃO FINAL DA GOLD

# COMMAND ----------

print("====================================================")
print("VALIDAÇÃO FINAL DA GOLD")
print("====================================================")


# COMMAND ----------

# MAGIC %md
# MAGIC DIMENSÕES

# COMMAND ----------

print(
    "dCliente duplicados:",
    df_dCliente
        .groupBy("sk_cliente")
        .count()
        .filter(F.col("count") > 1)
        .count()
)

print(
    "dProduto duplicados:",
    df_dProduto
        .groupBy("sk_produto")
        .count()
        .filter(F.col("count") > 1)
        .count()
)

print(
    "dVendedor duplicados:",
    df_dVendedor
        .groupBy("sk_vendedor")
        .count()
        .filter(F.col("count") > 1)
        .count()
)

print(
    "dLocalidade duplicados:",
    df_dLocalidade
        .groupBy("sk_cep")
        .count()
        .filter(F.col("count") > 1)
        .count()
)


# COMMAND ----------

# MAGIC %md
# MAGIC FATOS

# COMMAND ----------

print(
    "fPedidos duplicados:",
    df_fPedidos
        .groupBy("id_pedido")
        .count()
        .filter(F.col("count") > 1)
        .count()
)

print(
    "fVendas duplicados:",
    df_fVendas
        .groupBy(
            "id_pedido",
            "id_item_pedido"
        )
        .count()
        .filter(F.col("count") > 1)
        .count()
)

print(
    "fPagamentos duplicados:",
    df_fPagamentos
        .groupBy(
            "id_pedido",
            "sequencia_pagamento"
        )
        .count()
        .filter(F.col("count") > 1)
        .count()
)

print(
    "fAvaliacoes duplicados:",
    df_fAvaliacoes
        .groupBy("id_avaliacao")
        .count()
        .filter(F.col("count") > 1)
        .count()
)

print(
    "fEntregas duplicados:",
    df_fEntregas
        .groupBy("id_pedido")
        .count()
        .filter(F.col("count") > 1)
        .count()
)

print("====================================================")
print("✅ GOLD VALIDADA")
print("====================================================")

# COMMAND ----------

# DBTITLE 1,Silver load
# ============================================================
# 01 — IMPORTAÇÕES E CONFIGURAÇÃO
# ============================================================



from pyspark.sql import functions as F



CATALOGO = "olist_dev"
SCHEMA_BRONZE = "bronze"
SCHEMA_SILVER = "silver"



print("Origem:", f"{CATALOGO}.{SCHEMA_BRONZE}")
print("Destino:", f"{CATALOGO}.{SCHEMA_SILVER}")



display(
    spark.sql(
        "SELECT current_user() AS usuario, current_timestamp() AS data_execucao"
    )
)





# ============================================================
# 02 — FUNÇÕES AUXILIARES
# Mantidas as regras de limpeza do notebook original.
# A leitura agora usa a Bronze catalogada.
# A escrita materializa tabelas Delta no Unity Catalog.
# ============================================================



def read_bronze(tabela):
    return spark.table(
        f"{CATALOGO}.{SCHEMA_BRONZE}.{tabela}"
    )





def read_silver(tabela):
    return spark.table(
        f"{CATALOGO}.{SCHEMA_SILVER}.{tabela}"
    )





def clean_string(coluna):
    return F.trim(F.col(coluna).cast("string"))





def clean_upper(coluna):
    return F.upper(clean_string(coluna))





def clean_lower(coluna):
    return F.lower(clean_string(coluna))





def try_number(coluna, tipo):
    return F.expr(
        f"try_cast(trim(cast({coluna} as string)) as {tipo})"
    )





def try_timestamp(coluna):
    return F.expr(
        f"""
        try_to_timestamp(
            trim(cast({coluna} as string)),
            'yyyy-MM-dd HH:mm:ss'
        )
        """
    )





def clean_zip(coluna):
    return F.lpad(
        F.regexp_replace(
            clean_string(coluna),
            "[^0-9]",
            ""
        ),
        5,
        "0"
    )





def write_silver(df, tabela):
    destino = f"{CATALOGO}.{SCHEMA_SILVER}.{tabela}"



    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(destino)
    )



    print(f"Materializada: {destino}")





# ============================================================
# 03 — ORDERS
# Grão: uma linha por order_id.
# ============================================================



df_orders_raw = read_bronze("orders")



df_orders = (
    df_orders_raw
    .select(
        clean_string("order_id").alias("order_id"),
        clean_string("customer_id").alias("customer_id"),
        clean_lower("order_status").alias("order_status"),



        try_timestamp("order_purchase_timestamp")
            .alias("order_purchase_timestamp"),



        try_timestamp("order_approved_at")
            .alias("order_approved_at"),



        try_timestamp("order_delivered_carrier_date")
            .alias("order_delivered_carrier_date"),



        try_timestamp("order_delivered_customer_date")
            .alias("order_delivered_customer_date"),



        try_timestamp("order_estimated_delivery_date")
            .alias("order_estimated_delivery_date")
    )
    .filter(
        F.col("order_id").isNotNull() &
        F.col("customer_id").isNotNull()
    )
    .dropDuplicates(["order_id"])
)





# ============================================================
# 04 — ORDER ITEMS
# Grão: uma linha por order_id + order_item_id.
# ============================================================



df_items_raw = read_bronze("order_items")



df_items = (
    df_items_raw
    .select(
        clean_string("order_id").alias("order_id"),



        try_number("order_item_id", "int")
            .alias("order_item_id"),



        clean_string("product_id").alias("product_id"),
        clean_string("seller_id").alias("seller_id"),



        try_timestamp("shipping_limit_date")
            .alias("shipping_limit_date"),



        try_number("price", "double").alias("price"),



        try_number("freight_value", "double")
            .alias("freight_value")
    )
    .filter(
        F.col("order_id").isNotNull() &
        F.col("order_item_id").isNotNull() &
        F.col("product_id").isNotNull() &
        F.col("seller_id").isNotNull()
    )
    .dropDuplicates(["order_id", "order_item_id"])
)





# ============================================================
# 05 — PAYMENTS
# Origem Bronze: order_payments.
# Destino Silver: payments, conforme o notebook original.
# ============================================================



df_payments_raw = read_bronze("order_payments")



df_payments = (
    df_payments_raw
    .select(
        clean_string("order_id").alias("order_id"),



        try_number("payment_sequential", "int")
            .alias("payment_sequential"),



        clean_lower("payment_type").alias("payment_type"),



        try_number("payment_installments", "int")
            .alias("payment_installments"),



        try_number("payment_value", "double")
            .alias("payment_value")
    )
    .filter(
        F.col("order_id").isNotNull() &
        F.col("payment_sequential").isNotNull()
    )
    .dropDuplicates(["order_id", "payment_sequential"])
    .withColumn(
        "payment_installments_valido",
        F.when(
            F.col("payment_installments").isNull(),
            F.lit(False)
        )
        .when(
            F.col("payment_installments") >= 1,
            F.lit(True)
        )
        .otherwise(F.lit(False))
    )
)





# ============================================================
# 06 — CUSTOMERS
# Grão: uma linha por customer_id.
# customer_unique_id permanece disponível para analisar recorrência.
# ============================================================



df_customers_raw = read_bronze("customers")



df_customers = (
    df_customers_raw
    .select(
        clean_string("customer_id").alias("customer_id"),



        clean_string("customer_unique_id")
            .alias("customer_unique_id"),



        clean_zip("customer_zip_code_prefix")
            .alias("customer_zip_code_prefix"),



        clean_upper("customer_city").alias("customer_city"),
        clean_upper("customer_state").alias("customer_state")
    )
    .filter(
        F.col("customer_id").isNotNull() &
        F.col("customer_unique_id").isNotNull()
    )
    .dropDuplicates(["customer_id"])
)





# ============================================================
# 07 — PRODUCTS
# Mantida a correção dos nomes lenght para length na saída.
# ============================================================



df_products_raw = read_bronze("products")



df_products = (
    df_products_raw
    .select(
        clean_string("product_id").alias("product_id"),



        clean_lower("product_category_name")
            .alias("product_category_name"),



        try_number("product_name_lenght", "int")
            .alias("product_name_length"),



        try_number("product_description_lenght", "int")
            .alias("product_description_length"),



        try_number("product_photos_qty", "int")
            .alias("product_photos_qty"),



        try_number("product_weight_g", "double")
            .alias("product_weight_g"),



        try_number("product_length_cm", "double")
            .alias("product_length_cm"),



        try_number("product_height_cm", "double")
            .alias("product_height_cm"),



        try_number("product_width_cm", "double")
            .alias("product_width_cm")
    )
    .filter(F.col("product_id").isNotNull())
    .dropDuplicates(["product_id"])
)





# ============================================================
# 08 — SELLERS
# Grão: uma linha por seller_id.
# ============================================================



df_sellers_raw = read_bronze("sellers")



df_sellers = (
    df_sellers_raw
    .select(
        clean_string("seller_id").alias("seller_id"),



        clean_zip("seller_zip_code_prefix")
            .alias("seller_zip_code_prefix"),



        clean_upper("seller_city").alias("seller_city"),
        clean_upper("seller_state").alias("seller_state")
    )
    .filter(F.col("seller_id").isNotNull())
    .dropDuplicates(["seller_id"])
)





# ============================================================
# 09 — GEOLOCATION
# Remover duplicatas completas.
# Não deduplicar somente pelo CEP: vários pontos são preservados.
# ============================================================



df_geo_raw = read_bronze("geolocation")



df_geo = (
    df_geo_raw
    .select(
        clean_zip("geolocation_zip_code_prefix")
            .alias("geolocation_zip_code_prefix"),



        try_number("geolocation_lat", "double")
            .alias("latitude"),



        try_number("geolocation_lng", "double")
            .alias("longitude"),



        clean_upper("geolocation_city")
            .alias("geolocation_city"),



        clean_upper("geolocation_state")
            .alias("geolocation_state")
    )
    .filter(
        F.col("geolocation_zip_code_prefix").isNotNull()
    )
    .dropDuplicates()
)





# ============================================================
# 10 — CATEGORIES
# Origem Bronze: category_translation.
# Destino Silver: categories, conforme o notebook original.
# ============================================================



df_categories_raw = read_bronze("category_translation")



df_categories = (
    df_categories_raw
    .select(
        clean_lower("product_category_name")
            .alias("product_category_name"),



        clean_lower("product_category_name_english")
            .alias("product_category_name_english")
    )
    .filter(
        F.col("product_category_name").isNotNull()
    )
    .dropDuplicates(["product_category_name"])
)





# ============================================================
# 11 — REVIEWS
# Origem Bronze: order_reviews.
# Destino Silver: reviews, conforme o notebook original.
# Mantido trim dos comentários e deduplicação pela chave composta.
# ============================================================



df_reviews_raw = read_bronze("order_reviews")



df_reviews = (
    df_reviews_raw
    .select(
        clean_string("review_id").alias("review_id"),
        clean_string("order_id").alias("order_id"),



        try_number("review_score", "int")
            .alias("review_score"),



        clean_string("review_comment_title")
            .alias("review_comment_title"),



        clean_string("review_comment_message")
            .alias("review_comment_message"),



        try_timestamp("review_creation_date")
            .alias("review_creation_date"),



        try_timestamp("review_answer_timestamp")
            .alias("review_answer_timestamp")
    )
    .filter(
        F.col("review_id").isNotNull() &
        F.col("order_id").isNotNull()
    )
    .dropDuplicates(["review_id", "order_id"])
)





# ============================================================
# 12 — MATERIALIZAÇÃO DAS NOVE TABELAS SILVER
# ATENÇÃO: overwrite substitui dados das tabelas com os mesmos nomes.
# Não executar outra carga Silver ou o ADF simultaneamente.
# A Bronze não é alterada.
# ============================================================



spark.sql(
    f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{SCHEMA_SILVER}"
)



tabelas_silver = {
    "orders": df_orders,
    "order_items": df_items,
    "payments": df_payments,
    "customers": df_customers,
    "products": df_products,
    "sellers": df_sellers,
    "geolocation": df_geo,
    "categories": df_categories,
    "reviews": df_reviews
}



quantidades_preparadas = {
    tabela: df.count()
    for tabela, df in tabelas_silver.items()
}



for tabela, df in tabelas_silver.items():
    write_silver(df, tabela)



print("Materialização concluída.")





# ============================================================
# 13 — CONFERIR CONTAGENS E LISTAR AS TABELAS GRAVADAS
# ============================================================



resultado_contagens = []



for tabela, quantidade_preparada in quantidades_preparadas.items():
    quantidade_gravada = read_silver(tabela).count()



    resultado_contagens.append(
        (
            f"{CATALOGO}.{SCHEMA_SILVER}.{tabela}",
            quantidade_preparada,
            quantidade_gravada,
            quantidade_preparada == quantidade_gravada
        )
    )



display(
    spark.createDataFrame(
        resultado_contagens,
        """
        tabela STRING,
        quantidade_preparada LONG,
        quantidade_gravada LONG,
        contagem_confere BOOLEAN
        """
    ).orderBy("tabela")
)



display(
    spark.sql(
        f"SHOW TABLES IN {CATALOGO}.{SCHEMA_SILVER}"
    )
)





# ============================================================
# 14 — TESTAR CHAVES DUPLICADAS NAS TABELAS MATERIALIZADAS
# ============================================================



chaves_silver = {
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "payments": ["order_id", "payment_sequential"],
    "customers": ["customer_id"],
    "products": ["product_id"],
    "sellers": ["seller_id"],
    "categories": ["product_category_name"],
    "reviews": ["review_id", "order_id"]
}



resultado_duplicidades = []



for tabela, chaves in chaves_silver.items():
    quantidade = (
        read_silver(tabela)
        .groupBy(*chaves)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )



    resultado_duplicidades.append(
        (tabela, " + ".join(chaves), quantidade)
    )



df_geo_gravada = read_silver("geolocation")



duplicatas_geo = (
    df_geo_gravada
    .groupBy(*df_geo_gravada.columns)
    .count()
    .filter(F.col("count") > 1)
    .count()
)



resultado_duplicidades.append(
    ("geolocation", "Todas as colunas", duplicatas_geo)
)



display(
    spark.createDataFrame(
        resultado_duplicidades,
        """
        tabela STRING,
        chave STRING,
        grupos_duplicados LONG
        """
    ).orderBy("tabela")
)





# ============================================================
# 15 — TESTAR VALORES NULOS
# Os resultados são diagnósticos; não removem registros.
# ============================================================



campos_para_validar = {
    "orders": [
        "order_id",
        "customer_id",
        "order_purchase_timestamp"
    ],
    "order_items": [
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "price",
        "freight_value"
    ],
    "payments": [
        "order_id",
        "payment_sequential",
        "payment_type",
        "payment_value",
        "payment_installments"
    ],
    "customers": [
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state"
    ],
    "products": [
        "product_id",
        "product_category_name",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm"
    ],
    "sellers": [
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state"
    ],
    "geolocation": [
        "geolocation_zip_code_prefix",
        "latitude",
        "longitude"
    ],
    "categories": [
        "product_category_name",
        "product_category_name_english"
    ],
    "reviews": [
        "review_id",
        "order_id",
        "review_score",
        "review_creation_date"
    ]
}



resultado_nulos = []



for tabela, campos in campos_para_validar.items():
    df = read_silver(tabela)



    resumo = df.agg(
        *[
            F.coalesce(
                F.sum(
                    F.when(F.col(campo).isNull(), 1).otherwise(0)
                ),
                F.lit(0)
            ).alias(campo)
            for campo in campos
        ]
    ).first().asDict()



    for campo, quantidade in resumo.items():
        resultado_nulos.append(
            (tabela, campo, int(quantidade))
        )



display(
    spark.createDataFrame(
        resultado_nulos,
        """
        tabela STRING,
        coluna STRING,
        quantidade_nulos LONG
        """
    ).orderBy("tabela", "coluna")
)





# ============================================================
# 16 — TESTAR VALORES E INTERVALOS
# Mesmas verificações de negócio do notebook original.
# ============================================================



testes_valores = [
    (
        "order_items",
        "Preço negativo",
        F.col("price") < 0
    ),
    (
        "order_items",
        "Frete negativo",
        F.col("freight_value") < 0
    ),
    (
        "payments",
        "Valor negativo",
        F.col("payment_value") < 0
    ),
    (
        "payments",
        "Parcelas inválidas",
        ~F.col("payment_installments_valido")
    ),
    (
        "products",
        "Peso negativo",
        F.col("product_weight_g") < 0
    ),
    (
        "products",
        "Dimensões negativas",
        (F.col("product_length_cm") < 0) |
        (F.col("product_height_cm") < 0) |
        (F.col("product_width_cm") < 0)
    ),
    (
        "geolocation",
        "Latitude fora de -90 a 90",
        ~F.col("latitude").between(-90, 90)
    ),
    (
        "geolocation",
        "Longitude fora de -180 a 180",
        ~F.col("longitude").between(-180, 180)
    ),
    (
        "reviews",
        "Nota fora de 1 a 5",
        F.col("review_score").isNotNull() &
        ~F.col("review_score").between(1, 5)
    )
]



resultado_valores = []



for tabela, teste, condicao in testes_valores:
    quantidade = read_silver(tabela).filter(condicao).count()



    resultado_valores.append(
        (tabela, teste, quantidade)
    )



display(
    spark.createDataFrame(
        resultado_valores,
        """
        tabela STRING,
        teste STRING,
        quantidade LONG
        """
    ).orderBy("tabela", "teste")
)



display(
    read_silver("payments")
    .filter(F.col("payment_installments") < 1)
    .orderBy("order_id")
)





# ============================================================
# 17 — TESTAR INTEGRIDADE REFERENCIAL
# Apenas diagnóstico; não excluir linhas por falta de correspondência.
# ============================================================



relacionamentos = [
    ("order_items", "orders", "order_id"),
    ("order_items", "products", "product_id"),
    ("order_items", "sellers", "seller_id"),
    ("orders", "customers", "customer_id"),
    ("payments", "orders", "order_id"),
    ("reviews", "orders", "order_id")
]



resultado_referencial = []



for origem, destino, chave in relacionamentos:
    df_origem = read_silver(origem)



    df_destino = (
        read_silver(destino)
        .select(chave)
        .distinct()
    )



    quantidade = (
        df_origem
        .join(df_destino, chave, "left_anti")
        .count()
    )



    resultado_referencial.append(
        (origem, destino, chave, quantidade)
    )



products_sem_categoria = (
    read_silver("products")
    .filter(F.col("product_category_name").isNotNull())
    .join(
        read_silver("categories")
        .select("product_category_name")
        .distinct(),
        "product_category_name",
        "left_anti"
    )
    .count()
)



resultado_referencial.append(
    (
        "products",
        "categories",
        "product_category_name",
        products_sem_categoria
    )
)



display(
    spark.createDataFrame(
        resultado_referencial,
        """
        tabela_origem STRING,
        tabela_referencia STRING,
        chave STRING,
        linhas_sem_correspondencia LONG
        """
    )
)





# ============================================================
# 18 — CONFERIR CLIENTES, GEOLOCALIZAÇÃO E AMOSTRAS FINAIS
# ============================================================



df_customers_gravada = read_silver("customers")



print(
    "Clientes únicos:",
    df_customers_gravada
    .select("customer_unique_id")
    .distinct()
    .count()
)



df_customer_recurrencia = (
    df_customers_gravada
    .groupBy("customer_unique_id")
    .agg(
        F.countDistinct("customer_id").alias("qtd_customer_id")
    )
)



display(
    df_customer_recurrencia
    .groupBy("qtd_customer_id")
    .count()
    .orderBy("qtd_customer_id")
)



print(
    "Prefixos de CEP distintos:",
    read_silver("geolocation")
    .select("geolocation_zip_code_prefix")
    .distinct()
    .count()
)



display(
    read_silver("geolocation")
    .groupBy("geolocation_zip_code_prefix")
    .count()
    .orderBy(F.desc("count"))
    .limit(20)
)



for tabela in tabelas_silver:
    print("=" * 70)
    print(f"TABELA: {CATALOGO}.{SCHEMA_SILVER}.{tabela}")



    df = read_silver(tabela)



    df.printSchema()
    display(df.limit(5))



print("Materialização e testes da Silver concluídos.")

# COMMAND ----------

# DBTITLE 1,Gold UC - Configuração e leitura da Silver
# ============================================================
# GOLD (UNITY CATALOG) — CONFIGURAÇÃO E LEITURA DA SILVER
# Origem: olist_dev.silver | Destino: olist_dev.gold
# ============================================================

from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOGO = "olist_dev"
SCHEMA_SILVER = "silver"
SCHEMA_GOLD = "gold"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{SCHEMA_GOLD}")


def read_silver(tabela):
    return spark.table(f"{CATALOGO}.{SCHEMA_SILVER}.{tabela}")


def write_gold(df, tabela):
    destino = f"{CATALOGO}.{SCHEMA_GOLD}.{tabela}"
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(destino)
    )
    print(f"✅ {destino}: {spark.table(destino).count():,}")


df_orders = read_silver("orders")
df_items = read_silver("order_items")
df_payments = read_silver("payments")
df_reviews = read_silver("reviews")
df_customers = read_silver("customers")
df_products = read_silver("products")
df_sellers = read_silver("sellers")
df_geo = read_silver("geolocation")
df_categories = read_silver("categories")

print(f"Origem: {CATALOGO}.{SCHEMA_SILVER} | Destino: {CATALOGO}.{SCHEMA_GOLD}")

# COMMAND ----------

# DBTITLE 1,Gold UC - Dimensões
# ============================================================
# DIMENSÕES
# ============================================================

# dCliente — 1 linha = 1 cliente real (customer_unique_id)
window_cliente = Window.partitionBy("customer_unique_id").orderBy(F.col("customer_id").asc())

df_dCliente = (
    df_customers
    .withColumn("rn", F.row_number().over(window_cliente))
    .withColumn("qtd_customer_ids", F.count("customer_id").over(Window.partitionBy("customer_unique_id")))
    .filter(F.col("rn") == 1)
    .select(
        F.col("customer_unique_id").alias("sk_cliente"),
        F.col("customer_zip_code_prefix").alias("sk_cep_cliente"),
        F.col("customer_city").alias("cidade_cliente"),
        F.col("customer_state").alias("uf_cliente"),
        F.col("qtd_customer_ids")
    )
)

# dProduto — 1 linha = 1 produto
df_dProduto = (
    df_products.alias("p")
    .join(
        df_categories.alias("c"),
        F.col("p.product_category_name") == F.col("c.product_category_name"),
        "left"
    )
    .select(
        F.col("p.product_id").alias("sk_produto"),
        F.coalesce(
            F.col("c.product_category_name_english"),
            F.col("p.product_category_name"),
            F.lit("sem_categoria")
        ).alias("categoria_produto"),
        F.col("p.product_category_name").alias("categoria_produto_original"),
        F.when(F.col("c.product_category_name_english").isNotNull(), F.lit("Traduzida"))
         .when(F.col("p.product_category_name").isNotNull(), F.lit("Sem tradução"))
         .otherwise(F.lit("Sem categoria"))
         .alias("status_categoria"),
        F.col("p.product_name_length"),
        F.col("p.product_description_length"),
        F.col("p.product_photos_qty"),
        F.col("p.product_weight_g"),
        (F.col("p.product_weight_g") / 1000).alias("product_weight_kg"),
        F.col("p.product_length_cm"),
        F.col("p.product_height_cm"),
        F.col("p.product_width_cm"),
        (F.col("p.product_length_cm") * F.col("p.product_height_cm") * F.col("p.product_width_cm")).alias("volume_cm3")
    )
    .dropDuplicates(["sk_produto"])
)

# dVendedor — 1 linha = 1 vendedor
df_dVendedor = (
    df_sellers
    .select(
        F.col("seller_id").alias("sk_vendedor"),
        F.col("seller_zip_code_prefix").alias("sk_cep_vendedor"),
        F.col("seller_city").alias("cidade_vendedor"),
        F.col("seller_state").alias("uf_vendedor")
    )
    .dropDuplicates(["sk_vendedor"])
)

# dLocalidade — 1 linha = 1 prefixo de CEP
df_dLocalidade = (
    df_geo
    .groupBy("geolocation_zip_code_prefix")
    .agg(
        F.avg("latitude").alias("latitude"),
        F.avg("longitude").alias("longitude"),
        F.first("geolocation_city", ignorenulls=True).alias("cidade"),
        F.first("geolocation_state", ignorenulls=True).alias("uf"),
        F.count("*").alias("qtd_registros_geo")
    )
    .select(
        F.col("geolocation_zip_code_prefix").alias("sk_cep"),
        "latitude", "longitude", "cidade", "uf", "qtd_registros_geo"
    )
)

# dCalendario — 1 linha = 1 dia (entre a menor e a maior data dos pedidos)
colunas_data = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date"
]

limites = df_orders.select(
    F.least(*[F.min(F.to_date(c)) for c in colunas_data]).alias("data_min"),
    F.greatest(*[F.max(F.to_date(c)) for c in colunas_data]).alias("data_max")
)

nomes_mes = F.create_map(*[x for i, m in enumerate(
    ["Janeiro", "Fevereiro", "Março", "Abril", "Maio", "Junho",
     "Julho", "Agosto", "Setembro", "Outubro", "Novembro", "Dezembro"], start=1
) for x in (F.lit(i), F.lit(m))])

nomes_dia = F.create_map(*[x for i, d in enumerate(
    ["Segunda-feira", "Terça-feira", "Quarta-feira", "Quinta-feira",
     "Sexta-feira", "Sábado", "Domingo"], start=1
) for x in (F.lit(i), F.lit(d))])

df_dCalendario = (
    limites
    .select(F.explode(F.sequence("data_min", "data_max", F.expr("interval 1 day"))).alias("data"))
    .withColumn("dia_semana", F.weekday("data") + 1)  # 1 = Segunda ... 7 = Domingo
    .select(
        "data",
        F.date_format("data", "yyyyMMdd").cast("int").alias("sk_data"),
        F.year("data").alias("ano"),
        F.month("data").alias("mes"),
        nomes_mes[F.month("data")].alias("nome_mes"),
        F.dayofmonth("data").alias("dia"),
        F.weekofyear("data").alias("semana_ano"),
        F.quarter("data").alias("trimestre"),
        F.date_format("data", "yyyy-MM").alias("ano_mes"),
        "dia_semana",
        nomes_dia[F.col("dia_semana")].alias("nome_dia_semana"),
        F.col("dia_semana").isin(6, 7).alias("fim_de_semana")
    )
)

for nome, df in {
    "dCliente": df_dCliente,
    "dProduto": df_dProduto,
    "dVendedor": df_dVendedor,
    "dLocalidade": df_dLocalidade,
    "dCalendario": df_dCalendario
}.items():
    write_gold(df, nome)

# COMMAND ----------

# DBTITLE 1,Gold UC - Fatos
# ============================================================
# FATOS
# ============================================================

# Agregações auxiliares por pedido
df_items_pedido = (
    df_items.groupBy("order_id").agg(
        F.count("*").alias("qtd_itens"),
        F.sum("price").alias("valor_produtos"),
        F.sum("freight_value").alias("valor_frete")
    )
)

df_payments_pedido = (
    df_payments.groupBy("order_id").agg(
        F.sum("payment_value").alias("valor_pago"),
        F.count("*").alias("qtd_pagamentos"),
        F.max("payment_installments").alias("maior_numero_parcelas")
    )
)

# Pedido + cliente (base comum das fatos)
df_pedido_cliente = (
    df_orders.alias("o")
    .join(df_customers.alias("c"), F.col("o.customer_id") == F.col("c.customer_id"), "left")
    .select(
        F.col("o.order_id").alias("id_pedido"),
        F.col("c.customer_unique_id").alias("sk_cliente"),
        F.col("c.customer_zip_code_prefix").alias("sk_cep_cliente"),
        F.col("o.order_status").alias("status_pedido"),
        F.to_date("o.order_purchase_timestamp").alias("data_compra"),
        F.to_date("o.order_approved_at").alias("data_aprovacao"),
        F.to_date("o.order_delivered_carrier_date").alias("data_envio"),
        F.to_date("o.order_delivered_customer_date").alias("data_entrega"),
        F.to_date("o.order_estimated_delivery_date").alias("data_entrega_estimada")
    )
)

# fPedidos — 1 linha = 1 pedido
df_fPedidos = (
    df_pedido_cliente.alias("pc")
    .join(df_items_pedido.alias("i"), F.col("pc.id_pedido") == F.col("i.order_id"), "left")
    .join(df_payments_pedido.alias("p"), F.col("pc.id_pedido") == F.col("p.order_id"), "left")
    .select(
        "pc.*",
        F.coalesce(F.col("i.qtd_itens"), F.lit(0)).alias("qtd_itens"),
        F.coalesce(F.col("i.valor_produtos"), F.lit(0.0)).alias("valor_produtos"),
        F.coalesce(F.col("i.valor_frete"), F.lit(0.0)).alias("valor_frete"),
        F.coalesce(F.col("p.valor_pago"), F.lit(0.0)).alias("valor_pago"),
        F.coalesce(F.col("p.qtd_pagamentos"), F.lit(0)).alias("qtd_pagamentos"),
        F.coalesce(F.col("p.maior_numero_parcelas"), F.lit(0)).alias("maior_numero_parcelas")
    )
    .withColumn("valor_total", F.col("valor_produtos") + F.col("valor_frete"))
    .withColumn("pagamento_divergente", F.abs(F.col("valor_pago") - F.col("valor_total")) > F.lit(0.01))
)

# fVendas — 1 linha = 1 item de pedido
df_fVendas = (
    df_items.alias("i")
    .join(df_pedido_cliente.alias("pc"), F.col("i.order_id") == F.col("pc.id_pedido"), "inner")
    .select(
        F.col("i.order_id").alias("id_pedido"),
        F.col("i.order_item_id").alias("id_item_pedido"),
        F.col("pc.sk_cliente"),
        F.col("i.product_id").alias("sk_produto"),
        F.col("i.seller_id").alias("sk_vendedor"),
        F.col("pc.sk_cep_cliente"),
        F.col("pc.status_pedido"),
        F.col("pc.data_compra"),
        F.col("pc.data_aprovacao"),
        F.col("pc.data_entrega"),
        F.col("pc.data_entrega_estimada"),
        F.col("i.shipping_limit_date").alias("data_limite_envio"),
        F.col("i.price").alias("valor_produto"),
        F.col("i.freight_value").alias("valor_frete")
    )
    .withColumn("valor_total_item", F.col("valor_produto") + F.col("valor_frete"))
)

# fPagamentos — 1 linha = 1 registro de pagamento
df_fPagamentos = (
    df_payments.alias("p")
    .join(df_pedido_cliente.alias("pc"), F.col("p.order_id") == F.col("pc.id_pedido"), "left")
    .select(
        F.col("p.order_id").alias("id_pedido"),
        F.col("p.payment_sequential").alias("sequencia_pagamento"),
        F.col("pc.sk_cliente"),
        F.col("p.payment_type").alias("tipo_pagamento"),
        F.col("p.payment_installments").alias("qtd_parcelas"),
        F.col("p.payment_installments_valido").alias("parcelamento_valido"),
        F.col("p.payment_value").alias("valor_pagamento"),
        F.col("pc.data_compra")
    )
)

# fAvaliacoes — 1 linha = 1 avaliação
df_fAvaliacoes = (
    df_reviews.alias("r")
    .join(df_pedido_cliente.alias("pc"), F.col("r.order_id") == F.col("pc.id_pedido"), "left")
    .select(
        F.col("r.review_id").alias("id_avaliacao"),
        F.col("r.order_id").alias("id_pedido"),
        F.col("pc.sk_cliente"),
        F.col("pc.status_pedido"),
        F.col("r.review_score").alias("nota_avaliacao"),
        F.col("r.review_comment_title").alias("titulo_avaliacao"),
        F.col("r.review_comment_message").alias("comentario_avaliacao"),
        F.to_date("r.review_creation_date").alias("data_avaliacao"),
        F.col("r.review_creation_date").alias("timestamp_avaliacao"),
        F.col("r.review_answer_timestamp").alias("timestamp_resposta")
    )
    .withColumn(
        "possui_comentario",
        F.coalesce(F.trim(F.col("comentario_avaliacao")) != "", F.lit(False))
    )
    .withColumn("possui_resposta", F.col("timestamp_resposta").isNotNull())
    .withColumn(
        "tempo_resposta_horas",
        (F.unix_timestamp("timestamp_resposta") - F.unix_timestamp("timestamp_avaliacao")) / 3600
    )
    .dropDuplicates(["id_avaliacao"])
)

# fEntregas — 1 linha = 1 pedido
df_fEntregas = (
    df_pedido_cliente
    .withColumn("dias_compra_aprovacao", F.datediff("data_aprovacao", "data_compra"))
    .withColumn("dias_ate_envio", F.datediff("data_envio", "data_compra"))
    .withColumn("dias_entrega", F.datediff("data_entrega", "data_compra"))
    .withColumn("dias_atraso_entrega", F.datediff("data_entrega", "data_entrega_estimada"))
    .withColumn(
        "entrega_atrasada",
        F.when(F.col("dias_atraso_entrega") > 0, True)
         .when(F.col("data_entrega").isNotNull(), False)
    )
)

for nome, df in {
    "fPedidos": df_fPedidos,
    "fVendas": df_fVendas,
    "fPagamentos": df_fPagamentos,
    "fAvaliacoes": df_fAvaliacoes,
    "fEntregas": df_fEntregas
}.items():
    write_gold(df, nome)

# COMMAND ----------

# DBTITLE 1,Gold UC - Validação
# ============================================================
# VALIDAÇÃO DA GOLD (lendo as tabelas gravadas)
# ============================================================

chaves_gold = {
    "dCliente": ["sk_cliente"],
    "dProduto": ["sk_produto"],
    "dVendedor": ["sk_vendedor"],
    "dLocalidade": ["sk_cep"],
    "dCalendario": ["sk_data"],
    "fPedidos": ["id_pedido"],
    "fVendas": ["id_pedido", "id_item_pedido"],
    "fPagamentos": ["id_pedido", "sequencia_pagamento"],
    "fAvaliacoes": ["id_avaliacao"],
    "fEntregas": ["id_pedido"]
}

resultado = []
for tabela, chave in chaves_gold.items():
    df = spark.table(f"{CATALOGO}.{SCHEMA_GOLD}.{tabela}")
    duplicados = df.groupBy(*chave).count().filter(F.col("count") > 1).count()
    resultado.append((tabela, " + ".join(chave), df.count(), duplicados))

display(
    spark.createDataFrame(
        resultado,
        "tabela STRING, chave STRING, linhas LONG, chaves_duplicadas LONG"
    )
)

display(spark.sql(f"SHOW TABLES IN {CATALOGO}.{SCHEMA_GOLD}"))
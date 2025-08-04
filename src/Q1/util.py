from pyspark.sql.types import StructType, StructField, IntegerType, StringType
from pyspark.sql.functions import collect_set

def create_dataframes(spark):
    purchase_schema = StructType([
        StructField("customer", IntegerType(), True),
        StructField("product_model", StringType(), True)
    ])

    product_schema = StructType([
        StructField("product_model", StringType(), True)
    ])

    purchase_data = [
        (1, "iphone13"), (1, "dell i5 core"),
        (2, "iphone13"), (2, "dell i5 core"),
        (3, "iphone13"), (3, "dell i5 core"),
        (1, "dell i3 core"), (1, "hp i5 core"),
        (1, "iphone14"), (3, "iphone14"),
        (4, "iphone13")
    ]

    product_data = [
        ("iphone13",), ("dell i5 core",), ("dell i3 core",),
        ("hp i5 core",), ("iphone14",)
    ]

    purchase_df = spark.createDataFrame(purchase_data, purchase_schema)
    product_df = spark.createDataFrame(product_data, product_schema)

    return purchase_df, product_df

def only_iphone13(df):
    grouped = df.groupBy("customer").agg(collect_set("product_model").alias("products"))
    return grouped.filter(grouped.products == ["iphone13"])

def upgraded_customers(df):
    grouped = df.groupBy("customer").agg(collect_set("product_model").alias("products"))
    return grouped.filter(
        (grouped.products.contains("iphone13")) & (grouped.products.contains("iphone14"))
    )

def bought_all(df, product_df):
    product_list = [row.product_model for row in product_df.collect()]
    grouped = df.groupBy("customer").agg(collect_set("product_model").alias("products"))
    return grouped.filter(grouped.products == product_list)

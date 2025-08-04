from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

def create_df(spark):
    schema = StructType([StructField("card_number", StringType(), True)])
    data = [
        ("1234567891234567",),
        ("5678912345671234",),
        ("9123456712345678",),
        ("1234567812341122",),
        ("1234567812341342",)
    ]
    df = spark.createDataFrame(data, schema)
    return df

def check_parts(df):
    return df.rdd.getNumPartitions()

def make_5(df):
    return df.repartition(5)

def make_1(df):
    return df.coalesce(1)

def mask(df):
    def hide(card):
        return "*" * 12 + card[-4:]
    hide_udf = udf(hide, StringType())
    return df.withColumn("masked_card_number", hide_udf(df.card_number))

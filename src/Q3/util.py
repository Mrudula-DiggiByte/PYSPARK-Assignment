from pyspark.sql.types import StructType, StructField, IntegerType, StringType
from pyspark.sql.functions import col, to_date, current_date, datediff

def make_df(spark):
    data = [
        (1, 101, 'login', '2023-09-05 08:30:00'),
        (2, 102, 'click', '2023-09-06 12:45:00'),
        (3, 101, 'click', '2023-09-07 14:15:00'),
        (4, 103, 'login', '2023-09-08 09:00:00'),
        (5, 102, 'logout', '2023-09-09 17:30:00'),
        (6, 101, 'click', '2023-09-10 11:20:00'),
        (7, 103, 'click', '2023-09-11 10:15:00'),
        (8, 102, 'click', '2023-09-12 13:10:00')
    ]

    schema = StructType([
        StructField("log id", IntegerType(), True),
        StructField("user$id", IntegerType(), True),
        StructField("action", StringType(), True),
        StructField("timestamp", StringType(), True)
    ])

    df = spark.createDataFrame(data, schema)
    return df

def rename_cols(df):
    df = df.withColumnRenamed("log id", "log_id")
    df = df.withColumnRenamed("user$id", "user_id")
    df = df.withColumnRenamed("action", "user_activity")
    df = df.withColumnRenamed("timestamp", "time_stamp")
    return df

def recent(df):
    df = df.withColumn("log_date", to_date("time_stamp"))
    df = df.filter(datediff(current_date(), col("log_date")) <= 7)
    return df.groupBy("user_id").count()

def add_login_date(df):
    return df.withColumn("login_date", to_date("time_stamp"))

def write_csv(df):
    df.write.option("header", True).mode("overwrite").csv("output_csv")

def write_table(df):
    df.write.mode("overwrite").saveAsTable("user.login_details")

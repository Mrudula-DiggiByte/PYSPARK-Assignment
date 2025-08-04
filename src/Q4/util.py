from pyspark.sql.functions import col, explode, explode_outer, posexplode
from pyspark.sql.functions import current_date, year, month, dayofmonth

def read_json(spark, path):
    return spark.read.option("multiline", True).json(path)

def flatten(df):
    flat = df.select(
        col("id"),
        col("properties.name").alias("company_name"),
        col("properties.storeSize").alias("store_size"),
        explode("employees").alias("emp")
    ).select(
        col("id"),
        col("company_name"),
        col("store_size"),
        col("emp.empId").alias("emp_id"),
        col("emp.empName").alias("emp_name")
    )
    return flat

def compare_counts(df, flat_df):
    print("original:", df.count())
    print("flattened:", flat_df.count())

def show_explodes(df):
    e1 = df.select(col("id"), explode("employees").alias("emp"))
    e2 = df.select(col("id"), explode_outer("employees").alias("emp"))
    e3 = df.select(col("id"), posexplode("employees").alias("pos", "emp"))
    e1.show()
    e2.show()
    e3.show()

def filter_id(df):
    return df.filter(col("id") == 1)

def to_snake(df):
    for c in df.columns:
        new = ""
        for ch in c:
            if ch.isupper():
                new += "_" + ch.lower()
            else:
                new += ch
        df = df.withColumnRenamed(c, new)
    return df

def add_date(df):
    return df.withColumn("load_date", current_date())

def add_parts(df):
    df = df.withColumn("year", year("load_date"))
    df = df.withColumn("month", month("load_date"))
    df = df.withColumn("day", dayofmonth("load_date"))
    return df

def write_table(df):
    df.write.mode("overwrite") \
        .format("json") \
        .partitionBy("year", "month", "day") \
        .option("path", "output/employee_details") \
        .saveAsTable("employee.employee_details")

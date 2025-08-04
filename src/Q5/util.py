from pyspark.sql.types import StructType, StructField, IntegerType, StringType
from pyspark.sql.functions import col, lower, current_date

def make_dfs(spark):
    emp_schema = StructType([
        StructField("employee_id", IntegerType(), True),
        StructField("employee_name", StringType(), True),
        StructField("department", StringType(), True),
        StructField("State", StringType(), True),
        StructField("salary", IntegerType(), True),
        StructField("Age", IntegerType(), True)
    ])

    dept_schema = StructType([
        StructField("dept_id", StringType(), True),
        StructField("dept_name", StringType(), True)
    ])

    country_schema = StructType([
        StructField("country_code", StringType(), True),
        StructField("country_name", StringType(), True)
    ])

    emp_data = [
        (11,"james","D101","ny",9000,34),
        (12,"michel","D101","ny",8900,32),
        (13,"robert","D102","ca",7900,29),
        (14,"scott","D103","ca",8000,36),
        (15,"jen","D102","ny",9500,38),
        (16,"jeff","D103","uk",9100,35),
        (17,"maria","D101","ny",7900,40)
    ]

    dept_data = [
        ("D101","sales"),
        ("D102","finance"),
        ("D103","marketing"),
        ("D104","hr"),
        ("D105","support")
    ]

    country_data = [
        ("ny","newyork"),
        ("ca","California"),
        ("uk","Russia")
    ]

    emp = spark.createDataFrame(emp_data, emp_schema)
    dept = spark.createDataFrame(dept_data, dept_schema)
    country = spark.createDataFrame(country_data, country_schema)

    return emp, dept, country

def avg_salary(df):
    return df.groupBy("department").avg("salary")

def emp_m(df, dept):
    return df.filter(col("employee_name").startswith("m")) \
             .join(dept, df.department == dept.dept_id) \
             .select("employee_name", "dept_name")

def bonus(df):
    return df.withColumn("bonus", col("salary") * 2)

def reorder(df):
    return df.select("employee_id", "employee_name", "salary", "State", "Age", "department")

def join_all(df, dept):
    inner = df.join(dept, df.department == dept.dept_id, "inner")
    left = df.join(dept, df.department == dept.dept_id, "left")
    right = df.join(dept, df.department == dept.dept_id, "right")
    return inner, left, right

def replace_state(df, country):
    df = df.join(country, df.State == country.country_code, "left")
    df = df.drop("State").withColumnRenamed("country_name", "State")
    return df

def lower_cols(df):
    for c in df.columns:
        df = df.withColumnRenamed(c, c.lower())
    return df

def add_date(df):
    return df.withColumn("load_date", current_date())

def write_csv(df):
    df.write.option("header", True).mode("overwrite").option("path", "csv_table").format("csv").saveAsTable("company.emp_csv")

def write_parquet(df):
    df.write.option("path", "parquet_table").mode("overwrite").format("parquet").saveAsTable("company.emp_parquet")

from pyspark.sql import SparkSession
import util

spark = SparkSession.builder.appName("Q3").enableHiveSupport().getOrCreate()

df = util.make_df(spark)
df = util.rename_cols(df)

latest = util.recent(df)
latest.show()

df = util.add_login_date(df)
df.show()

util.write_csv(df)

spark.sql("CREATE DATABASE IF NOT EXISTS user")
util.write_table(df)

spark.stop()

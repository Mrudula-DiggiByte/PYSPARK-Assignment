from pyspark.sql import SparkSession
import util

spark = SparkSession.builder.appName("Q4").enableHiveSupport().getOrCreate()

df = util.read_json(spark, "data/nested_json_file.json")

flat = util.flatten(df)
util.compare_counts(df, flat)
util.show_explodes(df)

filt = util.filter_id(flat)
filt = util.to_snake(filt)
filt = util.add_date(filt)
filt = util.add_parts(filt)

spark.sql("CREATE DATABASE IF NOT EXISTS employee")
util.write_table(filt)

spark.stop()

from pyspark.sql import SparkSession
import util

spark = SparkSession.builder.appName("Q2").getOrCreate()

df = util.create_df(spark)

print("original:", util.check_parts(df))

df = util.make_5(df)
print("after repartition:", util.check_parts(df))

df = util.make_1(df)
print("after coalesce:", util.check_parts(df))

df = util.mask(df)
df.select("card_number", "masked_card_number").show()

spark.stop()

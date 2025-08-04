from pyspark.sql import SparkSession
import util

spark = SparkSession.builder.appName("Q1Driver").getOrCreate()

purchase_df, product_df = util.create_dataframes(spark)

df1 = util.only_iphone13(purchase_df)
df1.show()

df2 = util.upgraded_customers(purchase_df)
df2.show()

df3 = util.bought_all(purchase_df, product_df)
df3.show()

spark.stop()

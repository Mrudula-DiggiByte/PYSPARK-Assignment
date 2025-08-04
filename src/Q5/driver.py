from pyspark.sql import SparkSession
import util

spark = SparkSession.builder.appName("Q5").enableHiveSupport().getOrCreate()

emp, dept, country = util.make_dfs(spark)

util.avg_salary(emp).show()
util.emp_m(emp, dept).show()

emp = util.bonus(emp)
emp = util.reorder(emp)

i, l, r = util.join_all(emp, dept)
i.show()
l.show()
r.show()

emp = util.replace_state(emp, country)
emp = util.lower_cols(emp)
emp = util.add_date(emp)

spark.sql("CREATE DATABASE IF NOT EXISTS company")
util.write_csv(emp)
util.write_parquet(emp)

spark.stop()

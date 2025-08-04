import unittest
from pyspark.sql import SparkSession
from Q5 import util

class TestQ5(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.appName("TestQ5").enableHiveSupport().getOrCreate()
        cls.emp, cls.dept, cls.country = util.make_dfs(cls.spark)

    def test_create_data(self):
        self.assertEqual(self.emp.count(), 7)
        self.assertEqual(self.dept.count(), 5)
        self.assertEqual(self.country.count(), 3)

    def test_avg_salary(self):
        df = util.avg_salary(self.emp)
        self.assertIn("avg(salary)", df.columns)

    def test_filter_name_m(self):
        df = util.emp_m(self.emp, self.dept)
        self.assertIn("employee_name", df.columns)

    def test_bonus_column(self):
        df = util.bonus(self.emp)
        self.assertIn("bonus", df.columns)

    def test_reorder_columns(self):
        df = util.reorder(self.emp)
        expected = ["employee_id", "employee_name", "salary", "State", "Age", "department"]
        self.assertEqual(df.columns, expected)

    def test_joins(self):
        inner, left, right = util.join_all(self.emp, self.dept)
        self.assertTrue(inner.count() > 0)
        self.assertTrue(left.count() >= inner.count())
        self.assertTrue(right.count() >= inner.count())

    def test_replace_state(self):
        df = util.replace_state(self.emp, self.country)
        self.assertIn("State", df.columns)

    def test_lower_cols(self):
        df = util.replace_state(self.emp, self.country)
        df2 = util.lower_cols(df)
        for col in df2.columns:
            self.assertEqual(col, col.lower())

    def test_add_date(self):
        df = util.add_date(self.emp)
        self.assertIn("load_date", df.columns)

    def test_write_tables(self):
        try:
            spark.sql("CREATE DATABASE IF NOT EXISTS company")
            util.write_csv(self.emp)
            util.write_parquet(self.emp)
            result = True
        except:
            result = False
        self.assertTrue(result)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

if __name__ == "__main__":
    unittest.main()

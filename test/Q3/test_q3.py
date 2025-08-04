import unittest
from pyspark.sql import SparkSession
from Q3 import util

class TestQ3(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.appName("TestQ3").enableHiveSupport().getOrCreate()
        cls.df = util.make_df(cls.spark)

    def test_create_df(self):
        self.assertEqual(self.df.count(), 8)
        self.assertIn("log id", self.df.columns)

    def test_rename_columns(self):
        df2 = util.rename_cols(self.df)
        self.assertIn("log_id", df2.columns)
        self.assertIn("user_activity", df2.columns)

    def test_recent_filter(self):
        df2 = util.rename_cols(self.df)
        df3 = util.recent(df2)
        self.assertIn("user_id", df3.columns)

    def test_add_login_date(self):
        df2 = util.rename_cols(self.df)
        df3 = util.add_login_date(df2)
        self.assertIn("login_date", df3.columns)

    def test_write_csv(self):
        try:
            util.write_csv(self.df)
            result = True
        except:
            result = False
        self.assertTrue(result)

    def test_write_table(self):
        try:
            util.write_table(self.df)
            result = True
        except:
            result = False
        self.assertTrue(result)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

if __name__ == "__main__":
    unittest.main()

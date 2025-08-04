import unittest
from pyspark.sql import SparkSession
from Q1 import util
class TestQ1(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.appName("TestQ1").getOrCreate()
        cls.purchase_df, cls.product_df = util.create_dataframes(cls.spark)

    def test_only_iphone13(self):
        df = util.only_iphone13(self.purchase_df)
        self.assertTrue("products" in df.columns)

    def test_upgrade(self):
        df = util.upgraded_customers(self.purchase_df)
        self.assertIn("customer", df.columns)

    def test_bought_all(self):
        df = util.bought_all(self.purchase_df, self.product_df)
        self.assertIn("products", df.columns)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

if __name__ == '__main__':
    unittest.main()

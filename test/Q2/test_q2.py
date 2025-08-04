import unittest
from pyspark.sql import SparkSession
from Q2 import util

class TestQ2(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.appName("TestQ2").getOrCreate()
        cls.df = util.create_df(cls.spark)

    def test_create_df(self):
        self.assertEqual(self.df.count(), 5)
        self.assertIn("card_number", self.df.columns)

    def test_partition_check(self):
        count = util.check_parts(self.df)
        self.assertTrue(count > 0)

    def test_repartition(self):
        df_re = util.make_5(self.df)
        self.assertEqual(util.check_parts(df_re), 5)

    def test_coalesce(self):
        df_co = util.make_1(self.df)
        self.assertEqual(util.check_parts(df_co), 1)

    def test_masking(self):
        df_mask = util.mask(self.df)
        self.assertIn("masked_card_number", df_mask.columns)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

if __name__ == '__main__':
    unittest.main()

import unittest
from pyspark.sql import SparkSession
from Q4 import util

class TestQ4(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.appName("TestQ4").enableHiveSupport().getOrCreate()
        cls.df = util.read_json(cls.spark, "data/nested_json_file.json")
        cls.flat = util.flatten(cls.df)

    def test_read_json(self):
        self.assertTrue(self.df.count() > 0)
        self.assertIn("properties", self.df.columns)

    def test_flatten(self):
        self.assertEqual(self.flat.count(), 3)
        self.assertIn("emp_id", self.flat.columns)

    def test_explodes(self):
        try:
            util.show_explodes(self.df)
            worked = True
        except:
            worked = False
        self.assertTrue(worked)

    def test_filter_id(self):
        f = util.filter_id(self.flat)
        self.assertTrue(f.count() >= 0)

    def test_snake_case(self):
        f = util.filter_id(self.flat)
        renamed = util.to_snake(f)
        for col in renamed.columns:
            self.assertFalse(any(c.isupper() for c in col))

    def test_add_dates(self):
        df = util.add_date(self.flat)
        df = util.add_parts(df)
        self.assertIn("load_date", df.columns)
        self.assertIn("year", df.columns)
        self.assertIn("month", df.columns)
        self.assertIn("day", df.columns)

    def test_write_table(self):
        try:
            df = util.add_date(self.flat)
            df = util.add_parts(df)
            util.write_table(df)
            ok = True
        except:
            ok = False
        self.assertTrue(ok)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

if __name__ == "__main__":
    unittest.main()

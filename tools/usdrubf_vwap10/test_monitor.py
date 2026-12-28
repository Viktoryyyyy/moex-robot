import unittest
import pandas as pd
from monitor import daily, observe


class Test(unittest.TestCase):
    def data(self):
        rows = []
        for dt in pd.bdate_range("2025-01-01", periods=45):
            rows.append([str(dt.date()), "23:50:00", "USDRUBF", 101., 99., 100., 100., 10])
        return pd.DataFrame(rows, columns="tradedate tradetime secid pr_high pr_low pr_close pr_vwap vol".split())

    def test_cross_and_return(self):
        b = self.data()
        for side in (-1, 1):
            price = 100 + 10*side
            b.iloc[-2, 3:7] = [price+1, price-1, price, price]
            r = observe(daily(b, b.tradedate.iloc[-2]))
            self.assertEqual(r["thresholds_today"], [2.5, 3.0])
            self.assertEqual(r["episodes"][0]["status"], "watch")
            self.assertEqual(r["vwap10"], 100+side)
            r = observe(daily(b, b.tradedate.iloc[-1]))
            self.assertEqual(r["thresholds_today"], [])
            self.assertEqual(r["episodes"][0]["status"], "returned")

    def test_reject_duplicates(self):
        b = self.data()
        with self.assertRaises(ValueError):
            daily(pd.concat([b,b]), "2026-01-01")

    def test_volume(self):
        b = self.data()
        b.iloc[-1, 3:] = [111, 109, 110, 110, 90]
        r = observe(daily(b, "2026-01-01"))
        self.assertEqual(r["vwap10"], 105)


if __name__ == "__main__":
    unittest.main()

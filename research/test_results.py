"""Regression tests for the archived results. Run after both scripts."""
import json
import unittest
from pathlib import Path
import pandas as pd


class Results(unittest.TestCase):
    def test_panel(self):
        df = pd.read_csv('results/annual.csv')
        self.assertEqual(set(df.year), set(range(2005,2026)))
        self.assertEqual(len(df.drop_duplicates(['year','model'])),105)
        self.assertTrue((df.groupby('model').size()==21).all())

    def test_benchmarks(self):
        a = pd.read_csv('results/annual.csv').groupby('model').mean()
        self.assertLess(a.mse.pooled_mean, a.mse.pca5)
        self.assertLess(a.mse.pca5, a.mse.zero)
        self.assertAlmostEqual(a.within_month_mse.zero,a.within_month_mse.pooled_mean)

    def test_features(self):
        a = pd.read_csv('results/annual.csv').groupby('model').mean()
        self.assertAlmostEqual(a.mse.expanded,45.96894561,places=6)
        self.assertAlmostEqual(a.retained_variance.pca5,.55596267,places=6)

    def test_reviews(self):
        s = json.loads(Path('results/shuffle.json').read_text())
        self.assertEqual(s['permutations'],1000)
        self.assertAlmostEqual(s['observed'],.11158963,places=6)
        self.assertLess(s['interval'][0],s['observed'])
        self.assertGreater(s['interval'][1],s['observed'])

    def test_routing(self):
        d = pd.read_csv('results/routing.csv')
        self.assertEqual(len(d.drop_duplicates(['broker','month','category'])),18)
        self.assertAlmostEqual(d.query("broker == 'schwab' and category == 'rSP500'").top_share_pct.mean(),31.2)

"""Shuffle stars within each product, keeping product, date and review count fixed."""
import gzip, json
from pathlib import Path
import numpy as np
import pandas as pd

with gzip.open('data/reviews.gz','rt') as f:
    data = pd.DataFrame(json.loads(line) for line in f).sort_values(['asin','unixReviewTime'])
stars = data.overall.to_numpy()
product = data.asin.to_numpy()
starts = np.flatnonzero(np.r_[True,product[1:] != product[:-1]])
lengths = np.diff(np.r_[starts,len(stars)])
base = np.repeat(starts,lengths)
days = data.unixReviewTime.to_numpy()
first = np.maximum.accumulate(np.where(np.r_[True,(days[1:]!=days[:-1]) |
                                            (product[1:]!=product[:-1])],np.arange(len(days)),0))
keep = first > base


def correlation(x):
    sums = np.r_[0.,x.cumsum()]
    prior = (sums[first[keep]] - sums[base[keep]])/(first[keep]-base[keep])
    return np.corrcoef(prior,x[keep])[0,1]


rng = np.random.default_rng(42)
# Sorting by product first preserves every product's original set of ratings.
null = [correlation(stars[np.lexsort((rng.random(len(stars)),base))]) for _ in range(1000)]
stats = dict(observed=correlation(stars), median=np.median(null),
             interval=np.quantile(null,[.025,.975]).tolist(), seed=42, permutations=1000)
assert round(stats['observed'],5)==json.loads(Path('results/summary.json').read_text())['reviews']['groups']['all']['correlation']
print(stats)
Path('results/shuffle.json').write_text(json.dumps(stats,indent=2)+'\n')

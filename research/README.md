# Five questions about predictions, reviews and order routing

These exploratory, AI-assisted studies use public data. Three questions share a single forecasting experiment so that the inputs, test periods and scoring rules stay comparable. The studies use different data or methods from the papers that inspired them. They are educational extensions, with no claim of replicating the papers or demonstrating profitable trading.

## 1. Does a forecast beat a useful baseline?

Inspired by [Bandi, Korsaye and Su, Noisy Financial Machine Learning](https://www.sofoniaskorsaye.com/).

A five-component ridge model lowered mean squared error (MSE) by 0.21% relative to predicting zero but raised it by 1.49% relative to a pooled historical average. It beat the historical mean in only 8 of 21 test years. The choice of benchmark changed the answer. The two constant forecasts have identical error after subtracting each month's average error because neither distinguishes industries.

## 2. Do engineered inputs help?

Inspired by [Li, Rossi, Yan and Zheng on feature engineering](https://www.sciencedirect.com/science/article/pii/S0304405X25001461).

Adding six summaries to twelve lagged returns reduced pooled MSE by 0.29% and improved 12 of 21 years. Within-month relative MSE actually rose from 21.016 to 21.053. A small gain in absolute forecasting need not improve relative forecasts. The averages are linear combinations of existing inputs, so adding them also changes the effective ridge penalty.

## 3. What does dimension reduction preserve?

Inspired by [Kozak, Nagel and Santosh, Shrinking the Cross-Section](https://www.nber.org/papers/w24070).

Five principal components retained an average 55.6% of standardized training feature variance across annual fits. They reduced MSE by 0.98% relative to all 18 inputs. The resulting model still lost to the historical mean. PCA preserves variation in inputs, which may have little connection to future returns. This is a forecasting exercise, not an estimate of a stochastic discount factor.

| Monthly forecast | MSE | Within-month relative MSE |
| --- | ---: | ---: |
| Zero | 45.617 | 20.708 |
| Pooled historical mean | 44.851 | 20.708 |
| Twelve monthly lags | 46.103 | 21.016 |
| Lags plus summaries | 45.969 | 21.053 |
| Five components of expanded inputs | 45.519 | 20.776 |

### Shared finance design

[French's 30 industry portfolios](https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/data_library/det_30_ind_port.html), value-weighted monthly total returns in percentage points, 1989–2025. The first year supplies lags. Train on 1990–2004 and refit every January through 2025 using all previous target years. Each prediction uses the latest 12 completed months, including recent months within the test year. Scaling and PCA use training rows only. The historical benchmark pools all past training industry-months. The six extra inputs are means and population standard deviations over 3, 6 and 12 months. All three fitted models use ridge regression with alpha 10 and an intercept.

7,560 industry-month forecasts per method over 2005–2025. Loss is mean squared forecast error in squared percentage points. Relative loss subtracts the cross-industry mean error each month before squaring. Reported percentage changes are relative to the comparison model's MSE. See [annual errors](results/annual.csv). The data are a revised historical vintage. Industries differ from individual stocks, outcomes share market shocks, and small differences were not tested for statistical significance. No trading costs or tradable strategy were modeled.

## 4. Do earlier reviews predict later ratings?

Inspired by [Moe and Trusov on social dynamics in product ratings](https://journals.sagepub.com/doi/10.1509/jmkr.48.3.444).

From the [Amazon Musical Instruments 5-core sample](https://snap.stanford.edu/data/amazon/productGraph/), 9,358 of 10,261 reviews across 900 products had earlier dates for the same product. Each rating was paired with the mean of strictly earlier dates, excluding same-day reviews. Pearson correlation was 0.112. Across 1,000 within-product shuffles preserving dates and each product's rating distribution, the median was 0.109 and the central 95% range was 0.097–0.120. The observed correlation is ordinary under that shuffle. Product differences alone could generate much of the pattern.

The filtered data do not reconstruct what any reviewer actually saw. This check cannot establish social influence or rule it out. The 1–4 and 5+ groups count earlier reviews in this sample. Within-product demeaning of a cumulative average can mechanically induce negative correlations, so the exploratory within-product statistic in the output is unsuitable as a causal estimate. See [shuffle results](results/shuffle.json).

## 5. How concentrated is order routing?

Inspired by [Ernst and Spatt on payment for order flow](https://www.nber.org/papers/w29883).

For [Schwab](https://www.schwab.com/legal/order-routing-1) and [Fidelity Brokerage Services](https://www.fidelity.com/trading/execution-quality/sec-rule-606-quarterly-reporting), select the highest reported non-directed order percentage among listed venues each month in Q3 2026. Average the three monthly percentages equally.

| Category | Schwab | Fidelity |
| --- | ---: | ---: |
| S&P 500 stocks | 31.20% | 26.19% |
| Other stocks | 28.88% | 18.80% |
| Options | 28.48% | 29.05% |

The two brokers had similar top-venue shares for options and a wider difference for other stocks. These are not volume-weighted quarterly shares. Customer mix, venue reporting and order types can differ. These shares alone cannot establish payment incentives, execution quality or which broker gives better prices. See [18 broker-month-category observations](results/routing.csv).

## Reproduce

Run from this directory with Python 3.11 or 3.12 in a clean virtual environment.

~~~sh
python -m pip install -r requirements.txt
python run.py
python shuffle.py
python -m unittest -v
~~~

The first command after installation downloads four public files if absent. The exact URLs are in [run.py](run.py) and checksums in [hashes.txt](hashes.txt). No raw review text or personal identifiers are published. The French data URL rolls forward. This run used the October 2026 CRSP vintage. If a checksum changes, supply the matching original in data/ for an exact rerun. A newer vintage requires a new analysis and may give different numbers. See [summary](results/summary.json). Reproduction tests check this vintage only.

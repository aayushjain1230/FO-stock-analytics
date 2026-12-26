"""Five exploratory checks. Python 3.11+, numpy, pandas, scikit-learn."""
import gzip, hashlib, io, json, zipfile
import xml.etree.ElementTree as ET
from pathlib import Path
from urllib.request import urlopen
import numpy as np
import pandas as pd
from sklearn.decomposition import PCA
from sklearn.linear_model import Ridge
from sklearn.preprocessing import StandardScaler

SOURCES = {
    'ff.zip': 'https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/ftp/30_Industry_Portfolios_CSV.zip',
    'reviews.gz': 'https://snap.stanford.edu/data/amazon/productGraph/categoryFiles/reviews_Musical_Instruments_5.json.gz',
    'schwab.xml': 'https://content.schwab.com/drupal_dependencies/psr/606/2026-Q3-Schwab-Quarterly-Report.xml',
    'fidelity.xml': 'https://clearingcustody.fidelity.com/-/media/project/shared-regulatory/xml/fbs-q3-2026.xml',
}


def download():
    Path('data').mkdir(exist_ok=True)
    for line in Path('hashes.txt').read_text().splitlines():
        expected, name = line.split()
        p = Path(name)
        if not p.exists():
            with urlopen(SOURCES[p.name], timeout=120) as stream:
                data = stream.read()
            p.write_bytes(data)
        if hashlib.sha256(p.read_bytes()).hexdigest() != expected:
            raise ValueError(f'{name} has changed upstream. Use the original vintage or audit changes before updating hashes.')


def finance():
    with zipfile.ZipFile('data/ff.zip') as z:
        text = z.read(z.namelist()[0]).decode('latin1').replace('\r', '')
    table = text.split('Average Value Weighted Returns -- Monthly')[1].strip().split('\n\n')[0]
    df = pd.read_csv(io.StringIO(table), index_col=0).loc[198901:202512]
    dates = pd.date_range('1989-01-01', '2025-12-01', freq='MS').strftime('%Y%m').astype(int)
    assert df.index.equals(dates) and df.shape == (444, 30)
    x = df.to_numpy()
    assert np.isfinite(x).all() and x.min() > -99
    lag = np.stack([x[i-12:i].T for i in range(12, len(x))])
    y = x[12:]
    assert np.array_equal(lag[0, :, -1], x[11])
    # Arithmetic trailing means and dispersion use only past returns.
    extra = np.stack([f(lag[:, :, -k:], axis=2)
                      for f in (np.mean, np.std) for k in (3, 6, 12)], axis=2)
    plus = np.concatenate([lag, extra], axis=2)
    years = df.index.to_numpy()[12:] // 100
    rows = []
    for year in range(2005, 2026):
        tr, te = years < year, years == year
        assert years[tr].max() < years[te].min()
        target = y[te]
        predictions = {'zero': np.zeros_like(target), 'pooled_mean': np.full_like(target, y[tr].mean())}
        for name, features in [('raw', lag), ('expanded', plus), ('pca5', plus)]:
            a, b = [features[mask].reshape(-1, features.shape[-1]) for mask in (tr, te)]
            scaler = StandardScaler().fit(a)
            a, b = scaler.transform(a), scaler.transform(b)
            if name == 'pca5':
                pca = PCA(5, svd_solver='full').fit(a)
                a, b = pca.transform(a), pca.transform(b)
                variance = pca.explained_variance_ratio_.sum()
            model = Ridge(alpha=10).fit(a, y[tr].ravel())
            predictions[name] = model.predict(b).reshape(target.shape)
        for name, pred in predictions.items():
            err = pred - target
            rows.append([year, name, np.mean(err**2), np.mean((err-err.mean(axis=1, keepdims=True))**2),
                         variance if name == 'pca5' else None])
    result = pd.DataFrame(rows, columns=['year','model','mse','within_month_mse','retained_variance'])
    result.to_csv('results/annual.csv', index=False, float_format='%.10f')
    return result.groupby('model').mean()[['mse','within_month_mse','retained_variance']].round(8).to_json(orient='index')


def reviews():
    with gzip.open('data/reviews.gz','rt') as stream:
        items = [json.loads(line) for line in stream]
    df = pd.DataFrame(items)[['asin','unixReviewTime','overall']]
    # Ties within a day cannot be ordered. Only earlier dates enter the mean.
    daily = df.groupby(['asin','unixReviewTime']).overall.agg(['sum','count'])
    previous = daily.groupby(level=0).cumsum() - daily
    daily['prior'] = previous['sum']/previous['count']
    daily['n'] = previous['count']
    panel = df.join(daily[['prior','n']], on=['asin','unixReviewTime']).dropna()
    assert panel.n.min() >= 1
    out = {}
    for name, part in [('all',panel),('1_to_4',panel[panel.n<5]),('5_plus',panel[panel.n>=5])]:
        within = part[['prior','overall']] - part.groupby('asin')[['prior','overall']].transform('mean')
        out[name] = dict(n=len(part), products=int(part.asin.nunique()),
                         correlation=round(part.prior.corr(part.overall),5),
                         within_product=round(within.prior.corr(within.overall),5))
    return dict(raw=len(df), groups=out)


def routing():
    rows = []
    for file in ['schwab','fidelity']:
        root = ET.parse(f'data/{file}.xml').getroot()
        assert int(root.findtext('year')) == 2026 and int(root.findtext('qtr')) == 3
        for month in root.findall('rMonthly'):
            for kind in ['rSP500','rOtherStocks','rOptions']:
                venues = month.findall(kind+'/rVenues/rVenue')
                best = max(venues, key=lambda v: float(v.findtext('orderPct')))
                rows.append([file,int(month.findtext('mon')),kind,best.findtext('name'),
                             float(best.findtext('orderPct')), len(venues)])
    df = pd.DataFrame(rows,columns=['broker','month','category','top_venue','top_share_pct','listed_venues'])
    assert len(df)==18 and set(df.month)=={7,8,9} and df.top_share_pct.between(0,100).all()
    df.to_csv('results/routing.csv', index=False)
    return df.groupby(['broker','category']).top_share_pct.mean().unstack().round(3).to_dict()


if __name__ == '__main__':
    download()
    Path('results').mkdir(exist_ok=True)
    summary = dict(finance=json.loads(finance()), reviews=reviews(), routing=routing())
    output = json.dumps(summary, indent=2, sort_keys=True)
    Path('results/summary.json').write_text(output+'\n')
    print(output)

import pandas as pd
import pytest

from datasetsforecast.long_horizon import LongHorizon, LongHorizonInfo
from datasetsforecast.utils import _cache_dir, save_cache


@pytest.mark.parametrize("group,meta", LongHorizonInfo)
def test_longhorizoninfo(group, meta):
    data, *_ = LongHorizon.load(directory='./data', group=group)
    unique_elements = data.groupby(['unique_id', 'ds']).size()
    unique_ts = data.groupby('unique_id').size()

    assert (unique_elements != 1).sum() == 0, f'Duplicated records found: {group}'
    assert unique_ts.shape[0] == meta.n_ts, f'Number of time series not match: {group}'


@pytest.mark.parametrize("cached", [False, True])
def test_longhorizon_parses_dates(tmp_path, cached):
    dates = ['2016-07-01 00:00:00', '2016-07-01 00:15:00']
    y = pd.DataFrame({'unique_id': ['OT', 'OT'], 'ds': dates, 'y': [1, 2]})
    x = pd.DataFrame({'ds': dates, 'ex_1': [3, 4]})
    path = tmp_path / 'longhorizon' / 'datasets' / 'ETTm2' / 'M'
    path.mkdir(parents=True)
    if cached:
        # Caches written before date parsing was added contain strings.
        save_cache(
            _cache_dir(tmp_path, 'longhorizon', 'ETTm2'),
            {'Y_df': y, 'X_df': y.drop(columns='y').merge(x), 'S_df': None},
            root=tmp_path,
        )
    else:
        y.to_csv(path / 'df_y.csv', index=False)
        x.to_csv(path / 'df_x.csv', index=False)

    target, features, _ = LongHorizon.load(str(tmp_path), 'ETTm2', cache=cached)
    expected = pd.to_datetime(pd.Series(dates, name='ds'))
    pd.testing.assert_series_equal(target['ds'], expected)
    pd.testing.assert_series_equal(features['ds'], expected)
    assert features['ex_1'].tolist() == [3, 4]


def test_longhorizon_cache_matches_fresh():
    fresh = LongHorizon.load(directory='./data', group='ETTh1', cache=False)
    LongHorizon.load(directory='./data', group='ETTh1')  # writes the cache
    cached = LongHorizon.load(directory='./data', group='ETTh1')
    for fresh_df, cached_df in zip(fresh, cached):
        if fresh_df is None:
            assert cached_df is None
        else:
            pd.testing.assert_frame_equal(fresh_df, cached_df)

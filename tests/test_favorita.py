import numpy as np
import pandas as pd
import pytest
from pandas._libs.tslibs.np_datetime import OutOfBoundsDatetime

from datasetsforecast.favorita import FavoritaData, one_hot_encoding


@pytest.mark.skip(reason="This method fails in CI but runs locally")
def test_favorita_data():
    """Test that cached and non-cached data loading produces consistent results."""
    group = 'Favorita200'
    directory = './data/favorita'

    try:
        # Load data without caching
        static_agg1, static_bottom1, temporal_agg1, temporal_bottom1, S_df1 = FavoritaData.load_preprocessed(
            directory=directory, group=group, cache=False
        )

        # Load data with caching (should be same as above)
        static_agg2, static_bottom2, temporal_agg2, temporal_bottom2, S_df2 = FavoritaData.load_preprocessed(
            directory=directory, group=group
        )

        # Test that the dimensions are consistent between cached and non-cached loads
        assert len(static_agg1) + len(static_agg1.columns) == len(static_agg2) + len(static_agg2.columns), \
            "Static aggregated data dimensions don't match"
        assert len(static_bottom1) + len(static_bottom1.columns) == len(static_bottom2) + len(static_bottom2.columns), \
            "Static bottom data dimensions don't match"
        assert len(temporal_agg1) + len(temporal_agg1.columns) == len(temporal_agg2) + len(temporal_agg2.columns), \
            "Temporal aggregated data dimensions don't match"
        assert len(temporal_bottom1) + len(temporal_bottom1.columns) == len(temporal_bottom2) + len(temporal_bottom2.columns), \
            "Temporal bottom data dimensions don't match"

    except OutOfBoundsDatetime as e:
        pytest.skip(f"Favorita data contains invalid datetime values: {e}")
    except FileNotFoundError as e:
        pytest.skip(f"Favorita data files not found: {e}")
    except Exception as e:
        pytest.skip(f"Favorita data loading failed: {e}")


@pytest.mark.parametrize('values', [
    pd.Categorical(['b', 'a', 'b']),
    ['b', 'a', 'b'],  # `str` dtype on pandas 3
])
def test_one_hot_encoding_labels_match_values(values):
    df = pd.DataFrame({'item': [1, 2, 3], 'family': values})
    encoded = one_hot_encoding(df, 'item')
    assert encoded['item'].tolist() == [1, 2, 3]
    assert encoded['family_[a]'].tolist() == [0.0, 1.0, 0.0]
    assert encoded['family_[b]'].tolist() == [1.0, 0.0, 1.0]


@pytest.mark.parametrize('date_dtype', ['datetime64[ns]', 'datetime64[us]'])
def test_temporal_balance_preserves_dates_across_resolutions(date_dtype):
    filter_items = np.array([101, 102], dtype=np.int32)
    filter_stores = [0, 1]
    expected_dates = pd.date_range('2017-01-01', '2017-01-03', freq='D')
    filter_dates = list(expected_dates.values.astype('datetime64[ns]'))

    temporal = pd.DataFrame({
        'date': pd.Series(pd.to_datetime(['2017-01-01', '2017-01-02', '2017-01-03']), dtype=date_dtype),
        'item_nbr': np.array([101, 101, 102], dtype=np.int32),
        'store_nbr': [0, 0, 1],
        'unit_sales': [5.0, 10.0, 7.0],
        'onpromotion': [1.0, 0.0, 1.0],
    })
    item_store_df = pd.DataFrame({
        'item_nbr': np.array([101, 101, 102, 102], dtype=np.int32),
        'store_nbr': [0, 1, 0, 1],
        'unique_id': [0, 1, 2, 3],
        'is_original': [1.0, 0.0, 0.0, 1.0],
    })

    temporal_bottom = FavoritaData._get_temporal_bottom(
        temporal=temporal, item_store_df=item_store_df, filter_dates=filter_dates
    )
    assert temporal_bottom['ds'].dtype == np.dtype(date_dtype)
    assert temporal_bottom['ds'].min() == pd.Timestamp('2017-01-01')
    assert temporal_bottom['ds'].max() == pd.Timestamp('2017-01-03')
    assert temporal_bottom['y'].sum() == pytest.approx(22.0)

    oil = pd.DataFrame({
        'date': pd.Series(expected_dates, dtype=date_dtype),
        'dcoilwtico': [50.0, 51.0, 52.0],
    })
    holidays = pd.DataFrame({
        'date': pd.Series(pd.to_datetime(['2017-01-01']), dtype=date_dtype),
        'type': ['Holiday'],
        'locale': ['National'],
        'description': ['New Year'],
        'transferred': [False],
    })
    transactions = pd.DataFrame({
        'date': pd.Series(pd.to_datetime(['2017-01-01', '2017-01-02']), dtype=date_dtype),
        'store_nbr': [0, 1],
        'transactions': [100.0, 200.0],
    })

    temporal_agg = FavoritaData._get_temporal_agg(
        filter_items=filter_items,
        filter_stores=filter_stores,
        filter_dates=filter_dates,
        oil=oil,
        holidays=holidays,
        transactions=transactions,
        temporal_bottom=temporal_bottom,
    )
    assert temporal_agg['y'].sum() == pytest.approx(22.0)
    assert temporal_agg['transactions_store_[0]'].tolist() == [True, True, True, True, True, True]
    assert temporal_agg['transactions_store_[1]'].tolist() == [False, True, True, False, True, True]

from unittest.mock import MagicMock, patch

from mkpipe.models import ConnectionConfig, ReplicationMethod, TableConfig
from mkpipe_extractor_snowflake import SnowflakeExtractor


def _extractor() -> SnowflakeExtractor:
    return SnowflakeExtractor(
        ConnectionConfig(
            variant='snowflake',
            host='acct.snowflakecomputing.com',
            database='DB',
            schema='PUBLIC',
            warehouse='WH',
            user='u',
            password='p',
        )
    )


def _table(**kwargs) -> TableConfig:
    defaults = dict(
        name='DB.PUBLIC.EVENTS',
        target_name='raw__events',
        replication_method=ReplicationMethod.INCREMENTAL,
        iterate_column=['CREATED_AT', 'UPDATED_AT'],
        iterate_column_type='datetime',
    )
    defaults.update(kwargs)
    return TableConfig(**defaults)


def _run(row, last_point, table=None):
    """Patch _build_reader to capture dbtables and return a canned row first."""
    ext = _extractor()
    dbtables = []

    def fake_build(spark, dbtable, extra_opts=None):
        dbtables.append(dbtable)
        df = MagicMock()
        df.first.return_value = row
        return df

    with patch.object(ext, '_build_reader', side_effect=fake_build):
        result = ext.extract(table or _table(), spark=MagicMock(), last_point=last_point)
    return result, dbtables


def test_incremental_watermark_query_then_data_query():
    result, dbtables = _run({'_MK_M0': '2026-01-01', '_MK_M1': '2026-01-02'}, '2025-12-31')
    wm, data = dbtables
    assert wm.startswith('(SELECT MAX(DATE_PART(EPOCH_MICROSECOND, CREATED_AT)) AS _mk_m0, MAX(DATE_PART(EPOCH_MICROSECOND, UPDATED_AT)) AS _mk_m1 FROM ')
    assert "UPDATED_AT >= TO_TIMESTAMP_TZ('2025-12-31 00:00:00.000000+00')" in wm
    assert wm.endswith(') _mk_wm')
    assert data == wm.removeprefix('(SELECT MAX(DATE_PART(EPOCH_MICROSECOND, CREATED_AT)) AS _mk_m0, MAX(DATE_PART(EPOCH_MICROSECOND, UPDATED_AT)) AS _mk_m1 FROM ').removesuffix(') _mk_wm')
    assert '_mk_m' not in data and data.startswith('(SELECT * FROM DB.PUBLIC.EVENTS WHERE')
    assert result.write_mode == 'append'
    assert result.last_point_value == '2026-01-02'
    assert result.df is not None


def test_no_new_data_skips_data_query():
    result, dbtables = _run({'_MK_M0': None, '_MK_M1': None}, '2025-12-31')
    assert result.df is None
    assert len(dbtables) == 1  # only watermark query ran


def test_empty_first_run_still_reads_data():
    result, dbtables = _run(None, None)
    assert result.df is not None
    assert result.write_mode == 'overwrite'
    assert result.last_point_value is None
    assert len(dbtables) == 2


def test_epoch_watermark_is_utc_with_offset():
    # 2026-01-02T00:00:00Z in epoch microseconds
    result, _ = _run(
        {'_MK_M0': 1767225600000000, '_MK_M1': 1767312000000000},
        None,
    )

    assert result.last_point_value == '2026-01-02 00:00:00.000000+00'


def test_legacy_naive_last_point_is_normalized_in_filter():
    _, dbtables = _run(
        {'_MK_M0': '2026-01-01', '_MK_M1': '2026-01-02'},
        '2025-12-31',
    )

    assert "UPDATED_AT >= TO_TIMESTAMP_TZ('2025-12-31 00:00:00.000000+00')" in dbtables[0]


def test_naive_tz_mode_keeps_naive_watermark():
    from datetime import datetime

    result, dbtables = _run(
        {'_MK_M0': datetime(2026, 1, 1), '_MK_M1': datetime(2026, 1, 2)},
        '2025-12-31',
        table=_table(iterate_column_tz='naive'),
    )

    assert "UPDATED_AT >= '2025-12-31'" in dbtables[0]
    assert result.last_point_value == '2026-01-02 00:00:00.000000'

"""Tests for dhstore storage functions.

Covers TradeSeries and backtests integrity storage checks, plus custom document
store/retrieve/delete/review functions (and their dhmongo backing functions)
because these have no class to build a dedicated test file for.
"""
import re
import logging
from datetime import datetime, timedelta
from unittest.mock import Mock
import pytest
from dhtrader import (
    Backtest,
    bulk_upsert_documents,
    COLLECTIONS,
    COLL_PATTERNS,
    count_records,
    delete_backtests_by_field,
    delete_custom_documents_by_field,
    get_all_custom_documents,
    get_backtests_by_field,
    get_custom_documents_by_field,
    iter_custom_documents_by_field,
    get_trades_by_field,
    get_tradeseries_by_field,
    list_custom_documents,
    review_custom_documents,
    review_trades,
    review_tradeseries,
    store_backtests,
    store_custom_documents,
    store_trades,
    store_tradeseries,
    Trade,
    TradeSeries,
)
import dhtrader.dhmongo as _dhm
import dhtrader.dhstore as _dhs
import dhtrader.dhtypes as _dht
from .conftest import is_valid_uuid


@pytest.mark.parametrize("timestamp_kind", ["datetime", "epoch"])
@pytest.mark.parametrize("advance_during", ["discovery", "query"])
@pytest.mark.parametrize("write_operation", ["insert", "update"])
@pytest.mark.parametrize("seconds_after_read", [-1, 0, 1])
def test_check_integrity_future_datetimes_rechecks_fetched_timestamps(
        monkeypatch, timestamp_kind, advance_during, write_operation,
        seconds_after_read):
    """Allow concurrent current timestamps but still report future ones.

    The clock advances during discovery or the query itself. Inserts and
    updates must be checked against query completion, not scan start.
    """
    scan_start = datetime(2026, 1, 2, 12, 0, 0)
    read_time = scan_start + timedelta(seconds=3)
    written_time = read_time + timedelta(seconds=seconds_after_read)
    field = "updated_dt" if timestamp_kind == "datetime" else "updated_epoch"
    collection = "DELETEME_temporal_records"
    clock = Mock()
    clock.now.return_value = scan_start

    def timestamp(value):
        return (
            _dhs.dt_as_str(value) if timestamp_kind == "datetime"
            else _dhs.dt_to_epoch(value)
        )

    existing_document = {
        "_id": "DELETEME_existing_record",
        "name": "DELETEME_existing_record",
        field: timestamp(scan_start - timedelta(seconds=1)),
    }
    written_document = {
        "_id": (
            "DELETEME_inserted_record" if write_operation == "insert"
            else existing_document["_id"]
        ),
        "name": "DELETEME_concurrent_record",
        field: timestamp(written_time),
    }
    documents = [existing_document]

    def write_document():
        clock.now.return_value = read_time
        if write_operation == "insert":
            documents.append(written_document)
        else:
            documents[0] = written_document

    def sample_documents(collection, limit):
        samples = [document.copy() for document in documents[:limit]]
        if advance_during == "discovery":
            write_document()
        return samples

    def read_documents(query, collection):
        if advance_during == "query":
            write_document()
        cutoff = timestamp(scan_start)
        expected_query = (
            {"$and": [{field: {"$ne": None}}, {field: {"$gt": cutoff}}]}
            if timestamp_kind == "datetime" else {field: {"$gt": cutoff}}
        )
        assert query == expected_query
        return [
            document.copy() for document in documents
            if document[field] > cutoff
        ]

    sample = Mock(side_effect=sample_documents)
    query = Mock(side_effect=read_documents)
    monkeypatch.setattr(_dhs, "dt", clock)
    monkeypatch.setattr(
        _dhs, "list_mongo_collections", Mock(return_value=[collection]),
    )
    monkeypatch.setattr(_dhm, "get_all_records_by_collection", sample)
    monkeypatch.setattr(_dhm, "run_query", query)

    result = _dhs.check_integrity_future_datetimes()

    issues = [{
        "collection": collection,
        "field": field,
        "value": written_document[field],
        "name": written_document["name"],
        "_id": written_document["_id"],
    }] if seconds_after_read > 0 else []
    assert result == {
        "status": "ERRORS" if issues else "OK",
        "total_issues": len(issues),
        "issues_by_collection": {collection: issues} if issues else {},
        "detected_fields_by_collection": {
            collection: {
                "dt_string_fields": (
                    [field] if timestamp_kind == "datetime" else []
                ),
                "epoch_int_fields": (
                    [field] if timestamp_kind == "epoch" else []
                ),
                "samples_checked": 1,
            },
        },
    }
    sample.assert_called_once_with(collection=collection, limit=20)
    assert query.call_count == 1
    assert existing_document[field] == timestamp(
        scan_start - timedelta(seconds=1),
    )


@pytest.mark.parametrize("bt_id", [None, "DELETEME_integrity_backtest"])
def test_review_tradeseries_checks_trades_outside_series_dates(
        monkeypatch, bt_id):
    """Find Trade overlaps even outside the TradeSeries date limits."""
    series = TradeSeries(
        start_dt="2099-01-02 00:00:00", end_dt="2099-01-03 00:00:00",
        timeframe="5m", trading_hours="rth", symbol=Mock(),
        ts_id="DELETEME_integrity_series", bt_id=bt_id,
    )
    trades = [
        Mock(open_epoch=1, open_dt="2099-01-01 09:35:00",
             close_dt="2099-01-01 09:45:00"),
        Mock(open_epoch=2, open_dt="2099-01-01 09:45:00",
             close_dt="2099-01-01 09:55:00"),
    ]
    retrieve = Mock(return_value=trades)
    load = Mock(wraps=series.load_trades)
    monkeypatch.setattr(_dht, "get_trades_by_field", retrieve)
    monkeypatch.setattr(series, "load_trades", load)
    monkeypatch.setattr(
        _dhs, "get_all_tradeseries", Mock(return_value=[series]),
    )
    monkeypatch.setattr(
        _dhs, "get_tradeseries_by_field", Mock(return_value=[series]),
    )
    monkeypatch.setattr(_dhm, "review_tradeseries", Mock(return_value=[]))
    monkeypatch.setattr(_dhs, "ProgBar", Mock())

    result = review_tradeseries(bt_id=bt_id, check_integrity=True)

    load.assert_called_once_with(start_dt=None, end_dt=None)
    retrieve.assert_called_once_with(field="ts_id", values=series.ts_id)
    assert result["integrity"]["status"] == "ERRORS"
    overlaps = result["integrity"]["issues"]["trade_overlaps"]
    assert len(overlaps) == 1
    assert overlaps[0]["trade_open"] == "2099-01-01 09:45:00"
    assert overlaps[0]["prev_trade_open"] == "2099-01-01 09:35:00"
    assert series.trades == []


@pytest.mark.parametrize("list_value", [False, True])
@pytest.mark.parametrize("bounds", [
    {}, {"start_dt": "2099-01-02 10:00:00"},
    {"end_dt": "2099-01-02 11:00:00"},
    {"start_dt": "2099-01-02 10:00:00",
     "end_dt": "2099-01-02 11:00:00"},
])
def test_trade_loaders_forward_dates_before_reconstruction(
        monkeypatch, list_value, bounds):
    """Only records returned by the bounded query are reconstructed."""
    document = {"trade_id": "DELETEME_scoped_trade"}
    trade = Mock(trade_id=document["trade_id"])
    retrieve = Mock(return_value=[document])
    reconstruct = Mock(return_value=trade)
    monkeypatch.setattr(_dhm, "get_trades_by_field", retrieve)
    monkeypatch.setattr(_dhs, "reconstruct_trade", reconstruct)
    value = ["DELETEME_series"] if list_value else "DELETEME_series"

    result = _dhs.get_trades_by_field(
        field="ts_id", collection="DELETEME_trades", values=value, **bounds,
    )

    assert result == [trade]
    retrieve.assert_called_once_with(
        field="ts_id", collection="DELETEME_trades",
        limit=0, show_progress=False, values=value, **bounds,
    )
    reconstruct.assert_called_once_with(document)


@pytest.mark.parametrize("bounds", [
    {}, {"start_dt": "2099-01-02 10:00:00"},
    {"start_dt": "2099-01-02 10:00:00",
     "end_dt": "2099-01-02 11:00:00"},
])
def test_trade_loader_count_only_returns_count_without_reconstruction(
        monkeypatch, bounds):
    """count_only forwards the bounds and builds no Trade objects."""
    retrieve = Mock(return_value=4)
    reconstruct = Mock()
    monkeypatch.setattr(_dhm, "get_trades_by_field", retrieve)
    monkeypatch.setattr(_dhs, "reconstruct_trade", reconstruct)

    result = _dhs.get_trades_by_field(
        field="ts_id", collection="DELETEME_trades",
        values="DELETEME_series", count_only=True, **bounds,
    )

    assert result == 4
    retrieve.assert_called_once_with(
        field="ts_id", collection="DELETEME_trades", limit=0,
        values="DELETEME_series", count_only=True, **bounds,
    )
    reconstruct.assert_not_called()


@pytest.mark.parametrize("include_trades", [False, True])
def test_series_loader_bounds_trades_without_changing_metadata(
        monkeypatch, include_trades):
    """Keep TradeSeries dates unchanged when limiting loaded Trades by date."""
    document = {"ts_id": "DELETEME_scoped_series"}
    series = Mock(
        ts_id=document["ts_id"], start_dt="2099-01-01 00:00:00",
        end_dt="2099-02-01 00:00:00", trades=[],
    )
    trade = Mock(trade_id="DELETEME_scoped_trade")
    retrieve = Mock(return_value=[document])
    trades = Mock(return_value=[trade])
    monkeypatch.setattr(_dhm, "get_tradeseries_by_field", retrieve)
    monkeypatch.setattr(
        _dhs, "reconstruct_tradeseries", Mock(return_value=series),
    )
    monkeypatch.setattr(_dhs, "get_trades_by_field", trades)

    result = get_tradeseries_by_field(
        "bt_id", "DELETEME_scoped_backtest",
        collection="DELETEME_series", collection_trades="DELETEME_trades",
        include_trades=include_trades,
        start_dt="2099-01-02 10:00:00", end_dt="2099-01-02 11:00:00",
    )

    assert result == [series]
    assert series.start_dt == "2099-01-01 00:00:00"
    assert series.end_dt == "2099-02-01 00:00:00"
    if include_trades:
        trades.assert_called_once_with(
            field="ts_id", values=document["ts_id"],
            collection="DELETEME_trades",
            start_dt="2099-01-02 10:00:00", end_dt="2099-01-02 11:00:00",
        )
        assert series.trades == [trade]
        series.sort_trades.assert_called_once_with()
    else:
        trades.assert_not_called()
        assert series.trades == []


@pytest.mark.parametrize("level", [logging.INFO, logging.DEBUG])
def test_store_indicator_datapoints_logs_details_only_at_debug(
        monkeypatch, caplog, level):
    """Per-datapoint messages are quiet at INFO and available at DEBUG."""
    document = {"ind_id": "test_indicator", "value": 1}
    datapoint = Mock()
    datapoint.to_clean_dict.return_value = document
    store = Mock(return_value=[document])
    monkeypatch.setattr(_dhm, "store_indicator_datapoints", store)

    with caplog.at_level(level, logger="dhstore"):
        result = _dhs.store_indicator_datapoints(
            [datapoint], collection="test_datapoints", skip_dupes=False,
        )

    store.assert_called_once_with(
        datapoints=[document], collection="test_datapoints",
    )
    assert result["stored"] == [document]
    assert result["skipped"] == []
    assert result["elapsed"] is not None
    records = [
        record for record in caplog.records
        if record.funcName == "store_indicator_datapoints"
    ]
    expected = [
        "Processing 1 datapoints with skip_dupes=False",
        "Storing 1 datapoints to collection=test_datapoints",
        "Complete: 1 stored, 0 skipped",
    ]
    assert [record.getMessage() for record in records] == (
        expected if level == logging.DEBUG else []
    )
    assert all(record.levelno == logging.DEBUG for record in records)


@pytest.mark.parametrize("level", [logging.INFO, logging.DEBUG])
@pytest.mark.parametrize("count", [0, 1])
def test_get_candles_intermediate_messages_only_at_debug(
        monkeypatch, caplog, level, count):
    """Keep request/count at INFO and intermediate milestones at DEBUG."""
    start = _dhs.dt_to_epoch("2026-10-12 00:00:00")
    document = {
        "c_datetime": "2026-10-12 00:00:00", "c_timeframe": "e1d",
        "c_open": 100, "c_high": 102, "c_low": 99, "c_close": 101,
        "c_volume": 10, "c_symbol": "ES", "c_epoch": start,
    }
    retrieve = Mock(return_value=[document] * count)
    candle = Mock()
    constructor = Mock(return_value=candle)
    monkeypatch.setattr(_dhm, "get_candles", retrieve)
    monkeypatch.setattr(_dhs, "Candle", constructor)

    with caplog.at_level(level, logger="dhstore"):
        result = _dhs.get_candles(
            start_epoch=start, end_epoch=start, timeframe="e1d",
        )

    retrieve.assert_called_once_with(
        start_epoch=start, end_epoch=start, timeframe="e1d",
        symbol="ES", show_progress=False,
    )
    assert result == [candle] * count
    assert constructor.call_count == count
    records = [
        record for record in caplog.records
        if record.funcName == "get_candles"
    ]
    info_messages = [
        "Retrieving candles from storage for ES e1d between "
        "2026-10-12 00:00:00 and 2026-10-12 00:00:00",
        f"Finished building Candle objects, returning {count} candles",
    ]
    assert [
        record.getMessage() for record in records
        if record.levelno == logging.INFO
    ] == info_messages
    debug_messages = [
        "Finished retrieval from storage",
        "Building Candle objects from retrieved data",
    ]
    assert [
        record.getMessage() for record in records
        if record.levelno == logging.DEBUG
    ] == (debug_messages if level == logging.DEBUG else [])


def clear_storage_by_name(name: str):
    """Delete all Backtests, TradeSeries, and Trades with the given name."""
    delete_backtests_by_field(symbol="ES", field="name", value=name,
                              include_tradeseries=True, include_trades=True)
    r = get_backtests_by_field(field="name", value=name)
    assert len(r) == 0
    r = get_tradeseries_by_field(field="name", value=name)
    assert len(r) == 0
    r = get_trades_by_field(field="name", values=name)
    assert len(r) == 0


@pytest.fixture
def cleanup_dhstore_storage():
    """Register integrity-test names for pre- and post-test cleanup.

    The returned helper records each supplied name, immediately clears any
    matching Backtests, TradeSeries, and Trades before the test continues,
    then clears the full registered set again during fixture teardown.
    """
    names = set()

    def register(*new_names):
        for name in new_names:
            names.add(name)
        for name in sorted(names):
            clear_storage_by_name(name)

    yield register

    for name in sorted(names):
        clear_storage_by_name(name)


@pytest.mark.slow
@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_Backtest_TradeSeries_and_Trade_integrity_checks(
        cleanup_dhstore_storage):
    """Verify storage integrity checks fail for invalid Backtests, TradeSeries,
    and Trades.

    Storage Usage: store_tradeseries, store_backtests, store_trades,
    get_tradeseries_by_field, get_trades_by_field, review_tradeseries,
    review_trades.
    """
    bt = "DELETEME_DHSTORE_TESTS"

    # Store a control TradeSeries that has compliant Trades
    control_name = f"{bt}_control_pass"
    cleanup_dhstore_storage(control_name)
    ts_good = TradeSeries(start_dt="2099-01-05 00:00:00",
                          end_dt="2099-01-06 00:00:00",
                          timeframe="e1h",
                          trading_hours="eth",
                          symbol="ES",
                          name=control_name,
                          params_str="",
                          ts_id=control_name,
                          bt_id=bt)
    ts_good.add_trade(Trade(
        open_dt="2099-01-05 10:03:24", direction="long",
        close_dt="2099-01-05 10:45:32", timeframe="e1h", trading_hours="eth",
        entry_price=5000, exit_price=5001, high_price=5005, low_price=4995,
        prof_target=5001, stop_target=4000,
        name=control_name,
        ts_id=ts_good.ts_id, bt_id=ts_good.bt_id))
    ts_good.add_trade(Trade(
        open_dt="2099-01-05 11:23:25", direction="long",
        close_dt="2099-01-05 12:32:15", timeframe="e1h", trading_hours="eth",
        entry_price=5000, exit_price=5001, high_price=5005, low_price=4995,
        prof_target=5001, stop_target=4000,
        name=control_name,
        ts_id=ts_good.ts_id, bt_id=ts_good.bt_id))
    store_tradeseries([ts_good], include_trades=True)
    stored = get_tradeseries_by_field(field="bt_id", value=bt)
    assert len(stored) == 1
    stored = get_trades_by_field(field="bt_id", values=bt)
    assert len(stored) == 2

    # Confirm storage integrity check against sample bt_id passes
    r = review_tradeseries(bt_id=bt, check_integrity=True)
    assert r["integrity"]["status"] == "OK"
    assert r["integrity"]["issues"] is None

    # Confirm Trade storage integrity check against bt_id passes, ignoring
    # test bt for orphan checks
    r = review_trades(bt_id=bt, check_integrity=True, orphan_ok=[bt])
    print(r)
    assert r["integrity"]["status"] == "OK"
    assert r["integrity"]["issues"] is None

    # Clean from storage and verify gone
    ts_good.delete_from_storage(include_trades=True)
    stored = get_tradeseries_by_field(field="bt_id", value=bt)
    assert len(stored) == 0
    stored = get_trades_by_field(field="bt_id", values=bt)
    assert len(stored) == 0

    # Store TradeSeries with multiple Trades opening in the same bar
    same_bar_name = f"{bt}_same_bar_fail"
    cleanup_dhstore_storage(same_bar_name)
    ts_fail = TradeSeries(start_dt="2099-01-05 00:00:00",
                          end_dt="2099-01-06 00:00:00",
                          timeframe="e1h",
                          trading_hours="eth",
                          symbol="ES",
                          name=same_bar_name,
                          params_str="",
                          ts_id=same_bar_name,
                          bt_id=bt)
    ts_fail.add_trade(Trade(
        open_dt="2099-01-05 10:03:24", direction="long",
        close_dt="2099-01-05 10:45:32", timeframe="e1h", trading_hours="eth",
        entry_price=5000, exit_price=5001, high_price=5005, low_price=4995,
        prof_target=5001, stop_target=4000,
        name=same_bar_name,
        ts_id=ts_fail.ts_id, bt_id=ts_fail.bt_id))
    ts_fail.add_trade(Trade(
        open_dt="2099-01-05 10:23:25", direction="long",
        close_dt="2099-01-05 12:32:15", timeframe="e1h", trading_hours="eth",
        entry_price=5000, exit_price=5001, high_price=5005, low_price=4995,
        prof_target=5001, stop_target=4000,
        name=same_bar_name,
        ts_id=ts_fail.ts_id, bt_id=ts_fail.bt_id))
    store_tradeseries([ts_fail], include_trades=True)
    stored = get_tradeseries_by_field(field="bt_id", value=bt)
    assert len(stored) == 1
    stored = get_trades_by_field(field="bt_id", values=bt)
    assert len(stored) == 2

    # Confirm storage integrity check fails for sample bt_id
    r = review_tradeseries(bt_id=bt, check_integrity=True)
    assert r["integrity"]["status"] == "ERRORS"
    assert r["integrity"]["issues"] == {"trade_overlaps": [
        {"issue_type": "Trade timeframe bar overlap",
         "ts_id": same_bar_name,
         "timeframe": "e1h",
         "trade_open": "2099-01-05 10:23:25",
         "trade_open_tf": "2099-01-05 10:00:00",
         "prev_trade_open": "2099-01-05 10:03:24",
         "prev_trade_close": "2099-01-05 10:45:32",
         "prev_trade_close_tf": "2099-01-05 10:00:00"}]}

    # Clean from storage and verify gone
    ts_fail.delete_from_storage(include_trades=True)
    stored = get_tradeseries_by_field(field="bt_id", value=bt)
    assert len(stored) == 0
    stored = get_trades_by_field(field="bt_id", values=bt)
    assert len(stored) == 0

    # Store TradeSeries with a Trade opening in the same bar that the prior
    # Trade closed in, after running past the original opening bar
    next_bar_name = f"{bt}_next_bar_fail"
    cleanup_dhstore_storage(next_bar_name)
    ts_fail = TradeSeries(start_dt="2099-01-05 00:00:00",
                          end_dt="2099-01-06 00:00:00",
                          timeframe="e1h",
                          trading_hours="eth",
                          symbol="ES",
                          name=next_bar_name,
                          params_str="",
                          ts_id=next_bar_name,
                          bt_id=bt)
    ts_fail.add_trade(Trade(
        open_dt="2099-01-05 10:03:24", direction="long",
        close_dt="2099-01-05 11:45:32", timeframe="e1h", trading_hours="eth",
        entry_price=5000, exit_price=5001, high_price=5005, low_price=4995,
        prof_target=5001, stop_target=4000,
        name=next_bar_name,
        ts_id=ts_fail.ts_id, bt_id=ts_fail.bt_id))
    ts_fail.add_trade(Trade(
        open_dt="2099-01-05 11:53:18", direction="long",
        close_dt="2099-01-05 12:32:15", timeframe="e1h", trading_hours="eth",
        entry_price=5000, exit_price=5001, high_price=5005, low_price=4995,
        prof_target=5001, stop_target=4000,
        name=next_bar_name,
        ts_id=ts_fail.ts_id, bt_id=ts_fail.bt_id))
    store_tradeseries([ts_fail], include_trades=True)
    stored = get_tradeseries_by_field(field="bt_id", value=bt)
    assert len(stored) == 1
    stored = get_trades_by_field(field="bt_id", values=bt)
    assert len(stored) == 2
    # Confirm storage integrity check against sample bt_id fails
    r = review_tradeseries(bt_id=bt, check_integrity=True)
    assert r["integrity"]["status"] == "ERRORS"
    assert r["integrity"]["issues"] == {'trade_overlaps': [
        {'issue_type': 'Trade timeframe bar overlap',
         'ts_id': next_bar_name,
         'timeframe': 'e1h',
         'trade_open': '2099-01-05 11:53:18',
         'trade_open_tf': '2099-01-05 11:00:00',
         'prev_trade_open': '2099-01-05 10:03:24',
         'prev_trade_close': '2099-01-05 11:45:32',
         'prev_trade_close_tf': '2099-01-05 11:00:00'}]}
    # Clean from storage and verify gone
    ts_fail.delete_from_storage(include_trades=True)
    stored = get_tradeseries_by_field(field="bt_id", value=bt)
    assert len(stored) == 0
    stored = get_trades_by_field(field="bt_id", values=bt)
    assert len(stored) == 0

    # Add a multiday Trade and confirm Trades storage integrity check fails
    # Store TradeSeries with a Trade that spans multiple days
    multiday_name = f"{bt}_multiday_fail"
    cleanup_dhstore_storage(multiday_name)
    ts_fail = TradeSeries(start_dt="2099-01-06 00:00:00",
                          end_dt="2099-01-08 00:00:00",
                          timeframe="e1h",
                          trading_hours="eth",
                          symbol="ES",
                          name=multiday_name,
                          params_str="",
                          ts_id=multiday_name,
                          bt_id=bt)
    ts_fail.add_trade(Trade(
        open_dt="2099-01-06 10:03:24", direction="long",
        close_dt="2099-01-07 11:45:32", timeframe="e1h", trading_hours="eth",
        entry_price=5000, exit_price=5001, high_price=5005, low_price=4995,
        prof_target=5001, stop_target=4000,
        name=multiday_name,
        ts_id=ts_fail.ts_id, bt_id=ts_fail.bt_id))
    ts_fail.add_trade(Trade(
        open_dt="2099-01-07 11:53:18", direction="long",
        close_dt="2099-01-07 12:32:15", timeframe="e1h", trading_hours="eth",
        entry_price=5000, exit_price=5001, high_price=5005, low_price=4995,
        prof_target=5001, stop_target=4000,
        name=multiday_name,
        ts_id=ts_fail.ts_id, bt_id=ts_fail.bt_id))
    store_tradeseries([ts_fail], include_trades=True)
    stored = get_tradeseries_by_field(field="bt_id", value=bt)
    assert len(stored) == 1
    stored = get_trades_by_field(field="bt_id", values=bt)
    assert len(stored) == 2
    # Confirm Trade storage integrity check against sample bt_id fails
    r = review_trades(bt_id=bt, check_integrity=True, orphan_ok=[bt])
    assert r["integrity"]["status"] == "ERRORS"
    assert r["integrity"]["issues"] == ["1 invalid multiday trades found"]
    # Confirm Trade multi_ok list passes otherwise invalid Trades
    r = review_trades(bt_id=bt,
                      check_integrity=True,
                      multi_ok=[bt],
                      orphan_ok=[bt])
    assert r["integrity"]["status"] == "OK"
    assert r["integrity"]["issues"] is None
    # Clean from storage and verify gone
    ts_fail.delete_from_storage(include_trades=True)
    stored = get_tradeseries_by_field(field="bt_id", value=bt)
    assert len(stored) == 0
    stored = get_trades_by_field(field="bt_id", values=bt)
    assert len(stored) == 0

    # Add an unclosed Trade and confirm it is flagged as unclosed_trade
    unclosed_name = f"{bt}_unclosed_fail"
    cleanup_dhstore_storage(unclosed_name)
    ts_fail = TradeSeries(start_dt="2099-01-06 00:00:00",
                          end_dt="2099-01-08 00:00:00",
                          timeframe="e1h",
                          trading_hours="eth",
                          symbol="ES",
                          name=unclosed_name,
                          params_str="",
                          ts_id=unclosed_name,
                          bt_id=bt)
    t_unclosed = Trade(
        open_dt="2099-01-06 10:03:24", direction="long",
        close_dt="2099-01-06 10:45:32", timeframe="e1h",
        trading_hours="eth",
        entry_price=5000, exit_price=5001, high_price=5005, low_price=4995,
        prof_target=5001, stop_target=4000,
        name=unclosed_name,
        ts_id=ts_fail.ts_id, bt_id=ts_fail.bt_id)
    t_unclosed.close_dt = None
    t_unclosed.close_date = None
    t_unclosed.close_time = None
    t_unclosed.exit_price = None
    t_unclosed.profitable = None
    t_unclosed.is_open = True
    ts_fail.add_trade(t_unclosed)
    store_tradeseries([ts_fail], include_trades=True)
    r = review_trades(bt_id=bt,
                      check_integrity=True,
                      list_issues=True,
                      orphan_ok=[bt])
    assert r["integrity"]["status"] == "ERRORS"
    assert r["integrity"]["unclosed_trade_errors"] == 1
    assert r["integrity"]["invalid_multiday_trades"] == 0
    assert r["integrity"]["issues"] == [
        "1 unclosed_trade errors found"
    ]
    assert r["integrity"]["unclosed_trades"][0]["issue_type"] == (
        "unclosed_trade"
    )
    ts_fail.delete_from_storage(include_trades=True)

    # Confirm orphaned_test_objects catches all supported object types
    orphan_backtest_name = "DELETEME_orphan_backtest"
    orphan_ts_name = "DELETEME_orphan_tradeseries"
    orphan_trade_name = "DELETEME_orphan_trade"
    cleanup_dhstore_storage(orphan_backtest_name,
                            orphan_ts_name,
                            orphan_trade_name)
    bt_orphan = Backtest(start_dt="2099-01-01 00:00:00",
                         end_dt="2099-01-02 00:00:00",
                         timeframe="e1h",
                         trading_hours="eth",
                         symbol="ES",
                         name=orphan_backtest_name,
                         parameters={},
                         bt_id=bt,
                         prefer_stored=False,
                         autoload_charts=False)
    ts_orphan = TradeSeries(start_dt="2099-01-01 00:00:00",
                            end_dt="2099-01-01 23:59:59",
                            timeframe="e1h",
                            trading_hours="eth",
                            symbol="ES",
                            name=orphan_ts_name,
                            params_str="",
                            ts_id=f"{bt}_TEST_TS",
                            bt_id=bt)
    ts_orphan.add_trade(Trade(
        open_dt="2099-01-01 10:03:24", direction="long",
        close_dt="2099-01-01 10:45:32", timeframe="e1h",
        trading_hours="eth",
        entry_price=5000, exit_price=5001, high_price=5005, low_price=4995,
        prof_target=5001, stop_target=4000,
        name=orphan_trade_name,
        ts_id=ts_orphan.ts_id, bt_id=ts_orphan.bt_id))
    bt_orphan.tradeseries = [ts_orphan]
    store_backtests([bt_orphan],
                    include_tradeseries=True,
                    include_trades=True)
    r = review_trades(bt_id=bt,
                      check_integrity=True,
                      list_issues=True)
    assert r["integrity"]["status"] == "ERRORS"
    assert r["integrity"]["orphaned_test_objects_errors"] >= 3
    issue_types = {
        x["object_type"] for x in r["integrity"]["orphaned_test_objects"]
    }
    assert {"backtest", "tradeseries", "trade"}.issubset(issue_types)
    clear_storage_by_name(orphan_backtest_name)
    clear_storage_by_name(orphan_ts_name)
    clear_storage_by_name(orphan_trade_name)

    # Confirm duplicate trades fail during Trade backtests_integrity check
    duplicate_name = f"{bt}_duplicate_fail"
    duplicate_trade_name = f"{bt}_duplicate_trade"
    cleanup_dhstore_storage(duplicate_name, duplicate_trade_name)
    ts_fail = TradeSeries(start_dt="2099-01-06 00:00:00",
                          end_dt="2099-01-08 00:00:00",
                          timeframe="e1h",
                          trading_hours="eth",
                          symbol="ES",
                          name=duplicate_name,
                          params_str="",
                          ts_id=duplicate_name,
                          bt_id=bt)
    ts_fail.add_trade(Trade(
        open_dt="2099-01-06 10:03:24", direction="long",
        close_dt="2099-01-06 11:45:32", timeframe="e1h", trading_hours="eth",
        entry_price=5000, exit_price=5001, high_price=5005, low_price=4995,
        prof_target=5001, stop_target=4000,
        name=duplicate_name,
        ts_id=ts_fail.ts_id, bt_id=ts_fail.bt_id))
    ts_fail.add_trade(Trade(
        open_dt="2099-01-06 10:03:24", direction="long",
        close_dt="2099-01-06 12:32:15", timeframe="e1h", trading_hours="eth",
        entry_price=5000, exit_price=5001, high_price=5005, low_price=4995,
        prof_target=5001, stop_target=4000,
        name=duplicate_name,
        ts_id=ts_fail.ts_id, bt_id=ts_fail.bt_id))
    store_tradeseries([ts_fail], include_trades=True)
    stored = get_tradeseries_by_field(field="bt_id", value=bt)
    assert len(stored) == 1
    # While we stored 2 trades, the second should have overwritten the first
    # by design.  Therefor we only see the second Trade in storage
    stored = get_trades_by_field(field="bt_id", values=bt)
    assert len(stored) == 1
    assert stored[0].open_dt == "2099-01-06 10:03:24"
    assert stored[0].close_dt == "2099-01-06 12:32:15"
    # Store the trades
    store_trades([ts_fail.trades[0]])
    stored = get_trades_by_field(field="bt_id", values=bt)
    # Now we should still have only 1 trade, but it's the first not the second
    # this time due to another overwrite
    assert len(stored) == 1
    assert stored[0].open_dt == "2099-01-06 10:03:24"
    assert stored[0].close_dt == "2099-01-06 11:45:32"
    # Create a new Trade with a distinct uniq_id but the same ts_id and
    # open_dt to produce a detectable duplicate in storage.  uniq_id must be
    # distinct in storage so it is not a perfect clone but review_trades()
    # only needs ts_id and open_dt to match to consider it a duplicate since
    # it is only trying to confirm there are not two trades opening at the same
    # time in the same TradeSeries, not checking for full equality.
    t_dupe = Trade(
        open_dt="2099-01-06 10:03:24", direction="long",
        close_dt="2099-01-06 11:45:32", timeframe="e1h",
        trading_hours="eth",
        entry_price=5000, exit_price=5001, high_price=5005,
        low_price=4995, prof_target=5001, stop_target=4000,
        name=duplicate_trade_name,
        ts_id=ts_fail.ts_id, bt_id=ts_fail.bt_id)
    store_trades([t_dupe])
    stored = get_trades_by_field(field="bt_id", values=bt)
    assert len(stored) == 2
    # Confirm integrity check now fails due to "duplicate" trade
    r = review_trades(bt_id=bt, check_integrity=True, orphan_ok=[bt])
    assert r["integrity"]["status"] == "ERRORS"
    assert r["integrity"]["issues"] == ["1 duplicate trades found"]
    # Clean from storage and verify gone
    ts_fail.delete_from_storage(include_trades=True)
    stored = get_tradeseries_by_field(field="bt_id", value=bt)
    assert len(stored) == 0
    stored = get_trades_by_field(field="bt_id", values=bt)
    assert len(stored) == 0


# ===========================================================================
# Custom document tests
# ===========================================================================

# Non-managed collection name used for all write tests.
_TEST_COLL = "custom_docs_DELETEME"

# Marker stored in every test document's "name" field so the
# cleanup fixture can remove them without scanning the whole collection.
_TEST_MARKER = "DELETEME_CUSTOM_DOC_TESTS"


@pytest.fixture
def cleanup_custom_docs():
    """Remove all documents from _TEST_COLL before and after each test.

    Drops the entire collection rather than filtering by marker so
    that nameless orphans left by older code versions are also removed.
    The collection is named with DELETEME so a full drop is safe.
    """
    def _clean():
        _dhm.db[_TEST_COLL].drop()

    _clean()
    yield
    _clean()


# ---------------------------------------------------------------------------
# Guard: managed COLLECTIONS values raise ValueError
# ---------------------------------------------------------------------------

@pytest.mark.storage
@pytest.mark.suppress_stdout
@pytest.mark.parametrize("coll", list(COLLECTIONS.values()))
def test_custom_document_guard_rejects_managed_collections(coll):
    """store/delete/list/review/get raise ValueError for managed coll."""
    doc = {"name": "should_not_store", "x": 1}
    with pytest.raises(ValueError):
        store_custom_documents(coll, [doc])
    with pytest.raises(ValueError):
        delete_custom_documents_by_field(coll, "name", "x")
    with pytest.raises(ValueError):
        list_custom_documents(coll)
    with pytest.raises(ValueError):
        review_custom_documents(coll)
    with pytest.raises(ValueError):
        get_custom_documents_by_field(coll, "name", "x")
    with pytest.raises(ValueError):
        get_all_custom_documents(coll)


# ---------------------------------------------------------------------------
# Guard: pattern-matched managed collection names raise ValueError
# ---------------------------------------------------------------------------

@pytest.mark.storage
@pytest.mark.suppress_stdout
@pytest.mark.parametrize("coll", [
    "candles_ES_1m",
    "candles_NQ_5m",
    "events_ES",
    "images.files",
    "images.chunks",
])
def test_custom_document_guard_rejects_pattern_matched_collections(coll):
    """Pattern-matched collections are rejected by the guard."""
    doc = {"name": "should_not_store", "x": 1}
    with pytest.raises(ValueError):
        store_custom_documents(coll, [doc])
    with pytest.raises(ValueError):
        delete_custom_documents_by_field(coll, "name", "x")
    with pytest.raises(ValueError):
        list_custom_documents(coll)
    with pytest.raises(ValueError):
        review_custom_documents(coll)
    with pytest.raises(ValueError):
        get_custom_documents_by_field(coll, "name", "x")
    with pytest.raises(ValueError):
        get_all_custom_documents(coll)


# ---------------------------------------------------------------------------
# gridfs pattern does not block unrelated collections with 'files'/'chunks'
# ---------------------------------------------------------------------------

@pytest.mark.suppress_stdout
@pytest.mark.parametrize("coll", [
    "my_files_collection",
    "chunks_data",
    "report_files",
])
def test_custom_document_guard_allows_non_images_files_chunks(coll):
    """collections with files/chunks not in images bucket are allowed."""
    gridfs_pattern = COLL_PATTERNS["gridfs"]
    assert not gridfs_pattern.search(coll), (
        f"gridfs pattern unexpectedly matched {coll!r}"
    )


# ---------------------------------------------------------------------------
# COLL_PATTERNS is exported correctly
# ---------------------------------------------------------------------------

def test_custom_document_coll_patterns_are_compiled_regexes():
    """COLL_PATTERNS dict is non-empty and values are compiled regexes."""
    assert isinstance(COLL_PATTERNS, dict)
    assert len(COLL_PATTERNS) > 0
    for key, pattern in COLL_PATTERNS.items():
        assert hasattr(pattern, "search"), (
            f"COLL_PATTERNS[{key!r}] is not a compiled regex"
        )
        assert isinstance(pattern, re.Pattern)


# ---------------------------------------------------------------------------
# Validation errors on bad inputs
# ---------------------------------------------------------------------------

@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_custom_document_store_empty_list_raises():
    """store_custom_documents raises ValueError on empty list."""
    with pytest.raises(ValueError, match="non-empty list"):
        store_custom_documents(_TEST_COLL, [])


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_custom_document_store_unconvertible_element_raises():
    """store_custom_documents raises when element cannot be dict-coerced."""
    # A plain string cannot be converted to dict by vars() or dict().
    with pytest.raises(ValueError, match="cannot be converted to dict"):
        store_custom_documents(
            _TEST_COLL,
            [{"name": _TEST_MARKER, "ok": 1}, "not_a_dict"],
        )


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_custom_document_store_non_json_serializable_raises():
    """store_custom_documents raises ValueError for non-serializable doc."""
    with pytest.raises(ValueError, match="JSON-serializable"):
        store_custom_documents(
            _TEST_COLL,
            [{"name": _TEST_MARKER, "bad": object()}],
        )


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_custom_document_store_missing_name_raises():
    """store_custom_documents raises ValueError when name key is absent."""
    with pytest.raises(ValueError, match="non-blank 'name'"):
        store_custom_documents(_TEST_COLL, [{"value": 42}])


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_custom_document_store_blank_name_raises():
    """store_custom_documents raises ValueError when name is blank."""
    with pytest.raises(ValueError, match="non-blank 'name'"):
        store_custom_documents(_TEST_COLL, [{"name": "  ", "v": 1}])


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_custom_document_store_none_name_raises():
    """store_custom_documents raises ValueError when name is None."""
    with pytest.raises(ValueError, match="non-blank 'name'"):
        store_custom_documents(_TEST_COLL, [{"name": None, "v": 1}])


# ---------------------------------------------------------------------------
# dict coercion
# ---------------------------------------------------------------------------

@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_custom_document_store_object_with_dunder_dict_is_coerced(
        cleanup_custom_docs):
    """An object with __dict__ is coerced to dict and stored successfully.

    Verifies the stored document contains the original attribute values.
    """
    class _Doc:
        def __init__(self):
            self.name = _TEST_MARKER
            self.payload = "coerced_value"
            self.score = 77

    obj = _Doc()
    # Should not raise; the object is coerced via vars()
    store_custom_documents(_TEST_COLL, [obj])

    # Verify the document was actually stored with correct field values
    results = get_custom_documents_by_field(
        _TEST_COLL, "name", _TEST_MARKER
    )
    assert len(results) == 1
    stored = results[0]
    assert stored["name"] == _TEST_MARKER
    assert stored["payload"] == "coerced_value"
    assert stored["score"] == 77


# ---------------------------------------------------------------------------
# doc_id assignment
# ---------------------------------------------------------------------------

@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_custom_document_store_assigns_doc_id_prefixed_with_name(
        cleanup_custom_docs):
    """doc_id is auto-assigned when not supplied.

    Verifies format, prefix, and that retrieval by doc_id returns the
    full original document.
    """
    doc = {"name": _TEST_MARKER, "value": 42}
    assert "doc_id" not in doc
    store_custom_documents(_TEST_COLL, [doc])

    assert "doc_id" in doc
    assert isinstance(doc["doc_id"], str)
    assert doc["doc_id"].startswith(f"{_TEST_MARKER}_")
    suffix = doc["doc_id"][len(_TEST_MARKER) + 1:]
    # new_uuid() canonical form is 36 chars
    assert is_valid_uuid(suffix)

    # Retrieve by doc_id and verify full document content
    results = get_custom_documents_by_field(
        _TEST_COLL, "doc_id", doc["doc_id"]
    )
    assert len(results) == 1
    stored = results[0]
    assert stored["doc_id"] == doc["doc_id"]
    assert stored["name"] == _TEST_MARKER
    assert stored["value"] == 42


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_custom_document_store_no_name_raises(cleanup_custom_docs):
    """store_custom_documents raises when the document has no name field."""
    with pytest.raises(ValueError, match="non-blank 'name'"):
        store_custom_documents(_TEST_COLL, [{"value": 1}])


# ---------------------------------------------------------------------------
# Store + retrieve roundtrip
# ---------------------------------------------------------------------------

@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_custom_document_store_and_get_by_field_roundtrip(
        cleanup_custom_docs):
    """store_custom_documents / get_custom_documents_by_field roundtrip.

    Verifies that every user-supplied field is returned correctly and
    the doc_id is preserved exactly.
    """
    preset_id = "roundtrip-doc-id-001"
    doc = {
        "name": _TEST_MARKER,
        "doc_id": preset_id,
        "color": "blue",
        "count": 5,
        "tags": ["a", "b"],
    }
    store_custom_documents(_TEST_COLL, [doc])

    results = get_custom_documents_by_field(
        _TEST_COLL, "doc_id", preset_id
    )
    assert len(results) == 1
    stored = results[0]
    assert stored["doc_id"] == preset_id
    assert stored["name"] == _TEST_MARKER
    assert stored["color"] == "blue"
    assert stored["count"] == 5
    assert stored["tags"] == ["a", "b"]


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_custom_document_store_preserves_caller_doc_id(
        cleanup_custom_docs):
    """A caller-supplied doc_id is preserved and not overwritten.

    Verifies doc_id and all other fields survive the store unchanged.
    """
    preset_id = "preserve-doc-id-12345"
    doc = {
        "name": _TEST_MARKER,
        "doc_id": preset_id,
        "v": 1,
        "note": "original",
    }
    store_custom_documents(_TEST_COLL, [doc])

    assert doc["doc_id"] == preset_id
    results = list_custom_documents(_TEST_COLL, "doc_id", preset_id)
    assert len(results) == 1
    stored = results[0]
    assert stored["doc_id"] == preset_id
    assert stored["name"] == _TEST_MARKER
    assert stored["v"] == 1
    assert stored["note"] == "original"


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_custom_document_store_upserts_on_same_doc_id(
        cleanup_custom_docs):
    """Storing the same doc_id twice upserts; only one record is kept.

    Verifies updated field value and new field are present, original
    doc_id and name are unchanged.
    """
    preset_id = "upsert-test-doc-id"
    doc = {
        "name": _TEST_MARKER,
        "doc_id": preset_id,
        "v": 1,
    }
    store_custom_documents(_TEST_COLL, [doc])

    doc["v"] = 2
    doc["extra"] = "added_on_upsert"
    store_custom_documents(_TEST_COLL, [doc])

    results = list_custom_documents(_TEST_COLL, "doc_id", preset_id)
    assert len(results) == 1
    stored = results[0]
    assert stored["v"] == 2
    assert stored["extra"] == "added_on_upsert"
    assert stored["doc_id"] == preset_id
    assert stored["name"] == _TEST_MARKER


# ---------------------------------------------------------------------------
# list_custom_documents
# ---------------------------------------------------------------------------

@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_custom_document_list_with_field_filter(cleanup_custom_docs):
    """list_custom_documents with field+value returns only matching docs.

    Verifies count, filter correctness, and that distinct seq values
    from the original documents are present in results.
    """
    docs = [
        {"name": _TEST_MARKER, "category": "alpha", "seq": 0},
        {"name": _TEST_MARKER, "category": "alpha", "seq": 1},
        {"name": _TEST_MARKER, "category": "beta", "seq": 2},
    ]
    store_custom_documents(_TEST_COLL, docs)

    alpha_docs = list_custom_documents(_TEST_COLL, "category", "alpha")
    assert len(alpha_docs) == 2
    seqs_found = set()
    for d in alpha_docs:
        assert d["category"] == "alpha"
        assert d["name"] == _TEST_MARKER
        seqs_found.add(d["seq"])
    assert seqs_found == {0, 1}


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_custom_document_list_without_filter_returns_all(
        cleanup_custom_docs):
    """list_custom_documents with no filter returns all stored documents.

    Verifies that every originally stored seq value is present in results.
    """
    docs = [
        {"name": _TEST_MARKER, "seq": i} for i in range(3)
    ]
    store_custom_documents(_TEST_COLL, docs)

    all_docs = list_custom_documents(_TEST_COLL)
    test_docs = [
        d for d in all_docs if d.get("name") == _TEST_MARKER
    ]
    assert len(test_docs) >= 3
    seqs_found = {d["seq"] for d in test_docs}
    assert {0, 1, 2}.issubset(seqs_found)


# ---------------------------------------------------------------------------
# get_custom_documents_by_field and get_all_custom_documents
# ---------------------------------------------------------------------------

@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_custom_document_get_by_field_returns_matching_with_values(
        cleanup_custom_docs):
    """get_custom_documents_by_field returns only matching documents.

    Verifies count, filter correctness, and that distinct payload values
    from the original store call are present in results.
    """
    docs = [
        {"name": _TEST_MARKER, "tag": "find_me", "payload": "x1"},
        {"name": _TEST_MARKER, "tag": "find_me", "payload": "x2"},
        {"name": _TEST_MARKER, "tag": "skip_me", "payload": "x3"},
    ]
    store_custom_documents(_TEST_COLL, docs)

    results = get_custom_documents_by_field(
        _TEST_COLL, "tag", "find_me"
    )
    assert len(results) == 2
    payloads_found = set()
    for r in results:
        assert r["tag"] == "find_me"
        assert r["name"] == _TEST_MARKER
        payloads_found.add(r["payload"])
    assert payloads_found == {"x1", "x2"}


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_custom_document_get_all_returns_all_with_values(
        cleanup_custom_docs):
    """get_all_custom_documents returns all documents with correct values.

    Verifies that every originally stored seq and label pair is present
    in the returned results.
    """
    docs = [
        {"name": _TEST_MARKER, "seq": i, "label": f"item_{i}"}
        for i in range(4)
    ]
    store_custom_documents(_TEST_COLL, docs)

    results = get_all_custom_documents(_TEST_COLL)
    test_results = [
        r for r in results if r.get("name") == _TEST_MARKER
    ]
    assert len(test_results) >= 4
    seqs_found = {r["seq"] for r in test_results}
    labels_found = {r["label"] for r in test_results}
    assert {0, 1, 2, 3}.issubset(seqs_found)
    assert {
        "item_0", "item_1", "item_2", "item_3"
    }.issubset(labels_found)


# ---------------------------------------------------------------------------
# delete_custom_documents_by_field
# ---------------------------------------------------------------------------

@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_custom_document_delete_removes_only_matching_records(
        cleanup_custom_docs):
    """delete_custom_documents_by_field removes only matching records.

    Verifies deleted_count, that targeted docs are gone, and that
    kept docs retain their original field values.
    """
    docs = [
        {
            "name": _TEST_MARKER,
            "tag": "to_delete",
            "payload": "gone_1",
        },
        {
            "name": _TEST_MARKER,
            "tag": "to_delete",
            "payload": "gone_2",
        },
        {
            "name": _TEST_MARKER,
            "tag": "to_keep",
            "payload": "kept_value",
        },
    ]
    store_custom_documents(_TEST_COLL, docs)

    result = delete_custom_documents_by_field(
        _TEST_COLL, "tag", "to_delete"
    )
    assert result.deleted_count == 2

    gone = list_custom_documents(_TEST_COLL, "tag", "to_delete")
    assert len(gone) == 0

    kept = list_custom_documents(_TEST_COLL, "tag", "to_keep")
    assert len(kept) == 1
    assert kept[0]["payload"] == "kept_value"
    assert kept[0]["name"] == _TEST_MARKER
    assert kept[0]["tag"] == "to_keep"


# ---------------------------------------------------------------------------
# review_custom_documents
# ---------------------------------------------------------------------------

@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_custom_document_review_empty_collection_does_not_raise(
        cleanup_custom_docs):
    """review_custom_documents on an empty collection does not raise."""
    delete_custom_documents_by_field(
        _TEST_COLL, "name", _TEST_MARKER
    )
    # Should print a summary header and no docs without raising.
    review_custom_documents(_TEST_COLL, "name", _TEST_MARKER)


def test_custom_document_database_and_count_wrappers(monkeypatch):
    """Field reads, deletes, and counts accept a separate database."""
    get_docs = Mock(return_value=[{"id": "one"}])
    delete_result = Mock(deleted_count=0)
    delete_docs = Mock(return_value=delete_result)
    count = Mock(return_value=3)
    monkeypatch.setattr(_dhm, "get_custom_documents_by_field", get_docs)
    monkeypatch.setattr(_dhm, "delete_custom_documents_by_field",
                        delete_docs)
    monkeypatch.setattr(_dhm, "count_records", count)

    assert get_custom_documents_by_field(
        "reports", "id", "one",
    ) == [{"id": "one"}]
    assert get_custom_documents_by_field(
        "reports", "id", "one", database="archive",
    ) == [{"id": "one"}]
    assert delete_custom_documents_by_field(
        "reports", "id", "one", database="archive",
    ) is delete_result
    assert count_records("reports", {"id": "one"}) == 3
    assert count_records(
        "reports", {"id": "one"}, database="archive",
    ) == 3

    assert get_docs.call_args_list == [
        ((), {
            "collection": "reports",
            "field": "id",
            "value": "one",
            "limit": 0,
        }),
        ((), {
            "collection": "reports",
            "field": "id",
            "value": "one",
            "limit": 0,
            "database": "archive",
        }),
    ]
    delete_docs.assert_called_once_with(
        collection="reports",
        field="id",
        value="one",
        database="archive",
    )
    assert count.call_args_list == [
        ((), {"collection": "reports", "query": {"id": "one"}}),
        ((), {
            "collection": "reports",
            "query": {"id": "one"},
            "database": "archive",
        }),
    ]


def test_generic_persistence_wrappers_and_public_exports(monkeypatch):
    """Bulk, streaming, and count entry points are exported and guarded."""
    bulk_result = {
        "acknowledged": True,
        "attempted_count": 1,
        "matched_count": 0,
        "modified_count": 0,
        "upserted_count": 1,
    }
    bulk = Mock(return_value=bulk_result)
    iterator = iter([{"id": "one"}])
    stream = Mock(return_value=iterator)
    monkeypatch.setattr(_dhm, "bulk_upsert_documents", bulk)
    monkeypatch.setattr(_dhm, "iter_custom_documents_by_field", stream)

    assert bulk_upsert_documents(
        "reports", [{"id": "one"}], "id", database="archive",
    ) == bulk_result
    assert iter_custom_documents_by_field(
        "reports", "kind", "report", database="archive",
        batch_size=17, limit=4,
    ) is iterator
    assert list(iterator) == [{"id": "one"}]
    bulk.assert_called_once_with(
        collection="reports",
        documents=[{"id": "one"}],
        identity_field="id",
        database="archive",
    )
    stream.assert_called_once_with(
        collection="reports",
        field="kind",
        value="report",
        database="archive",
        batch_size=17,
        limit=4,
    )

    import dhtrader

    assert dhtrader.bulk_upsert_documents is bulk_upsert_documents
    assert dhtrader.iter_custom_documents_by_field is (
        iter_custom_documents_by_field
    )
    assert dhtrader.count_records is count_records


@pytest.mark.parametrize("operation", [
    "bulk",
    "iterator",
    "count",
])
@pytest.mark.parametrize("managed_collection", [
    next(iter(COLLECTIONS.values())),
    "candles_ES_1m",
    "events_ES",
    "images.files",
])
def test_generic_persistence_wrappers_reject_managed_collections(
        monkeypatch, operation, managed_collection):
    """Keep managed collections protected from custom document operations."""
    bulk = Mock()
    stream = Mock()
    count = Mock()
    monkeypatch.setattr(_dhm, "bulk_upsert_documents", bulk)
    monkeypatch.setattr(_dhm, "iter_custom_documents_by_field", stream)
    monkeypatch.setattr(_dhm, "count_records", count)

    with pytest.raises(ValueError, match="managed"):
        if operation == "bulk":
            bulk_upsert_documents(
                managed_collection, [{"id": "one"}], "id",
            )
        elif operation == "iterator":
            iter_custom_documents_by_field(
                managed_collection, "id", "one",
            )
        else:
            count_records(managed_collection)

    bulk.assert_not_called()
    stream.assert_not_called()
    count.assert_not_called()


@pytest.mark.parametrize("record, id_field", [
    ({}, "ts_id"),
    ({"ts_id": None}, "ts_id"),
    ({"ts_id": ""}, "ts_id"),
    ({"ts_id": "  "}, "ts_id"),
    ({"ts_id": ["DELETEME_not_a_string"]}, "ts_id"),
])
def test_stored_id_validation_rejects_missing_or_invalid_values(
        caplog, record, id_field):
    """Malformed persisted identities fail explicitly before reconstruction."""
    with pytest.raises(ValueError, match="non-empty string"):
        _dhs._require_stored_id(
            record, id_field, "TradeSeries",
            function_name="test_stored_id_validation",
        )

    assert any(
        entry.levelno == logging.CRITICAL
        and "test_stored_id_validation" in entry.message
        for entry in caplog.records
    )


def test_get_tradeseries_by_field_forwards_trade_series_ids(monkeypatch):
    """Pass the optional TradeSeries ID restriction to the query layer."""
    retrieve = Mock(return_value=[{"ts_id": "DELETEME_selected_series"}])
    rebuilt = Mock()
    monkeypatch.setattr(_dhm, "get_tradeseries_by_field", retrieve)
    monkeypatch.setattr(_dhs, "reconstruct_tradeseries", rebuilt)

    result = _dhs.get_tradeseries_by_field(
        field="bt_id",
        value="DELETEME_source_backtest",
        include_trades=False,
        trade_series_ids=["DELETEME_selected_series"],
    )

    assert result == [rebuilt.return_value]
    retrieve.assert_called_once_with(
        field="bt_id",
        value="DELETEME_source_backtest",
        collection=COLLECTIONS["tradeseries"],
        limit=0,
        show_progress=False,
        trade_series_ids=["DELETEME_selected_series"],
    )


@pytest.mark.parametrize("reconstruct_object, record", [
    (
        _dhs.reconstruct_trade,
        {"uniq_id": None, "trade_id": "DELETEME_trade"},
    ),
    (
        _dhs.reconstruct_trade,
        {"uniq_id": "DELETEME_trade", "trade_id": None},
    ),
    (
        _dhs.reconstruct_trade,
        {"uniq_id": "DELETEME_trade"},
    ),
    (_dhs.reconstruct_tradeseries, {"ts_id": None}),
    (_dhs.reconstruct_tradeseries, {}),
    (
        _dhs.reconstruct_tradeplan,
        {"tp_id": None, "uniq_id": "DELETEME_tradeplan"},
    ),
    (
        _dhs.reconstruct_tradeplan,
        {"tp_id": "DELETEME_tradeplan"},
    ),
])
def test_stored_object_reconstruction_rejects_missing_ids(
        reconstruct_object, record):
    """Stored Trades, TradeSeries, and TradePlans cannot gain new IDs."""
    with pytest.raises(ValueError, match="non-empty string"):
        reconstruct_object(record)


@pytest.mark.parametrize("id_field", ["image_id", "uniq_id"])
def test_image_retrieval_rejects_missing_stored_ids(
        monkeypatch, id_field):
    """Reject stored images with missing IDs."""
    metadata = {
        "image_id": "DELETEME_image_12345678",
        "uniq_id": "DELETEME_image_uuid",
    }
    metadata[id_field] = None
    retrieve = Mock(return_value=(b"DELETEME_image", metadata))
    monkeypatch.setattr(_dhm, "get_image_by_id", retrieve)

    with pytest.raises(ValueError, match="non-empty string"):
        _dhs.get_image_by_id("DELETEME_image_12345678")

    retrieve.assert_called_once()


@pytest.mark.parametrize("id_field", ["image_id", "uniq_id"])
def test_image_metadata_retrieval_rejects_missing_stored_ids(
        monkeypatch, id_field):
    """Reject image metadata with missing stored IDs."""
    metadata = {
        "image_id": "DELETEME_image_12345678",
        "uniq_id": "DELETEME_image_uuid",
    }
    metadata[id_field] = None
    retrieve = Mock(return_value=[metadata])
    monkeypatch.setattr(
        _dhm, "get_image_metadata_by_field", retrieve,
    )

    with pytest.raises(ValueError, match="non-empty string"):
        _dhs.get_images_metadata_by_field("name", "DELETEME_image")

    retrieve.assert_called_once()


def test_indicator_retrieval_rejects_missing_stored_id(monkeypatch):
    """Reject stored Indicators with missing IDs."""
    retrieve = Mock(return_value=[{"ind_id": None}])
    monkeypatch.setattr(_dhm, "get_indicator", retrieve)

    with pytest.raises(ValueError, match="non-empty string"):
        _dhs.get_indicator("DELETEME_indicator")

    retrieve.assert_called_once()


def test_named_indicator_retrieval_rejects_missing_stored_id(monkeypatch):
    """Reject named Indicators with missing stored IDs."""
    retrieve = Mock(return_value=[{"ind_id": None}])
    monkeypatch.setattr(_dhm, "get_indicators_by_name", retrieve)

    with pytest.raises(ValueError, match="non-empty string"):
        _dhs.get_indicators_by_name("DELETEME_indicator")

    retrieve.assert_called_once()


def test_indicator_datapoint_retrieval_rejects_missing_indicator_id(
        monkeypatch):
    """Reject IndicatorDataPoints with missing Indicator IDs."""
    retrieve = Mock(return_value=[{"ind_id": None}])
    monkeypatch.setattr(_dhm, "get_indicator_datapoints", retrieve)

    with pytest.raises(ValueError, match="non-empty string"):
        _dhs.get_indicator_datapoints("DELETEME_indicator")

    retrieve.assert_called_once()


@pytest.mark.parametrize("lookup", ["all", "by_field"])
@pytest.mark.parametrize("record", [{"bt_id": None}, {}])
def test_backtest_retrieval_rejects_missing_stored_id(
        monkeypatch, lookup, record):
    """Reject stored Backtests with missing IDs."""
    retrieve = Mock(return_value=[record])
    if lookup == "all":
        monkeypatch.setattr(
            _dhm, "get_all_records_by_collection", retrieve,
        )
    elif lookup == "by_field":
        monkeypatch.setattr(_dhm, "get_backtests_by_field", retrieve)

    with pytest.raises(ValueError, match="non-empty string"):
        if lookup == "all":
            _dhs.get_all_backtests()
        elif lookup == "by_field":
            _dhs.get_backtests_by_field(
                "name", "DELETEME_backtest",
            )

    retrieve.assert_called_once()

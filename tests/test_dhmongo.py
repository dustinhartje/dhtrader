"""Tests for dhmongo low-level MongoDB operation functions."""
from copy import deepcopy
import pytest
from unittest.mock import Mock
from dhtrader.dhmongo import (
    delete_backtests,
    delete_candles_by_field,
    delete_events_by_field,
    delete_indicator,
    delete_trades_by_field,
    delete_tradeseries,
    finish_progbar,
    get_backtests_by_field,
    get_candles,
    get_events,
    get_indicator,
    get_indicator_datapoints,
    get_trades_by_field,
    get_tradeseries_by_field,
    list_collections,
    review_database,
    start_progbar,
    store_backtest,
    store_candle,
    store_event,
    store_indicator,
    store_indicator_datapoints,
    store_trades,
    store_tradeseries,
    update_progbar,
)
from dhtrader.dhcommon import dt_to_epoch
import dhtrader.dhmongo as _dhm

# ---------------------------------------------------------------------------
# Marker values used across all storage tests.
# ---------------------------------------------------------------------------
_TEST_DELETEME_NAME = "DELETEME_DHMONGO_TESTS"
_TEST_IND_ID = "DELETEME_DHMONGO_IND"
_TEST_EVENT_SYMBOL = "ES"
_TEST_MARKER_DT = "2099-12-31 22:00:00"   # far-future marker used across tests
_TEST_EVENT_DT = _TEST_MARKER_DT


@pytest.mark.parametrize("list_value", [False, True])
@pytest.mark.parametrize("bounds", [
    {}, {"start_dt": "2099-01-02 10:00:00"},
    {"end_dt": "2099-01-02 11:00:00"},
    {"start_dt": "2099-01-02 10:00:00",
     "end_dt": "2099-01-02 11:00:00"},
    {"start_dt": "2099-01-02 10:00:00",
     "end_dt": "2099-01-02 10:00:00"},
])
def test_trade_queries_bound_open_dates_before_limit(
        monkeypatch, list_value, bounds):
    """Filter in storage, including endpoints and tied opens, before limit."""
    start = dt_to_epoch("2099-01-02 10:00:00")
    end = dt_to_epoch("2099-01-02 11:00:00")
    documents = [
        {"ts_id": "DELETEME_series", "trade_id": f"DELETEME_trade_{i}",
         "open_epoch": epoch}
        for i, epoch in enumerate([start - 1, start, start, end, end + 1])
    ]
    lower = dt_to_epoch(bounds["start_dt"]) if "start_dt" in bounds else None
    upper = dt_to_epoch(bounds["end_dt"]) if "end_dt" in bounds else None
    matching = [
        doc for doc in documents
        if (lower is None or doc["open_epoch"] >= lower)
        and (upper is None or doc["open_epoch"] <= upper)
    ]
    cursor = Mock()
    cursor.sort.return_value = cursor
    cursor.limit.side_effect = lambda limit: matching[:limit]
    collection = Mock()
    collection.count_documents.return_value = len(matching)
    collection.find.return_value = cursor
    monkeypatch.setattr(_dhm, "db", {"DELETEME_trades": collection})
    predicate = {"ts_id": {"$in": ["DELETEME_series"]}} if list_value else {
        "ts_id": "DELETEME_series",
    }
    epoch_bounds = {}
    if lower is not None:
        epoch_bounds["$gte"] = lower
    if upper is not None:
        epoch_bounds["$lte"] = upper
    query = {"$and": [predicate, {"open_epoch": epoch_bounds}]} if (
        epoch_bounds
    ) else predicate
    value = ["DELETEME_series"] if list_value else "DELETEME_series"

    result = get_trades_by_field(
        field="ts_id", collection="DELETEME_trades", limit=2,
        values=value, **bounds,
    )

    assert result == matching[:2]
    collection.count_documents.assert_called_once_with(query)
    collection.find.assert_called_once_with(query)
    cursor.sort.assert_called_once_with("open_epoch", 1)
    cursor.limit.assert_called_once_with(2)


@pytest.mark.parametrize("list_value", [False, True])
def test_trade_queries_reject_reversed_dates_before_database_query(
        monkeypatch, list_value):
    """Reject reversed Trade dates before querying the database."""
    collection = Mock()
    monkeypatch.setattr(_dhm, "db", {"DELETEME_trades": collection})
    value = [] if list_value else "DELETEME_series"

    with pytest.raises(ValueError, match="start_dt must not exceed end_dt"):
        get_trades_by_field(
            field="ts_id", collection="DELETEME_trades",
            start_dt="2099-01-03 00:00:00",
            end_dt="2099-01-02 00:00:00", values=value,
        )

    collection.count_documents.assert_not_called()
    collection.find.assert_not_called()


def test_trade_query_with_empty_value_list_skips_database(monkeypatch):
    """Skip the database query when the Trade search list is empty."""
    collection = Mock()
    monkeypatch.setattr(_dhm, "db", {"DELETEME_trades": collection})

    result = get_trades_by_field(
        field="trade_id", values=[], collection="DELETEME_trades",
        start_dt="2099-01-02 10:00:00", end_dt="2099-01-02 11:00:00",
    )

    assert result == []
    collection.count_documents.assert_not_called()
    collection.find.assert_not_called()


@pytest.mark.parametrize("trade_series_ids", [
    None, [], ["DELETEME_selected_series_a", "DELETEME_selected_series_b"],
])
def test_tradeseries_query_applies_optional_id_filter(
        monkeypatch, trade_series_ids):
    """Combine Backtest and optional TradeSeries IDs in the Mongo query."""
    documents = [{"ts_id": "DELETEME_selected_series_a"}]
    cursor = Mock()
    cursor.limit.return_value = documents
    collection = Mock()
    collection.count_documents.return_value = len(documents)
    collection.find.return_value = cursor
    monkeypatch.setattr(_dhm, "db", {"DELETEME_tradeseries": collection})

    result = get_tradeseries_by_field(
        field="bt_id",
        value="DELETEME_source_backtest",
        collection="DELETEME_tradeseries",
        trade_series_ids=trade_series_ids,
    )

    backtest_query = {"bt_id": "DELETEME_source_backtest"}
    expected_query = (
        {"$and": [
            backtest_query,
            {"ts_id": {"$in": trade_series_ids}},
        ]}
        if trade_series_ids else backtest_query
    )
    assert result == documents
    collection.count_documents.assert_called_once_with(expected_query)
    collection.find.assert_called_once_with(expected_query)
    cursor.limit.assert_called_once_with(0)


@pytest.mark.parametrize(
    ("values", "predicate"),
    [
        ("DELETEME_series", {"ts_id": "DELETEME_series"}),
        (["DELETEME_a", "DELETEME_b"],
         {"ts_id": {"$in": ["DELETEME_a", "DELETEME_b"]}}),
    ],
)
@pytest.mark.parametrize(
    ("bounds", "epoch_bounds"),
    [
        ({}, {}),
        ({"start_dt": "2099-01-02 10:00:00"},
         {"$gte": dt_to_epoch("2099-01-02 10:00:00")}),
        ({"end_dt": "2099-01-02 11:00:00"},
         {"$lte": dt_to_epoch("2099-01-02 11:00:00")}),
        ({"start_dt": "2099-01-02 10:00:00",
          "end_dt": "2099-01-02 11:00:00"},
         {"$gte": dt_to_epoch("2099-01-02 10:00:00"),
          "$lte": dt_to_epoch("2099-01-02 11:00:00")}),
    ],
)
def test_trade_count_only_counts_in_the_database(
        monkeypatch, values, predicate, bounds, epoch_bounds):
    """count_only uses the same match as the Trade query, loading nothing."""
    collection = Mock()
    collection.count_documents.return_value = 7
    monkeypatch.setattr(_dhm, "db", {"DELETEME_trades": collection})
    query = {"$and": [predicate, {"open_epoch": epoch_bounds}]} if (
        epoch_bounds
    ) else predicate

    result = get_trades_by_field(
        field="ts_id", values=values, collection="DELETEME_trades",
        count_only=True, **bounds,
    )

    assert result == 7
    collection.count_documents.assert_called_once_with(query)
    collection.find.assert_not_called()


@pytest.mark.parametrize(("limit", "expected"), [(3, 3), (0, 7), (10, 7)])
def test_trade_count_only_honors_limit(monkeypatch, limit, expected):
    """The count equals the length the same call would return."""
    collection = Mock()
    collection.count_documents.return_value = 7
    monkeypatch.setattr(_dhm, "db", {"DELETEME_trades": collection})

    assert get_trades_by_field(
        field="ts_id", values="DELETEME_series",
        collection="DELETEME_trades", limit=limit, count_only=True,
    ) == expected
    collection.find.assert_not_called()


def test_trade_count_only_with_empty_value_list_skips_database(
        monkeypatch):
    """An empty value list counts zero without a database query."""
    collection = Mock()
    monkeypatch.setattr(_dhm, "db", {"DELETEME_trades": collection})

    assert get_trades_by_field(
        field="trade_id", values=[], collection="DELETEME_trades",
        start_dt="2099-01-02 10:00:00", end_dt="2099-01-02 11:00:00",
        count_only=True,
    ) == 0
    collection.count_documents.assert_not_called()


def test_trade_count_only_rejects_reversed_dates(monkeypatch):
    """Reversed dates raise before any database query, like the getter."""
    collection = Mock()
    monkeypatch.setattr(_dhm, "db", {"DELETEME_trades": collection})

    with pytest.raises(ValueError, match="start_dt must not exceed end_dt"):
        get_trades_by_field(
            field="ts_id", values="DELETEME_series",
            collection="DELETEME_trades", count_only=True,
            start_dt="2099-01-03 00:00:00", end_dt="2099-01-02 00:00:00",
        )

    collection.count_documents.assert_not_called()


def test_trade_date_bounds_preserve_an_open_epoch_predicate(monkeypatch):
    """Keep the original Trade search condition when adding date limits."""
    epoch = dt_to_epoch("2099-01-02 10:00:00")
    cursor = Mock()
    cursor.sort.return_value = cursor
    cursor.limit.return_value = []
    collection = Mock()
    collection.count_documents.return_value = 0
    collection.find.return_value = cursor
    monkeypatch.setattr(_dhm, "db", {"DELETEME_trades": collection})

    get_trades_by_field(
        field="open_epoch", values=epoch - 1,
        collection="DELETEME_trades", start_dt="2099-01-02 10:00:00",
    )

    collection.find.assert_called_once_with({
        "$and": [{"open_epoch": epoch - 1},
                 {"open_epoch": {"$gte": epoch}}],
    })


@pytest.fixture
def cleanup_dhmongo_storage():
    """Clean up DELETEME test records before and after each storage test.

    Uses name-based deletion for all object types so that test records
    are unambiguously identified and cleaned from production collections.
    Runs both before and after the test so that stale state from a prior
    failed run cannot affect results.
    """

    def _cleanup():
        delete_trades_by_field(
            symbol="ES",
            field="name",
            value=_TEST_DELETEME_NAME,
            collection="trades",
        )
        delete_tradeseries(
            ts_ids=[_TEST_DELETEME_NAME],
            collection="tradeseries",
        )
        delete_backtests(
            bt_ids=[_TEST_DELETEME_NAME],
            collection="backtests",
        )
        delete_indicator(
            ind_id=_TEST_IND_ID,
            meta_collection="indicators_meta",
            dp_collection="indicators_datapoints",
        )
        delete_candles_by_field(
            symbol=_TEST_EVENT_SYMBOL,
            timeframe="1m",
            field="name",
            value=_TEST_DELETEME_NAME,
        )
        delete_events_by_field(
            symbol=_TEST_EVENT_SYMBOL,
            field="name",
            value=_TEST_DELETEME_NAME,
        )

    _cleanup()
    yield
    _cleanup()


@pytest.mark.suppress_stdout
def test_start_progbar():
    """Verify start_progbar returns None when progress display is disabled."""
    # Returns None when show_progress is False
    result = start_progbar(show_progress=False, total=10, desc="test")
    assert result is None
    # Returns None when total is 0
    result2 = start_progbar(show_progress=True, total=0, desc="test")
    assert result2 is None


@pytest.mark.suppress_stdout
def test_update_and_finish_progbar_with_none():
    """Verify update_progbar and finish_progbar handle None pbar gracefully."""
    update_progbar(pbar=None, index=1, total=10)
    finish_progbar(pbar=None)


# #############################################################################
# Storage-dependent tests
# #############################################################################

@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_list_collections_returns_list():
    """Verify list_collections returns a list containing events_ES.

    Storage Usage: list_collections queries MongoDB.
    """
    result = list_collections()
    assert isinstance(result, list)
    assert "events_ES" in result


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_review_database_returns_dict():
    """Verify review_database returns dict with expected keys.

    Storage Usage: review_database queries MongoDB dbstats.
    """
    result = review_database()
    assert isinstance(result, dict)
    assert "raw" in result
    assert "overview" in result
    overview = result["overview"]
    assert "collection" in overview
    assert "objects" in overview
    assert "data_GB" in overview
    assert "storage_GB" in overview


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_store_and_get_candle_roundtrip(cleanup_dhmongo_storage):
    """Verify store_candle and get_candles work as a roundtrip.

    Uses a far-future marker datetime and name="DELETEME_DHMONGO_TESTS"
    so the test record is unambiguously identifiable.  Cleanup is driven
    by the name field via delete_candles_by_field.

    Storage Usage: store_candle writes, get_candles reads,
    delete_candles_by_field cleans up.
    """
    test_dt = _TEST_MARKER_DT
    test_epoch = dt_to_epoch(test_dt)
    test_symbol = "ES"
    test_tf = "1m"

    # Store a test candle with DELETEME name
    store_candle(
        c_datetime=test_dt,
        c_timeframe=test_tf,
        c_open=9000.0,
        c_high=9010.0,
        c_low=8990.0,
        c_close=9005.0,
        c_volume=100,
        c_symbol=test_symbol,
        c_epoch=test_epoch,
        c_date=test_dt[:10],
        c_time=test_dt[11:19],
        name=_TEST_DELETEME_NAME,
    )

    # Retrieve the candle
    results = get_candles(
        start_epoch=test_epoch,
        end_epoch=test_epoch,
        timeframe=test_tf,
        symbol=test_symbol,
    )
    assert len(results) == 1
    doc = results[0]
    assert doc["c_datetime"] == test_dt
    assert doc["c_open"] == 9000.0
    assert doc["c_high"] == 9010.0
    assert doc["c_low"] == 8990.0
    assert doc["c_close"] == 9005.0
    assert doc["c_volume"] == 100
    assert doc["c_symbol"] == test_symbol
    assert doc["name"] == _TEST_DELETEME_NAME

    # Cleanup by name field
    delete_candles_by_field(
        symbol=test_symbol,
        timeframe=test_tf,
        field="name",
        value=_TEST_DELETEME_NAME,
    )

    # Verify cleanup
    after = get_candles(
        start_epoch=test_epoch,
        end_epoch=test_epoch,
        timeframe=test_tf,
        symbol=test_symbol,
    )
    assert len(after) == 0


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_get_candles_empty_range():
    """Verify get_candles returns empty list for out-of-range epochs.

    Storage Usage: get_candles queries MongoDB.
    """
    # Use an epoch far in the future where no data should exist
    far_epoch = dt_to_epoch("2098-01-01 00:00:00")
    results = get_candles(
        start_epoch=far_epoch,
        end_epoch=far_epoch,
        timeframe="1m",
        symbol="ES",
    )
    assert isinstance(results, list)
    assert len(results) == 0


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_store_and_get_trade_roundtrip(cleanup_dhmongo_storage):
    """Verify store_trades and get_trades_by_field work as a roundtrip.

    Storage Usage: store_trades writes, get_trades_by_field reads,
    delete_trades_by_field cleans up.
    """
    test_dt = _TEST_MARKER_DT
    test_open_epoch = dt_to_epoch(test_dt)
    trade_doc = {
        "open_dt": test_dt,
        "close_dt": "2099-12-31 23:00:00",
        "direction": "long",
        "name": _TEST_DELETEME_NAME,
        "version": "1.0.0",
        "symbol": "ES",
        "ts_id": _TEST_DELETEME_NAME,
        "bt_id": _TEST_DELETEME_NAME,
        "entry_price": 9000.0,
        "exit_price": 9010.0,
        "open_epoch": test_open_epoch,
        "trade_id": f"{_TEST_DELETEME_NAME}_{test_open_epoch}",
    }

    # Store the trade
    store_trades(trades=[trade_doc], collection="trades")

    # Retrieve by name
    results = get_trades_by_field(
        field="name",
        values=_TEST_DELETEME_NAME,
        collection="trades",
    )
    assert len(results) == 1
    assert get_trades_by_field(
        field="name",
        values=_TEST_DELETEME_NAME,
        collection="trades",
        count_only=True,
    ) == 1
    assert get_trades_by_field(
        field="name",
        values=_TEST_DELETEME_NAME,
        collection="trades",
        start_dt=test_dt,
        end_dt=test_dt,
        count_only=True,
    ) == 1
    assert get_trades_by_field(
        field="name",
        values=_TEST_DELETEME_NAME,
        collection="trades",
        start_dt="2099-12-31 23:59:00",
        count_only=True,
    ) == 0
    doc = results[0]
    assert doc["open_dt"] == test_dt
    assert doc["direction"] == "long"
    assert doc["name"] == _TEST_DELETEME_NAME
    assert doc["entry_price"] == 9000.0
    assert doc["exit_price"] == 9010.0
    assert doc["trade_id"] == f"{_TEST_DELETEME_NAME}_{test_open_epoch}"

    # Delete by name field
    delete_trades_by_field(
        symbol="ES",
        field="name",
        value=_TEST_DELETEME_NAME,
        collection="trades",
    )

    # Verify deletion
    after = get_trades_by_field(
        field="name",
        values=_TEST_DELETEME_NAME,
        collection="trades",
    )
    assert len(after) == 0
    assert get_trades_by_field(
        field="name",
        values=_TEST_DELETEME_NAME,
        collection="trades",
        count_only=True,
    ) == 0


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_store_and_get_tradeseries_roundtrip(cleanup_dhmongo_storage):
    """Verify store_tradeseries and get_tradeseries_by_field roundtrip.

    Storage Usage: store_tradeseries writes, get_tradeseries_by_field
    reads, delete_tradeseries cleans up.
    """
    ts_doc = {
        "ts_id": _TEST_DELETEME_NAME,
        "name": _TEST_DELETEME_NAME,
        "bt_id": _TEST_DELETEME_NAME,
        "symbol": "ES",
        "start_dt": "2099-12-31 18:00:00",
        "end_dt": "2099-12-31 23:00:00",
    }

    # Store the tradeseries
    store_tradeseries(series=ts_doc, collection="tradeseries")

    # Retrieve by ts_id
    results = get_tradeseries_by_field(
        field="ts_id",
        value=_TEST_DELETEME_NAME,
        collection="tradeseries",
    )
    assert len(results) == 1
    doc = results[0]
    assert doc["ts_id"] == _TEST_DELETEME_NAME
    assert doc["name"] == _TEST_DELETEME_NAME

    # Delete by ts_id
    delete_tradeseries(
        ts_ids=[_TEST_DELETEME_NAME],
        collection="tradeseries",
    )

    # Verify deletion
    after = get_tradeseries_by_field(
        field="ts_id",
        value=_TEST_DELETEME_NAME,
        collection="tradeseries",
    )
    assert len(after) == 0


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_store_and_get_backtest_roundtrip(cleanup_dhmongo_storage):
    """Verify store_backtest and get_backtests_by_field work as a roundtrip.

    Storage Usage: store_backtest writes, get_backtests_by_field reads,
    delete_backtests cleans up.
    """
    bt_doc = {
        "bt_id": _TEST_DELETEME_NAME,
        "name": _TEST_DELETEME_NAME,
        "symbol": "ES",
        "start_dt": "2099-12-31 00:00:00",
        "end_dt": "2099-12-31 23:59:59",
    }

    # Store the backtest
    store_backtest(backtest=bt_doc, collection="backtests")

    # Retrieve by bt_id
    results = get_backtests_by_field(
        field="bt_id",
        value=_TEST_DELETEME_NAME,
        collection="backtests",
    )
    assert len(results) == 1
    doc = results[0]
    assert doc["bt_id"] == _TEST_DELETEME_NAME
    assert doc["name"] == _TEST_DELETEME_NAME

    # Delete by bt_id
    delete_backtests(
        bt_ids=[_TEST_DELETEME_NAME],
        collection="backtests",
    )

    # Verify deletion
    after = get_backtests_by_field(
        field="bt_id",
        value=_TEST_DELETEME_NAME,
        collection="backtests",
    )
    assert len(after) == 0


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_store_and_get_indicator_roundtrip(cleanup_dhmongo_storage):
    """Verify indicator meta and datapoint store/get/delete roundtrip.

    Storage Usage: store_indicator and store_indicator_datapoints write,
    get_indicator and get_indicator_datapoints read, delete_indicator
    removes both meta and datapoints.
    """
    ind_doc = {
        "ind_id": _TEST_IND_ID,
        "name": _TEST_DELETEME_NAME,
        "symbol": "ES",
        "timeframe": "1m",
        "type": "EMA",
        "params": {"period": 9},
    }
    dp_dt = _TEST_MARKER_DT
    dp_epoch = dt_to_epoch(dp_dt)
    dp_doc = {
        "ind_id": _TEST_IND_ID,
        "dt": dp_dt,
        "epoch": dp_epoch,
        "value": 9000.0,
    }

    # Store indicator meta and one datapoint
    store_indicator(indicator=ind_doc, meta_collection="indicators_meta")
    store_indicator_datapoints(
        datapoints=[dp_doc],
        collection="indicators_datapoints",
    )

    # Retrieve meta
    meta_results = get_indicator(
        ind_id=_TEST_IND_ID,
        meta_collection="indicators_meta",
        autoload_datapoints=False,
    )
    assert len(meta_results) == 1
    assert meta_results[0]["ind_id"] == _TEST_IND_ID
    assert meta_results[0]["name"] == _TEST_DELETEME_NAME

    # Retrieve datapoints
    dp_results = get_indicator_datapoints(
        ind_id=_TEST_IND_ID,
        dp_collection="indicators_datapoints",
        earliest_dt=dp_dt,
        latest_dt=dp_dt,
    )
    assert len(dp_results) == 1
    assert dp_results[0]["ind_id"] == _TEST_IND_ID
    assert dp_results[0]["value"] == 9000.0

    # Delete indicator meta and all its datapoints
    delete_indicator(
        ind_id=_TEST_IND_ID,
        meta_collection="indicators_meta",
        dp_collection="indicators_datapoints",
    )

    # Verify meta deleted
    after_meta = get_indicator(
        ind_id=_TEST_IND_ID,
        meta_collection="indicators_meta",
        autoload_datapoints=False,
    )
    assert len(after_meta) == 0

    # Verify datapoints deleted
    after_dps = get_indicator_datapoints(
        ind_id=_TEST_IND_ID,
        dp_collection="indicators_datapoints",
        earliest_dt=dp_dt,
        latest_dt=dp_dt,
    )
    assert len(after_dps) == 0


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_store_and_get_event_roundtrip(cleanup_dhmongo_storage):
    """Verify store_event and get_events work as a roundtrip.

    Uses name="DELETEME_DHMONGO_TESTS" for unambiguous identification
    and cleanup via delete_events_by_field.

    Storage Usage: store_event writes, get_events reads,
    delete_events_by_field cleans up.
    """
    start_epoch = dt_to_epoch(_TEST_EVENT_DT)
    end_epoch = dt_to_epoch("2099-12-31 23:00:00")

    # Store the event with DELETEME name
    store_event(
        start_dt=_TEST_EVENT_DT,
        end_dt="2099-12-31 23:00:00",
        symbol=_TEST_EVENT_SYMBOL,
        category="DELETEME_category",
        tags=["DELETEME"],
        notes="DELETEME test event for dhmongo roundtrip",
        start_epoch=start_epoch,
        end_epoch=end_epoch,
        name=_TEST_DELETEME_NAME,
    )

    # Retrieve the event
    results = get_events(
        symbol=_TEST_EVENT_SYMBOL,
        start_epoch=start_epoch,
        end_epoch=start_epoch,
    )
    matching = [e for e in results if e["start_dt"] == _TEST_EVENT_DT]
    assert len(matching) == 1
    event = matching[0]
    assert event["name"] == _TEST_DELETEME_NAME
    assert "DELETEME" in event["tags"]

    # Cleanup by name field
    delete_events_by_field(
        symbol=_TEST_EVENT_SYMBOL,
        field="name",
        value=_TEST_DELETEME_NAME,
    )

    # Verify deletion
    after = get_events(
        symbol=_TEST_EVENT_SYMBOL,
        start_epoch=start_epoch,
        end_epoch=start_epoch,
    )
    matching_after = [
        e for e in after if e["start_dt"] == _TEST_EVENT_DT
    ]
    assert len(matching_after) == 0


class _FakeDatabase:
    def __init__(self, collections):
        """Set the collections available in the fake database."""
        self.collections = collections

    def __getitem__(self, name):
        """Get a collection from the fake database by name."""
        return self.collections[name]


class _FakeClient:
    def __init__(self, databases):
        """Set the databases available in the fake client."""
        self.databases = databases

    def __getitem__(self, name):
        """Get a database from the fake client by name."""
        return self.databases[name]


class _FakeCursor:
    def __init__(self, documents, error_at=None):
        """Set up the fake cursor's documents and tracking fields."""
        self.documents = documents
        self.error_at = error_at
        self.batch_size_value = None
        self.limit_value = None
        self.close_count = 0

    def batch_size(self, size):
        """Record the requested cursor batch size."""
        self.batch_size_value = size
        return self

    def limit(self, limit):
        """Record the requested document limit."""
        self.limit_value = limit
        return self

    def __iter__(self):
        """Simulate reading documents with a result limit or a forced error."""
        for index, document in enumerate(self.documents):
            if index == self.error_at:
                raise RuntimeError("cursor iteration failed")
            if (self.limit_value is not None
                    and index >= self.limit_value):
                break
            yield document
        if self.error_at == len(self.documents):
            raise RuntimeError("cursor iteration failed")

    def close(self):
        """Count calls to close the fake cursor."""
        self.close_count += 1


def test_field_operations_and_count_target_requested_database(monkeypatch):
    """Explicit targets use the client; omission keeps the default db."""
    primary_collection = Mock()
    archive_collection = Mock()
    primary_db = _FakeDatabase({"docs": primary_collection})
    archive_db = _FakeDatabase({"docs": archive_collection})
    client = _FakeClient({"primary": primary_db, "archive": archive_db})
    monkeypatch.setattr(_dhm, "db", primary_db)
    monkeypatch.setattr(_dhm, "mc", client)
    archive_collection.find.return_value = [{"id": "archive"}]
    archive_collection.delete_many.return_value = "archive-delete"
    archive_collection.count_documents.return_value = 2
    primary_collection.find.return_value = [{"id": "primary"}]

    assert _dhm.get_custom_documents_by_field(
        "docs", "id", "archive", database="archive",
    ) == [{"id": "archive"}]
    assert _dhm.get_custom_documents_by_field(
        "docs", "id", "primary",
    ) == [{"id": "primary"}]
    assert _dhm.delete_custom_documents_by_field(
        "docs", "id", "archive", database="archive",
    ) == "archive-delete"
    assert _dhm.count_records(
        "docs", {"id": "archive"}, database="archive",
    ) == 2

    archive_collection.find.assert_called_once_with({"id": "archive"})
    archive_collection.delete_many.assert_called_once_with(
        {"id": "archive"}
    )
    archive_collection.count_documents.assert_called_once_with(
        {"id": "archive"}
    )
    primary_collection.find.assert_called_once_with({"id": "primary"})
    primary_collection.delete_many.assert_not_called()
    primary_collection.count_documents.assert_not_called()


def test_bulk_and_iterator_target_requested_database(monkeypatch):
    """Bulk writes and streaming use the named client database."""
    primary_collection = Mock()
    archive_collection = Mock()
    archive_collection.bulk_write.return_value = Mock(
        acknowledged=True,
        matched_count=0,
        modified_count=0,
        upserted_count=1,
    )
    cursor = _FakeCursor([{"id": "one"}])
    archive_collection.find.return_value = cursor
    primary_db = _FakeDatabase({"docs": primary_collection})
    archive_db = _FakeDatabase({"docs": archive_collection})
    monkeypatch.setattr(_dhm, "db", primary_db)
    monkeypatch.setattr(
        _dhm,
        "mc",
        _FakeClient({"primary": primary_db, "archive": archive_db}),
    )

    _dhm.bulk_upsert_documents(
        "docs", [{"id": "one"}], "id", database="archive",
    )
    documents = list(_dhm.iter_custom_documents_by_field(
        "docs", "kind", "report", database="archive",
    ))

    assert documents == [{"id": "one"}]
    archive_collection.bulk_write.assert_called_once()
    archive_collection.find.assert_called_once_with(
        {"kind": "report"}
    )
    assert cursor.close_count == 1
    primary_collection.bulk_write.assert_not_called()
    primary_collection.find.assert_not_called()


def test_bulk_upsert_uses_ordered_replacements_and_is_idempotent(
        monkeypatch):
    """Bulk writes use stable identity replacements without input mutation."""
    collection = Mock()
    collection.bulk_write.return_value = Mock(
        acknowledged=True,
        matched_count=1,
        modified_count=0,
        upserted_count=1,
    )
    database = _FakeDatabase({"docs": collection})
    monkeypatch.setattr(_dhm, "db", database)
    documents = [
        {"id": "first", "value": 1},
        {"id": "second", "value": {"nested": True}},
    ]
    original = deepcopy(documents)

    first_result = _dhm.bulk_upsert_documents(
        "docs", documents, "id",
    )
    second_result = _dhm.bulk_upsert_documents(
        "docs", documents, "id",
    )

    assert first_result == {
        "acknowledged": True,
        "attempted_count": 2,
        "matched_count": 1,
        "modified_count": 0,
        "upserted_count": 1,
    }
    assert second_result == first_result
    assert documents == original
    assert collection.bulk_write.call_count == 2
    for write_call in collection.bulk_write.call_args_list:
        operations = write_call.args[0]
        assert write_call.kwargs == {"ordered": True}
        assert [operation._filter for operation in operations] == [
            {"id": "first"},
            {"id": "second"},
        ]
        assert all(operation._upsert for operation in operations)
        assert [operation._doc for operation in operations] == documents


@pytest.mark.parametrize("documents, identity_field", [
    ([], "id"),
    ([{"id": "one"}, {"id": "one"}], "id"),
    ([{"id": "one"}, {"id": " "}], "id"),
    ([{"id": "one"}, {"id": "two", "payload": object()}], "id"),
    ([{"id": "one"}], " "),
])
def test_bulk_upsert_validates_entire_batch_before_writing(
        monkeypatch, documents, identity_field):
    """Invalid later entries prevent every database write."""
    collection = Mock()
    database = _FakeDatabase({"docs": collection})
    monkeypatch.setattr(_dhm, "db", database)

    with pytest.raises(ValueError):
        _dhm.bulk_upsert_documents(
            "docs", documents, identity_field,
        )

    collection.bulk_write.assert_not_called()


def test_bulk_upsert_propagates_ordered_write_errors(monkeypatch):
    """Partial ordered-write failures remain explicit to the caller."""
    from pymongo.errors import BulkWriteError

    collection = Mock()
    error = BulkWriteError({
        "writeErrors": [{
            "index": 0,
            "code": 11000,
            "errmsg": "duplicate identity",
        }],
        "nInserted": 0,
    })
    collection.bulk_write.side_effect = error
    monkeypatch.setattr(
        _dhm, "db", _FakeDatabase({"docs": collection}),
    )

    with pytest.raises(BulkWriteError) as raised:
        _dhm.bulk_upsert_documents(
            "docs", [{"id": "one"}], "id",
        )

    assert raised.value is error
    collection.bulk_write.assert_called_once()
    assert collection.bulk_write.call_args.kwargs == {"ordered": True}


def test_bulk_upsert_rejects_unacknowledged_result(monkeypatch):
    """Unacknowledged responses never become a success-shaped summary."""
    collection = Mock()
    collection.bulk_write.return_value = Mock(acknowledged=False)
    monkeypatch.setattr(
        _dhm, "db", _FakeDatabase({"docs": collection}),
    )

    with pytest.raises(RuntimeError, match="not acknowledged"):
        _dhm.bulk_upsert_documents(
            "docs", [{"id": "one"}], "id",
        )


def test_bulk_upsert_propagates_write_concern_errors(monkeypatch):
    """Write-concern failures are logged and propagated without fallback."""
    from pymongo.errors import WriteConcernError

    collection = Mock()
    error = WriteConcernError("write concern failed")
    collection.bulk_write.side_effect = error
    monkeypatch.setattr(
        _dhm, "db", _FakeDatabase({"docs": collection}),
    )

    with pytest.raises(WriteConcernError) as raised:
        _dhm.bulk_upsert_documents(
            "docs", [{"id": "one"}], "id",
        )

    assert raised.value is error


def test_custom_document_iterator_applies_batch_and_limit_and_closes(
        monkeypatch):
    """Streaming limits total results and closes on exhaustion."""
    cursor = _FakeCursor([{"id": index} for index in range(4)])
    collection = Mock()
    collection.find.return_value = cursor
    monkeypatch.setattr(
        _dhm, "db", _FakeDatabase({"docs": collection}),
    )

    documents = _dhm.iter_custom_documents_by_field(
        "docs", "group", "a", batch_size=3, limit=2,
    )

    assert next(documents) == {"id": 0}
    assert next(documents) == {"id": 1}
    with pytest.raises(StopIteration):
        next(documents)
    assert cursor.batch_size_value == 3
    assert cursor.limit_value == 2
    assert cursor.close_count == 1


def test_custom_document_iterator_batch_size_does_not_limit_results(
        monkeypatch):
    """A driver batch smaller than the result set still streams all rows."""
    cursor = _FakeCursor([{"id": index} for index in range(4)])
    collection = Mock()
    collection.find.return_value = cursor
    monkeypatch.setattr(
        _dhm, "db", _FakeDatabase({"docs": collection}),
    )

    documents = list(_dhm.iter_custom_documents_by_field(
        "docs", "group", "a", batch_size=2,
    ))

    assert documents == [{"id": index} for index in range(4)]
    assert cursor.batch_size_value == 2
    assert cursor.limit_value is None
    assert cursor.close_count == 1


def test_custom_document_iterator_closes_on_early_close_and_error(
        monkeypatch):
    """An early stop and a cursor failure both release the cursor."""
    early_cursor = _FakeCursor([{"id": 1}, {"id": 2}])
    error_cursor = _FakeCursor([{"id": 1}], error_at=0)
    collection = Mock()
    collection.find.side_effect = [early_cursor, error_cursor]
    monkeypatch.setattr(
        _dhm, "db", _FakeDatabase({"docs": collection}),
    )

    early_iterator = _dhm.iter_custom_documents_by_field(
        "docs", "group", "a",
    )
    assert next(early_iterator) == {"id": 1}
    early_iterator.close()
    assert early_cursor.close_count == 1

    error_iterator = _dhm.iter_custom_documents_by_field(
        "docs", "group", "a",
    )
    with pytest.raises(RuntimeError, match="cursor iteration failed"):
        next(error_iterator)
    assert error_cursor.close_count == 1

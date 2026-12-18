"""Tests for Backtest creation, storage, retrieval, and calculation."""
import datetime
import json
import pytest
from unittest.mock import Mock
import dhtrader.dhtypes as _dht
from dhtrader import (
    Backtest, Candle, Chart, delete_backtests, delete_backtests_by_field,
    delete_trades_by_field, delete_tradeseries_by_field, dt_as_dt,
    dt_as_str,
    get_backtests_by_field, get_trades_by_field, get_tradeseries_by_field,
    LeanCandle, store_backtests, store_trades, store_tradeseries, Symbol,
    Trade, TradeSeries)


@pytest.mark.parametrize("bounds", [
    {}, {"start_dt": "2099-01-02 10:00:00"},
    {"start_dt": "2099-01-02 10:00:00",
     "end_dt": "2099-01-02 11:00:00"},
])
@pytest.mark.parametrize("trade_series_ids", [
    None, [], ["DELETEME_selected_series"],
])
def test_Backtest_load_tradeseries_preserves_metadata_with_date_bounds(
        monkeypatch, bounds, trade_series_ids):
    """Load selected TradeSeries without changing Backtest dates or IDs."""
    backtest = create_backtest(bt_id="DELETEME_scoped_backtest")
    series = [
        Mock(ts_id="DELETEME_series_b"), Mock(ts_id="DELETEME_series_a"),
    ]
    retrieve = Mock(return_value=series)
    monkeypatch.setattr(_dht, "get_tradeseries_by_field", retrieve)
    metadata = backtest.start_dt, backtest.end_dt, backtest.bt_id

    backtest.load_tradeseries(
        **bounds, trade_series_ids=trade_series_ids,
    )

    expected_filter = (
        {"trade_series_ids": trade_series_ids}
        if trade_series_ids else {}
    )
    retrieve.assert_called_once_with(
        field="bt_id", value=backtest.bt_id, include_trades=True,
        **expected_filter, **bounds,
    )
    assert backtest.tradeseries == [series[0], series[1]]
    assert [item.ts_id for item in backtest.tradeseries] == [
        "DELETEME_series_a", "DELETEME_series_b",
    ]
    assert (backtest.start_dt, backtest.end_dt, backtest.bt_id) == metadata


def test_Backtest_remove_tradeseries_passes_own_ticker_to_storage(
        monkeypatch):
    """Delete helpers receive the backtest's own ticker and the ts_id."""
    symbol = Symbol(
        ticker="DELETEME", name="DELETEME", leverage_ratio=50.0,
        tick_size=0.25,
    )
    backtest = create_backtest(symbol=symbol)
    kept = create_tradeseries(
        symbol="DELETEME", ts_id="DELETEME_kept_series",
    )
    removed = create_tradeseries(
        symbol="DELETEME", ts_id="DELETEME_removed_series",
    )
    backtest.tradeseries = [kept, removed]
    delete_series = Mock()
    delete_trades = Mock()
    monkeypatch.setattr(_dht, "delete_tradeseries_by_field", delete_series)
    monkeypatch.setattr(_dht, "delete_trades_by_field", delete_trades)

    assert backtest.remove_tradeseries("DELETEME_removed_series") is True

    delete_series.assert_called_once_with(
        symbol="DELETEME", field="ts_id", value="DELETEME_removed_series",
    )
    delete_trades.assert_called_once_with(
        symbol="DELETEME", field="ts_id", value="DELETEME_removed_series",
    )
    assert backtest.tradeseries == [kept]


def create_trade(open_dt="2099-01-02 12:00:00",
                 direction="long",
                 timeframe="5m",
                 trading_hours="rth",
                 entry_price=5000,
                 stop_ticks=20,
                 stop_target=4995,
                 prof_ticks=20,
                 prof_target=5005,
                 name="DELETEME",
                 ts_id="DELETEME_TS",
                 ):
    """Create and return a Trade with default test parameters."""
    return Trade(open_dt=open_dt,
                 direction=direction,
                 timeframe=timeframe,
                 trading_hours=trading_hours,
                 entry_price=entry_price,
                 stop_ticks=stop_ticks,
                 stop_target=stop_target,
                 prof_ticks=prof_ticks,
                 prof_target=prof_target,
                 name=name,
                 ts_id=ts_id,
                 )


def create_tradeseries(start_dt="2099-01-01 00:00:00",
                       end_dt="2099-02-01 00:00:00",
                       timeframe="5m",
                       trading_hours="rth",
                       symbol="ES",
                       name="DELETEME",
                       params_str="a1_b2_c3_p0",
                       ts_id=None,
                       bt_id=None,
                       trades=None,
                       ):
    """Create and return a TradeSeries with default test parameters."""
    return TradeSeries(start_dt=start_dt,
                       end_dt=end_dt,
                       timeframe=timeframe,
                       trading_hours=trading_hours,
                       symbol=symbol,
                       name=name,
                       params_str=params_str,
                       ts_id=ts_id,
                       bt_id=bt_id,
                       trades=trades,
                       )


def create_backtest(start_dt="2099-01-01 00:00:00",
                    end_dt="2099-02-01 00:00:00",
                    timeframe="e1h",
                    trading_hours="eth",
                    symbol="ES",
                    name="DELETEME",
                    parameters={"a": 1, "b": "two"},
                    bt_id=None,
                    class_name="BacktestTestDeleteme",
                    chart_tf=None,
                    chart_1m=None,
                    autoload_charts=False,
                    prefer_stored=False,
                    tradeseries=None,
                    trade_family=None,
                    requested_start_dt=None,
                    requested_end_dt=None,
                    ):
    """Create a Backtest, commit its coverage and validate its attributes.

    The requested range defaults to start_dt and end_dt when not given, so a
    Backtest without coverage must pass it explicitly.  Giving start_dt and
    end_dt as None leaves the Backtest with no coverage.
    """
    if requested_start_dt is None:
        requested_start_dt = start_dt
    if requested_end_dt is None:
        requested_end_dt = end_dt
    # The coverage is committed after construction
    r = Backtest(timeframe=timeframe,
                 trading_hours=trading_hours,
                 symbol=symbol,
                 name=name,
                 parameters=parameters,
                 bt_id=bt_id,
                 class_name=class_name,
                 chart_tf=chart_tf,
                 chart_1m=chart_1m,
                 autoload_charts=autoload_charts,
                 prefer_stored=prefer_stored,
                 tradeseries=tradeseries,
                 trade_family=trade_family,
                 requested_start_dt=requested_start_dt,
                 requested_end_dt=requested_end_dt,
                 )
    assert (r.start_dt, r.end_dt) == (None, None)
    if start_dt is not None:
        r.commit_calculated_range(start_dt, end_dt)
        assert isinstance(r.start_dt, str)
        assert r.start_dt == start_dt
        assert isinstance(r.end_dt, str)
        assert r.end_dt == end_dt
        # start_dt and end_dt should be convertible to datetime objects
        assert isinstance(dt_as_dt(r.start_dt), datetime.datetime)
        assert isinstance(dt_as_dt(r.end_dt), datetime.datetime)
    assert r.requested_start_dt == dt_as_str(requested_start_dt)
    assert r.requested_end_dt == dt_as_str(requested_end_dt)
    assert isinstance(r.timeframe, str)
    assert r.timeframe == timeframe
    assert isinstance(r.name, str)
    assert r.name == name
    assert isinstance(r.parameters, dict)
    assert r.parameters == parameters
    if bt_id is None:
        assert isinstance(r.bt_id, str)
        assert name in r.bt_id
    else:
        assert r.bt_id == bt_id
    assert isinstance(r.class_name, str)
    assert r.class_name == class_name
    assert r.autoload_charts == autoload_charts
    assert r.prefer_stored == prefer_stored
    if chart_tf is None and autoload_charts is False:
        assert r.chart_tf is None
    else:
        assert isinstance(r.chart_tf, Chart)
    if chart_1m is None and autoload_charts is False:
        assert r.chart_1m is None
    else:
        assert isinstance(r.chart_1m, Chart)

    # Calculated and adjusted attributes
    # symbol should get converted to a Symbol object
    assert isinstance(r.symbol, Symbol)
    # If symbol was passed as a string, it should now be the ticker
    if isinstance(symbol, str):
        assert r.symbol.ticker == symbol
    assert isinstance(r.tradeseries, list)
    return r


def clear_storage_by_name(name: str):
    """Delete Backtests, TradeSeries, and Trades with the given name.
    """
    delete_backtests_by_field(symbol="ES", field="name", value=name)
    s_bt = get_backtests_by_field(field="name", value=name)
    assert len(s_bt) == 0
    delete_tradeseries_by_field(symbol="ES", field="name", value=name)
    s_ts = get_tradeseries_by_field(field="name", value=name)
    assert len(s_ts) == 0
    delete_trades_by_field(symbol="ES", field="name", value=name)
    s_tr = get_trades_by_field(field="name", values=name)
    assert len(s_tr) == 0


@pytest.fixture
def cleanup_backtest_storage():
    """Register Backtest test names for pre- and post-test cleanup.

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


@pytest.mark.suppress_stdout
def test_Backtest_create_and_verify_common_methods():
    """Test Backtest __init__ values, __eq__, __ne__, __str__, __repr__,
    to_clean_dict, to_json, and pretty.

    Backtest does not define brief.
    """
    bt = create_backtest()
    bt2 = create_backtest()
    diff = create_backtest(name="DELETEME_DIFFERENT")
    assert isinstance(bt, Backtest)
    # __init__
    assert bt.start_dt == "2099-01-01 00:00:00"
    assert bt.end_dt == "2099-02-01 00:00:00"
    assert bt.requested_start_dt == "2099-01-01 00:00:00"
    assert bt.requested_end_dt == "2099-02-01 00:00:00"
    assert bt.timeframe == "e1h"
    assert bt.trading_hours == "eth"
    assert bt.symbol.ticker == "ES"
    assert bt.name == "DELETEME"
    assert bt.parameters == {"a": 1, "b": "two"}
    assert bt.bt_id == "DELETEME"
    assert bt.class_name == "BacktestTestDeleteme"
    assert bt.chart_tf is None
    assert bt.chart_1m is None
    assert bt.tradeseries == []
    assert bt.autoload_charts is False
    assert bt.prefer_stored is False
    assert bt.trade_family is None
    expected_attrs = {
        "autoload_charts", "bt_id", "chart_1m", "chart_tf",
        "class_name", "end_dt", "name", "parameters",
        "prefer_stored", "start_dt", "symbol", "timeframe",
        "tradeseries", "trading_hours", "trade_family",
        "requested_start_dt", "requested_end_dt",
    }
    actual_attrs = set(vars(bt).keys())
    added = actual_attrs - expected_attrs
    removed = expected_attrs - actual_attrs
    assert actual_attrs == expected_attrs, (
        "Backtest attributes changed. Update this test's "
        "__init__ section. "
        f"New attrs needing assertions: {sorted(added)}. "
        f"Removed attrs: {sorted(removed)}."
    )
    # __eq__
    assert bt == bt2
    assert not (bt == diff)
    # __ne__
    assert not (bt != bt2)
    assert bt != diff
    # __str__ and __repr__ — exact format (bt_id is deterministic)
    expected_bt_str = (
        "{'start_dt': '2099-01-01 00:00:00', "
        "'end_dt': '2099-02-01 00:00:00', "
        "'requested_start_dt': '2099-01-01 00:00:00', "
        "'requested_end_dt': '2099-02-01 00:00:00', 'timeframe': 'e1h', "
        "'trading_hours': 'eth', 'symbol': 'ES', 'name': 'DELETEME', "
        "'bt_id': 'DELETEME', 'class_name': 'BacktestTestDeleteme', "
        "'trade_family': None, "
        "'parameters': {'a': 1, 'b': 'two'}, "
        "'chart_tf': 'Chart suppressed for output sanity', "
        "'chart_1m': 'Chart suppressed for output sanity', "
        "'tradeseries': "
        "['0 Tradeseries suppressed for output sanity'], "
        "'prefer_stored': False, 'autoload_charts': False}"
    )
    assert str(bt) == expected_bt_str
    assert repr(bt) == expected_bt_str
    # to_clean_dict
    d = bt.to_clean_dict()
    assert isinstance(d, dict)
    assert d["name"] == "DELETEME"
    assert d["timeframe"] == "e1h"
    assert d["symbol"] == "ES"
    # to_json
    j = bt.to_json()
    assert isinstance(j, str)
    parsed = json.loads(j)
    assert isinstance(parsed, dict)
    assert parsed["name"] == "DELETEME"
    assert parsed["timeframe"] == "e1h"
    # pretty
    assert isinstance(bt.pretty(), str)
    assert len(bt.pretty().splitlines()) == 24
    ts = create_tradeseries()
    tr = create_trade()
    ts.add_trade(tr)
    bt.update_tradeseries(ts, clear_storage=False)
    # With TradeSeries and Trades shown
    assert len(bt.pretty(suppress_tradeseries=False,
                         suppress_trades=False).splitlines()) == 73


def test_Backtest_trade_family_round_trips_and_affects_equality():
    """Verify an explicit trade_family serializes and participates in eq."""
    bt = create_backtest(trade_family="ES.indtag.EMA.e1h.9.reject")
    same = create_backtest(trade_family="ES.indtag.EMA.e1h.9.reject")
    different = create_backtest(trade_family="ES.indtag.EMA.e1h.9.bounce")

    assert bt == same
    assert bt != different
    assert bt.to_clean_dict()["trade_family"] == (
        "ES.indtag.EMA.e1h.9.reject"
    )


def test_Backtest_requested_range_is_required_and_serialized():
    """The requested range must be given, is stored as text and round-trips.

    Datetime values are normalized to text like start_dt and end_dt, and
    the requested range can differ from the calculated range.
    """
    bt = create_backtest(
        start_dt="2099-01-02 00:00:00",
        end_dt="2099-01-30 00:00:00",
        requested_start_dt=datetime.datetime(2099, 1, 1),
        requested_end_dt=datetime.datetime(2099, 2, 1),
    )

    assert bt.requested_start_dt == "2099-01-01 00:00:00"
    assert bt.requested_end_dt == "2099-02-01 00:00:00"
    clean = bt.to_clean_dict()
    assert clean["requested_start_dt"] == "2099-01-01 00:00:00"
    assert clean["requested_end_dt"] == "2099-02-01 00:00:00"
    assert clean["start_dt"] == "2099-01-02 00:00:00"
    assert json.loads(bt.to_json())["requested_end_dt"] == (
        "2099-02-01 00:00:00"
    )


@pytest.mark.suppress_stdout
def test_Backtest_requested_range_rejects_missing_values():
    """Omitting either requested datetime or passing None is an error."""
    kwargs = {"timeframe": "e1h",
              "trading_hours": "eth",
              "symbol": "ES",
              "name": "DELETEME",
              "parameters": {},
              "autoload_charts": False}
    with pytest.raises(TypeError):
        Backtest(**kwargs)
    with pytest.raises(TypeError):
        Backtest(**kwargs, requested_start_dt="2099-01-01 00:00:00")
    with pytest.raises(ValueError, match="requested_start_dt"):
        Backtest(**kwargs, requested_start_dt=None,
                 requested_end_dt="2099-02-01 00:00:00")
    with pytest.raises(ValueError, match="requested_end_dt"):
        Backtest(**kwargs, requested_start_dt="2099-01-01 00:00:00",
                 requested_end_dt=None)


def test_Backtest_requested_range_affects_equality():
    """Backtests differing only in the requested range are not equal."""
    bt = create_backtest()
    assert bt == create_backtest()
    assert bt != create_backtest(requested_start_dt="2098-12-01 00:00:00")
    assert bt != create_backtest(requested_end_dt="2099-03-01 00:00:00")


def create_uncovered_backtest(**overrides):
    """Create a Backtest that has never completed a calculation."""
    return create_backtest(start_dt=None, end_dt=None,
                           requested_start_dt="2099-01-01 00:00:00",
                           requested_end_dt="2099-02-01 00:00:00",
                           **overrides)


@pytest.mark.suppress_stdout
def test_Backtest_new_backtest_has_no_coverage():
    """A new Backtest has None for both coverage dates, serialized as null.

    The constructor takes no coverage, so supplying one is a TypeError.
    """
    bt = Backtest(timeframe="e1h", trading_hours="eth", symbol="ES",
                  name="DELETEME", parameters={},
                  requested_start_dt="2099-01-01 00:00:00",
                  requested_end_dt="2099-02-01 00:00:00")

    assert bt.start_dt is None
    assert bt.end_dt is None
    clean = bt.to_clean_dict()
    assert clean["start_dt"] is None
    assert clean["end_dt"] is None
    assert clean["requested_start_dt"] == "2099-01-01 00:00:00"
    assert bt == create_uncovered_backtest(class_name="Backtest")
    assert bt != create_backtest(class_name="Backtest")
    with pytest.raises(TypeError):
        Backtest(timeframe="e1h", trading_hours="eth", symbol="ES",
                 name="DELETEME", parameters={},
                 requested_start_dt="2099-01-01 00:00:00",
                 requested_end_dt="2099-02-01 00:00:00",
                 start_dt="2099-01-01 00:00:00",
                 end_dt="2099-02-01 00:00:00")


@pytest.mark.suppress_stdout
def test_Backtest_commit_calculated_range_sets_text_or_none():
    """The writer stores text for dates and None for both when told so."""
    bt = create_uncovered_backtest()

    bt.commit_calculated_range(datetime.datetime(2099, 1, 5, 18),
                               "2099-01-20 16:59:00")
    assert (bt.start_dt, bt.end_dt) == ("2099-01-05 18:00:00",
                                        "2099-01-20 16:59:00")
    bt.commit_calculated_range("2099-01-05 18:00:00", "2099-01-05 18:00:00")
    assert (bt.start_dt, bt.end_dt) == ("2099-01-05 18:00:00",
                                        "2099-01-05 18:00:00")
    bt.commit_calculated_range(None, None)
    assert (bt.start_dt, bt.end_dt) == (None, None)
    assert bt.requested_start_dt == "2099-01-01 00:00:00"
    assert bt.requested_end_dt == "2099-02-01 00:00:00"


@pytest.mark.suppress_stdout
@pytest.mark.parametrize("start_dt, end_dt", [
    ("2099-01-05 18:00:00", None),
    (None, "2099-01-20 16:59:00"),
    ("2099-01-20 16:59:00", "2099-01-05 18:00:00"),
])
def test_Backtest_commit_calculated_range_rejects_bad_ranges(
        start_dt, end_dt):
    """A lone None or a start after the end raises and changes nothing."""
    bt = create_backtest()
    before = (bt.start_dt, bt.end_dt)

    with pytest.raises(ValueError, match="Coverage"):
        bt.commit_calculated_range(start_dt, end_dt)

    assert (bt.start_dt, bt.end_dt) == before


@pytest.mark.suppress_stdout
@pytest.mark.parametrize("stored_coverage", [
    (None, None),
    ("2099-01-05 18:00:00", "2099-01-20 16:59:00"),
])
def test_Backtest_config_from_storage_restores_stored_coverage(
        monkeypatch, stored_coverage):
    """Stored coverage, including null, replaces the passed coverage."""
    bt = create_backtest(name="DELETEME-PSCoverageTest")
    stored = create_backtest(name="DELETEME-PSCoverageTest").to_clean_dict()
    stored["start_dt"], stored["end_dt"] = stored_coverage
    monkeypatch.setattr(
        _dht, "get_backtests_by_field", Mock(return_value=[stored]),
    )
    monkeypatch.setattr(Backtest, "load_charts", lambda self: None)

    assert bt.config_from_storage() is True

    assert (bt.start_dt, bt.end_dt) == stored_coverage


@pytest.mark.suppress_stdout
def test_Backtest_restrict_dates_requires_coverage():
    """A backtest with no coverage has nothing to restrict."""
    bt = create_uncovered_backtest()

    with pytest.raises(ValueError, match="no coverage"):
        bt.restrict_dates(new_start_dt="2099-01-05 00:00:00",
                          new_end_dt="2099-01-10 00:00:00")

    assert (bt.start_dt, bt.end_dt) == (None, None)


@pytest.mark.suppress_stdout
def test_Backtest_restrict_dates_sets_coverage_and_requested_range():
    """A trim makes the new range both the coverage and the request."""
    bt = create_backtest(requested_start_dt="2098-12-01 00:00:00",
                         requested_end_dt="2099-03-01 00:00:00")
    ts = create_tradeseries()
    ts.add_trade(create_trade(open_dt="2099-01-02 12:00:00"))
    ts.add_trade(create_trade(open_dt="2099-01-20 12:00:00"))
    bt.update_tradeseries(ts, clear_storage=False)

    bt.restrict_dates(new_start_dt="2099-01-10 00:00:00",
                      new_end_dt="2099-01-25 00:00:00")

    assert (bt.start_dt, bt.end_dt) == (
        "2099-01-10 00:00:00", "2099-01-25 00:00:00")
    assert (bt.requested_start_dt, bt.requested_end_dt) == (
        "2099-01-10 00:00:00", "2099-01-25 00:00:00")
    assert [t.open_dt for t in bt.tradeseries[0].trades] == [
        "2099-01-20 12:00:00"]


@pytest.mark.suppress_stdout
@pytest.mark.parametrize("series_range", [
    ("2099-01-15 00:00:00", "2099-02-01 00:00:00"),
    ("2099-01-01 00:00:00", "2099-01-20 00:00:00"),
])
def test_Backtest_restrict_dates_rejection_changes_nothing(series_range):
    """A range a TradeSeries cannot take leaves every object untouched."""
    bt = create_backtest()
    ts = create_tradeseries(start_dt=series_range[0], end_dt=series_range[1])
    ts.add_trade(create_trade(open_dt="2099-01-16 12:00:00"))
    bt.update_tradeseries(ts, clear_storage=False)
    before = (bt.start_dt, bt.end_dt, bt.requested_start_dt,
              bt.requested_end_dt)

    with pytest.raises(ValueError, match="TradeSeries"):
        bt.restrict_dates(new_start_dt="2099-01-05 00:00:00",
                          new_end_dt="2099-01-25 00:00:00")

    assert before == (bt.start_dt, bt.end_dt, bt.requested_start_dt,
                      bt.requested_end_dt)
    assert (ts.start_dt, ts.end_dt) == series_range
    assert len(ts.trades) == 1


@pytest.mark.suppress_stdout
def test_Backtest_restrict_dates_stores_backtest_before_trimming_series(
        monkeypatch):
    """The narrower Backtest is stored before stored Trades are removed."""
    bt = create_backtest()
    ts = create_tradeseries()
    ts.add_trade(create_trade(open_dt="2099-01-02 12:00:00"))
    bt.update_tradeseries(ts, clear_storage=False)
    calls = []
    monkeypatch.setattr(
        _dht, "_dhstore",
        lambda name, *args, **kwargs: calls.append(name),
    )
    monkeypatch.setattr(
        _dht, "delete_backtests_by_field",
        lambda *args, **kwargs: calls.append("delete_backtest"),
    )
    monkeypatch.setattr(
        _dht, "delete_trades",
        lambda *args, **kwargs: calls.append("delete_trades"),
    )

    bt.restrict_dates(new_start_dt="2099-01-10 00:00:00",
                      new_end_dt="2099-01-25 00:00:00",
                      update_storage=True)

    assert calls == ["delete_backtest", "store_backtests",
                     "store_tradeseries", "delete_trades"]


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_Backtest_load_charts_without_coverage_uses_requested_range():
    """Charts load over the requested range and no coverage is invented.

    Storage Usage: load_charts.
    """
    bt = create_backtest(start_dt=None, end_dt=None,
                         requested_start_dt="2025-01-01 00:00:00",
                         requested_end_dt="2025-01-07 17:30:00")

    bt.load_charts()

    assert len(bt.chart_1m.c_candles) == 5520
    assert (bt.start_dt, bt.end_dt) == (None, None)
    assert bt.chart_1m.c_candles[0].c_datetime == "2025-01-01 18:00:00"


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_Backtest_load_charts():
    """Verify load_charts retrieves candles over the requested range.

    Storage Usage: load_charts.
    """
    bt = create_backtest(start_dt="2025-01-02 00:00:00",
                         end_dt="2025-01-06 00:00:00",
                         timeframe="e1h",
                         trading_hours="eth",
                         requested_start_dt="2025-01-01 00:00:00",
                         requested_end_dt="2025-01-07 17:30:00")
    # Confirm charts have not been populated
    assert bt.chart_1m is None
    assert bt.chart_tf is None
    # Load and confirm number of candles as expected in both chart types
    bt.load_charts()
    assert len(bt.chart_1m.c_candles) == 5520
    assert len(bt.chart_tf.c_candles) == 92
    # The charts are limited to the candles available in the requested range
    assert bt.chart_1m.c_start == "2025-01-01 18:00:00"
    assert bt.chart_1m.c_end == "2025-01-07 16:59:00"
    assert bt.chart_tf.c_start == "2025-01-01 18:00:00"
    assert bt.chart_tf.c_end == "2025-01-07 16:59:00"
    # Neither the coverage nor the requested range is adjusted
    assert bt.start_dt == "2025-01-02 00:00:00"
    assert bt.end_dt == "2025-01-06 00:00:00"
    assert bt.requested_start_dt == "2025-01-01 00:00:00"
    assert bt.requested_end_dt == "2025-01-07 17:30:00"


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_Backtest_load_charts_explicit_range_overrides_requested():
    """An explicit range is loaded instead of the requested range.

    Storage Usage: load_charts.
    """
    bt = create_backtest(start_dt=None, end_dt=None,
                         requested_start_dt="2025-01-01 00:00:00",
                         requested_end_dt="2025-01-07 17:30:00")

    bt.load_charts(start_dt="2025-01-06 00:00:00",
                   end_dt="2025-01-07 17:30:00")

    assert bt.chart_1m.c_start == "2025-01-06 00:00:00"
    assert bt.chart_1m.c_end == "2025-01-07 16:59:00"
    assert (bt.start_dt, bt.end_dt) == (None, None)


@pytest.mark.suppress_stdout
def test_Backtest_load_ranges_reject_partial_or_missing_range():
    """A chart load needs both dates or none; a lean load needs both."""
    covered = create_backtest(start_dt="2099-01-02 00:00:00",
                              end_dt="2099-01-06 00:00:00")

    with pytest.raises(ValueError, match="both be given"):
        covered.load_charts(start_dt="2099-01-02 00:00:00")
    with pytest.raises(TypeError):
        covered.load_lean_candles_1m()
    with pytest.raises(ValueError, match="must both be dates"):
        covered.load_lean_candles_1m(start_dt=None,
                                     end_dt="2099-01-06 00:00:00")
    with pytest.raises(ValueError, match="must both be dates"):
        covered.load_lean_candles_1m(start_dt="2099-01-02 00:00:00",
                                     end_dt=None)


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_Backtest_load_lean_candles_1m_matches_chart():
    """Lean candles equal the 1m Chart candles over a holiday week.

    Covers the Thanksgiving closure and the early close that follows, so
    market hours and closure events must filter identically.  Unlike
    load_charts the Backtest start_dt and end_dt are left untouched.

    Storage Usage: load_lean_candles_1m, load_charts.
    """
    bounds = {"start_dt": "2025-11-26 00:00:00",
              "end_dt": "2025-11-30 23:59:00",
              "timeframe": "e1h",
              "trading_hours": "eth"}
    charted = create_backtest(**bounds)
    charted.load_charts(start_dt=bounds["start_dt"],
                        end_dt=bounds["end_dt"])
    lean_backtest = create_backtest(**bounds)
    lean_candles = lean_backtest.load_lean_candles_1m(
        start_dt=bounds["start_dt"], end_dt=bounds["end_dt"])
    assert len(lean_candles) == 3030
    assert lean_candles == [LeanCandle.from_candle(c)
                            for c in charted.chart_1m.c_candles]
    assert lean_backtest.chart_1m is None
    assert lean_backtest.chart_tf is None
    assert lean_backtest.start_dt == bounds["start_dt"]
    assert lean_backtest.end_dt == bounds["end_dt"]


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_Backtest_load_lean_candles_1m_ignores_coverage_and_request():
    """The explicit range is read whatever the coverage or request is.

    Storage Usage: load_lean_candles_1m.
    """
    bt = create_backtest(start_dt="2025-11-26 00:00:00",
                         end_dt="2025-11-30 23:59:00",
                         timeframe="e1h",
                         trading_hours="eth")

    narrow = bt.load_lean_candles_1m(start_dt="2025-11-26 00:00:00",
                                     end_dt="2025-11-26 23:59:00")
    from_request = create_backtest(
        start_dt=None, end_dt=None, timeframe="e1h", trading_hours="eth",
        requested_start_dt="2025-01-01 00:00:00",
        requested_end_dt="2025-01-07 17:30:00",
    ).load_lean_candles_1m(start_dt="2025-11-26 00:00:00",
                           end_dt="2025-11-26 23:59:00")

    assert 0 < len(narrow) < 3030
    assert narrow == from_request


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_Backtest_restrict_dates(cleanup_backtest_storage):
    """Verify restrict_dates adjusts candle ranges.

    NOTE - this test requires loading substantial candle and chart data
           from storage, so it does not use 2099 dates like other tests as
           there is no underlying data available to load from the future.

    Storage Usage: Chart autoload=True loads candles.
    """

    test_name = "DELETEME-RESTRICTTest"
    cleanup_backtest_storage(test_name)
    bt = create_backtest(name=test_name,
                         start_dt="2025-01-01 18:00:00",
                         end_dt="2025-01-31 16:59:00",
                         timeframe="e1h",
                         trading_hours="eth",
                         requested_start_dt="2024-12-01 00:00:00",
                         requested_end_dt="2025-02-28 23:59:00",
                         )
    # Load the charts over the coverage rather than the wider requested range
    bt.load_charts(start_dt=bt.start_dt, end_dt=bt.end_dt)
    ts1 = create_tradeseries(name=test_name,
                             start_dt="2025-01-01 18:00:00",
                             end_dt="2025-01-31 16:59:00",
                             timeframe="e1h",
                             trading_hours="eth",
                             params_str="a1_b2_c3_p0",
                             )
    ts1.add_trade(create_trade(open_dt="2025-01-02 12:00:00",
                               timeframe="e1h",
                               trading_hours="eth",
                               name=test_name,
                               ts_id=ts1.ts_id,
                               ))
    ts1.add_trade(create_trade(open_dt="2025-01-12 12:00:00",
                               timeframe="e1h",
                               trading_hours="eth",
                               name=test_name,
                               ts_id=ts1.ts_id,
                               ))
    ts1.add_trade(create_trade(open_dt="2025-01-20 12:00:00",
                               timeframe="e1h",
                               trading_hours="eth",
                               name=test_name,
                               ts_id=ts1.ts_id,
                               ))
    bt.update_tradeseries(ts1)
    assert bt.start_dt == "2025-01-01 18:00:00"
    assert bt.end_dt == "2025-01-31 16:59:00"
    assert len(bt.tradeseries) == 1
    assert len(bt.tradeseries[0].trades) == 3
    assert bt.tradeseries[0].trades[0].open_dt == "2025-01-02 12:00:00"
    assert bt.tradeseries[0].trades[1].open_dt == "2025-01-12 12:00:00"
    assert bt.tradeseries[0].trades[2].open_dt == "2025-01-20 12:00:00"
    assert bt.chart_tf.earliest_candle == "2025-01-01 18:00:00"
    assert bt.chart_tf.latest_candle == "2025-01-31 16:00:00"
    assert bt.chart_1m.earliest_candle == "2025-01-01 18:00:00"
    assert bt.chart_1m.latest_candle == "2025-01-31 16:59:00"
    # Confirm trying to expand dates raises an Exception
    with pytest.raises(ValueError):
        bt.restrict_dates(new_start_dt="2024-12-15 00:00:00",
                          new_end_dt="2025-01-31 16:59:00",
                          update_storage=False,
                          )
    with pytest.raises(ValueError):
        bt.restrict_dates(new_start_dt="2025-01-01 18:00:00",
                          new_end_dt="2025-02-12 16:59:00",
                          update_storage=False,
                          )
    with pytest.raises(ValueError):
        bt.restrict_dates(new_start_dt="2024-12-15 00:00:00",
                          new_end_dt="2025-02-12 16:59:00",
                          update_storage=False,
                          )
    # Confirm no changes
    assert bt.start_dt == "2025-01-01 18:00:00"
    assert bt.end_dt == "2025-01-31 16:59:00"
    assert len(bt.tradeseries) == 1
    assert len(bt.tradeseries[0].trades) == 3
    assert bt.tradeseries[0].trades[0].open_dt == "2025-01-02 12:00:00"
    assert bt.tradeseries[0].trades[1].open_dt == "2025-01-12 12:00:00"
    assert bt.tradeseries[0].trades[2].open_dt == "2025-01-20 12:00:00"
    assert bt.chart_tf.earliest_candle == "2025-01-01 18:00:00"
    assert bt.chart_tf.latest_candle == "2025-01-31 16:00:00"
    assert bt.chart_1m.earliest_candle == "2025-01-01 18:00:00"
    assert bt.chart_1m.latest_candle == "2025-01-31 16:59:00"
    # Run restrict_dates using the original dates and confirm no changes
    bt.restrict_dates(new_start_dt="2025-01-01 18:00:00",
                      new_end_dt="2025-01-31 16:59:00",
                      update_storage=False,
                      )
    assert bt.start_dt == "2025-01-01 18:00:00"
    assert bt.end_dt == "2025-01-31 16:59:00"
    assert len(bt.tradeseries) == 1
    assert len(bt.tradeseries[0].trades) == 3
    assert bt.tradeseries[0].trades[0].open_dt == "2025-01-02 12:00:00"
    assert bt.tradeseries[0].trades[1].open_dt == "2025-01-12 12:00:00"
    assert bt.tradeseries[0].trades[2].open_dt == "2025-01-20 12:00:00"
    assert bt.chart_tf.earliest_candle == "2025-01-01 18:00:00"
    assert bt.chart_tf.latest_candle == "2025-01-31 16:00:00"
    assert bt.chart_1m.earliest_candle == "2025-01-01 18:00:00"
    assert bt.chart_1m.latest_candle == "2025-01-31 16:59:00"
    # Add out of bounds trades and confirm it gets removed with no changes
    # to dates.  This ensures an interrupted restrict_dates() run can be
    # rerun without additional intervention.
    bt.tradeseries[0].add_trade(create_trade(open_dt="2024-12-10 12:00:00",
                                             timeframe="e1h",
                                             trading_hours="eth",
                                             name=test_name,
                                             ts_id=ts1.ts_id,
                                             ))
    bt.tradeseries[0].add_trade(create_trade(open_dt="2025-02-10 12:00:00",
                                             timeframe="e1h",
                                             trading_hours="eth",
                                             name=test_name,
                                             ts_id=ts1.ts_id,
                                             ))
    assert len(bt.tradeseries[0].trades) == 5
    bt.restrict_dates(new_start_dt="2025-01-01 18:00:00",
                      new_end_dt="2025-01-31 16:59:00",
                      update_storage=False,
                      )
    assert len(bt.tradeseries[0].trades) == 3

    # Confirm restricting start date a small amount works with no trade change
    bt.restrict_dates(new_start_dt="2025-01-01 22:00:00",
                      new_end_dt="2025-01-31 16:59:00",
                      update_storage=False,
                      )
    assert bt.start_dt == "2025-01-01 22:00:00"
    assert bt.end_dt == "2025-01-31 16:59:00"
    # The requested range becomes the trimmed range along with the coverage
    assert bt.requested_start_dt == "2025-01-01 22:00:00"
    assert bt.requested_end_dt == "2025-01-31 16:59:00"
    assert len(bt.tradeseries) == 1
    assert len(bt.tradeseries[0].trades) == 3
    assert bt.tradeseries[0].trades[0].open_dt == "2025-01-02 12:00:00"
    assert bt.tradeseries[0].trades[1].open_dt == "2025-01-12 12:00:00"
    assert bt.tradeseries[0].trades[2].open_dt == "2025-01-20 12:00:00"
    assert bt.chart_tf.earliest_candle == "2025-01-01 22:00:00"
    assert bt.chart_tf.latest_candle == "2025-01-31 16:00:00"
    assert bt.chart_1m.earliest_candle == "2025-01-01 22:00:00"
    assert bt.chart_1m.latest_candle == "2025-01-31 16:59:00"
    # Confirm restring start date a lot eliminates the first trade
    bt.restrict_dates(new_start_dt="2025-01-03 12:00:00",
                      new_end_dt="2025-01-31 16:59:00",
                      update_storage=False,
                      )
    assert bt.start_dt == "2025-01-03 12:00:00"
    assert bt.end_dt == "2025-01-31 16:59:00"
    assert len(bt.tradeseries) == 1
    assert len(bt.tradeseries[0].trades) == 2
    assert bt.tradeseries[0].trades[0].open_dt == "2025-01-12 12:00:00"
    assert bt.tradeseries[0].trades[1].open_dt == "2025-01-20 12:00:00"
    assert bt.chart_tf.earliest_candle == "2025-01-03 12:00:00"
    assert bt.chart_tf.latest_candle == "2025-01-31 16:00:00"
    assert bt.chart_1m.earliest_candle == "2025-01-03 12:00:00"
    assert bt.chart_1m.latest_candle == "2025-01-31 16:59:00"

    # Confirm restricting end date a little works with no trade change
    bt.restrict_dates(new_start_dt="2025-01-03 12:00:00",
                      new_end_dt="2025-01-31 14:59:00",
                      update_storage=False,
                      )
    assert bt.start_dt == "2025-01-03 12:00:00"
    assert bt.end_dt == "2025-01-31 14:59:00"
    assert len(bt.tradeseries) == 1
    assert len(bt.tradeseries[0].trades) == 2
    assert bt.tradeseries[0].trades[0].open_dt == "2025-01-12 12:00:00"
    assert bt.tradeseries[0].trades[1].open_dt == "2025-01-20 12:00:00"
    assert bt.chart_tf.earliest_candle == "2025-01-03 12:00:00"
    assert bt.chart_tf.latest_candle == "2025-01-31 14:00:00"
    assert bt.chart_1m.earliest_candle == "2025-01-03 12:00:00"
    assert bt.chart_1m.latest_candle == "2025-01-31 14:59:00"
    # Confirm restring start date a lot eliminates the last trade
    bt.restrict_dates(new_start_dt="2025-01-03 12:00:00",
                      new_end_dt="2025-01-18 14:59:00",
                      update_storage=False,
                      )
    assert bt.start_dt == "2025-01-03 12:00:00"
    assert bt.end_dt == "2025-01-18 14:59:00"
    assert len(bt.tradeseries) == 1
    assert len(bt.tradeseries[0].trades) == 1
    assert bt.tradeseries[0].trades[0].open_dt == "2025-01-12 12:00:00"
    assert bt.chart_tf.earliest_candle == "2025-01-03 12:00:00"
    # 2025-01-18 was a Saturday so latest candles are on Fri the 17th at close
    assert bt.chart_tf.latest_candle == "2025-01-17 16:00:00"
    assert bt.chart_1m.earliest_candle == "2025-01-03 12:00:00"
    assert bt.chart_1m.latest_candle == "2025-01-17 16:59:00"
    # Confirm restricting both dates works and eliminates the final trade
    bt.restrict_dates(new_start_dt="2025-01-08 12:00:00",
                      new_end_dt="2025-01-10 14:59:00",
                      update_storage=False,
                      )
    assert bt.start_dt == "2025-01-08 12:00:00"
    assert bt.end_dt == "2025-01-10 14:59:00"
    assert len(bt.tradeseries) == 1
    assert len(bt.tradeseries[0].trades) == 0
    assert bt.chart_tf.earliest_candle == "2025-01-08 12:00:00"
    # 2025-01-18 was a saturday so latest candles are on Fri the 17th at close
    assert bt.chart_tf.latest_candle == "2025-01-10 14:00:00"
    assert bt.chart_1m.earliest_candle == "2025-01-08 12:00:00"
    assert bt.chart_1m.latest_candle == "2025-01-10 14:59:00"

    # ###############################################################
    # Reset, store, and repeat updates with storage verification this time

    # Clear and confirm storage has no objects with this name currently
    clear_storage_by_name(name=test_name)
    # Create a Backtest with 1 TradeSeries and 3 Trades
    bt = None
    bt = create_backtest(name=test_name,
                         start_dt="2025-01-01 18:00:00",
                         end_dt="2025-01-31 16:59:00",
                         timeframe="e1h",
                         trading_hours="eth",
                         autoload_charts=True,
                         )
    ts1 = create_tradeseries(name=test_name,
                             start_dt="2025-01-01 18:00:00",
                             end_dt="2025-01-31 16:59:00",
                             timeframe="e1h",
                             trading_hours="eth",
                             params_str="a1_b2_c3_p0",
                             )
    ts1.add_trade(create_trade(open_dt="2025-01-02 12:00:00",
                               timeframe="e1h",
                               trading_hours="eth",
                               name=test_name,
                               ts_id=ts1.ts_id,
                               ))
    ts1.add_trade(create_trade(open_dt="2025-01-12 12:00:00",
                               timeframe="e1h",
                               trading_hours="eth",
                               name=test_name,
                               ts_id=ts1.ts_id,
                               ))
    ts1.add_trade(create_trade(open_dt="2025-01-20 12:00:00",
                               timeframe="e1h",
                               trading_hours="eth",
                               name=test_name,
                               ts_id=ts1.ts_id,
                               ))
    bt.update_tradeseries(ts1)
    store_backtests([bt])
    store_tradeseries(bt.tradeseries, include_trades=True)
    bt_load = get_backtests_by_field(field="bt_id",
                                     value=bt.bt_id)[0]
    assert bt_load["start_dt"] == "2025-01-01 18:00:00"
    assert bt_load["end_dt"] == "2025-01-31 16:59:00"
    ts_load = get_tradeseries_by_field(field="bt_id",
                                       value=bt.bt_id,
                                       include_trades=True)

    assert len(ts_load) == 1
    ts = ts_load[0]
    assert ts.start_dt == "2025-01-01 18:00:00"
    assert ts.end_dt == "2025-01-31 16:59:00"
    assert len(ts.trades) == 3
    assert ts.trades[0].open_dt == "2025-01-02 12:00:00"
    assert ts.trades[1].open_dt == "2025-01-12 12:00:00"
    assert ts.trades[2].open_dt == "2025-01-20 12:00:00"
    # Update only start_dt, eliminating the first trade
    bt.restrict_dates(new_start_dt="2025-01-03 12:00:00",
                      new_end_dt="2025-01-31 16:59:00",
                      update_storage=True,
                      )
    bt_load = get_backtests_by_field(field="bt_id",
                                     value=bt.bt_id)[0]
    assert bt_load["start_dt"] == "2025-01-03 12:00:00"
    assert bt_load["end_dt"] == "2025-01-31 16:59:00"
    assert bt_load["requested_start_dt"] == "2025-01-03 12:00:00"
    assert bt_load["requested_end_dt"] == "2025-01-31 16:59:00"
    ts_load = get_tradeseries_by_field(field="bt_id",
                                       value=bt.bt_id,
                                       include_trades=True)
    assert len(ts_load) == 1
    ts = ts_load[0]
    assert ts.start_dt == "2025-01-03 12:00:00"
    assert ts.end_dt == "2025-01-31 16:59:00"
    assert len(bt.tradeseries[0].trades) == 2
    assert ts.trades[0].open_dt == "2025-01-12 12:00:00"
    assert ts.trades[1].open_dt == "2025-01-20 12:00:00"
    # Update only end_dt, eliminating the last
    bt.restrict_dates(new_start_dt="2025-01-03 12:00:00",
                      new_end_dt="2025-01-18 14:59:00",
                      update_storage=True,
                      )
    bt_load = get_backtests_by_field(field="bt_id",
                                     value=bt.bt_id)[0]
    assert bt_load["start_dt"] == "2025-01-03 12:00:00"
    assert bt_load["end_dt"] == "2025-01-18 14:59:00"
    ts_load = get_tradeseries_by_field(field="bt_id",
                                       value=bt.bt_id,
                                       include_trades=True)
    assert len(ts_load) == 1
    ts = ts_load[0]
    assert ts.start_dt == "2025-01-03 12:00:00"
    assert ts.end_dt == "2025-01-18 14:59:00"
    assert len(bt.tradeseries[0].trades) == 1
    assert ts.trades[0].open_dt == "2025-01-12 12:00:00"
    # Reduce both, eliminating final trade
    bt.restrict_dates(new_start_dt="2025-01-08 12:00:00",
                      new_end_dt="2025-01-10 14:59:00",
                      update_storage=True,
                      )
    bt_load = get_backtests_by_field(field="bt_id",
                                     value=bt.bt_id)[0]
    assert bt_load["start_dt"] == "2025-01-08 12:00:00"
    assert bt_load["end_dt"] == "2025-01-10 14:59:00"
    ts_load = get_tradeseries_by_field(field="bt_id",
                                       value=bt.bt_id,
                                       include_trades=True)
    assert len(ts_load) == 1
    ts = ts_load[0]
    assert ts.start_dt == "2025-01-08 12:00:00"
    assert ts.end_dt == "2025-01-10 14:59:00"
    assert len(bt.tradeseries[0].trades) == 0
    trades = get_trades_by_field(field="bt_id",
                                 values=bt.bt_id)
    assert len(trades) == 0


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_Backtest_add_and_remove_tradeseries_and_trades(
        cleanup_backtest_storage):
    """Verify Backtest updating TradeSeries and storing/deletion.

    Storage Usage: store_backtests, store_tradeseries, store_trades.
    """
    test_name = "DELETEME-ARTSTest"
    ts1_name = "".join([test_name, "1"])
    ts1_ts_id = "".join([test_name, "1_a1_b2_c3_p0"])
    ts2_name = "".join([test_name, "2"])
    ts2_ts_id = "".join([test_name, "2_a1_b2_c3_p0"])
    cleanup_backtest_storage(test_name, ts1_name, ts2_name)
    bt = create_backtest(name=test_name)
    assert isinstance(bt, Backtest)
    assert len(bt.tradeseries) == 0
    ts1 = create_tradeseries(name=ts1_name,
                             start_dt="2099-01-05 10:00:00",
                             end_dt="2099-01-05 14:00:00",
                             )
    assert isinstance(ts1, TradeSeries)
    assert len(ts1.trades) == 0
    # TradeSeries should not have a bt_id yet
    assert ts1.bt_id is None
    # Create and add 2 Trades
    for dt in ["2099-01-05 12:00:00", "2099-01-05 13:00:00"]:
        tr = create_trade(open_dt=dt, name=test_name, ts_id=None)
        assert isinstance(tr, Trade)
        # Trade should not have a ts_id or bt_id yet
        assert tr.ts_id is None
        assert tr.bt_id is None
        ts1.add_trade(tr)
        # After adding to TradeSeries, Trade should now have TradeSeries ts_id
        assert tr.ts_id == ts1.ts_id
    assert len(ts1.trades) == 2
    assert isinstance(ts1.trades[0], Trade)
    assert isinstance(ts1.trades[1], Trade)
    # Add the TradeSeries to the Backtest
    bt.update_tradeseries(ts1)
    assert len(bt.tradeseries) == 1
    assert isinstance(bt.tradeseries[0], TradeSeries)
    # TradeSeries and Trade should now have Backtest's bt_id
    assert ts1.bt_id == bt.bt_id
    for tr in ts1.trades:
        assert tr.bt_id == bt.bt_id
    # Create and add a second TradeSeries
    ts2 = create_tradeseries(name=ts2_name,
                             start_dt="2099-01-06 13:00:00",
                             end_dt="2099-01-06 16:00:00",
                             )
    for dt in ["2099-01-06 14:00:00", "2099-01-06 15:00:00"]:
        tr = create_trade(open_dt=dt, name=test_name)
        ts2.add_trade(tr)
    bt.update_tradeseries(ts2)
    assert isinstance(bt.tradeseries[1], TradeSeries)
    # Confirm both TradeSeries and Trades attached as expected
    assert len(bt.tradeseries) == 2
    assert bt.tradeseries[0].ts_id == ts1_ts_id
    assert bt.tradeseries[0].start_dt == "2099-01-05 10:00:00"
    assert bt.tradeseries[0].end_dt == "2099-01-05 14:00:00"
    assert bt.tradeseries[1].ts_id == ts2.ts_id
    assert bt.tradeseries[1].start_dt == "2099-01-06 13:00:00"
    assert bt.tradeseries[1].end_dt == "2099-01-06 16:00:00"
    assert len(bt.tradeseries[0].trades) == 2
    assert bt.tradeseries[0].trades[0].open_dt == "2099-01-05 12:00:00"
    assert bt.tradeseries[0].trades[1].open_dt == "2099-01-05 13:00:00"
    assert len(bt.tradeseries[1].trades) == 2
    assert bt.tradeseries[1].trades[0].open_dt == "2099-01-06 14:00:00"
    assert bt.tradeseries[1].trades[1].open_dt == "2099-01-06 15:00:00"
    # Clear and confirm storage has no objects with these name currently
    # in case previous tests failed and left orphans
    delete_backtests_by_field(symbol="ES", field="name", value=test_name)
    s_bt = get_backtests_by_field(field="name", value=test_name)
    assert len(s_bt) == 0
    delete_tradeseries_by_field(symbol="ES", field="name", value=ts1_name)
    s_ts = get_tradeseries_by_field(field="name", value=ts1_name)
    assert len(s_ts) == 0
    delete_tradeseries_by_field(symbol="ES", field="name", value=ts2_name)
    s_ts = get_tradeseries_by_field(field="name", value=ts2_name)
    assert len(s_ts) == 0
    delete_trades_by_field(symbol="ES", field="name", value=test_name)
    s_tr = get_trades_by_field(field="name", values=test_name)
    assert len(s_tr) == 0
    # Store the backtest and related objects
    store_backtests([bt])
    for ts in bt.tradeseries:
        store_tradeseries([ts], include_trades=True)

    # Modify and replace the 1st tradeseries, including storage update
    ts1.start_dt = "2099-01-05 08:30:00"
    ts1.end_dt = "2099-01-05 16:30:00"
    ts1.trades[0].open_dt = "2099-01-05 11:30:00"
    ts1.trades[1].open_dt = "2099-01-05 12:30:00"
    bt.update_tradeseries(ts1)
    # Confirm previous tradeseries no longer in storage since it was modified
    # but not yet stored again.  Only the second (unmodified) TradeSeries
    # should be retrievable at this stage.
    s_ts = get_tradeseries_by_field(field="bt_id", value=bt.bt_id)
    assert len(s_ts) == 1
    assert s_ts[0].name == ts2_name
    # Confirm backtest updated and no dupes
    assert len(bt.tradeseries) == 2
    assert bt.tradeseries[0].ts_id == ts1_ts_id
    assert bt.tradeseries[0].start_dt == "2099-01-05 08:30:00"
    assert bt.tradeseries[0].end_dt == "2099-01-05 16:30:00"
    assert len(bt.tradeseries[0].trades) == 2
    assert bt.tradeseries[0].trades[0].open_dt == "2099-01-05 11:30:00"
    assert bt.tradeseries[0].trades[1].open_dt == "2099-01-05 12:30:00"
    assert bt.tradeseries[1].ts_id == ts2_ts_id
    assert bt.tradeseries[1].start_dt == "2099-01-06 13:00:00"
    assert bt.tradeseries[1].end_dt == "2099-01-06 16:00:00"
    assert len(bt.tradeseries[1].trades) == 2
    assert bt.tradeseries[1].trades[0].open_dt == "2099-01-06 14:00:00"
    assert bt.tradeseries[1].trades[1].open_dt == "2099-01-06 15:00:00"
    # Store the backtest again, which should replace itself, it's TradeSeries,
    # and their Trades without duplication occurring
    store_backtests([bt])
    for ts in bt.tradeseries:
        store_tradeseries([ts], include_trades=True)
    # Get backtests with this name from storage
    s_bt = get_backtests_by_field(field="name", value=test_name)
    # Confirm exactly 1 backtest found in storage with this name
    assert len(s_bt) == 1
    # Get TradeSeries by bt_id from storage
    s_ts = get_tradeseries_by_field(field="bt_id", value=bt.bt_id)
    # Confirm exactly 2 TradeSeries in storage
    assert len(s_ts) == 2
    # Get TradeSeries by name from storage
    s_ts1 = get_tradeseries_by_field(field="name", value=ts1_name)
    s_ts2 = get_tradeseries_by_field(field="name", value=ts2_name)
    # Confirm exactly 1 of each tradeseries by name
    assert len(s_ts1) == 1
    assert len(s_ts2) == 1
    # Confirm expected start_dt and end_dt for each TradeSeries
    # ts1 should have been modified in storage after update
    assert s_ts1[0].start_dt == "2099-01-05 08:30:00"
    assert s_ts1[0].end_dt == "2099-01-05 16:30:00"
    # ts2 should retain the original values in storage as it was not updated
    assert s_ts2[0].start_dt == "2099-01-06 13:00:00"
    assert s_ts2[0].end_dt == "2099-01-06 16:00:00"
    # Confirm exactly 4 trades in storage by name and bt_id
    s_tr = get_trades_by_field(field="name", values=test_name)
    assert len(s_tr) == 4
    s_tr = get_trades_by_field(field="bt_id", values=test_name)
    assert len(s_tr) == 4
    # Confirm exactly 2 Trades in storage by each TradeSeries ts_id
    s_tr1 = get_trades_by_field(field="ts_id", values=ts1_ts_id)
    assert len(s_tr1) == 2
    s_tr2 = get_trades_by_field(field="ts_id", values=ts2_ts_id)
    assert len(s_tr2) == 2
    # Confirm Trade open_dt values as expected in storage, with ts1 updated
    # and ts2 retaining original unmodified values
    assert s_tr1[0].open_dt == "2099-01-05 11:30:00"
    assert s_tr1[1].open_dt == "2099-01-05 12:30:00"
    assert s_tr2[0].open_dt == "2099-01-06 14:00:00"
    assert s_tr2[1].open_dt == "2099-01-06 15:00:00"

    # Modify and replace the 2nd tradeseries, without storage update
    ts2.start_dt = "2099-01-06 09:30:00"
    ts2.end_dt = "2099-01-06 18:30:00"
    ts2.trades[0].open_dt = "2099-01-06 14:30:00"
    ts2.trades[1].open_dt = "2099-01-06 15:30:00"
    bt.update_tradeseries(ts2, clear_storage=False)
    # Confirm backtest updated and no duplication happened in TradeSeries or
    # Trades
    # This also confirms that .sort_tradeseries() is working as the update
    # would have added *ARTS1* on the end of the list during the update, then
    # .update_tradeseries() runs .sort_tradeseries() which sorts them
    # alphabetically by ts_id
    assert len(bt.tradeseries) == 2
    assert bt.tradeseries[0].ts_id == ts1_ts_id
    assert bt.tradeseries[0].start_dt == "2099-01-05 08:30:00"
    assert bt.tradeseries[0].end_dt == "2099-01-05 16:30:00"
    assert bt.tradeseries[1].ts_id == ts2_ts_id
    assert bt.tradeseries[1].start_dt == "2099-01-06 09:30:00"
    assert bt.tradeseries[1].end_dt == "2099-01-06 18:30:00"
    assert len(bt.tradeseries[0].trades) == 2
    assert bt.tradeseries[0].trades[0].open_dt == "2099-01-05 11:30:00"
    assert bt.tradeseries[0].trades[1].open_dt == "2099-01-05 12:30:00"
    assert len(bt.tradeseries[1].trades) == 2
    assert bt.tradeseries[1].trades[0].open_dt == "2099-01-06 14:30:00"
    assert bt.tradeseries[1].trades[1].open_dt == "2099-01-06 15:30:00"
    # Confirm storage not updated, including Trades, and no dupes
    # All of the below should remain the same as before we modified TS #2
    # Get TradeSeries by bt_id from storage
    s_ts = get_tradeseries_by_field(field="bt_id", value=bt.bt_id)
    # Confirm exactly 2 TradeSeries in storage
    assert len(s_ts) == 2
    # Get TradeSeries by name from storage
    s_ts1 = get_tradeseries_by_field(field="name", value=ts1_name)
    s_ts2 = get_tradeseries_by_field(field="name", value=ts2_name)
    # Confirm exactly 1 of each tradeseries by name
    assert len(s_ts1) == 1
    assert len(s_ts2) == 1
    # Confirm expected start_dt and end_dt for each TradeSeries
    # ts1 should have been modified in storage after update
    assert s_ts1[0].start_dt == "2099-01-05 08:30:00"
    assert s_ts1[0].end_dt == "2099-01-05 16:30:00"
    # ts2 should retain the original values in storage as it was not updated
    assert s_ts2[0].start_dt == "2099-01-06 13:00:00"
    assert s_ts2[0].end_dt == "2099-01-06 16:00:00"
    # Confirm exactly 4 trades in storage by name and bt_id
    s_tr = get_trades_by_field(field="name", values=test_name)
    assert len(s_tr) == 4
    s_tr = get_trades_by_field(field="bt_id", values=test_name)
    assert len(s_tr) == 4
    # Confirm exactly 2 Trades in storage by each TradeSeries ts_id
    s_tr1 = get_trades_by_field(field="ts_id", values=ts1_ts_id)
    assert len(s_tr1) == 2
    s_tr2 = get_trades_by_field(field="ts_id", values=ts2_ts_id)
    assert len(s_tr2) == 2
    # Confirm Trade open_dt values as expected in storage, with ts1 updated
    # and ts2 retaining original unmodified values
    assert s_tr1[0].open_dt == "2099-01-05 11:30:00"
    assert s_tr1[1].open_dt == "2099-01-05 12:30:00"
    assert s_tr2[0].open_dt == "2099-01-06 14:00:00"
    assert s_tr2[1].open_dt == "2099-01-06 15:00:00"

    # Confirm remove_tradeseries() works directly on backtest, removing
    # TradeSeries and Trades from storage by default
    bt.remove_tradeseries(ts_id=ts2.ts_id)
    assert len(bt.tradeseries) == 1
    assert bt.tradeseries[0].ts_id == ts1.ts_id
    s_ts2 = get_tradeseries_by_field(field="name", value=ts2_name)
    assert len(s_ts2) == 0
    s_tr2 = get_trades_by_field(field="ts_id", values=ts2_ts_id)
    assert len(s_tr2) == 0

    # Delete everything from storage to cleanup
    delete_backtests_by_field(symbol="ES", field="name", value=test_name)
    s_bt = get_backtests_by_field(field="name", value=test_name)
    assert len(s_bt) == 0
    delete_tradeseries_by_field(symbol="ES", field="name", value=ts1_name)
    s_ts = get_tradeseries_by_field(field="name", value=ts1_name)
    assert len(s_ts) == 0
    delete_tradeseries_by_field(symbol="ES", field="name", value=ts2_name)
    s_ts = get_tradeseries_by_field(field="name", value=ts2_name)
    assert len(s_ts) == 0
    delete_trades_by_field(symbol="ES", field="name", value=test_name)
    s_tr = get_trades_by_field(field="name", values=test_name)
    assert len(s_tr) == 0


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_Backtest_store_retrieve_load_tradeseries_and_delete(
        cleanup_backtest_storage):
    """Verify full round-trip storage of Backtest+TradeSeries+Trades.

    Storage Usage: store_backtests, store_tradeseries, store_trades,
    get_* methods, delete_from_storage, load_tradeseries.
    """
    test_name = "DELETEME-STORELOADTest"
    cleanup_backtest_storage(test_name)
    # Create and link Backtest, TradeSeries, and Trade objects
    tr = create_trade(name=test_name)
    ts = create_tradeseries(name=test_name)
    ts.add_trade(tr)
    bt = create_backtest(name=test_name)
    bt.update_tradeseries(ts)

    # Clear and confirm storage has no objects with this name currently
    clear_storage_by_name(name=test_name)

    # Store using dhstore functions and confirm results
    r_bt = store_backtests([bt])
    r_ts_list = []
    r_tr_list = []
    for ts in bt.tradeseries:
        r_ts_list.append(store_tradeseries([ts])[0])
        r_tr_list.extend(store_trades(ts.trades))
    assert len(r_bt) == 1
    assert r_bt[0]["bt_id"] == bt.bt_id
    assert len(r_ts_list) == 1
    r_ts = r_ts_list[0]
    assert r_ts["bt_id"] == bt.bt_id
    assert r_ts["ts_id"] == ts.ts_id
    assert len(r_tr_list) == 1
    r_tr = r_tr_list[0]
    assert r_tr["bt_id"] == bt.bt_id
    assert r_tr["ts_id"] == ts.ts_id

    # Confirm all objects individually retrievable from storage via ts_id/bt_id
    s_bt = get_backtests_by_field(field="bt_id", value=bt.bt_id)
    assert len(s_bt) == 1
    assert isinstance(s_bt[0], dict)
    s_ts = get_tradeseries_by_field(field="bt_id", value=bt.bt_id)
    assert len(s_ts) == 1
    assert isinstance(s_ts[0], TradeSeries)
    s_tr = get_trades_by_field(field="bt_id", values=bt.bt_id)
    assert len(s_tr) == 1
    assert isinstance(s_tr[0], Trade)

    # Attempt to rebuild Backtest from storage using .load_tradeseries() to
    # add TradeSeries and Trades
    s = s_bt[0]
    r_bt = create_backtest(start_dt=s["start_dt"],
                           end_dt=s["end_dt"],
                           requested_start_dt=s["requested_start_dt"],
                           requested_end_dt=s["requested_end_dt"],
                           timeframe=s["timeframe"],
                           trading_hours=s["trading_hours"],
                           symbol=s["symbol"],
                           name=s["name"],
                           bt_id=s["bt_id"],
                           class_name=s["class_name"],
                           parameters=s["parameters"],
                           )
    r_bt.load_tradeseries()
    # Confirm the rebuilt Backtest matches the original we created
    assert r_bt == bt

    # Delete test objects from storage using Backtest.delete_from_storage()
    r_bt.delete_from_storage(include_tradeseries=True, include_trades=True)

    # Confirm storage has no objects remaining by name, ts_id, or bt_id
    s_bt = get_backtests_by_field(field="bt_id", value=bt.bt_id)
    assert len(s_bt) == 0
    s_ts = get_tradeseries_by_field(field="bt_id", value=bt.bt_id)
    assert len(s_ts) == 0
    s_tr = get_trades_by_field(field="bt_id", values=bt.bt_id)
    assert len(s_tr) == 0

    s_bt = get_backtests_by_field(field="ts_id", value=ts.ts_id)
    assert len(s_bt) == 0
    s_ts = get_tradeseries_by_field(field="ts_id", value=ts.ts_id)
    assert len(s_ts) == 0
    s_tr = get_trades_by_field(field="ts_id", values=ts.ts_id)
    assert len(s_tr) == 0


class _SetupOrderBacktest(Backtest):
    """Backtest that records the order its setup hooks run in."""

    def __init__(self, *args, **kwargs):
        self.calls = []
        super().__init__(*args, **kwargs)

    def incorporate_parameters(self):
        self.calls.append(("incorporate_parameters", dict(self.parameters)))

    def finish_backtest_setup(self):
        self.calls.append(("finish_backtest_setup", None))


def _stored_backtest_kwargs(name, parameters):
    """Return Backtest keyword arguments for a test backtest named name."""
    return {
        "requested_start_dt": "2099-01-01 00:00:00",
        "requested_end_dt": "2099-02-01 00:00:00",
        "timeframe": "e1h",
        "trading_hours": "eth",
        "symbol": "ES",
        "name": name,
        "parameters": parameters,
        "class_name": "BacktestTestDeleteme",
    }


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_Backtest_prefer_stored_loads_stored_configuration(
        cleanup_backtest_storage, monkeypatch):
    """prefer_stored=True replaces the passed configuration with the stored.

    The stored backtest's parameters win over the arguments, the symbol comes
    back as a Symbol and the dates as str, prefer_stored is reset to False,
    and parameters are incorporated exactly once.  Chart loading is stubbed
    because the test dates have no candles.

    Storage Usage: store_backtests, get_backtests_by_field.
    """
    test_name = "DELETEME-PSLoadTest"
    cleanup_backtest_storage(test_name)
    monkeypatch.setattr(_SetupOrderBacktest, "load_charts",
                        lambda self: None)
    stored = Backtest(**_stored_backtest_kwargs(test_name, {"a": 1}))
    stored.commit_calculated_range("2099-01-01 00:00:00",
                                   "2099-02-01 00:00:00")
    store_backtests([stored])

    loaded = _SetupOrderBacktest(
        **{**_stored_backtest_kwargs(test_name, {"a": 99}),
           "prefer_stored": True},
    )

    assert loaded.parameters == {"a": 1}
    assert isinstance(loaded.symbol, Symbol)
    assert loaded.symbol.ticker == "ES"
    assert isinstance(loaded.start_dt, str)
    assert isinstance(loaded.end_dt, str)
    assert loaded.requested_start_dt == "2099-01-01 00:00:00"
    assert loaded.requested_end_dt == "2099-02-01 00:00:00"
    assert loaded.prefer_stored is False
    assert loaded.calls == [
        ("incorporate_parameters", {"a": 1}),
        ("finish_backtest_setup", None),
    ]


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_Backtest_prefer_stored_without_stored_backtest_keeps_arguments(
        cleanup_backtest_storage):
    """With nothing stored, prefer_stored=True keeps the passed configuration.

    Parameters are still incorporated exactly once, and prefer_stored stays
    as passed.

    Storage Usage: get_backtests_by_field.
    """
    test_name = "DELETEME-PSNoneTest"
    cleanup_backtest_storage(test_name)

    bt = _SetupOrderBacktest(
        **{**_stored_backtest_kwargs(test_name, {"a": 99}),
           "prefer_stored": True},
    )

    assert bt.parameters == {"a": 99}
    assert bt.prefer_stored is True
    assert bt.calls == [
        ("incorporate_parameters", {"a": 99}),
        ("finish_backtest_setup", None),
    ]


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_Backtest_default_does_not_read_stored_backtests(
        cleanup_backtest_storage):
    """The default prefer_stored is False so storage is never consulted.

    Storage Usage: store_backtests.
    """
    test_name = "DELETEME-PSDefaultTest"
    cleanup_backtest_storage(test_name)
    store_backtests([Backtest(**_stored_backtest_kwargs(test_name,
                                                        {"a": 1}))])

    bt = _SetupOrderBacktest(**_stored_backtest_kwargs(test_name, {"a": 99}))

    assert bt.prefer_stored is False
    assert bt.parameters == {"a": 99}
    assert bt.calls == [
        ("incorporate_parameters", {"a": 99}),
        ("finish_backtest_setup", None),
    ]


@pytest.mark.suppress_stdout
def test_Backtest_config_from_storage_copies_stored_requested_range(
        monkeypatch):
    """The stored requested range replaces the one passed in, as text."""
    bt = create_backtest(name="DELETEME-PSRequestedTest")
    stored = create_backtest(
        name="DELETEME-PSRequestedTest",
        requested_start_dt="2098-06-01 00:00:00",
        requested_end_dt="2099-06-01 00:00:00",
    ).to_clean_dict()
    monkeypatch.setattr(
        _dht, "get_backtests_by_field", Mock(return_value=[stored]),
    )
    monkeypatch.setattr(Backtest, "load_charts", lambda self: None)

    assert bt.config_from_storage() is True

    assert bt.requested_start_dt == "2098-06-01 00:00:00"
    assert bt.requested_end_dt == "2099-06-01 00:00:00"


@pytest.mark.suppress_stdout
@pytest.mark.parametrize("missing_key", ["requested_start_dt",
                                         "requested_end_dt"])
def test_Backtest_config_from_storage_rejects_missing_requested_range(
        monkeypatch, missing_key):
    """A stored backtest lacking a requested key raises and applies nothing."""
    bt = create_backtest(name="DELETEME-PSMissingTest",
                         parameters={"a": 99})
    stored = create_backtest(name="DELETEME-PSMissingTest",
                             parameters={"a": 1}).to_clean_dict()
    del stored[missing_key]
    monkeypatch.setattr(
        _dht, "get_backtests_by_field", Mock(return_value=[stored]),
    )

    with pytest.raises(KeyError, match=missing_key):
        bt.config_from_storage()

    assert bt.parameters == {"a": 99}


@pytest.mark.suppress_stdout
def test_Backtest_config_from_storage_rejects_duplicate_stored_backtests(
        monkeypatch):
    """More than one stored backtest for a bt_id is an error."""
    bt = create_backtest(name="DELETEME-PSDuplicateTest")
    monkeypatch.setattr(
        _dht, "get_backtests_by_field",
        Mock(return_value=[{"bt_id": bt.bt_id}, {"bt_id": bt.bt_id}]),
    )

    with pytest.raises(Exception, match="Too many backtests"):
        bt.config_from_storage()


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_delete_backtests(cleanup_backtest_storage):
    """Verify delete_backtests() using Backtest list.

    Storage Usage: delete_backtests.
    """
    test_name_1 = "DELETEME-TEST-LIST-1"
    test_name_2 = "DELETEME-TEST-LIST-2"
    ts_name_1 = "".join([test_name_1, "-ts"])
    ts_name_2 = "".join([test_name_2, "-ts"])
    cleanup_backtest_storage(test_name_1, test_name_2,
                             ts_name_1, ts_name_2)
    # Clear storage of test data
    delete_backtests_by_field(symbol="ES", field="name", value=test_name_1)
    delete_backtests_by_field(symbol="ES", field="name", value=test_name_2)
    stored = get_backtests_by_field(field="name", value=test_name_1)
    assert len(stored) == 0
    stored = get_backtests_by_field(field="name", value=test_name_2)
    assert len(stored) == 0
    # Create test backtests with trade series and trades (with different names
    # to ensure unique bt_ids)
    bt1 = create_backtest(name=test_name_1)
    bt2 = create_backtest(name=test_name_2)
    ts1 = create_tradeseries(name=ts_name_1,
                             start_dt="2099-01-05 10:00:00",
                             end_dt="2099-01-05 14:00:00")
    ts2 = create_tradeseries(name=ts_name_2,
                             start_dt="2099-01-05 15:00:00",
                             end_dt="2099-01-05 19:00:00")
    # Add trades to trade series
    for dt in ["2099-01-05 10:00:00", "2099-01-05 11:00:00"]:
        ts1.add_trade(create_trade(open_dt=dt, name=test_name_1))
    for dt in ["2099-01-05 15:00:00", "2099-01-05 16:00:00"]:
        ts2.add_trade(create_trade(open_dt=dt, name=test_name_2))
    # Add trade series to backtests
    bt1.update_tradeseries(ts1)
    bt2.update_tradeseries(ts2)
    # Store the backtest, trade series, and trades
    store_backtests([bt1, bt2])
    store_tradeseries([ts1, ts2], include_trades=True)
    # Confirm they are stored separately
    retrieved1 = get_backtests_by_field(field="name", value=test_name_1)
    retrieved2 = get_backtests_by_field(field="name", value=test_name_2)
    assert len(retrieved1) == 1
    assert len(retrieved2) == 1
    # Delete all backtests using list based method
    delete_backtests([bt1, bt2])
    # Also delete child objects to clean up
    delete_tradeseries_by_field(field="bt_id",
                                value=test_name_1,
                                symbol="ES",
                                include_trades=True)
    delete_tradeseries_by_field(field="bt_id",
                                value=test_name_2,
                                symbol="ES",
                                include_trades=True)
    # Confirm all objects were deleted
    stored1 = get_backtests_by_field(field="name", value=test_name_1)
    stored2 = get_backtests_by_field(field="name", value=test_name_2)
    assert len(stored1) == 0
    assert len(stored2) == 0
    stored1 = get_tradeseries_by_field(field="bt_id", value=test_name_1)
    stored2 = get_tradeseries_by_field(field="bt_id", value=test_name_2)
    assert len(stored1) == 0
    assert len(stored2) == 0
    stored1 = get_trades_by_field(field="bt_id", values=test_name_1)
    stored2 = get_trades_by_field(field="bt_id", values=test_name_2)
    assert len(stored1) == 0
    assert len(stored2) == 0


def test_Backtest_eq_covers_all_attributes(assert_eq_fields_cover_instance):
    """_EQ_FIELDS | _EQ_EXCLUDE must exactly match instance __dict__."""
    sym = Symbol(
        ticker="ES", name="ES", leverage_ratio=50.0, tick_size=0.25,
    )
    bt = Backtest(
        requested_start_dt="2099-01-01 00:00:00",
        requested_end_dt="2099-02-01 00:00:00",
        timeframe="e1h",
        trading_hours="eth",
        symbol=sym,
        name="DELETEME",
        parameters={"a": 1},
        autoload_charts=False,
        prefer_stored=False,
    )
    assert_eq_fields_cover_instance(bt)


def test_Backtest_eq_field_sensitivity(run_eq_field_sensitivity):
    """Confirm _EQ_FIELDS drives inequality and _EQ_EXCLUDE does not.

    'parameters' is in _EQ_EXCLUDE and the base sub_eq() compares nothing,
    so it is not passed as sub_eq_fields: changing it must not matter.
    """
    sym = Symbol(
        ticker="ES", name="ES", leverage_ratio=50.0, tick_size=0.25,
    )
    obj = Backtest(
        requested_start_dt="2099-01-01 00:00:00",
        requested_end_dt="2099-02-01 00:00:00",
        timeframe="e1h",
        trading_hours="eth",
        symbol=sym,
        name="DELETEME",
        parameters={"a": 1},
        autoload_charts=False,
        prefer_stored=False,
    )
    run_eq_field_sensitivity(obj)


def test_Backtest_base_sub_eq_ignores_parameters():
    """Two plain Backtests that differ only in parameters are equal.

    The keys inside parameters belong to each subclass, so the base class
    compares none of them; a subclass overrides sub_eq() to compare its own.
    """
    bt = create_backtest(parameters={"a": 1})
    other = create_backtest(parameters={"a": 2, "extra": "x"})

    assert bt.sub_eq(other) is True
    assert bt == other


def test_Backtest_subclass_sub_eq_decides_parameter_equality():
    """A subclass that overrides sub_eq() makes parameters affect equality."""
    class ParameterComparingBacktest(Backtest):
        """Backtest that compares one parameters key."""

        def sub_eq(self, other):
            return (super().sub_eq(other)
                    and self.parameters["a"] == other.parameters["a"])

    def make(a):
        return ParameterComparingBacktest(
            requested_start_dt="2099-01-01 00:00:00",
            requested_end_dt="2099-02-01 00:00:00",
            timeframe="e1h",
            trading_hours="eth",
            symbol="ES",
            name="DELETEME",
            parameters={"a": a},
            autoload_charts=False,
            prefer_stored=False,
            bt_id="DELETEME_parameter_comparing",
            class_name="ParameterComparingBacktest",
        )

    assert make(1) == make(1)
    assert make(1) != make(2)


def _forbid_copies(monkeypatch):
    """Make any deepcopy of a Trade or Candle fail the test."""
    def refuse(self, memo):
        raise AssertionError(f"{type(self).__name__} was deep-copied")

    monkeypatch.setattr(Trade, "__deepcopy__", refuse, raising=False)
    monkeypatch.setattr(Candle, "__deepcopy__", refuse, raising=False)


def test_serialization_does_not_copy_trades_or_candles(monkeypatch):
    """Backtest, TradeSeries and Chart serialize without copying their
    Trades or Candles, whether those are suppressed or included."""
    candle = Candle(c_datetime="2099-01-02 12:00:00", c_timeframe="1m",
                    c_open=5000, c_high=5005, c_low=4995, c_close=5002,
                    c_volume=10, c_symbol="ES")
    chart = Chart(c_timeframe="1m", c_trading_hours="rth", c_symbol="ES",
                  c_start="2099-01-02 12:00:00",
                  c_end="2099-01-02 12:10:00", autoload=False)
    chart.add_candle(candle)
    ts = create_tradeseries()
    ts.add_trade(create_trade())
    bt = create_backtest(chart_1m=chart, tradeseries=[ts])
    suppressed = bt.to_clean_dict()
    included = bt.to_clean_dict(suppress_tradeseries=False,
                                suppress_trades=False,
                                suppress_charts=False,
                                suppress_chart_candles=False)

    _forbid_copies(monkeypatch)

    assert bt.to_clean_dict() == suppressed
    assert bt.to_clean_dict(suppress_tradeseries=False,
                            suppress_trades=False,
                            suppress_charts=False,
                            suppress_chart_candles=False) == included
    assert ts.to_clean_dict(suppress_trades=False)["trades"][0][
        "open_dt"] == "2099-01-02 12:00:00"
    assert chart.to_clean_dict(suppress_candles=False)["c_candles"][0][
        "c_datetime"] == "2099-01-02 12:00:00"
    assert list(suppressed) == list(included)
    assert suppressed["tradeseries"] == [
        "1 Tradeseries suppressed for output sanity"]
    assert suppressed["chart_1m"] == "Chart suppressed for output sanity"
    assert included["tradeseries"][0]["trades"][0]["name"] == "DELETEME"
    assert included["chart_1m"]["c_candles"][0]["c_open"] == 5000

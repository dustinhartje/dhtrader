"""Tests for Trade creation, updates, storage, and calculation."""
from copy import copy
import datetime
import json
import pytest
from dhtrader import (
    Candle, delete_trades, delete_trades_by_field,
    dt_as_dt, get_trades_by_field, LeanCandle, store_trades,
    Symbol, Trade, TradeSeries)
from dhtrader.testdata.testdata import Rebuilder
from .conftest import is_valid_uuid


def create_trade(open_dt="2099-01-08 12:00:00",
                 direction="long",
                 timeframe="5m",
                 trading_hours="rth",
                 entry_price=5000,
                 stop_ticks=500,  # wide to allow test to control close price
                 stop_target=None,
                 prof_ticks=500,  # wide to allow test to control close price
                 prof_target=None,
                 name="DELETEME",
                 ts_id="DELETEME_TS",
                 ):
    """Create a Trade and validate its attributes and defaults."""
    # Do not add further arguments to this function where defaults are set
    # by Trade() or it will break assertions below meant to test defaults
    # and calculated attributes.  For further testing in test_* functions using
    # these objects, run create_trade() to create then update them after.
    r = Trade(open_dt=open_dt,
              close_dt=None,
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
    # Validate passed attributes
    assert isinstance(r, Trade)
    assert r.open_dt == open_dt
    assert r.direction == direction
    assert r.timeframe == timeframe
    assert r.trading_hours == trading_hours
    assert r.entry_price == entry_price
    assert r.name == name
    # Validate default attributes
    # Note that some are adjusted by __init__ such as symbol
    assert r.close_dt is None
    assert r.exit_price is None
    assert r.offset_ticks == 0
    assert isinstance(r.symbol, Symbol)
    assert r.symbol.ticker == "ES"
    assert r.is_open
    assert r.profitable is None
    assert r.version == "1.0.0"
    assert r.ts_id == ts_id
    assert r.bt_id is None
    # trade_id is from new_uuid(), 32 hex chars
    assert is_valid_uuid(r.uniq_id)
    assert r.trade_id == r.uniq_id
    assert r.trade_id_short == r.uniq_id[-8:]
    # Validate calculated attributes
    assert isinstance(r.created_dt, str)
    assert isinstance(dt_as_dt(r.created_dt), datetime.datetime)
    assert isinstance(r.created_epoch, int)
    assert isinstance(r.open_epoch, int)
    # Stop & profit tick & target calculations have their own test_ function
    # due to complexity, just make sure we got numbers for this part
    assert isinstance(r.stop_ticks, int)
    assert isinstance(r.prof_ticks, int)
    assert isinstance(r.stop_target, (int, float))
    assert isinstance(r.prof_target, (int, float))
    if r.direction == "long":
        assert r.flipper == 1
    else:
        assert r.flipper == -1
    return r


def test_trade_id_is_uuid_no_hyphens(is_valid_uuid):
    """Trade.trade_id is a 32-char hex string (created with new_uuid())."""
    t = create_trade(open_dt="2099-01-08 12:05:00", ts_id="TS_ALPHA")
    assert is_valid_uuid(t.trade_id)
    # Two trades with the same ts_id/open_dt must not share trade_id
    t2 = create_trade(open_dt="2099-01-08 12:05:00", ts_id="TS_ALPHA")
    assert t.trade_id != t2.trade_id


def test_trade_init_allows_unbound_trade_with_uuid_trade_id(is_valid_uuid):
    """Unbound trade (ts_id=None) still gets a unique trade_id."""
    for unbound_id in [None, ""]:
        t = Trade(open_dt="2099-01-08 12:00:00",
                  close_dt=None,
                  direction="long",
                  timeframe="5m",
                  trading_hours="rth",
                  entry_price=5000,
                  stop_ticks=100,
                  prof_ticks=100,
                  name="DELETEME",
                  ts_id=unbound_id,
                  )
        assert t.ts_id is None
        assert is_valid_uuid(t.trade_id)


def test_trade_identity_updates_when_ts_id_or_open_dt_change():
    """Changing ts_id/open_dt keeps open_epoch in sync; trade_id is stable."""
    t = Trade(open_dt="2099-01-08 12:00:00",
              close_dt=None,
              direction="long",
              timeframe="5m",
              trading_hours="rth",
              entry_price=5000,
              stop_ticks=100,
              prof_ticks=100,
              name="DELETEME",
              ts_id=None,
              )

    original_trade_id = t.trade_id
    assert isinstance(original_trade_id, str)
    # Binding ts_id must not change trade_id (uuid is stable)
    t.ts_id = "TS_BOUND"
    assert t.trade_id == original_trade_id

    # open_dt change updates open_epoch/open_time but not trade_id
    old_epoch = t.open_epoch
    t.open_dt = "2099-01-08 12:05:00"
    assert t.open_epoch != old_epoch
    assert t.open_time == "12:05:00"
    assert t.trade_id == original_trade_id


def test_unbound_trade_binds_identity_when_added_to_tradeseries():
    """Attaching unbound trade to TradeSeries sets ts_id; trade_id stable."""
    t = Trade(open_dt="2099-01-08 12:00:00",
              close_dt=None,
              direction="long",
              timeframe="5m",
              trading_hours="rth",
              entry_price=5000,
              stop_ticks=100,
              prof_ticks=100,
              name="DELETEME",
              ts_id=None,
              )
    original_trade_id = t.trade_id
    assert isinstance(original_trade_id, str)

    ts = TradeSeries(start_dt="2099-01-01 00:00:00",
                     end_dt="2099-02-01 00:00:00",
                     timeframe="5m",
                     trading_hours="rth",
                     symbol="ES",
                     name="DELETEME",
                     params_str="p0")

    ts.add_trade(t)
    assert t.ts_id == ts.ts_id
    # trade_id is stable (uuid); binding to a series must not change it
    assert t.trade_id == original_trade_id


def add_1m_candle(trade, dt, c_open, c_high, c_low, c_close):
    """Create a 1-minute Candle occurring during an open trade.

    Used to test against actual observed live trade results,
    simulating each significant candle in the trade.
    """
    trade.candle_update(Candle(c_datetime=dt,
                               c_timeframe="1m",
                               c_open=c_open,
                               c_high=c_high,
                               c_low=c_low,
                               c_close=c_close,
                               c_volume=100,
                               c_symbol="ES",
                               ))


def clear_trade_storage_by_name(name: str):
    """Delete all stored trades with the given test name."""
    delete_trades_by_field(symbol="ES", field="name", value=name)
    stored = get_trades_by_field(field="name", values=name)
    assert len(stored) == 0


@pytest.fixture
def cleanup_trade_storage():
    """Register Trade test names for pre- and post-test cleanup.

    The returned helper records each supplied name, immediately clears any
    matching Trades before the test continues, then clears the full
    registered set again during fixture teardown.
    """
    names = set()

    def register(*new_names):
        for name in new_names:
            names.add(name)
        for name in sorted(names):
            clear_trade_storage_by_name(name)

    yield register

    for name in sorted(names):
        clear_trade_storage_by_name(name)


@pytest.mark.suppress_stdout
def test_Trade_confirm_observed_results():
    """Validate Trade calculations against live Apex account results.

    See Apex_Live_Trade_Observations.md for source data.  Uses real
    candle data for most assertions; some values assumed by best
    understanding (balance_low, balance_high, drawdown_low, drawdown_high).
    Covers edge case combinations. Trades mostly closed manually, so
    drawdown/balance limits may differ from target-based scenarios.
    """
    # Long trade closed in profit after some pullback using 2 contracts
    # Also confirms multiple contracts calculate correctly for long trades
    t = create_trade(open_dt="2025-03-09 23:12:52",
                     direction="long",
                     entry_price=5749.50,
                     )
    add_1m_candle(t, "2025-03-09 23:12:00", 5753.25, 5753.25, 5748.50, 5749.75)
    add_1m_candle(t, "2025-03-09 23:13:00", 5750, 5750.75, 5747.75, 5748.25)
    t.close(price=5749.75, dt="2025-03-09 23:13:07")
    assert t.high_price == 5753.25
    assert t.low_price == 5747.75
    assert t.exit_price == 5749.75
    assert t.parent_bar_secs() == 172
    bal = t.balance_impact(245483.93, 2, 50, 3.10)
    assert bal["balance_open"] == 245483.93
    assert bal["balance_close"] == 245502.73
    assert bal["balance_low"] == 245302.73
    assert bal["balance_high"] == 245852.73
    assert bal["gain_loss"] == 18.8
    draw = t.drawdown_impact(1757.28, 6500, 2, 50, 3.10)
    assert draw["drawdown_open"] == 1757.28
    assert draw["drawdown_close"] == 1776.08
    assert draw["drawdown_low"] == 1582.28
    assert draw["drawdown_high"] == 2132.28
    assert draw["drawdown_trail_increase"] == 0

    # Long trade closed at a loss after being temporarily in profit
    t = create_trade(open_dt="2025-03-09 23:18:05",
                     direction="long",
                     entry_price=5749.25,
                     )
    add_1m_candle(t, "2025-03-09 23:18:00", 5749, 5749.50, 5748.75, 5749.50)
    add_1m_candle(t, "2025-03-09 23:19:00", 5749.50, 5749.50, 5748.75, 5748.75)
    add_1m_candle(t, "2025-03-09 23:20:00", 5748.75, 5748.75, 5747, 5747.50)
    t.close(price=5748.50, dt="2025-03-09 23:20:03")
    assert t.high_price == 5749.50
    assert t.low_price == 5747
    assert t.exit_price == 5748.50
    assert t.parent_bar_secs() == 185
    bal = t.balance_impact(245502.73, 1, 50, 3.10)
    assert bal["balance_open"] == 245502.73
    assert bal["balance_close"] == 245462.13
    assert bal["balance_low"] == 245387.13
    assert bal["balance_high"] == 245512.13
    assert bal["gain_loss"] == -40.6
    draw = t.drawdown_impact(1776.08, 6500, 1, 50, 3.10)
    assert draw["drawdown_open"] == 1776.08
    assert draw["drawdown_close"] == 1735.48
    assert draw["drawdown_low"] == 1663.58
    assert draw["drawdown_high"] == 1788.58
    assert draw["drawdown_trail_increase"] == 0

    # Long trade closed at break even after some downside seen
    t = create_trade(open_dt="2025-03-09 23:27:33",
                     direction="long",
                     entry_price=5746,
                     )
    add_1m_candle(t, "2025-03-09 23:27:00", 5746.25, 5746.25, 5745.75, 5746)
    add_1m_candle(t, "2025-03-09 23:28:00", 5746.25, 5747, 5745.50, 5745.50)
    add_1m_candle(t, "2025-03-09 23:29:00", 5745.75, 5746, 5745, 5745)
    t.close(price=5746, dt="2025-03-09 23:29:09")
    assert t.high_price == 5747
    assert t.low_price == 5745
    assert t.exit_price == 5746
    assert t.parent_bar_secs() == 153
    bal = t.balance_impact(245462.13, 1, 50, 3.10)
    assert bal["balance_open"] == 245462.13
    assert bal["balance_close"] == 245459.03
    assert bal["balance_low"] == 245409.03
    assert bal["balance_high"] == 245509.03
    assert bal["gain_loss"] == -3.1
    draw = t.drawdown_impact(1735.48, 6500, 1, 50, 3.10)
    assert draw["drawdown_open"] == 1735.48
    assert draw["drawdown_close"] == 1732.38
    assert draw["drawdown_low"] == 1685.48
    assert draw["drawdown_high"] == 1785.48
    assert draw["drawdown_trail_increase"] == 0

    # Long trade runs to profit target directly from entry
    t = create_trade(open_dt="2025-03-09 23:31:05",
                     direction="long",
                     entry_price=5746.25,
                     )
    add_1m_candle(t, "2025-03-09 23:31:00", 5745.75, 5747, 5745.75, 5746.75)
    add_1m_candle(t, "2025-03-09 23:32:00", 5746.75, 5747.75, 5746.75, 5747.25)
    add_1m_candle(t, "2025-03-09 23:33:00", 5747, 5747.75, 5746.50, 5747.75)
    t.close(price=5746.75, dt="2025-03-09 23:33:00")
    assert t.high_price == 5747.75
    assert t.low_price == 5745.75
    assert t.exit_price == 5746.75
    assert t.parent_bar_secs() == 65
    bal = t.balance_impact(245459.03, 1, 50, 3.10)
    assert bal["balance_open"] == 245459.03
    assert bal["balance_close"] == 245480.93
    assert bal["balance_low"] == 245430.93
    assert bal["balance_high"] == 245530.93
    assert bal["gain_loss"] == 21.90
    draw = t.drawdown_impact(1732.38, 6500, 1, 50, 3.10)
    assert draw["drawdown_open"] == 1732.38
    assert draw["drawdown_close"] == 1754.28
    assert draw["drawdown_low"] == 1707.38
    assert draw["drawdown_high"] == 1807.38
    assert draw["drawdown_trail_increase"] == 0

    # Long trade runs to stop target directly from entry, no green seen
    t = create_trade(open_dt="2025-03-10 00:01:01",
                     direction="long",
                     entry_price=5751.25,
                     )
    add_1m_candle(t, "2025-03-10 00:01:00", 5751.25, 5751.25, 5750.50, 5750.50)
    t.close(price=5750.75, dt="2025-03-10 00:01:43")
    assert t.high_price == 5751.25
    assert t.low_price == 5750.50
    assert t.exit_price == 5750.75
    assert t.parent_bar_secs() == 61
    bal = t.balance_impact(245656.13, 1, 50, 3.10)
    assert bal["balance_open"] == 245656.13
    assert bal["balance_close"] == 245628.03
    assert bal["balance_low"] == 245615.53
    assert bal["balance_high"] == 245653.03
    assert bal["gain_loss"] == -28.10
    draw = t.drawdown_impact(1929.48, 6500, 1, 50, 3.10)
    assert draw["drawdown_open"] == 1929.48
    assert draw["drawdown_close"] == 1901.38
    assert draw["drawdown_low"] == 1891.98
    assert draw["drawdown_high"] == 1929.48
    assert draw["drawdown_trail_increase"] == 0

    # Short trade runs to profit target directly from entry
    # Also confirms multiple contracts calculate correctly for short trades
    t = create_trade(open_dt="2025-03-09 23:52:44",
                     direction="short",
                     entry_price=5752.25,
                     )
    add_1m_candle(t, "2025-03-09 23:52:00", 5752.50, 5752.50, 5752, 5752)
    add_1m_candle(t, "2025-03-09 23:53:00", 5752, 5752, 5751.50, 5751.50)
    add_1m_candle(t, "2025-03-09 23:54:00", 5751.50, 5752.25, 5751.50, 5752)
    t.close(price=5751.50, dt="2025-03-09 23:54:04")
    assert t.high_price == 5752.50
    assert t.low_price == 5751.50
    assert t.exit_price == 5751.50
    assert t.parent_bar_secs() == 164
    bal = t.balance_impact(245506.03, 3, 50, 3.10)
    assert bal["balance_open"] == 245506.03
    assert bal["balance_close"] == 245609.23
    assert bal["balance_low"] == 245459.23
    assert bal["balance_high"] == 245609.23
    assert bal["gain_loss"] == 103.20
    draw = t.drawdown_impact(1779.38, 6500, 3, 50, 3.10)
    assert draw["drawdown_open"] == 1779.38
    assert draw["drawdown_close"] == 1882.58
    assert draw["drawdown_low"] == 1741.88
    assert draw["drawdown_high"] == 1891.88
    assert draw["drawdown_trail_increase"] == 0

    # Short trade runs to stop target directly from entry, no green seen
    t = create_trade(open_dt="2025-03-10 00:04:05",
                     direction="short",
                     entry_price=5750.50,
                     )
    # TV has this candle low at 5750.75 but I entered at 5750.50 (confirmed)
    # I suspect NinjaTrader used the prior candle close due to low volume since
    # it was a simulated trade while no real trade happened at that price.
    # Adjusting candle in this test to match my simulated entry
    add_1m_candle(t, "2025-03-10 00:04:00", 5750.75, 5751.25, 5750.50, 5751.25)
    add_1m_candle(t, "2025-03-10 00:05:00", 5751.50, 5751.75, 5751.25, 5751.75)
    t.close(price=5751.75, dt="2025-03-10 00:05:12")
    assert t.high_price == 5751.75
    assert t.low_price == 5750.50
    assert t.exit_price == 5751.75
    assert t.parent_bar_secs() == 245
    bal = t.balance_impact(245628.03, 1, 50, 3.10)
    assert bal["balance_open"] == 245628.03
    assert bal["balance_close"] == 245562.43
    assert bal["balance_low"] == 245562.43
    assert bal["balance_high"] == 245624.93
    assert bal["gain_loss"] == -65.60
    draw = t.drawdown_impact(1901.38, 6500, 1, 50, 3.10)
    assert draw["drawdown_open"] == 1901.38
    assert draw["drawdown_close"] == 1835.78
    assert draw["drawdown_low"] == 1838.88
    assert draw["drawdown_high"] == 1901.38
    assert draw["drawdown_trail_increase"] == 0

    # Short trade closed at a loss after reaching profit temporarily
    t = create_trade(open_dt="2025-03-10 00:10:03",
                     direction="short",
                     entry_price=5752.75,
                     )
    add_1m_candle(t, "2025-03-10 00:10:00", 5752.75, 5753, 5752.25, 5753)
    add_1m_candle(t, "2025-03-10 00:11:00", 5753, 5753.75, 5753, 5753.50)
    t.close(price=5753.25, dt="2025-03-10 00:11:08")
    assert t.high_price == 5753.75
    assert t.low_price == 5752.25
    assert t.exit_price == 5753.25
    assert t.parent_bar_secs() == 3
    bal = t.balance_impact(245562.43, 1, 50, 3.10)
    assert bal["balance_open"] == 245562.43
    assert bal["balance_close"] == 245534.33
    assert bal["balance_low"] == 245509.33
    assert bal["balance_high"] == 245584.33
    assert bal["gain_loss"] == -28.10
    draw = t.drawdown_impact(1835.78, 6500, 1, 50, 3.10)
    assert draw["drawdown_open"] == 1835.78
    assert draw["drawdown_close"] == 1807.68
    assert draw["drawdown_low"] == 1785.78
    assert draw["drawdown_high"] == 1860.78
    assert draw["drawdown_trail_increase"] == 0

    # Short trade closed at break even after some downside seen
    t = create_trade(open_dt="2025-03-10 00:12:56",
                     direction="short",
                     entry_price=5754.25,
                     )
    add_1m_candle(t, "2025-03-10 00:12:00", 5754, 5754.50, 5754, 5754.25)
    add_1m_candle(t, "2025-03-10 00:13:00", 5754.50, 5754.75, 5754, 5754)
    t.close(price=5754.25, dt="2025-03-10 00:13:54")
    assert t.high_price == 5754.75
    assert t.low_price == 5754
    assert t.exit_price == 5754.25
    assert t.parent_bar_secs() == 176
    bal = t.balance_impact(245534.33, 1, 50, 3.10)
    assert bal["balance_open"] == 245534.33
    assert bal["balance_close"] == 245531.23
    assert bal["balance_low"] == 245506.23
    assert bal["balance_high"] == 245543.73
    assert bal["gain_loss"] == -3.10
    draw = t.drawdown_impact(1807.68, 6500, 1, 50, 3.10)
    assert draw["drawdown_open"] == 1807.68
    assert draw["drawdown_close"] == 1804.58
    assert draw["drawdown_low"] == 1782.68
    assert draw["drawdown_high"] == 1820.18
    assert draw["drawdown_trail_increase"] == 0

    # Short trade closed in profit after some pullback
    t = create_trade(open_dt="2025-03-10 00:16:24",
                     direction="short",
                     entry_price=5754.50,
                     )
    add_1m_candle(t, "2025-03-10 00:16:00", 5754.75, 5754.75, 5754.50, 5754.75)
    add_1m_candle(t, "2025-03-10 00:17:00", 5754.50, 5755, 5754.25, 5754.75)
    add_1m_candle(t, "2025-03-10 00:18:00", 5754.75, 5754.75, 5754, 5754.25)
    add_1m_candle(t, "2025-03-10 00:19:00", 5754.25, 5754.75, 5753.50, 5754)
    t.close(price=5754, dt="2025-03-10 00:19:58")
    assert t.high_price == 5755
    assert t.low_price == 5753.50
    assert t.exit_price == 5754
    assert t.parent_bar_secs() == 84
    bal = t.balance_impact(245531.23, 1, 50, 3.10)
    assert bal["balance_open"] == 245531.23
    assert bal["balance_close"] == 245553.13
    assert bal["balance_low"] == 245503.13
    assert bal["balance_high"] == 245578.13
    assert bal["gain_loss"] == 21.90
    draw = t.drawdown_impact(1804.58, 6500, 1, 50, 3.10)
    assert draw["drawdown_open"] == 1804.58
    assert draw["drawdown_close"] == 1826.48
    assert draw["drawdown_low"] == 1779.58
    assert draw["drawdown_high"] == 1854.58
    assert draw["drawdown_trail_increase"] == 0

    # Remaining trades occurred near/through drawdown_limit levels

    # Long trade starting at drawdown_limit sustained downside then partial
    # pullback to exit at loss
    t = create_trade(open_dt="2025-03-10 00:30:02",
                     direction="long",
                     entry_price=5756.25,
                     )
    add_1m_candle(t, "2025-03-10 00:30:00", 5756, 5756.25, 5755, 5755.25)
    add_1m_candle(t, "2025-03-10 00:31:00", 5755.50, 5755.50, 5755, 5755)
    add_1m_candle(t, "2025-03-10 00:32:00", 5755, 5755, 5754.25, 5754.25)
    add_1m_candle(t, "2025-03-10 00:33:00", 5754.50, 5754.75, 5753.75, 5753.75)
    add_1m_candle(t, "2025-03-10 00:34:00", 5753.75, 5754.25, 5753.75, 5754.25)
    add_1m_candle(t, "2025-03-10 00:35:00", 5754.25, 5754.75, 5752.75, 5753.25)
    add_1m_candle(t, "2025-03-10 00:36:00", 5753.25, 5753.25, 5750.50, 5751.50)
    add_1m_candle(t, "2025-03-10 00:37:00", 5751.25, 5751.50, 5750.75, 5751.50)
    t.close(price=5751, dt="2025-03-10 00:37:03")
    assert t.high_price == 5756.25
    assert t.low_price == 5750.50
    assert t.exit_price == 5751
    assert t.parent_bar_secs() == 2
    bal = t.balance_impact(250000, 1, 50, 3.10)
    assert bal["balance_open"] == 250000
    assert bal["balance_close"] == 249734.40
    assert bal["balance_low"] == 249709.40
    assert bal["balance_high"] == 249996.90
    assert bal["gain_loss"] == -265.60
    draw = t.drawdown_impact(6500, 6500, 1, 50, 3.10)
    assert draw["drawdown_open"] == 6500
    assert draw["drawdown_close"] == 6234.40
    assert draw["drawdown_low"] == 6212.5
    assert draw["drawdown_high"] == 6500.0
    assert draw["drawdown_trail_increase"] == 0

    # Short trade opens at drawdown_limit and goes into profit.  We expect zero
    # drawdown_impact because it was already at max and closed without any
    # pullback from it's peak, however we should see a positive gain_loss
    t = create_trade(open_dt="2025-03-10 00:52:13",
                     direction="short",
                     entry_price=5748.25,
                     prof_target=5747.50,
                     prof_ticks=None,
                     )
    add_1m_candle(t, "2025-03-10 00:52:00", 5749, 5749.25, 5748.25, 5748.25)
    add_1m_candle(t, "2025-03-10 00:53:00", 5748.25, 5748.50, 5746, 5746)
    # No .close() is needed as this candle closes via prof_target
    assert t.high_price == 5749.25
    assert t.low_price == 5747.50
    assert t.exit_price == 5747.50
    assert t.parent_bar_secs() == 133
    bal = t.balance_impact(250000, 1, 50, 3.10)
    assert bal["balance_open"] == 250000
    assert bal["balance_close"] == 250034.40
    assert bal["balance_low"] == 249946.90
    assert bal["balance_high"] == 250034.40
    assert bal["gain_loss"] == 34.40
    draw = t.drawdown_impact(6500, 6500, 1, 50, 3.10)
    assert draw["drawdown_open"] == 6500
    assert draw["drawdown_close"] == 6496.9
    assert draw["drawdown_low"] == 6450.0
    assert draw["drawdown_high"] == 6537.5
    assert draw["drawdown_trail_increase"] == 37.5

    # The following 3 trades open near drawdown_limit, run into
    # profit past that threshold, then pull back some before being closed.
    # These should not have equal balance vs drawdown impacts because the
    # trailing effect is triggered when it surpasses drawdown_limit.

    # Short 1 contract surpasses drawdown_limit
    t = create_trade(open_dt="2025-03-10 00:40:41",
                     direction="short",
                     entry_price=5752.50,
                     )
    add_1m_candle(t, "2025-03-10 00:40:00", 5751.75, 5752.75, 5751.75, 5752.50)
    add_1m_candle(t, "2025-03-10 00:41:00", 5752.50, 5752.50, 5751.50, 5751.50)
    add_1m_candle(t, "2025-03-10 00:42:00", 5751.50, 5751.75, 5749.25, 5750)
    add_1m_candle(t, "2025-03-10 00:43:00", 5750, 5750.50, 5749.75, 5750.50)
    add_1m_candle(t, "2025-03-10 00:44:00", 5750.50, 5750.50, 5750.25, 5750.25)
    add_1m_candle(t, "2025-03-10 00:45:00", 5750, 5057.75, 5749.75, 5750.75)
    add_1m_candle(t, "2025-03-10 00:46:00", 5750.75, 5751.25, 5750.50, 5750.50)
    add_1m_candle(t, "2025-03-10 00:47:00", 5750.50, 5751, 5749.75, 5750.50)
    add_1m_candle(t, "2025-03-10 00:48:00", 5750.50, 5751, 5750.25, 5750.75)
    add_1m_candle(t, "2025-03-10 00:49:00", 5750.75, 5750.75, 5750.25, 5750.25)
    add_1m_candle(t, "2025-03-10 00:50:00", 5750.25, 5751, 5750.25, 5750.25)
    add_1m_candle(t, "2025-03-10 00:51:00", 5750.25, 5750.50, 5748.75, 5749.25)
    add_1m_candle(t, "2025-03-10 00:52:00", 5749, 5749.25, 5748.25, 5748.25)
    add_1m_candle(t, "2025-03-10 00:53:00", 5748.25, 5748.50, 5746, 5746)
    add_1m_candle(t, "2025-03-10 00:54:00", 5746.25, 5748, 5746.25, 5748)
    t.close(price=5747.25, dt="2025-03-10 00:54:10")
    assert t.high_price == 5752.75
    assert t.low_price == 5746
    assert t.exit_price == 5747.25
    assert t.parent_bar_secs() == 41
    bal = t.balance_impact(249734.40, 1, 50, 3.10)
    assert bal["balance_open"] == 249734.40
    assert bal["balance_close"] == 249993.80
    assert bal["balance_low"] == 249718.80
    assert bal["balance_high"] == 250056.30
    assert bal["gain_loss"] == 259.40
    draw = t.drawdown_impact(6234.40, 6500, 1, 50, 3.10)
    assert draw["drawdown_open"] == 6234.40
    # Github Issue 33 (multiple lines in this file)
    # calculating as 6493.80, observed 6448.45, off by 45.35
    # assert draw["drawdown_close"] == 6448.45
    assert draw["drawdown_low"] == 6221.9
    assert draw["drawdown_high"] == 6559.4
    # Github Issue 33 (multiple lines in this file)
    # calculating as 59.40, observed 45.35, off by 14.05
    # assert draw["drawdown_trail_increase"] == 45.35

    # Long 2 contracts surpasses drawdown_limit
    t = create_trade(open_dt="2099-03-14 14:36:49",
                     direction="long",
                     entry_price=5625.75,
                     )
    add_1m_candle(t, "2099-03-14 14:36:00", 5625, 5627, 5623.75, 5625)
    add_1m_candle(t, "2099-03-14 14:37:00", 5625, 5627.75, 5625, 5626.75)
    add_1m_candle(t, "2099-03-14 14:38:00", 5626.75, 5631.25, 5626.75, 5630.50)
    add_1m_candle(t, "2099-03-14 14:39:00", 5630.75, 5632.75, 5629.75, 5632.50)
    add_1m_candle(t, "2099-03-14 14:40:00", 5632.75, 5633.75, 5632, 5632.25)
    add_1m_candle(t, "2099-03-14 14:41:00", 5632.50, 5632.75, 5626.75, 5629)
    t.close(price=5631.50, dt="2099-03-14 14:41:21")
    assert t.high_price == 5633.75
    assert t.low_price == 5623.75
    assert t.exit_price == 5631.50
    assert t.parent_bar_secs() == 109
    bal = t.balance_impact(249706.40, 2, 50, 3.10)
    assert bal["balance_open"] == 249706.40
    assert bal["balance_close"] == 250275.20
    assert bal["balance_low"] == 249500.20
    assert bal["balance_high"] == 250500.20
    assert bal["gain_loss"] == 568.80
    draw = t.drawdown_impact(6161.05, 6500, 2, 50, 3.10)
    assert draw["drawdown_open"] == 6161.05
    # Github Issue 33 (multiple lines in this file)
    # calculating as 6500, observed 6321.90, off by 178.10
    # assert draw["drawdown_close"] == 6321.90
    assert draw["drawdown_low"] == 5961.05
    assert draw["drawdown_high"] == 6961.05
    # Github Issue 33 (multiple lines in this file)
    # calculating as 461.05, observed 407.95, off by 53.10
    # assert draw["drawdown_trail_increase"] == 407.95

    # Short 3 contracts surpasses drawdown_limit
    t = create_trade(open_dt="2099-03-14 14:51:28",
                     direction="short",
                     entry_price=5629.50,
                     )
    add_1m_candle(t, "2099-03-14 14:51:00", 5633.25, 5633.25, 5628, 5628.75)
    add_1m_candle(t, "2099-03-14 14:52:00", 5629, 5630.75, 5627.50, 5630.25)
    t.close(price=5628.75, dt="2099-03-14 14:52:22")
    assert t.high_price == 5633.25
    assert t.low_price == 5627.50
    assert t.exit_price == 5628.75
    assert t.parent_bar_secs() == 88
    bal = t.balance_impact(250275.20, 3, 50, 3.10)
    assert bal["balance_open"] == 250275.20
    assert bal["balance_close"] == 250378.40
    assert bal["balance_low"] == 249703.40
    assert bal["balance_high"] == 250565.90
    assert bal["gain_loss"] == 103.20
    draw = t.drawdown_impact(6321.90, 6500, 3, 50, 3.10)
    assert draw["drawdown_open"] == 6321.90
    # Github Issue 33 (multiple lines in this file)
    # calculating as 6425.10, observed 6382.85, off by 42.25
    # assert draw["drawdown_close"] == 6382.85
    assert draw["drawdown_low"] == 5759.4
    assert draw["drawdown_high"] == 6621.9
    # Github Issue 33 (multiple lines in this file)
    # calculating as 121.90, observed 51.25, off by 70.65
    # assert draw["drawdown_trail_increase"] == 51.25


@pytest.mark.suppress_stdout
def test_Trade_create_and_verify_common_methods(is_valid_uuid):
    """Test Trade __init__ values, __eq__, __ne__, __str__, __repr__,
    to_clean_dict, to_json, pretty, and brief.
    """
    from copy import deepcopy
    trade = create_trade()
    assert isinstance(trade, Trade)
    # __init__
    assert trade.open_dt == "2099-01-08 12:00:00"
    assert trade.close_dt is None
    assert isinstance(trade.created_dt, str)
    assert trade.direction == "long"
    assert trade.timeframe == "5m"
    assert trade.trading_hours == "rth"
    assert trade.entry_price == 5000
    assert trade.high_price == 5000
    assert trade.low_price == 5000
    assert trade.exit_price is None
    assert trade.stop_ticks == 500
    assert trade.prof_ticks == 500
    assert trade.stop_target == 4875.0
    assert trade.prof_target == 5125.0
    assert trade.offset_ticks == 0
    assert trade.symbol.ticker == "ES"
    assert trade.is_open is True
    assert trade.profitable is None
    assert trade.name == "DELETEME"
    assert trade.version == "1.0.0"
    assert trade.ts_id == "DELETEME_TS"
    assert trade.bt_id is None
    # trade_id is from new_uuid(), 32 hex chars
    assert is_valid_uuid(trade.trade_id)
    assert trade.uniq_id == trade.trade_id
    assert trade.trade_id_short == trade.uniq_id[-8:]
    assert isinstance(trade.created_epoch, int)
    assert trade.tags == []
    assert trade.flipper == 1
    assert isinstance(trade.open_epoch, int)
    assert trade.open_date == "2099-01-08"
    assert trade.open_time == "12:00:00"
    assert trade.close_date is None
    assert trade.close_time is None
    assert trade.first_min_open is True
    expected_attrs = {
        "bt_id", "close_date", "close_dt", "close_time",
        "created_dt", "created_epoch", "direction",
        "entry_price", "exit_price",
        "first_min_open", "flipper", "high_price", "is_open",
        "low_price", "name", "offset_ticks", "open_date",
        "open_dt", "open_epoch", "open_time", "prof_target",
        "prof_ticks", "profitable", "stop_target", "stop_ticks",
        "symbol", "tags", "timeframe", "trade_id", "trade_id_short",
        "trading_hours", "ts_id", "uniq_id", "version",
    }
    actual_attrs = set(vars(trade).keys())
    added = actual_attrs - expected_attrs
    removed = expected_attrs - actual_attrs
    assert actual_attrs == expected_attrs, (
        "Trade attributes changed. Update this test's "
        "__init__ section. "
        f"New attrs needing assertions: {sorted(added)}. "
        f"Removed attrs: {sorted(removed)}."
    )
    # Use deepcopy to get an identical trade (created_dt is in __eq__)
    trade2 = deepcopy(trade)
    diff = create_trade(open_dt="2099-01-08 13:00:00")
    # __eq__
    assert trade == trade2
    assert not (trade == diff)
    # __ne__
    assert not (trade != trade2)
    assert trade != diff
    # __str__ and __repr__ — exact format with f-string for dynamic fields
    expected_trade_str = (
        "{'open_dt': '2099-01-08 12:00:00', 'close_dt': None, "
        f"'created_dt': '{trade.created_dt}', "
        f"'created_epoch': {trade.created_epoch}, "
        "'direction': 'long', 'timeframe': '5m', "
        "'trading_hours': 'rth', "
        "'entry_price': 5000, 'stop_target': 4875.0, "
        "'prof_target': 5125.0, "
        "'high_price': 5000, 'low_price': 5000, 'exit_price': None, "
        "'stop_ticks': 500, 'prof_ticks': 500, 'offset_ticks': 0, "
        "'symbol': 'ES', 'is_open': True, 'profitable': None, "
        "'name': 'DELETEME', 'version': '1.0.0', "
        "'ts_id': 'DELETEME_TS', 'bt_id': None, 'tags': [], 'flipper': 1, "
        f"'open_epoch': {trade.open_epoch}, "
        "'open_date': '2099-01-08', 'open_time': '12:00:00', "
        f"'uniq_id': '{trade.uniq_id}', "
        f"'trade_id': '{trade.trade_id}', "
        f"'trade_id_short': '{trade.trade_id_short}', "
        "'close_date': None, 'close_time': None, "
        "'first_min_open': True}"
    )
    assert str(trade) == expected_trade_str
    assert repr(trade) == expected_trade_str
    # to_clean_dict
    d = trade.to_clean_dict()
    assert isinstance(d, dict)
    assert d["open_dt"] == "2099-01-08 12:00:00"
    assert d["direction"] == "long"
    assert d["entry_price"] == 5000
    assert d["symbol"] == "ES"
    # to_json
    j = trade.to_json()
    assert isinstance(j, str)
    parsed = json.loads(j)
    assert isinstance(parsed, dict)
    assert parsed["open_dt"] == "2099-01-08 12:00:00"
    assert parsed["direction"] == "long"
    # pretty
    assert isinstance(trade.pretty(), str)
    assert len(trade.pretty().splitlines()) == 36
    # brief
    result = trade.brief()
    assert result == ("2099-01-08 12:00:00 - None | Thursday | long | "
                      "entry=5000 | exit=None | profitable=None")


@pytest.mark.suppress_stdout
def test_Trade_tick_and_target_calculations_correct():
    """Verify stop/profit tick and target calculations for longs/shorts."""
    # LONG Providing both accurately should result in the values as provided
    t = create_trade(direction="long",
                     entry_price=5000,
                     stop_ticks=20,
                     stop_target=4995,
                     prof_ticks=20,
                     prof_target=5005,
                     )
    assert t.stop_ticks == 20
    assert t.stop_target == 4995
    assert t.prof_ticks == 20
    assert t.prof_target == 5005
    # LONG Providing both inaccurately should fail with Value Error
    with pytest.raises(ValueError):
        create_trade(direction="long",
                     entry_price=5000,
                     stop_ticks=250,
                     stop_target=4995,
                     )
    with pytest.raises(ValueError):
        create_trade(direction="long",
                     entry_price=5000,
                     prof_ticks=250,
                     prof_target=5005,
                     )
    # LONG Providing ticks only should calculate accurate target
    t = create_trade(direction="long",
                     entry_price=5000,
                     stop_ticks=20,
                     stop_target=None,
                     prof_ticks=20,
                     prof_target=None,
                     )
    assert t.stop_target == 4995
    assert t.prof_target == 5005
    # LONG Providing targets only should calculate accurate ticks
    t = create_trade(direction="long",
                     entry_price=5000,
                     stop_ticks=None,
                     stop_target=4995,
                     prof_ticks=None,
                     prof_target=5005,
                     )
    assert t.stop_ticks == 20
    assert t.prof_ticks == 20
    # LONG Providing neither should fail with ValueError
    with pytest.raises(ValueError):
        t = create_trade(direction="long",
                         entry_price=5000,
                         stop_ticks=None,
                         stop_target=None,
                         )
    with pytest.raises(ValueError):
        t = create_trade(direction="long",
                         entry_price=5000,
                         prof_ticks=None,
                         prof_target=None,
                         )
    # ### Short trades
    # SHORT Providing both accurately should result in the values as provided
    t = create_trade(direction="short",
                     entry_price=5000,
                     stop_ticks=20,
                     stop_target=5005,
                     prof_ticks=20,
                     prof_target=4995,
                     )
    assert t.stop_ticks == 20
    assert t.stop_target == 5005
    assert t.prof_ticks == 20
    assert t.prof_target == 4995
    # SHORT Providing both inaccurately should fail with Value Error
    with pytest.raises(ValueError):
        create_trade(direction="short",
                     entry_price=5000,
                     stop_ticks=250,
                     stop_target=5005,
                     )
    with pytest.raises(ValueError):
        create_trade(direction="short",
                     entry_price=5000,
                     prof_ticks=250,
                     prof_target=4995,
                     )
    # SHORT Providing ticks only should calculate accurate target
    t = create_trade(direction="short",
                     entry_price=5000,
                     stop_ticks=20,
                     stop_target=None,
                     prof_ticks=20,
                     prof_target=None,
                     )
    assert t.stop_target == 5005
    assert t.prof_target == 4995
    # SHORT Providing targets only should calculate accurate ticks
    t = create_trade(direction="short",
                     entry_price=5000,
                     stop_ticks=None,
                     stop_target=5005,
                     prof_ticks=None,
                     prof_target=4995,
                     )
    assert t.stop_ticks == 20
    assert t.prof_ticks == 20
    # SHORT Providing neither should fail with ValueError
    with pytest.raises(ValueError):
        t = create_trade(direction="short",
                         entry_price=5000,
                         stop_ticks=None,
                         stop_target=None,
                         )
    with pytest.raises(ValueError):
        t = create_trade(direction="short",
                         entry_price=5000,
                         prof_ticks=None,
                         prof_target=None,
                         )


@pytest.mark.suppress_stdout
def test_Trade_gain_loss():
    """Verify Trade.gain_loss() calculation."""
    # Closing long trade at a gain
    t = create_trade()
    t.close(price=5005, dt="2099-01-08 12:45:00")
    assert t.gain_loss(contracts=1) == 250
    # Closing long trade at a loss
    t = create_trade()
    t.close(price=4800, dt="2099-01-08 12:45:00")
    assert t.gain_loss(contracts=2) == -20000
    # Closing short trade at a gain
    t = create_trade(direction="short")
    t.close(price=4950, dt="2099-01-08 12:45:00")
    assert t.gain_loss(contracts=3) == 7500
    # Closing short trade at a loss
    t = create_trade(direction="short")
    t.close(price=5025, dt="2099-01-08 12:45:00")
    assert t.gain_loss(contracts=5) == -6250


@pytest.mark.suppress_stdout
def test_Trade_duration():
    """Verify Trade.duration() calculation."""
    t = create_trade(open_dt="2099-01-08 12:45:00")
    t.close(price=5005, dt="2099-01-08 12:45:00")
    assert t.duration() == 0
    t.close(price=5005, dt="2099-01-08 12:46:00")
    assert t.duration() == 60
    t.close(price=5005, dt="2099-01-09 12:46:00")
    assert t.duration() == 86460
    t.close(price=5005, dt="2099-01-08 12:44:00")
    assert t.duration() == -60


@pytest.mark.suppress_stdout
def test_Trade_creation_long_close_at_profit():
    """Verify long trade closed at profit calculates correctly."""
    # Create a trade (create_trade() covers creation assertions)
    t = create_trade(direction="long")
    # Update drawdown_impact
    add_1m_candle(t, "2099-03-14 14:52:00", 5003, 5003, 5003, 5003)
    # Closing long trade at a gain
    t.close(price=5005, dt="2099-01-08 12:45:00")
    bal = t.balance_impact(100000, 1, 50, 3.10)
    draw = t.drawdown_impact(3000, 6500, 1, 50, 3.10)

    # Confirm exit price, gain_loss, and drawdown calculate correctly
    assert t.exit_price == 5005
    assert bal["gain_loss"] == 246.9
    assert t.gain_loss(contracts=1) == 250
    assert draw["drawdown_close"] == 3246.9
    assert not t.is_open
    assert t.profitable


@pytest.mark.suppress_stdout
def test_Trade_creation_long_close_at_loss():
    """Verify long trade closed at loss calculates correctly."""
    # Create a trade (create_trade() covers creation assertions)
    t = create_trade(direction="long")
    # Update drawdown_impact
    add_1m_candle(t, "2099-03-14 14:52:00", 5009, 5009, 5009, 5009)
    # Closing long trade at a loss
    t.close(price=4995, dt="2099-01-08 12:45:00")
    # Confirm exit price, gain_loss, and drawdown calculate correctly
    bal = t.balance_impact(100000, 1, 50, 3.10)
    draw = t.drawdown_impact(1000, 6500, 1, 50, 3.10)
    assert t.exit_price == 4995
    assert bal["gain_loss"] == -253.10
    assert t.gain_loss(contracts=1) == -250
    assert draw["drawdown_close"] == 746.90
    assert not t.is_open
    assert not t.profitable


@pytest.mark.suppress_stdout
def test_Trade_creation_short_close_at_profit():
    """Verify short trade closed at profit calculates correctly."""
    # Create a trade (create_trade() covers creation assertions)
    t = create_trade(direction="short",
                     stop_target=5005,
                     stop_ticks=20,
                     prof_target=4995,
                     prof_ticks=20,
                     )
    add_1m_candle(t, "2099-03-14 14:52:00", 4998, 4998, 4998, 4998)
    # Closing long trade at a profit
    t.close(price=4995, dt="2099-01-08 12:45:00")
    bal = t.balance_impact(100000, 1, 50, 3.10)
    draw = t.drawdown_impact(1000, 6500, 1, 50, 3.10)
    # Confirm exit price, gain_loss, and drawdown calculate correctly
    assert t.exit_price == 4995
    assert bal["gain_loss"] == 246.90
    assert t.gain_loss(contracts=1) == 250
    assert draw["drawdown_close"] == 1246.90
    assert not t.is_open
    assert t.profitable


@pytest.mark.suppress_stdout
def test_Trade_creation_short_close_at_loss():
    """Verify short trade closed at loss calculates correctly."""
    # Create a trade (create_trade() covers creation assertions)
    t = create_trade(direction="short",
                     stop_target=5005,
                     stop_ticks=20,
                     prof_target=4995,
                     prof_ticks=20,
                     )
    # Closing long trade at a loss
    t.close(price=5005, dt="2099-01-08 12:45:00")
    # Confirm exit price, gain_loss, and drawdown calculate correctly
    bal = t.balance_impact(100000, 1, 50, 3.10)
    draw = t.drawdown_impact(1000, 6500, 1, 50, 3.10)
    assert t.exit_price == 5005
    assert bal["gain_loss"] == -253.10
    assert t.gain_loss(contracts=1) == -250
    assert draw["drawdown_close"] == 746.90
    assert not t.is_open
    assert not t.profitable


@pytest.mark.suppress_stdout
def test_Trade_candle_update_returns_correct_values():
    """Verify candle_update returns correct closed status in various scenarios.
    """
    # Should not return closed until some target is met (500 ticks default)
    c = Candle(c_datetime="2099-01-08 12:01:00", c_timeframe="1m",
               c_open=5000, c_high=5001, c_low=4999, c_close=5000,
               c_volume=100, c_symbol="ES")
    t = create_trade(direction="long")
    assert t.candle_update(c)["closed"] is False
    t = create_trade(direction="short")
    assert t.candle_update(c)["closed"] is False
    # Should close at stop target 4875 long / 5125 short exactly
    c = Candle(c_datetime="2099-01-08 12:01:00", c_timeframe="1m",
               c_open=5000, c_high=5000, c_low=4875, c_close=5000,
               c_volume=100, c_symbol="ES")
    t = create_trade(direction="long")
    assert t.candle_update(c)["closed"] is True
    c = Candle(c_datetime="2099-01-08 12:01:00", c_timeframe="1m",
               c_open=5000, c_high=5125, c_low=5000, c_close=5000,
               c_volume=100, c_symbol="ES")
    t = create_trade(direction="short")
    assert t.candle_update(c)["closed"] is True
    # Should not close at profit target 5125 long / 4875 short exactly
    c = Candle(c_datetime="2099-01-08 12:01:00", c_timeframe="1m",
               c_open=5000, c_high=5125, c_low=5000, c_close=5000,
               c_volume=100, c_symbol="ES")
    t = create_trade(direction="long")
    assert t.candle_update(c)["closed"] is False
    c = Candle(c_datetime="2099-01-08 12:01:00", c_timeframe="1m",
               c_open=5000, c_high=5000, c_low=4875, c_close=5000,
               c_volume=100, c_symbol="ES")
    t = create_trade(direction="short")
    assert t.candle_update(c)["closed"] is False
    # Should close one tick past profit targets
    c = Candle(c_datetime="2099-01-08 12:01:00", c_timeframe="1m",
               c_open=5000, c_high=5125.25, c_low=5000, c_close=5000,
               c_volume=100, c_symbol="ES")
    t = create_trade(direction="long")
    assert t.candle_update(c)["closed"] is True
    c = Candle(c_datetime="2099-01-08 12:01:00", c_timeframe="1m",
               c_open=5000, c_high=5000, c_low=4874.75, c_close=5000,
               c_volume=100, c_symbol="ES")
    t = create_trade(direction="short")
    assert t.candle_update(c)["closed"] is True


@pytest.mark.suppress_stdout
@pytest.mark.parametrize("direction", ["long", "short"])
@pytest.mark.parametrize("candle_dt", [
    "2099-01-08 12:00:00",  # entry minute compares the close price
    "2099-01-08 12:01:00",
])
@pytest.mark.parametrize("prices", [
    (5000, 5000, 5000, 5000),
    (5000, 5200, 5000, 5000),
    (5000, 5000, 4800, 5000),
    (5000, 5200, 4800, 5100),
    (5000, 5126, 5000, 5126),
    (5000, 5000, 4874, 4874),
])
def test_Trade_candle_update_lean_candle_matches_candle(
        direction, candle_dt, prices):
    """LeanCandle updates leave a Trade exactly as the same Candle does."""
    c_open, c_high, c_low, c_close = prices
    candle = Candle(c_datetime=candle_dt, c_timeframe="1m",
                    c_open=c_open, c_high=c_high, c_low=c_low,
                    c_close=c_close, c_volume=100, c_symbol="ES")
    lean = LeanCandle.from_candle(candle)
    trade_candle = create_trade(direction=direction)
    trade_lean = create_trade(direction=direction)
    assert trade_lean.candle_update(lean) == trade_candle.candle_update(
        candle)
    # Generated identity and creation fields differ between the two Trades
    generated = {"uniq_id", "trade_id", "trade_id_short", "created_dt",
                 "created_epoch"}
    assert ({k: v for k, v in trade_lean.to_clean_dict().items()
             if k not in generated}
            == {k: v for k, v in trade_candle.to_clean_dict().items()
                if k not in generated})


@pytest.mark.suppress_stdout
def test_Trade_candle_update_rejects_objects_that_are_not_candles():
    """Only Candle and LeanCandle objects are accepted, never look-alikes."""
    class LookAlike():
        """Has the candle attributes but is neither candle class."""
        c_datetime = "2099-01-08 12:01:00"
        c_open = c_high = c_low = c_close = 5000.0

    t = create_trade()
    for bad in (LookAlike(), {"c_low": 5000}, None):
        with pytest.raises(TypeError):
            t.candle_update(bad)
    assert t.is_open is True


@pytest.mark.suppress_stdout
def test_Trade_candle_update_closes_trades_correctly():
    """Verify candle_update closes trades correctly at targets."""
    # Check close status and related attribs/methods for all target scenarios
    # Long trade should not close with no target hit
    t = create_trade(direction="long")
    c = Candle(c_datetime="2099-01-08 12:01:00", c_timeframe="1m",
               c_open=5000, c_high=5000, c_low=5000, c_close=5000,
               c_volume=100, c_symbol="ES")
    t.candle_update(c)
    assert t.is_open is True
    assert t.profitable is None
    assert t.close_dt is None
    assert t.exit_price is None
    assert t.drawdown_impact(1000, 3000, 1, 50, 3.10) is None
    assert t.balance_impact(1000, 1, 50, 3.10) is None
    # Long trade closes at prof_target when surpassed
    t = create_trade(direction="long")
    c = Candle(c_datetime="2099-01-08 12:01:00", c_timeframe="1m",
               c_open=5000, c_high=5200, c_low=5000, c_close=5000,
               c_volume=100, c_symbol="ES")
    t.candle_update(c)
    assert t.is_open is False
    assert t.profitable is True
    assert t.close_dt == "2099-01-08 12:01:00"
    assert t.exit_price == 5125
    assert t.drawdown_impact(1000, 3000, 1, 50, 3.10) is not None
    assert t.balance_impact(1000, 1, 50, 3.10) is not None
    # Long trade closes at stop_target when surpassed
    t = create_trade(direction="long")
    c = Candle(c_datetime="2099-01-08 12:01:00", c_timeframe="1m",
               c_open=5000, c_high=5000, c_low=4800, c_close=5000,
               c_volume=100, c_symbol="ES")
    t.candle_update(c)
    assert t.is_open is False
    assert t.profitable is False
    assert t.close_dt == "2099-01-08 12:01:00"
    assert t.exit_price == 4875
    assert t.drawdown_impact(1000, 3000, 1, 50, 3.10) is not None
    assert t.balance_impact(1000, 1, 50, 3.10) is not None
    # Short trade should not close with no target hit
    t = create_trade(direction="short")
    c = Candle(c_datetime="2099-01-08 12:01:00", c_timeframe="1m",
               c_open=5000, c_high=5000, c_low=5000, c_close=5000,
               c_volume=100, c_symbol="ES")
    t.candle_update(c)
    assert t.is_open is True
    assert t.profitable is None
    assert t.close_dt is None
    assert t.exit_price is None
    assert t.drawdown_impact(1000, 3000, 1, 50, 3.10) is None
    assert t.balance_impact(1000, 1, 50, 3.10) is None
    # Short trade closes at prof_target when surpassed
    t = create_trade(direction="short")
    c = Candle(c_datetime="2099-01-08 12:01:00", c_timeframe="1m",
               c_open=5000, c_high=5000, c_low=4800, c_close=5000,
               c_volume=100, c_symbol="ES")
    t.candle_update(c)
    assert t.is_open is False
    assert t.profitable is True
    assert t.close_dt == "2099-01-08 12:01:00"
    assert t.exit_price == 4875
    assert t.drawdown_impact(1000, 3000, 1, 50, 3.10) is not None
    assert t.balance_impact(1000, 1, 50, 3.10) is not None
    # Short trade closes at stop_target when surpassed
    t = create_trade(direction="short")
    c = Candle(c_datetime="2099-01-08 12:01:00", c_timeframe="1m",
               c_open=5000, c_high=5200, c_low=5000, c_close=5000,
               c_volume=100, c_symbol="ES")
    t.candle_update(c)
    assert t.is_open is False
    assert t.profitable is False
    assert t.close_dt == "2099-01-08 12:01:00"
    assert t.exit_price == 5125
    assert t.drawdown_impact(1000, 3000, 1, 50, 3.10) is not None
    assert t.balance_impact(1000, 1, 50, 3.10) is not None
    # Long trade does not close during entry minute when 1m bar closes under
    # the profit target.  It should wait for the next bar to confirm profit.
    t = create_trade(direction="long", stop_ticks=20, prof_ticks=20)
    c = Candle(c_datetime="2099-01-08 12:00:00", c_timeframe="1m",
               c_open=5000, c_high=5050, c_low=4999, c_close=5000,
               c_volume=100, c_symbol="ES")
    status = t.candle_update(c)
    assert not status["closed"]
    c = Candle(c_datetime="2099-01-08 12:01:00", c_timeframe="1m",
               c_open=5000, c_high=5050, c_low=4999, c_close=5050,
               c_volume=100, c_symbol="ES")
    status = t.candle_update(c)
    assert status["closed"]
    # Long trade does close during entry minute when 1m bar closes over the
    # profit target
    t = create_trade(direction="long", stop_ticks=20, prof_ticks=20)
    c = Candle(c_datetime="2099-01-08 12:00:00", c_timeframe="1m",
               c_open=5000, c_high=5050, c_low=4999, c_close=5050,
               c_volume=100, c_symbol="ES")
    status = t.candle_update(c)
    assert status["closed"]
    # Short trade does not close during entry minute when 1m bar closes over
    # the profit target.  It should wait for the next bar to confirm profit.
    t = create_trade(direction="short", stop_ticks=20, prof_ticks=20)
    c = Candle(c_datetime="2099-01-08 12:00:00", c_timeframe="1m",
               c_open=5000, c_high=5001, c_low=4950, c_close=5000,
               c_volume=100, c_symbol="ES")
    status = t.candle_update(c)
    assert not status["closed"]
    c = Candle(c_datetime="2099-01-08 12:01:00", c_timeframe="1m",
               c_open=5000, c_high=5001, c_low=4950, c_close=5050,
               c_volume=100, c_symbol="ES")
    status = t.candle_update(c)
    assert status["closed"]
    # Short trade does close during entry minute when 1m bar closes under the
    # profit target
    t = create_trade(direction="short", stop_ticks=20, prof_ticks=20)
    c = Candle(c_datetime="2099-01-08 12:00:00", c_timeframe="1m",
               c_open=5000, c_high=5001, c_low=4950, c_close=4950,
               c_volume=100, c_symbol="ES")
    status = t.candle_update(c)
    assert status["closed"]


@pytest.mark.suppress_stdout
def test_Trade_sets_high_low_exit_prices_correctly():
    """Verify high/low/exit prices set correctly during trade updates."""
    # Long trade sets candle high and low if exit targets are not hit
    t = create_trade(direction="long")
    assert t.high_price == 5000
    assert t.low_price == 5000
    c = Candle(c_datetime="2099-01-08 12:01:00", c_timeframe="1m",
               c_open=5000, c_high=5100, c_low=4900, c_close=5000,
               c_volume=100, c_symbol="ES")
    t.candle_update(c)
    assert t.high_price == 5100
    assert t.low_price == 4900
    assert t.exit_price is None
    assert t.is_open
    # Long trade sets correctly at profit target when surpassed
    t = create_trade(direction="long")
    c = Candle(c_datetime="2099-01-08 12:01:00", c_timeframe="1m",
               c_open=5000, c_high=5200, c_low=4900, c_close=5000,
               c_volume=100, c_symbol="ES")
    t.candle_update(c)
    assert t.high_price == 5125
    assert t.low_price == 4900
    assert t.exit_price == 5125
    assert not t.is_open
    # Long trade sets correctly at stop target when surpassed
    t = create_trade(direction="long")
    c = Candle(c_datetime="2099-01-08 12:01:00", c_timeframe="1m",
               c_open=5000, c_high=5100, c_low=4800, c_close=5000,
               c_volume=100, c_symbol="ES")
    t.candle_update(c)
    assert t.high_price == 5100
    assert t.low_price == 4875
    assert t.exit_price == 4875
    assert not t.is_open
    # Short trade sets candle high and low if exit targets are not hit
    t = create_trade(direction="short")
    c = Candle(c_datetime="2099-01-08 12:01:00", c_timeframe="1m",
               c_open=5000, c_high=5100, c_low=4900, c_close=5000,
               c_volume=100, c_symbol="ES")
    t.candle_update(c)
    assert t.high_price == 5100
    assert t.low_price == 4900
    assert t.exit_price is None
    assert t.is_open
    # Short trade sets correctly at profit target when surpassed
    t = create_trade(direction="short")
    c = Candle(c_datetime="2099-01-08 12:01:00", c_timeframe="1m",
               c_open=5000, c_high=5100, c_low=4800, c_close=5000,
               c_volume=100, c_symbol="ES")
    t.candle_update(c)
    assert t.high_price == 5100
    assert t.low_price == 4875
    assert t.exit_price == 4875
    assert not t.is_open
    # Short trade sets correctly at stop target when surpassed
    t = create_trade(direction="short")
    c = Candle(c_datetime="2099-01-08 12:01:00", c_timeframe="1m",
               c_open=5000, c_high=5200, c_low=4900, c_close=5000,
               c_volume=100, c_symbol="ES")
    t.candle_update(c)
    assert t.high_price == 5125
    assert t.low_price == 4900
    assert t.exit_price == 5125
    assert not t.is_open


@pytest.mark.suppress_stdout
def test_Trade_parent_bar_secs():
    """Verify Trade.parent_bar_secs() for various timeframes."""
    t = create_trade(open_dt="2099-01-08 11:52:44", timeframe="1m")
    assert t.parent_bar_secs() == 44
    t = create_trade(open_dt="2099-01-08 11:52:44", timeframe="5m")
    assert t.parent_bar_secs() == 164
    t = create_trade(open_dt="2099-01-08 11:52:44", timeframe="15m")
    assert t.parent_bar_secs() == 464
    t = create_trade(open_dt="2099-01-08 11:52:44", timeframe="e1h")
    assert t.parent_bar_secs() == 3164
    t = create_trade(open_dt="2099-01-08 11:52:44", timeframe="r1h")
    assert t.parent_bar_secs() == 1364


@pytest.mark.suppress_stdout
def test_Trade_closed_intraday():
    """Verify Trade.closed_intraday() for rth and eth scenarios."""
    # RTH trade closes same day before rth close
    t = create_trade(open_dt="2099-01-04 12:00:00",
                     trading_hours="rth")
    t.close(dt="2099-01-04 12:05:00", price=5000)
    assert t.closed_intraday() is True
    # RTH trade closes same day after close
    t = create_trade(open_dt="2099-01-05 12:00:00",
                     trading_hours="rth")
    t.close(dt="2099-01-05 20:00:00", price=5000)
    assert t.closed_intraday() is False
    # RTH trade closes next day early before rth open
    t = create_trade(open_dt="2099-01-05 12:00:00",
                     trading_hours="rth")
    t.close(dt="2099-01-06 04:00:00", price=5000)
    assert t.closed_intraday() is False
    # RTH trade closes next day after rth open
    t = create_trade(open_dt="2099-01-05 12:00:00",
                     trading_hours="rth")
    t.close(dt="2099-01-06 11:00:00", price=5000)
    assert t.closed_intraday() is False
    # RTH trade opens midday, closes 1 second before market close
    t = create_trade(open_dt="2099-01-05 14:00:00",
                     trading_hours="rth")
    t.close(dt="2099-01-05 16:59:59", price=5000)
    assert t.closed_intraday() is False
    # RTH trade opens midday, closes at exact open of next day
    t = create_trade(open_dt="2099-01-05 14:00:00",
                     trading_hours="rth")
    t.close(dt="2099-01-06 09:30:00", price=5000)
    assert t.closed_intraday() is False
    # RTH trade closes several days later during market hours
    t = create_trade(open_dt="2099-01-05 12:00:00",
                     trading_hours="rth")
    t.close(dt="2099-01-08 14:00:00", price=5000)
    assert t.closed_intraday() is False
    # ETH trade opens early before rth open, closes midday before close
    t = create_trade(open_dt="2099-01-05 04:00:00",
                     trading_hours="eth")
    t.close(dt="2099-01-05 14:00:00", price=5000)
    assert t.closed_intraday() is True
    # ETH trade opens early before rth open, closes same day after close
    t = create_trade(open_dt="2099-01-05 04:00:00",
                     trading_hours="eth")
    t.close(dt="2099-01-05 19:00:00", price=5000)
    assert t.closed_intraday() is False
    # ETH trade opens early before rth open, closes in last minute of day
    t = create_trade(open_dt="2099-01-05 04:00:00",
                     trading_hours="eth")
    t.close(dt="2099-01-05 16:59:00", price=5000)
    assert t.closed_intraday() is True
    # ETH trade opens early before rth open, closes at exact open of next day
    t = create_trade(open_dt="2099-01-05 04:00:00",
                     trading_hours="eth")
    t.close(dt="2099-01-05 18:00:00", price=5000)
    assert t.closed_intraday() is False
    # ETH trade opens late after eth open, closes same day before midnight
    t = create_trade(open_dt="2099-01-05 19:00:00",
                     trading_hours="eth")
    t.close(dt="2099-01-05 21:30:00", price=5000)
    assert t.closed_intraday() is True
    # ETH trade opens late after eth open, closes next morning before rth open
    t = create_trade(open_dt="2099-01-05 19:00:00",
                     trading_hours="eth")
    t.close(dt="2099-01-06 04:00:00", price=5000)
    assert t.closed_intraday() is True
    # ETH trade opens late after eth open, closes next day after rth open
    t = create_trade(open_dt="2099-01-05 19:00:00",
                     trading_hours="eth")
    t.close(dt="2099-01-06 14:00:00", price=5000)
    assert t.closed_intraday() is True
    # ETH trade opens late after eth open, closes next day after next open
    t = create_trade(open_dt="2099-01-05 19:00:00",
                     trading_hours="eth")
    t.close(dt="2099-01-06 20:00:00", price=5000)
    assert t.closed_intraday() is False
    # ETH trade closes several days later
    t = create_trade(open_dt="2099-01-05 12:00:00",
                     trading_hours="eth")
    t.close(dt="2099-01-08 15:25:00", price=5000)
    assert t.closed_intraday() is False


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_Trade_store_retrieve_delete(cleanup_trade_storage):
    """Verify Trade storage, retrieval, and deletion.

    Storage Usage: store_trades, get_trades_by_field,
    delete_trades_by_field.
    """
    cleanup_trade_storage("DELETEME-TEST")
    # First make sure there are no DELETEME trades in storage currently
    delete_trades_by_field(symbol="ES", field="name",
                           value="DELETEME-TEST")
    stored = get_trades_by_field(field="name", values="DELETEME-TEST")
    assert len(stored) == 0


def test_store_trades_rejects_missing_trade_id():
    """Storage should reject trades with trade_id forced to None/blank."""
    t = Trade(open_dt="2099-01-08 12:00:00",
              close_dt=None,
              direction="long",
              timeframe="5m",
              trading_hours="rth",
              entry_price=5000,
              stop_ticks=100,
              prof_ticks=100,
              name="DELETEME-UNBOUND",
              ts_id=None,
              )
    # Force trade_id to None to simulate corrupt/missing state
    object.__setattr__(t, "trade_id", None)
    with pytest.raises(ValueError):
        store_trades([t])
    # Create and store a basic test, confirming it can be retreived after
    t = create_trade(name="DELETEME-TEST")
    stored = store_trades([t])
    # Confirm storage op returns something that looks vaguely like our trade
    assert stored[0]["name"] == "DELETEME-TEST"
    # Confirm we can retreive our trade from storage
    stored = get_trades_by_field(field="name", values="DELETEME-TEST")
    assert len(stored) == 1
    assert isinstance(stored[0], Trade)
    # Delete it from storage and confirm it can no longer be retrieved
    delete_trades_by_field(symbol="ES", field="name",
                           value="DELETEME-TEST")
    stored = get_trades_by_field(field="name", values="DELETEME-TEST")
    assert len(stored) == 0


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_store_trades_identity_is_ts_id_and_open_dt(cleanup_trade_storage):
    """Trades with the same ts_id and open_dt replace each other.

    Storage Usage: store_trades, get_trades_by_field.
    """
    name_a = "DELETEME-TEST-IDENTITY-A"
    name_b = "DELETEME-TEST-IDENTITY-B"
    ts_id = "DELETEME-TEST-IDENTITY-TS"
    cleanup_trade_storage(name_a, name_b)
    t1 = create_trade(open_dt="2099-01-04 10:00:00", name=name_a,
                      ts_id=ts_id)
    t2 = create_trade(open_dt="2099-01-04 11:00:00", name=name_a,
                      ts_id=ts_id)
    stored = store_trades([t1, t2])
    # Return contract: one entry per confirmed Trade, in input order
    assert [s["open_dt"] for s in stored] == [t1.open_dt, t2.open_dt]
    assert len(get_trades_by_field(field="ts_id", values=ts_id)) == 2
    # A different direction, name and version at the same identity replaces
    # the stored Trade rather than adding a second one
    t1_replace = create_trade(open_dt="2099-01-04 10:00:00",
                              direction="short", name=name_b, ts_id=ts_id)
    t1_replace.version = "9.9.9"
    store_trades([t1_replace])
    stored = get_trades_by_field(field="ts_id", values=ts_id)
    assert len(stored) == 2
    by_open = {s.open_dt: s for s in stored}
    replaced = by_open["2099-01-04 10:00:00"]
    assert replaced.name == name_b
    assert replaced.direction == "short"
    assert replaced.version == "9.9.9"
    assert replaced.uniq_id == t1_replace.uniq_id
    # The Trade at the other open_dt is untouched
    assert by_open["2099-01-04 11:00:00"].uniq_id == t2.uniq_id


@pytest.mark.storage
@pytest.mark.suppress_stdout
def test_delete_trades(cleanup_trade_storage):
    """Verify delete_trades() using Trade list.

    Storage Usage: delete_trades.
    """
    cleanup_trade_storage("DELETEME-TEST-LIST")
    # First make sure there are no DELETEME trades in storage currently
    delete_trades_by_field(symbol="ES", field="name",
                           value="DELETEME-TEST-LIST")
    stored = get_trades_by_field(field="name", values="DELETEME-TEST-LIST")
    assert len(stored) == 0
    # Create and store test trades
    t1 = create_trade(open_dt="2099-01-04 10:00:00",
                      name="DELETEME-TEST-LIST")
    t2 = create_trade(open_dt="2099-01-04 11:00:00",
                      name="DELETEME-TEST-LIST")
    t1.close(price=5100, dt="2099-01-04 10:30:00")
    t2.close(price=5100, dt="2099-01-04 11:30:00")
    stored = store_trades([t1, t2])
    # Confirm we can retrieve them
    retrieved = get_trades_by_field(field="name",
                                    values="DELETEME-TEST-LIST")
    assert len(retrieved) == 2
    assert all(isinstance(tr, Trade) for tr in retrieved)
    # Delete using the list-based delete_trades function
    delete_trades([t1, t2])
    # Confirm they were deleted
    stored = get_trades_by_field(field="name", values="DELETEME-TEST-LIST")
    assert len(stored) == 0


@pytest.mark.historical
@pytest.mark.suppress_stdout
def test_Trade_historical():
    """Test Trade.balance_impact and drawdown_impact against historical data.
    """
    # SET1 SHORT TRADES NO REFINING ######################################
    # Rebuild trades list from historical extracted data file
    tf = "testdata/set1/set1_trades.json"
    ts_id = "BacktestEMAReject-eth_e1h_9_s80-p160-o40"
    trades = Rebuilder().rebuild_trades(in_file=tf,
                                        ts_id=ts_id)

    # Trade.balance_impact()
    ef = "testdata/set1/expected/set1_trades_shorts_full_balanceimpact.json"
    with open(ef, "r") as f:
        expected_results = json.load(f)
    for i, t in enumerate(trades):
        actual_results = t.balance_impact(balance_open=100000,
                                          contracts=2,
                                          contract_value=50,
                                          contract_fee=3.04)
        expected = copy(expected_results[i])
        # remove "open_dt" which is included for debugging reference
        if "open_dt" in expected:
            expected.pop("open_dt")
        assert actual_results == expected

    # Trade.drawdown_impact()
    ef = "testdata/set1/expected/set1_trades_shorts_full_drawdownimpact.json"
    with open(ef, "r") as f:
        expected_results = json.load(f)
    for i, t in enumerate(trades):
        actual_results = t.drawdown_impact(drawdown_open=6000,
                                           drawdown_limit=6500,
                                           contracts=2,
                                           contract_value=50,
                                           contract_fee=3.04)
        expected = copy(expected_results[i])
        # remove "open_dt" and "liquidated" keys from expected as they vary
        if "open_dt" in expected:
            expected.pop("open_dt")
        assert actual_results == expected

    # SET1 LONG TRADES NO REFINING ######################################
    # Rebuild trades list from historical extracted data file
    tf = "testdata/set1/set1_trades.json"
    ts_id = "BacktestEMABounce-eth_e1h_9_s80-p160-o0"
    trades = Rebuilder().rebuild_trades(in_file=tf,
                                        ts_id=ts_id)

    # Trade.balance_impact()
    ef = "testdata/set1/expected/set1_trades_longs_full_balanceimpact.json"
    with open(ef, "r") as f:
        expected_results = json.load(f)
    for i, t in enumerate(trades):
        actual_results = t.balance_impact(balance_open=100000,
                                          contracts=2,
                                          contract_value=50,
                                          contract_fee=3.04)
        expected = copy(expected_results[i])
        # remove "open_dt" which is included for debugging reference
        if "open_dt" in expected:
            expected.pop("open_dt")
        assert actual_results == expected

    # Trade.drawdown_impact()
    ef = "testdata/set1/expected/set1_trades_longs_full_drawdownimpact.json"
    with open(ef, "r") as f:
        expected_results = json.load(f)
    for i, t in enumerate(trades):
        actual_results = t.drawdown_impact(drawdown_open=6000,
                                           drawdown_limit=6500,
                                           contracts=2,
                                           contract_value=50,
                                           contract_fee=3.04)
        expected = copy(expected_results[i])
        # remove "open_dt" and "liquidated" keys from expected as they vary
        if "open_dt" in expected:
            expected.pop("open_dt")
        assert actual_results == expected


def test_Trade_eq_covers_all_attributes(assert_eq_fields_cover_instance):
    """_EQ_FIELDS | _EQ_EXCLUDE must exactly match instance __dict__."""
    sym = Symbol(
        ticker="ES", name="ES", leverage_ratio=50.0, tick_size=0.25,
    )
    t = Trade(
        open_dt="2099-01-08 12:00:00",
        direction="long",
        timeframe="5m",
        trading_hours="rth",
        entry_price=5000,
        symbol=sym,
        stop_ticks=500,
        prof_ticks=500,
    )
    assert_eq_fields_cover_instance(t)


def test_Trade_eq_field_sensitivity(run_eq_field_sensitivity):
    """Confirm _EQ_FIELDS drives inequality and _EQ_EXCLUDE does not."""
    sym = Symbol(
        ticker="ES", name="ES", leverage_ratio=50.0, tick_size=0.25,
    )
    obj = Trade(
        open_dt="2099-01-08 12:00:00",
        direction="long",
        timeframe="5m",
        trading_hours="rth",
        entry_price=5000,
        symbol=sym,
        stop_ticks=500,
        prof_ticks=500,
    )
    run_eq_field_sensitivity(obj)

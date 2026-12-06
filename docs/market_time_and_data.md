# Market Time and Market Data

This document describes how dhtrader represents time and market data:
datetime strings, timeframes and trading hours, symbols, market-hours eras,
candles and charts, and events. It is the prose reference for behavior that is
otherwise only visible in code. Values that code already owns (the lists of
timeframes, era dates, ticks) are referenced by symbol name rather than copied;
read the named constant for the current value.

Related documents:

- [README](../README.md): domain classes overview, storage architecture and the
  datetime assumptions.
- [ES market era analysis](es_market_era_analysis.md): how the market-hours eras
  were derived from historical candle data.
- [Indicators](indicators.md) and [Trades, TradeSeries and
  Backtests](trades_and_backtests.md): the objects built on this data.
- [CODING_STANDARDS.md](../CODING_STANDARDS.md#datetime-conventions): the
  datetime conventions every datetime must follow.

## Contents

- [Datetimes](#datetimes)
- [Timeframes and trading hours](#timeframes-and-trading-hours)
- [Candle starts and higher-timeframe session keys](#candle-starts-and-higher-timeframe-session-keys)
- [Symbols](#symbols)
- [Market-hours eras and open/closed checks](#market-hours-eras-and-openclosed-checks)
- [Candles and charts](#candles-and-charts)
- [Events](#events)

## Datetimes

- Datetimes are plain strings in the format held by
  `dhtrader.dhcommon.DT_STR_FORMAT` and matched by
  `dhtrader.dhcommon.DT_STR_CANONICAL_REGEX`. They carry no timezone.
- The values are Eastern/New York wall-clock time because that is what the data
  provider supplies. dhtrader trusts the data to be consistent and does not
  detect or convert timezones. See the README's
  [Datetime assumptions](../README.md#datetime-assumptions) and
  [Datetime conventions](../CODING_STANDARDS.md#datetime-conventions).
- `dhtrader.dhcommon.dt_as_dt()`, `dt_as_str()`, `dt_as_date()` and
  `dt_as_time()` convert between representations. `dt_as_dt()` also accepts a
  looser shorthand (no leading zeros, two-digit years) and rejects anything
  else with `ValueError`. `None` passes through as `None`. These helpers
  standardize format; they never attach or convert timezones.
- `dt_to_epoch()` returns an integer from the standard-library `timestamp()` of
  the parsed naive datetime and `dt_from_epoch()` reverses it. Epoch values are
  therefore only comparable when produced on a machine with the same local
  timezone setting, which is part of the consistency the datetime assumptions
  rely on.

## Timeframes and trading hours

A timeframe names the width of a candle, and its prefix says which trading hours
it covers.

| Prefix or name | Meaning |
|---|---|
| `1m`, `5m`, `15m` | Intraday minute candles. Valid for both trading hours. |
| `r...` (for example `r1h`) | Built from **regular** trading hours only. Valid only with `rth`. |
| `e...` (for example `e1h`) | Built from **extended** trading hours. Valid only with `eth`. |

The authoritative lists and rules are:

- `dhtrader.dhcommon.TIMEFRAMES` and `TRADING_HOURS` (`rth` regular, `eth`
  extended);
- `dhtrader.dhcommon.TF_TH_MAP`, which maps each timeframe to its valid trading
  hours;
- `valid_timeframe()` and `valid_trading_hours()`, which raise `ValueError` for
  unknown values (pass `exit=False` to print instead of raising);
- `check_tf_th_compatibility()`, which rejects `r*` timeframes with `eth` and
  `e*` timeframes with `rth`. Classes such as `Candle`, `Chart`, `Trade`,
  `TradeSeries`, `Backtest` and the indicators validate on construction.

`dhtrader.dhcommon.timeframe_delta()` returns a fixed `timedelta` for the
timeframes listed in `TIMEFRAME_DELTAS` (minute, hour, day and week candles) and
raises `ValueError` for anything else. Month and year candles have no fixed
width; use `next_candle_boundary()` and `previous_candle_boundary()` for them.

## Candle starts and higher-timeframe session keys

`dhtrader.dhcommon.this_candle_start(dt, timeframe)` returns the start of the
candle containing `dt`. It aligns minute candles to their width, `r1h` candles to
the half hour (regular hours open at 9:30) and `e1h` candles to the top of the
hour. It does not check whether the market was open.

Higher timeframes (`SESSION_KEY_TIMEFRAMES`: `e1d`, `e1w`, `e1mo`, `e1y`) need
two different timestamps for one period, and mixing them up is a common source
of errors:

- The **canonical session key** (`canonical_session_key()`) is the stable
  timestamp used to match a period to trades, indicator datapoints and other
  records. It is the period's intended 18:00 session boundary, even when the
  market actually opens later because of a weekend or a `Closed` event.
- The **storage label** (`storage_label_for_session_key()`) is the fixed
  calendar timestamp written to the stored candle or datapoint and shown on
  charts. It names the calendar period, not the 18:00 session start.

For example, an `e1d` candle stored with the label `2026-03-02 00:00:00`
represents the session whose canonical key is `2026-03-01 18:00:00`. A trade
opened at `2026-03-02 10:00:00` uses that same key to find its daily candle or
datapoint. Always convert with these helpers rather than computing offsets by
hand; the exact rules per timeframe (weekly sessions start Sunday 18:00, monthly
and yearly keys follow the calendar) are in their docstrings.

## Symbols

`dhtrader.dhtypes.Symbol` holds a ticker, name, leverage ratio and tick size and
the market-hours behavior described below. Instances come from
`dhtrader.dhstore.get_symbol_by_ticker()`, which caches one instance per ticker
so closed-hours caches are shared. Only `ES` and a test twin `DELETEME` are
currently supported; any other ticker raises `ValueError`. `DELETEME` mimics
`ES` so tests can write to storage without touching real `ES` data.

Tick helpers: `Symbol.get_next_tick_up(f)` returns the first tick at or above
`f`, and `get_next_tick_down(f)` the first at or below `f`. Tick size and
leverage ratio are defined in `get_symbol_by_ticker()`; gain/loss in dollars is
`price difference * leverage ratio * contracts`.

## Market-hours eras and open/closed checks

Trading hours for a symbol changed over time, so `dhtrader.dhcommon.MARKET_ERAS`
holds an ordered list of eras. Each era has a name, a `start_date`, the open and
close times for extended and regular hours, and the closed periods per weekday
for each trading-hours type. `Symbol.get_era(dt)` returns the latest era whose
start date is on or before the date and raises `ValueError` before the first era.
A `2099_test_era` exists for tests. See the
[ES market era analysis](es_market_era_analysis.md) for how the eras were
derived.

Open/closed questions combine the era schedule with `Closed` events:

- `Symbol.market_is_open()` answers for one datetime. It is simple but repeats
  work, so avoid it in loops.
- `Symbol.build_market_hours_context()` precomputes the closed periods for a
  date range (era schedule plus supplied `Closed` events, merged into
  non-overlapping epoch ranges). `is_open_dt()` and `is_open_epoch()` then answer
  with a binary search. Build one context per batch of lookups and reuse it. The
  context only covers the dates it was built for.
- `filter_open_datetimes()` and `filter_open_candles()` apply the same logic to
  lists.
- `get_next_open()`, `get_previous_open()`, `get_next_close()`,
  `get_previous_close()` and `get_market_boundary()` find session boundaries,
  optionally adjusting for events.

Schedule-based closed periods end one second before the reopening time, and event
periods include both their start and end timestamps.

## Candles and charts

- A `dhtrader.dhtypes.Candle` is one OHLCV bar. `c_datetime` is the candle's
  **start** (or storage label for higher timeframes) and `c_end_datetime` its
  end. Size, body, wick and direction attributes are derived on construction.
  Open, high, low, close and volume are coerced to numbers.
- Candles are stored per symbol and timeframe in collections named
  `candles_{ticker}_{timeframe}`, written with `store_candle()` /
  `store_candles()` and read with `get_candles()` (inclusive epoch bounds).
  `review_candles()` summarizes what is stored and can check completeness.
- A `Chart` is a symbol/timeframe/trading-hours/date-range collection of
  candles. With `autoload=True` (or by calling `load_candles()`) it reads stored
  candles and **filters them** by market hours and `Closed` events, using
  canonical session keys for the higher timeframes. Backtest and indicator code
  therefore sees only candles for periods when the market was open. `Chart`
  also offers `sort_candles()`, `add_candle()`, `review_candles()` and
  `restrict_dates()`.

## Events

A `dhtrader.dhtypes.Event` marks a notable period with a start, end, category,
tags and notes. Categories come from `dhtrader.dhcommon.EVENT_CATEGORIES`. Only
the `Closed` category changes behavior in dhtrader: it makes the market closed
for open/closed checks, so holidays and early closes are stored as `Closed`
events. Other categories are informational labels for correlation and exclusion
by applications.

Events are stored per symbol in `events_{ticker}`. A write replaces any existing
event with the same start datetime and category, so that pair identifies an
event. `get_events()` returns events that **start** within the requested epoch
range (an event that ends after the range is still included) and can filter by
category and tags. `Event.contains_datetime()` is inclusive at both ends.

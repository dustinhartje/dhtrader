# Indicators

This document describes dhtrader's indicator classes: how they are identified,
calculated, stored and looked up. It covers behavior that is otherwise only in
class docstrings. Constants and defaults owned by code are referenced by name.

Related documents: [Market time and market data](market_time_and_data.md) (the
candle starts and session keys used below), [README](../README.md) (storage
architecture) and [Trades, TradeSeries and Backtests](trades_and_backtests.md).

## Contents

- [Classes](#classes)
- [Identity: `ind_id`](#identity-ind_id)
- [Datapoints and lookahead](#datapoints-and-lookahead)
- [Looking up datapoints](#looking-up-datapoints)
- [Warm-up](#warm-up)
- [Storage](#storage)

## Classes

| Class | Purpose |
|---|---|
| `dhtrader.dhtypes.IndicatorDataPoint` | One value (`value`) at one timestamp (`dt`, `epoch`) for one `ind_id`. |
| `Indicator` | Base class: market settings, parameters, the underlying candle chart and the datapoint list. Not used directly. |
| `IndicatorSMA`, `IndicatorEMA`, `IndicatorRSI` | Simple moving average, exponential moving average and relative strength index calculated from candle closes. |
| `IndicatorDerived`, `IndicatorDerivedSMA` | Indicators calculated from another stored indicator's datapoints instead of candles. `IndicatorDerivedSMA` averages a source indicator. |

Each concrete class sets `class_name` to its own name; storage uses it to rebuild
the right class. Required and optional parameters per class are in the class
docstrings and constructors (for example a `length` for SMA and EMA, `period`
and `smoothing` for RSI, and `source_ind_id` plus `length` for derived SMA).
Unsupported parameter values raise `ValueError` or `TypeError`; only the `close`
method is currently supported for the candle-based classes.

## Identity: `ind_id`

`ind_id` uniquely identifies an indicator and keys its stored datapoints. The
base form is `{ticker}_{trading_hours}_{timeframe}_{name}` (for example
`ES_eth_e1h_EMA`). Each subclass appends its parameters when it is constructed,
unless the suffix is already present (as it is when rebuilt from storage):

| Class | Appended suffix |
|---|---|
| `IndicatorSMA` | `_{method}_l{length}` |
| `IndicatorEMA` | `_{method}_l{length}_s{smoothing}` |
| `IndicatorRSI` | `_{method}_p{period}_s{smoothing}` |
| `IndicatorDerivedSMA` | `_DerivedSMA{length}_` followed by the source indicator's suffix (everything after its first three underscore-separated parts) |

A 20-length close EMA on ES e1h in extended hours is therefore
`ES_eth_e1h_EMA_close_l20_s2`. Code that needs an `ind_id` should construct the
indicator and read its `ind_id` rather than formatting the string by hand.

## Datapoints and lookahead

Candle-based indicators calculate one datapoint per candle in their chart. A
datapoint's `dt` is the candle's `c_datetime` and its value **includes that
candle's close**. The value is therefore only known once the candle has closed.
Anything that decides during a candle (for example a simulated entry) must use
the **previous** datapoint, or it will use information from the future. This is
the single most important rule when consuming indicators.

For `e1d`, `e1w`, `e1mo` and `e1y`, the datapoint `dt` is the stored calendar
label, not the 18:00 session start. Compare by canonical session key (see
[Candle starts and higher-timeframe session keys](market_time_and_data.md#candle-starts-and-higher-timeframe-session-keys)).

Datapoints are kept in chronological order by `sort_datapoints()`, which is also
applied after `load_datapoints()`.

## Looking up datapoints

- `Indicator.get_datapoint(dt, offset=0)` normalizes `dt` to its candle start (or
  canonical key for higher timeframes), finds the matching datapoint and moves
  `offset` positions through the list. `prev_datapoint()` and `next_datapoint()`
  are wrappers for offsets of -1 and 1.
  - If two datapoints share one canonical key it raises `ValueError`.
  - If none matches and the market was **closed**, it returns `None`; if the
    market was **open**, a missing datapoint is an error and raises `ValueError`.
  - An offset that moves before the first datapoint raises `ValueError`.
  - It scans the list linearly, so it is unsuitable for tight loops.
- `Indicator.datapoint_indexes_by_candle_start()` returns a dict mapping each
  datapoint's canonical candle start to its list index, for constant-time lookups
  in loops. Duplicate keys raise `ValueError`. `datapoint_indexes_by_epoch()` does
  the same by epoch.

## Warm-up

Moving averages need history before their values are trustworthy.
`IndicatorEMA` starts from a simple average and only keeps datapoints after its
first four times its length of candles, because spot testing found the early
values were not accurate to within a cent of a series started much earlier. A
consumer that starts calculating mid-history should load enough earlier
datapoints, since the first retained datapoints sit that far after the start of
the underlying candles. `IndicatorSMA` produces its first datapoint once it has
`length` candles. See each class's docstring for its exact rule.

## Storage

- Indicator metadata (including parameters and `class_name`) is stored in the
  collection declared as `ind_meta` in `dhtrader.dhstore.COLLECTIONS`;
  datapoints are stored separately in `ind_dps`, keyed by `ind_id` and time.
- `store_indicator()` replaces the metadata document and, unless
  `store_datapoints=False`, stores datapoints. `store_indicator_datapoints()`
  skips datapoints already in storage by default (`skip_dupes=True`), so existing
  datapoints are not overwritten.
- `get_indicator(ind_id)` rebuilds the indicator from its stored metadata using
  `class_name` (unknown class names raise `ValueError`) and returns `None` when it
  does not exist. Datapoints and the underlying chart load only when requested
  (`autoload_datapoints`, `autoload_chart`), or later with `load_datapoints()` and
  `load_underlying_chart()`. `get_indicator_datapoints()` reads datapoints
  directly by `ind_id` and optional date bounds.
- `IndicatorDerived` classes retrieve their source indicator from storage when
  constructed (a missing source raises `ValueError`), require compatible symbol,
  timeframe and trading hours, and omit the live source object from serialization
  while keeping the `source_ind_id` lineage.

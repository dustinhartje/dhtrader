# Trades, TradeSeries and Backtests

This document describes how dhtrader's trading objects behave: how a `Trade`
exits, what a `TradeSeries` and the `Backtest` base class own, and how they are
written to and read from storage. These are the behaviors results depend on and
that are otherwise visible only in docstrings and code. Constants and defaults
owned by code are referenced by name.

dhtrader provides only the generic framework. `Backtest` is a base class that
applications subclass to supply their own rules and calculations; nothing here
describes any particular strategy.

Related documents: [Market time and market data](market_time_and_data.md),
[Indicators](indicators.md) and the [README](../README.md) (storage architecture
and integrity checks).

## Contents

- [Trade](#trade)
  - [Exit rules](#exit-rules)
- [TradeSeries](#tradeseries)
- [Backtest base class](#backtest-base-class)
- [Storage behavior](#storage-behavior)

## Trade

A `dhtrader.dhtypes.Trade` is one simulated trade. The fields that matter most:

- `open_dt`, `close_dt`, `direction` (`long` or `short`; anything else raises
  `ValueError`), `entry_price`, `exit_price`, `high_price` and `low_price` (the
  extremes seen while open, both starting at the entry price), `is_open` and
  `profitable`.
- `stop_target` and `prof_target` (prices) and `stop_ticks`, `prof_ticks` and
  `offset_ticks` (integer tick counts). The ticks identify the rule set that
  produced the trade. On construction you may pass the ticks, the targets or
  both: whichever is missing is calculated from the other using the symbol's
  tick size and the direction. If both are passed and disagree, or a tick value
  is not a whole number, construction raises `ValueError`.
- `ts_id` and `bt_id` link the trade to its TradeSeries and Backtest, plus
  `name`, `version`, `symbol`, `timeframe`, `trading_hours` and `tags`.
- Derived fields: `flipper` (+1 long, -1 short, used to sign price differences),
  `open_epoch`, `open_date`, `open_time`, `close_date`, `close_time`, and
  `first_min_open`, which is true when the trade opened in the first minute of
  its parent bar for the `5m`, `15m`, `r1h` and `e1h` timeframes (other
  timeframes are always false). Changing `open_dt` or `ts_id` after construction
  re-derives the dependent fields.
- Identity: `trade_id` (a uuid without hyphens; `uniq_id` always equals it) and
  `trade_id_short`, its last eight characters for logs. A stored `trade_id` is
  preserved when passed back in.

Other methods: `close(price, dt)` finalizes the trade and sets `profitable` from
the signed price change; `gain_loss(contracts)` returns gross dollars (price
difference times `flipper` times contracts times the symbol's leverage ratio, or
`None` while open); `duration()` returns seconds between open and close (`None`
while open); `parent_bar_dt()` and `parent_bar_secs()` locate the trade within
its timeframe bar; `closed_intraday()`; and `drawdown_impact()` /
`balance_impact()` for account-level simulations, which return `None` until the
trade is closed.

### Exit rules

`Trade.candle_update(candle)` is called once per candle for each open trade,
including the candle in which the trade opened. It requires a `Candle` (else
`TypeError`) and an open trade (else it raises). It returns `{"closed": True}`
or `{"closed": False}`. For a **long** trade:

1. **Stop first.** If the candle low reaches `stop_target`, the trade closes at
   `stop_target`, even when the candle also reached the profit target. This is
   deliberately conservative.
2. **Profit needs a tick beyond.** Otherwise the trade closes at `prof_target`
   only when the candle high is at least one tick **beyond** the target
   (`prof_target` plus one tick). Touching the target exactly does not fill.
3. **Entry minute.** In the candle where the trade opened, the high may have
   come before the entry, so the candle **close** (not the high) is compared
   with the profit threshold. The stop check still uses the candle low.
4. **Conservative excursions.** If a candle reaches the profit target but the
   trade closes on the stop, `high_price` still records the profit target (the
   worst case for drawdown calculations); otherwise it records the candle's
   extreme.

A **short** trade mirrors these rules: the stop is hit when the candle high
reaches `stop_target`, and profit requires the low to be a tick below
`prof_target` (or the close, in the entry candle).

Exits are always recorded at the target price, never at a price beyond it.
Trades that are still open when the data ends are closed by the caller with
`close()`.

## TradeSeries

A `dhtrader.dhtypes.TradeSeries` holds the Trades produced by one rule set (one
parameter combination) over a date range: `start_dt`, `end_dt`, `timeframe`,
`trading_hours`, `symbol`, `name`, `params_str`, `ts_id`, `bt_id`, `tags` and
`trades`.

- `ts_id` is `"{name}_{params_str}"` unless one is supplied. `params_str` is a
  string the creating application builds to distinguish related series that
  share a name; dhtrader treats it as opaque.
- Constructing a series copies the list of trades (the Trade objects themselves
  are shared) and sets each trade's `ts_id` and `bt_id`. `add_trade()` sets
  `ts_id` only. `update_bt_id()` rebinds the series and all its trades to a
  backtest. `sort_trades()` orders by `open_epoch`.
- `direction()` returns `long`, `short` or `mixed`; a series with no trades
  returns `mixed`.
- `restrict_dates(new_start_dt, new_end_dt, update_storage=False)` shrinks the
  range and removes trades whose open falls outside it. It raises `ValueError`
  if the new range is wider than the current one. With `update_storage=True` it
  also stores the series and deletes the out-of-range trades from storage.
- `load_trades()` reloads trades from storage using the series' own dates unless
  other bounds are passed (bounds apply to trade open times and are inclusive);
  pass `None` for a bound to leave it open.
- `delete_from_storage(include_trades=True)` deletes the series document and, by
  default, its trades.
- Statistics: `stats()` returns counts, success percent, durations, risk/reward
  and the unique stop/profit/offset tick combinations, optionally limited to
  categories or named fields (`_STATS_FIELDS`, `_STATS_CATEGORIES`);
  `weekly_stats()` and `daily_stats()` group additive values (counts and signed
  gain/loss in ticks) by calendar week or canonical session day, keeping
  zero-trade periods in `daily_stats()`. Trades that opened in the first minute
  of their bar can be excluded with `include_first_min=False`. **Risk/reward in
  `stats()` is the ratio of `stop_ticks` to `prof_ticks`**, so every trade must
  carry tick-based stops and targets for these statistics to be meaningful.
- An application may attach a transient `trade_configurations` attribute for its
  own workflows. `TradeSeries.to_json()` always drops it, so it is never stored.

## Backtest base class

`dhtrader.dhtypes.Backtest` is the base class for a backtest: a configuration
plus the charts it needs and the TradeSeries it produces. It is not meant to run
anything by itself; subclasses supply the rules.

Attributes: `start_dt`, `end_dt`, `requested_start_dt`, `requested_end_dt`,
`timeframe`, `trading_hours`, `symbol`,
`name`, `bt_id`, `class_name`, `trade_family`, `parameters`, `chart_tf` (chart
at the backtest timeframe), `chart_1m` (1m chart), `autoload_charts`,
`prefer_stored` and `tradeseries`. `class_name` is a stored type tag that lets
applications rebuild the right subclass; `trade_family` is a free-form string an
application may use to classify its rule families (dhtrader stores and compares
it but gives it no meaning). `start_dt` and `end_dt` are the **committed
coverage**: the period for which every TradeSeries is fully calculated (not the
first and last trade dates, because trades are sparse). Both are `None` for a
backtest that has never completed a calculation, they are optional keyword-only
constructor arguments (omit both or give both), and only
`commit_calculated_range(start_dt, end_dt)` changes them. It takes two dates or
two `None` values, stores them as text, and raises `ValueError`, changing
nothing, if only one is `None` or the start is after the end.
`requested_start_dt` and `requested_end_dt` are the range the
backtest was asked to cover; both are required keyword-only constructor
arguments (`None` raises `ValueError`), are stored as text, are compared by
equality, and are never changed by `load_charts()`. Only `restrict_dates()`
changes them, to the trimmed range.

Construction:

- Dates and the symbol are normalized (a ticker string becomes a `Symbol`), the
  timeframe and trading hours are validated and checked for compatibility, and
  `parameters` is deep-copied. `bt_id` defaults to `name`. Attached TradeSeries
  (the list is copied) are rebound to the `bt_id`.
- `prefer_stored` defaults to false. When it is true, `config_from_storage()`
  looks up a stored backtest with the same `bt_id`. If one is found its stored
  attributes replace the passed configuration (the coverage is restored through
  `commit_calculated_range()`, so a stored `null` coverage stays `None`; the
  requested range returns to text, the symbol to a `Symbol`), `prefer_stored` is reset to
  false, `incorporate_parameters()` runs once, and charts and TradeSeries are
  loaded; the method returns `True`. With none found it returns `False` and the
  passed configuration is kept; more than one match raises, and so does a stored
  backtest that lacks `requested_start_dt` or `requested_end_dt` (`KeyError`,
  with nothing applied). A type that should reuse stored backtests by default
  declares its own `prefer_stored=True`.
- When the instance was not configured from storage, `incorporate_parameters()`
  runs from the constructor. Charts then load automatically only when
  `autoload_charts` is true. Finally `finish_backtest_setup()` runs. Both hooks
  run inside the base constructor, before any code a subclass constructor has
  after its `super().__init__()` call, so they can only rely on `parameters` and
  the attributes the base sets.

Hooks that subclasses supply: `sub_eq()` (extra equality checks; `parameters`
is excluded from `_EQ_FIELDS` and the base `sub_eq()` returns `True`, so a type
whose `parameters` should affect equality overrides it and calls
`super().sub_eq(other)`), `sub_to_json()` (normalizing subclass-specific
attributes for serialization), `incorporate_parameters()` (validate parameters
and set derived attributes), `finish_backtest_setup()` (derive anything that
needs the incorporated parameters, such as `trade_family`) and `calculate()`.
The base versions are placeholders. Equality uses `_EQ_FIELDS` plus `sub_eq()`;
it returns `NotImplemented` for other types.

Shared behavior:

- `load_charts(start_dt=None, end_dt=None)` builds the timeframe and 1m charts
  from storage, over the explicit range when both dates are given, otherwise
  the requested range (giving only one date raises `ValueError`). The charts'
  own dates are set to the first and last available 1m candle. It never
  changes the backtest's coverage or requested range.
  `load_lean_candles_1m(start_dt=None, end_dt=None)` reads the same candles as
  lean objects with no charts, over the explicit range or, by default, the
  coverage (a `ValueError` if neither exists).
- TradeSeries management: `update_tradeseries(ts)` replaces any series with the
  same `ts_id` (optionally deleting the old one from storage),
  `remove_tradeseries()`, `sort_tradeseries()` (by `ts_id`),
  `load_tradeseries()` (loads from storage by `bt_id`, replacing what is
  attached; can be restricted to specific series ids and to trades opening
  within date bounds without changing stored date metadata),
  `count_tradeseries()` and `count_trades()`.
- `restrict_dates()` narrows the coverage (it never expands it, and it raises
  `ValueError` for a backtest with no coverage) and cascades to the
  charts and every attached TradeSeries. The new range also becomes the
  requested range, recording the trimmed range as the new intent. Every range
  check (the backtest, each loaded chart and each TradeSeries) runs before
  anything changes, so a rejected call leaves everything untouched. With
  `update_storage=True` it stores the narrower backtest first and only then
  trims the stored series and their trades, so a stored backtest never claims
  more than its series hold and an interrupted run can be repeated.
- `get_autoclose_time_by_date()` returns five minutes before an early-close
  `Closed` event when that is earlier than the default autoclose time, and
  `close_if_past_autoclose()` is a failsafe that closes a trade at the previous
  candle's open (tagging it `autoclosed` and `failsafe_close`). Whether a
  subclass uses autoclose is up to it.
- `to_json()` / `to_clean_dict()` replace the symbol with its ticker and, by
  default, suppress charts and TradeSeries (with options to include them) before
  calling `sub_to_json()`.
- `delete_from_storage(include_tradeseries=True, include_trades=True)` deletes
  the backtest and, by default, its attached series and their trades.

## Storage behavior

Collection names are declared in `dhtrader.dhstore.COLLECTIONS` (see the
README's [Managed Collections](../README.md#managed-collections)). The library
does not create indexes; uniqueness of `bt_id` or `ts_id` therefore holds by
convention unless the application configures unique indexes (see the README's
storage configuration checks).

Writes:

| Object | Function | Behavior |
|---|---|---|
| Backtest | `store_backtests()` | Replaces the document with the same `bt_id`, inserting it if absent. Optionally also stores attached TradeSeries (`include_tradeseries`) and their Trades (`include_trades`, which requires `include_tradeseries`, else `ValueError`). |
| TradeSeries | `store_tradeseries()` | Replaces the document with the same `ts_id`, inserting if absent. The stored series document holds only a placeholder in place of its trades; pass `include_trades=True` to store the Trades themselves. |
| Trade | `store_trades()` | Unordered bulk write that replaces the stored document matching **all** of `open_dt`, `direction`, `name`, `version`, `symbol`, `ts_id` and `bt_id`, inserting if none matches. `trade_id` is not part of the match, so re-storing an equivalent trade replaces the document including its `trade_id`. A trade with an empty `trade_id` raises `ValueError`. It returns only the trades confirmed written; when the database reports a write-concern error it returns an empty list because success cannot be confirmed. |

A write never removes documents it does not mention. Re-storing a recalculated
series does not delete trades the new calculation no longer produces, and
storing a backtest does not trim its series or trades; callers that need that
must delete explicitly (`delete_trades_by_field()`,
`delete_tradeseries_by_field()`, `delete_backtests_by_field()` with
`include_tradeseries` and `include_trades`) or use the `restrict_dates()`
methods with `update_storage=True`.

Reads: `get_backtests_by_field()` and `get_all_backtests()` return
**dictionaries**, not objects, because only subclasses know how to rebuild
themselves; applications reconstruct them (typically dispatching on
`class_name`). `get_tradeseries_by_field()` returns TradeSeries objects,
optionally loading their trades (`include_trades`), restricting to given series
ids (`trade_series_ids`) and bounding trades by open date (`start_dt`, `end_dt`,
inclusive) without changing the stored series dates. `get_trades_by_field()`
accepts a single value or a list and the same date bounds. With
`count_only=True` it returns the number of matching Trades (an `int`, honoring
`limit`) from a database count without loading Trade objects. Records without
their identifying field raise an error rather than being returned.

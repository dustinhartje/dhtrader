"""Domain model classes for trading system.

This module defines core data types: Symbol, Candle, Chart, Trade, etc.
representing:

- Symbol: Market symbols (e.g., ES) with market hours and schedules
- Candle: OHLCV bars at various timeframes
  (1m, 5m, 15m, r1h, e1h, 1d, 1w)
- Day: Daily calendar wrapper around Candles
- Chart: Collection of candles with technical analysis capabilities
- Event: Market events (closures, announcements, etc.) that affect
  candle validity or reflect unusual market conditions
- Indicator: Base class for technical indicators (SMA, EMA, etc.)
- IndicatorDataPoint: Individual indicator calculation results
- Trade: Single trade execution with entry, exit, and P&L data
- TradeSeries: Collection of trades with aggregate statistics
- Backtest: Backtest results and performance metrics

ARCHITECTURE NOTE: This module imports only utility functions from dhcommon
(which has no external dependencies) and avoids importing from dhstore or
dhutil. Storage operations are delegated to dhstore.py while this module
focuses on data structure definitions.

The MARKET_ERAS configuration defines trading hours for ES futures across
different historical time periods.
"""
import datetime as dt
from abc import ABC, abstractmethod
from bisect import bisect_right
from collections.abc import Collection, Mapping
from datetime import timedelta
import sys
import json
from pathlib import Path
from statistics import fmean
from time import perf_counter as tpc
from copy import copy, deepcopy
import logging
from math import ceil, floor
import numpy as np
from .dhcommon import (
    dt_as_dt, dt_as_str, dt_as_time, dt_to_epoch, dt_from_epoch,
    timeframe_delta,
    valid_timeframe, valid_trading_hours, log_say, this_candle_start,
    check_tf_th_compatibility, bot,
    ProgBar, DEFAULT_OBJ_NAME, MARKET_ERAS,
    canonical_session_key, expected_candle_datetimes, next_candle_boundary,
    normalize_list_of_strings, storage_label_for_session_key, new_uuid)
CANDLE_TIMEFRAMES = ['1m', '5m', '15m', 'r1h', 'e1h', '1d', '1w', 'e1mo',
                     'e1y']
BEGINNING_OF_TIME = "2008-01-01 00:00:00"
# Distinguish omitted load bounds from an explicitly unbounded None.
_USE_SERIES_DATES = object()


def _merge_epoch_ranges(ranges):
    """Sort and merge overlapping/touching [start, end] epoch ranges.

    This helper normalizes a list of epoch-based closed time intervals
    (both schedule closures and event closures) into a minimal set of
    non-overlapping merged intervals. This enables fast O(log n) binary
    search lookups via bisect rather than iterating each input interval.

    Args:
        ranges: List of tuples [(start_epoch, end_epoch), ...]

    Returns:
        List of merged, non-overlapping tuples, sorted by start_epoch.
        Empty list if input is empty.
    """
    if not ranges:
        return []

    # Sort by start epoch so we can merge left-to-right
    sorted_ranges = sorted(ranges, key=lambda i: i[0])
    merged = [sorted_ranges[0]]

    # Merge overlapping or adjacent ranges
    for start, end in sorted_ranges[1:]:
        prev_start, prev_end = merged[-1]
        # If current range overlaps or touches previous, merge
        if start <= prev_end + 1:
            merged[-1] = (prev_start, max(prev_end, end))
        # Otherwise, append as new interval
        else:
            merged.append((start, end))

    return merged


def _epoch_in_ranges(
        target_epoch: int,
        merged_ranges,
        range_starts=None,
        ) -> bool:
    """Return True if target_epoch falls in any merged closed range.

    Performs fast O(log n) binary search to check if a single epoch value
    is contained within any precomputed closed-time interval. Used internally
    by Symbol.is_open_epoch() to accelerate hot-loop market openness checks.

    Args:
        target_epoch: Unix timestamp (seconds) to check.
        merged_ranges: List of (start_epoch, end_epoch) tuples, sorted and
                      non-overlapping (output from _merge_epoch_ranges).
        range_starts: Optional pre-extracted list of range start epochs for
                     faster bisect operations. If None, computed from
                     merged_ranges (minor overhead on first call).

    Returns:
        True if target_epoch falls within any closed range, False otherwise.
    """
    if not merged_ranges:
        return False

    # Extract start epochs if not provided (for binary search)
    if range_starts is None:
        range_starts = [r[0] for r in merged_ranges]

    # Binary search: find the rightmost range that could contain target
    idx = bisect_right(range_starts, target_epoch) - 1
    if idx < 0:
        return False  # target is before all ranges

    # Check if target falls within the found range's boundaries
    return target_epoch <= merged_ranges[idx][1]


def _iter_dates(start_date: dt.date,
                end_date: dt.date,
                ):
    """Yield each date from start_date through end_date, inclusive.

    Simple iterator used internally to build schedule closure ranges by date.
    Essential for context building: we iterate each date, look up its era's
    closed hours schedule, then convert to epoch intervals for binary search.

    Args:
        start_date: First date to yield (datetime.date object).
        end_date: Last date to yield (datetime.date object).

    Yields:
        datetime.date objects in ascending order from start_date to end_date.
    """
    this_date = start_date
    while this_date <= end_date:
        yield this_date
        this_date = this_date + timedelta(days=1)


log = logging.getLogger("dhtypes")
log.addHandler(logging.NullHandler())


def _dhstore(fn_name, *args, **kwargs):
    """Delegate to dhstore if loaded.

    This function resolves the circular import between dhtypes and
    dhstore:
    - dhstore imports domain classes from dhtypes (Symbol, Candle, etc.)
    - dhtypes needs storage functions from dhstore

    ARCHITECTURE NOTE: External code should import storage functions
    from dhstore (via dhtrader/__init__.py), not from dhtypes. This
    wrapper is for internal use within dhtypes.py only, allowing class
    constructors and methods to call storage functions without creating
    circular imports at module load time.

    The lazy loading pattern (checking sys.modules at call time rather
    than import time) is a standard solution for circular dependencies
    in Python. This is preferable to moving all storage logic out of
    dhtypes or requiring all callers to pass Symbol objects explicitly.
    """
    # Try package-qualified name first, then bare name for compatibility
    m = sys.modules.get('dhtrader.dhstore')
    if m is None:
        m = sys.modules.get('dhstore')
    if m is None:
        raise RuntimeError(
            f"dhstore not imported. Import dhstore before "
            f"calling {fn_name}()."
        )
    return getattr(m, fn_name)(*args, **kwargs)


def get_symbol_by_ticker(*args, **kwargs):
    """Delegate to dhstore.get_symbol_by_ticker."""
    return _dhstore('get_symbol_by_ticker', *args, **kwargs)


def get_candles(*args, **kwargs):
    """Delegate to dhstore.get_candles."""
    return _dhstore('get_candles', *args, **kwargs)


def get_lean_candles(*args, **kwargs):
    """Delegate to dhstore.get_lean_candles."""
    return _dhstore('get_lean_candles', *args, **kwargs)


def get_events(*args, **kwargs):
    """Delegate to dhstore.get_events."""
    return _dhstore('get_events', *args, **kwargs)


def get_indicator_datapoints(*args, **kwargs):
    """Delegate to dhstore.get_indicator_datapoints."""
    return _dhstore(
        'get_indicator_datapoints', *args, **kwargs)


def get_indicator(*args, **kwargs):
    """Delegate to dhstore.get_indicator."""
    return _dhstore('get_indicator', *args, **kwargs)


def store_indicator_datapoints(*args, **kwargs):
    """Delegate to dhstore.store_indicator_datapoints."""
    return _dhstore(
        'store_indicator_datapoints', *args, **kwargs)


def store_indicator(*args, **kwargs):
    """Delegate to dhstore.store_indicator."""
    return _dhstore('store_indicator', *args, **kwargs)


def get_trades_by_field(*args, **kwargs):
    """Delegate to dhstore.get_trades_by_field."""
    return _dhstore('get_trades_by_field', *args, **kwargs)


def get_tradeseries_by_field(*args, **kwargs):
    """Delegate to dhstore.get_tradeseries_by_field."""
    return _dhstore(
        'get_tradeseries_by_field', *args, **kwargs)


def get_backtests_by_field(*args, **kwargs):
    """Delegate to dhstore.get_backtests_by_field."""
    return _dhstore('get_backtests_by_field', *args, **kwargs)


def delete_tradeseries(*args, **kwargs):
    """Delegate to dhstore.delete_tradeseries."""
    return _dhstore('delete_tradeseries', *args, **kwargs)


def delete_tradeseries_by_field(*args, **kwargs):
    """Delegate to dhstore.delete_tradeseries_by_field."""
    return _dhstore('delete_tradeseries_by_field', *args, **kwargs)


def delete_trades_by_field(*args, **kwargs):
    """Delegate to dhstore.delete_trades_by_field."""
    return _dhstore('delete_trades_by_field', *args, **kwargs)


def delete_trades(*args, **kwargs):
    """Delegate to dhstore.delete_trades."""
    return _dhstore('delete_trades', *args, **kwargs)


def delete_backtests(*args, **kwargs):
    """Delegate to dhstore.delete_backtests."""
    return _dhstore('delete_backtests', *args, **kwargs)


def delete_backtests_by_field(*args, **kwargs):
    """Delegate to dhstore.delete_backtests_by_field."""
    return _dhstore('delete_backtests_by_field', *args, **kwargs)


def review_candles(*args, **kwargs):
    """Delegate to dhstore.review_candles."""
    return _dhstore('review_candles', *args, **kwargs)


class Symbol():
    """Represents basic mechanics of a tradeable symbol a.k.a. ticker.

    This might be a specific stock or future, identified by ticker, name,
    leverage_ratio, and tick_size.
    """

    _EQ_FIELDS: frozenset = frozenset({
        "ticker", "name", "leverage_ratio", "tick_size",
    })
    _EQ_EXCLUDE: frozenset = frozenset({
        "_closed_hours_cache",  # runtime cache, not identity
        # Timing data derived from ticker via set_times()
        "eth_open_time", "eth_close_time",
        "rth_open_time", "rth_close_time",
        "eth_week_open", "eth_week_close",
        "rth_week_open", "rth_week_close",
    })

    def __init__(self,
                 ticker: str,
                 name: str,
                 leverage_ratio: float,
                 tick_size: float,
                 ):
        self.ticker = ticker
        self.name = name
        self.leverage_ratio = float(leverage_ratio)
        self.tick_size = float(tick_size)
        self._closed_hours_cache = {}
        self.set_times()

    def __eq__(self, other):
        """Return True if this symbol equals the other symbol."""
        # Guard: if other is not the same type (e.g. it is None or a list),
        # return NotImplemented so Python can try the comparison the other
        # way around.  If both sides give up, Python returns False safely.
        if not isinstance(other, Symbol):
            return NotImplemented
        return all(
            getattr(self, f) == getattr(other, f)
            for f in self._EQ_FIELDS
        )

    def __ne__(self, other):
        """Return True if this symbol does not equal the other symbol."""
        return not self.__eq__(other)

    def to_json(self):
        """Return a JSON representation with custom types normalized.

        Converts datetime and other non-serializable types to
        strings for portability.
        """
        w = deepcopy(self.__dict__)
        w["eth_open_time"] = str(w["eth_open_time"])
        w["eth_close_time"] = str(w["eth_close_time"])
        w["rth_open_time"] = str(w["rth_open_time"])
        w["rth_close_time"] = str(w["rth_close_time"])
        w["eth_week_open"]["time"] = str(w["eth_week_open"]["time"])
        w["eth_week_close"]["time"] = str(w["eth_week_close"]["time"])
        w["rth_week_open"]["time"] = str(w["rth_week_open"]["time"])
        w["rth_week_close"]["time"] = str(w["rth_week_close"]["time"])
        w.pop("_closed_hours_cache", None)
        return json.dumps(w)

    def to_clean_dict(self):
        """Converts to JSON string then back to a python dict.

        This helps to normalize types (I'm looking at YOU datetime) while
        ensuring a portable python data structure
        """
        return json.loads(self.to_json())

    def __str__(self):
        """Return string representation of this Symbol."""
        working = copy(self.__dict__)
        working.pop("_closed_hours_cache", None)
        return str(working)

    def __repr__(self):
        """Return string representation of this Symbol."""
        return str(self)

    def pretty(self):
        """Return a formatted, indented string representation of this object.
        """
        return json.dumps(self.to_clean_dict(),
                          indent=4,
                          )

    def set_times(self):
        """Sets times for known Symbol objects.

        These are the CURRENT era times (latest era in MARKET_ERAS). Use
        get_times_for_era() with dynamic era detection for historical
        times.
        """
        # DELETEME mimics ES and is used for testing storage to avoid
        # polluting actual ES related data
        if self.ticker in ["ES", "DELETEME"]:
            # Set to latest era times
            latest_era = MARKET_ERAS[-1]
            times = latest_era["times"]
            self.eth_open_time = times["eth_open"]
            self.eth_close_time = times["eth_close"]
            self.rth_open_time = times["rth_open"]
            self.rth_close_time = times["rth_close"]
            self.eth_week_open = {"day_of_week": 6,
                                  "time": self.eth_open_time}
            self.eth_week_close = {"day_of_week": 4,
                                   "time": self.eth_close_time}
            self.rth_week_open = {"day_of_week": 0,
                                  "time": self.rth_open_time}
            self.rth_week_close = {"day_of_week": 4,
                                   "time": self.rth_close_time}

        else:
            raise ValueError(f"Ticker {self.ticker} times have not yet been "
                             "defined, unable to calculate set_times()."
                             )

    def get_next_tick_up(self, f: float):
        """Returns the next tick available at or above the provided value."""
        return round(ceil(f / self.tick_size) * self.tick_size, 2)

    def get_next_tick_down(self, f: float):
        """Returns the next tick available at or below the provided value."""
        return round(floor(f / self.tick_size) * self.tick_size, 2)

    def get_era(self, target_dt):
        """Determine which market era the target_dt falls into.

        Finds the appropriate era by checking which start_date the target
        falls on or after. Uses the latest matching era definition.

        Args:
            target_dt: datetime, date, or string representing the target date

        Returns:
            dict: The era definition dict containing name, start_date, times,
                  and closed_hours
        """
        d = dt_as_dt(target_dt).date()
        # Find the latest era whose start_date is <= target date
        # MARKET_ERAS must be sorted chronologically
        matching_era = None
        for era in MARKET_ERAS:
            if d >= era["start_date"]:
                matching_era = era
            else:
                break
        if matching_era is None:
            raise ValueError(
                f"No market era defined for date {d}. "
                f"Earliest era starts at {MARKET_ERAS[0]['start_date']}"
            )

        return matching_era

    def get_times_for_era(self, era):
        """Get the market times (open/close) for a specific era.

        Args:
            era: Either an era dict (from get_era()) or an era name string

        Returns:
            dict: {eth_open, eth_close, rth_open, rth_close} as time objects
        """
        # Support both era dict and era name string
        if isinstance(era, dict):
            return era["times"]
        else:
            # era is a name string, find it in MARKET_ERAS
            for era_def in MARKET_ERAS:
                if era_def["name"] == era:
                    return era_def["times"]
            raise ValueError(f"Unknown era name: {era}")

    def get_closed_hours_for_era(self, target_dt, trading_hours: str):
        """Build the closed hours dict for a given era and trading_hours type.

        Args:
            target_dt: datetime to determine which era
            trading_hours: "eth" or "rth"

        Returns:
            dict: {day_of_week -> list of {close, open} time ranges}
        """
        era = self.get_era(target_dt)

        if trading_hours not in era["closed_hours"]:
            raise ValueError(
                f"trading_hours '{trading_hours}' not defined for "
                f"era '{era['name']}'"
            )

        # Check cache first
        cache_key = (era["name"], trading_hours)
        if cache_key in self._closed_hours_cache:
            return self._closed_hours_cache[cache_key]

        # Convert string times to time objects
        closed_schedule = era["closed_hours"][trading_hours]
        closed = {}
        for day, periods in closed_schedule.items():
            closed[day] = [
                {
                    "close": dt_as_time(period["close"]),
                    "open": dt_as_time(period["open"])
                }
                for period in periods
            ]

        # Cache the result
        self._closed_hours_cache[cache_key] = closed

        return closed

    def market_is_open(self,
                       trading_hours: str,
                       target_dt,
                       check_closed_events: bool = True,
                       events: list = None,
                       ):
        """Return True if target_dt falls within open market hours.

        Checks that no Events with category 'Closed' overlap.  Uses
        dynamic era detection to apply correct historical market hours.
        """
        # Set vars needed to evaluate
        d = dt_as_dt(target_dt)
        dow = d.weekday()
        time = d.time()

        # Get closed hours for the era this datetime falls into
        closed = self.get_closed_hours_for_era(target_dt, trading_hours)

        # Test open_times ranges based on weekday, returning False if time
        # falls inside any of them
        for c in closed[dow]:
            if c["close"] <= time < c["open"]:
                return False

        # Test against closure events
        if check_closed_events:
            if events is None:
                events = []
            for e in events:
                if e.contains_datetime(d):
                    # Datetime falls inside a closure event
                    return False
                pass

        # If we got this far it must be inside market hours, right?
        return True

    def build_market_hours_context(self,
                                   trading_hours: str,
                                   events: list = None,
                                   start_dt=None,
                                   end_dt=None,
                                   ):
        """Build merged closed ranges and metadata for fast open checks.

        Precomputes all closed times for a date range into merged epoch
        intervals. Callers build one context per batch of lookups and
        reuse it rather than calling market_is_open() repeatedly.

        The context includes both era-specific schedule closures (from
        get_closed_hours_for_era per MARKET_ERAS) and event-based
        closures. All intervals are merged to eliminate redundant
        boundaries, enabling fast O(log n) binary search on the merged
        range list.

        Args:
            trading_hours: "eth" or "rth".
            events: Optional list of Event objects with
                   category="Closed". If None, only schedule closures
                   are included.
            start_dt: Start datetime for schedule range. If None and
                     events provided, auto-derived from events; else
                     defaults to now.
            end_dt: End datetime for schedule range. Same defaulting as
                   start_dt.

        Returns:
            Dict with keys:
              - trading_hours: Input trading_hours.
              - start_epoch, end_epoch: Requested date range as epochs.
              - closed_ranges: List of merged (start, end) epoch tuples
                             representing all closed times.
              - closed_range_starts: Pre-extracted list of range start
                                    epochs for fast bisect lookups
                                    (internal).
              - source_event_count: Count of input closure events.
              - source_schedule_range_days: Number of dates processed.

        Raises:
            ValueError: If trading_hours is not "eth" or "rth".
        """
        if not valid_trading_hours(trading_hours):
            raise ValueError("trading_hours must be either 'eth' or 'rth'")

        if events is None:
            events = []

        if start_dt is None and end_dt is None:
            if events:
                start_epoch = min(dt_to_epoch(e.start_dt) for e in events)
                end_epoch = max(dt_to_epoch(e.end_dt) for e in events)
                start_bound = dt_from_epoch(start_epoch)
                end_bound = dt_from_epoch(end_epoch)
            else:
                now = dt_as_dt(dt.datetime.now())
                start_bound = now
                end_bound = now
        else:
            if start_dt is None:
                start_dt = end_dt
            if end_dt is None:
                end_dt = start_dt
            start_bound = dt_as_dt(start_dt)
            end_bound = dt_as_dt(end_dt)

        if start_bound > end_bound:
            start_bound, end_bound = end_bound, start_bound

        # Build epoch intervals from schedule (era-based closed hours)
        schedule_ranges = []
        schedule_days = 0
        for this_date in _iter_dates(start_bound.date(), end_bound.date()):
            schedule_days += 1
            # Lookup what's closed for this date/era/trading_hours
            closed_hours = self.get_closed_hours_for_era(
                target_dt=dt.datetime.combine(this_date, dt.time(0, 0, 0)),
                trading_hours=trading_hours,
            )
            # Convert each closed period to epoch range
            for period in closed_hours[this_date.weekday()]:
                closed_start_dt = dt.datetime.combine(this_date,
                                                      period["close"])
                closed_end_dt = dt.datetime.combine(this_date,
                                                    period["open"])
                start_epoch = dt_to_epoch(closed_start_dt)
                end_epoch = dt_to_epoch(closed_end_dt) - 1
                if end_epoch >= start_epoch:
                    schedule_ranges.append((start_epoch, end_epoch))

        # Build epoch intervals from closure events
        event_ranges = []
        for event in events:
            event_start = dt_to_epoch(event.start_dt)
            event_end = dt_to_epoch(event.end_dt)
            if event_start > event_end:
                event_start, event_end = event_end, event_start
            event_ranges.append((event_start, event_end))

        # Merge all closed ranges into minimal non-overlapping set
        closed_ranges = _merge_epoch_ranges(schedule_ranges + event_ranges)

        return {
            "trading_hours": trading_hours,
            "start_epoch": dt_to_epoch(start_bound),
            "end_epoch": dt_to_epoch(end_bound),
            "closed_ranges": closed_ranges,
            "closed_range_starts": [r[0] for r in closed_ranges],
            "source_event_count": len(events),
            "source_schedule_range_days": schedule_days,
        }

    def is_open_epoch(self,
                      target_epoch: int,
                      context: dict,
                      ) -> bool:
        """Check if epoch timestamp falls in open market hours.

        Given a precomputed context (from build_market_hours_context)
        and a single epoch value, returns True if that time is open
        (not in any merged closed range).

        Intended for use within tight loops where many checks share
        the same context. For one-off checks or mixed trading_hours,
        use is_open_dt() instead.

        Args:
            target_epoch: Unix timestamp (seconds since epoch, as int)
                         to check.
            context: Dict returned from build_market_hours_context().
                    Must contain "closed_ranges" and
                    "closed_range_starts".

        Returns:
            True if target_epoch is during open market hours (not in
            any closed range), False otherwise.
        """
        return not _epoch_in_ranges(
            target_epoch=target_epoch,
            merged_ranges=context["closed_ranges"],
            range_starts=context.get("closed_range_starts"),
        )

    def is_open_dt(self,
                   target_dt,
                   context: dict,
                   ) -> bool:
        """Check if datetime falls in open market hours.

        Wraps is_open_epoch() by handling datetime-to-epoch conversion.
        For repeated checks, prefer extracting c_epoch from Candle
        objects or caching converted epochs outside the loop, then
        calling is_open_epoch() directly.

        Args:
            target_dt: Datetime as string, date, or datetime object.
                      Converted to epoch internally.
            context: Dict returned from build_market_hours_context(),
                    matching the trading_hours to check.

        Returns:
            True if target_dt is during open market hours, False
            otherwise.
        """
        return self.is_open_epoch(
            target_epoch=dt_to_epoch(target_dt),
            context=context,
        )

    def filter_open_datetimes(self,
                              target_dts: list,
                              trading_hours: str,
                              events: list = None,
                              start_dt=None,
                              end_dt=None,
                              ) -> list:
        """Return only datetimes that are open, using one shared context.

        Filters a list of datetimes to include only those during open
        market hours. Builds one context for the input date range and
        reuses it across all checks.

        Args:
            target_dts: List of datetime strings, dates, or datetime
                       objects.
            trading_hours: "eth" or "rth".
            events: Optional list of closure Event objects.
            start_dt: Optional start of range for context. If None,
                     auto-derived from min(target_dts).
            end_dt: Optional end of range for context. If None,
                   auto-derived from max(target_dts).

        Returns:
            Filtered list of original datetime objects, containing
            only those that fall within open market hours
            (same order as input).
        """
        if target_dts is None or len(target_dts) == 0:
            return []

        # Auto-derive bounds from input if not provided
        if start_dt is None:
            start_dt = min(dt_as_dt(d) for d in target_dts)
        if end_dt is None:
            end_dt = max(dt_as_dt(d) for d in target_dts)

        # Build context once, reuse for all checks
        context = self.build_market_hours_context(
            trading_hours=trading_hours,
            events=events,
            start_dt=start_dt,
            end_dt=end_dt,
        )

        # Filter using shared context
        filtered = []
        for target_dt in target_dts:
            if self.is_open_dt(target_dt=target_dt, context=context):
                filtered.append(target_dt)

        return filtered

    def filter_open_candles(self,
                            candles: list,
                            trading_hours: str,
                            events: list = None,
                            start_dt=None,
                            end_dt=None,
                            show_progress: bool = False,
                            progress_desc: str = (
                                "Candles filtered for market hours"
                            ),
                            ) -> list:
        """Return only open-market candles using one shared context.

        Filters a list of Candle objects to include only those during
        open market hours. Builds one context for the input date range
        and reuses it across all checks. Uses Candle.c_epoch directly
        for fast lookups (no per-candle datetime parsing).

        Args:
            candles: List of Candle objects (must have c_datetime and
                    c_epoch).
            trading_hours: "eth" or "rth".
            events: Optional list of closure Event objects.
            start_dt: Optional start of range for context. If None,
                     auto-derived from min(c.c_datetime for c in
                     candles).
            end_dt: Optional end of range for context. If None,
                   auto-derived from max(c.c_datetime for c in candles).
            show_progress: If True, displays a progress bar during
                          filtering.
            progress_desc: Label for progress bar (if
                          show_progress=True).

        Returns:
            Filtered list of Candle objects, containing only those that
            fall within open market hours (same order as input).
        """
        if candles is None or len(candles) == 0:
            return []

        # Auto-derive bounds from input if not provided
        if start_dt is None:
            start_dt = min(c.c_datetime for c in candles)
        if end_dt is None:
            end_dt = max(c.c_datetime for c in candles)

        # Build context once, reuse for all checks
        context = self.build_market_hours_context(
            trading_hours=trading_hours,
            events=events,
            start_dt=start_dt,
            end_dt=end_dt,
        )

        # Optionally show progress
        if show_progress:
            pbar = ProgBar(total=len(candles), desc=progress_desc)
        else:
            pbar = None

        # Filter using shared context, leveraging c_epoch for fast lookup
        filtered = []
        for candle in candles:
            # Use c_epoch directly (already computed, no string parsing needed)
            if self.is_open_epoch(
                target_epoch=candle.c_epoch,
                context=context,
            ):
                filtered.append(candle)
            if pbar is not None:
                pbar.increment()

        if pbar is not None:
            pbar.finish()

        return filtered

    def get_market_boundary(self,
                            target_dt,
                            trading_hours: str,
                            boundary: str,
                            order: str,
                            adjust_for_events: bool = True,
                            events: list = None,
                            ):
        """Return previous or next market open/close for rth or eth hours.

        Optionally factors in events to skip ahead or back when a market
        closure event would impact the result.  The caller must determine
        event criteria and build the list rather than making assumptions.

        Typically called via wrapper methods below that provide better
        context and auto-include most needed parameters.

        Note: this only skips to the next standard open/close when an event
        overlaps, rather than evaluating event boundaries.  This should
        have minimal impact on backtest results over meaningful periods.
        """
        # Prep vars
        if events is None:
            events = []
        allowed_hours = ["eth", "rth"]
        if trading_hours not in allowed_hours:
            raise ValueError(f"trading_hours must be in {allowed_hours}, got "
                             f"{trading_hours}")
        allowed_boundary = ["open", "close"]
        if boundary not in allowed_boundary:
            raise ValueError(f"boundary must be in {allowed_boundary}, got "
                             f"{boundary}")
        allowed_order = ["previous", "next"]
        if order not in allowed_order:
            raise ValueError(f"order must be in {allowed_order}, got "
                             f"{order}")

        # Evaluate requested boundary
        if self.ticker == "ES":
            this_date = dt_as_dt(target_dt).date()
            this_time = dt_as_dt(target_dt).time()
            # Set Target Time based on standard hours for the era
            # containing target_dt
            era_times = self.get_times_for_era(self.get_era(target_dt))
            if trading_hours == "eth" and boundary == "open":
                tt = era_times["eth_open"]
            if trading_hours == "eth" and boundary == "close":
                tt = era_times["eth_close"]
            if trading_hours == "rth" and boundary == "open":
                tt = era_times["rth_open"]
            if trading_hours == "rth" and boundary == "close":
                tt = era_times["rth_close"]
            # Set Target Date based on time of input target_dt vs standard hrs
            if order == "next":
                # Target date is today if time before target, else tomorrow
                if this_time < tt:
                    td = this_date
                else:
                    td = this_date + timedelta(days=1)
                # Bump ahead for weekends
                if trading_hours == "eth":
                    if boundary == "open":
                        # Friday(4) and Saturdays(5) bump to Sunday(6)
                        while td.weekday() in [4, 5]:
                            td = td + timedelta(days=1)
                    if boundary == "close":
                        # Saturdays(5) and Sunday(6) bump to Monday(0)
                        while td.weekday() in [5, 6]:
                            td = td + timedelta(days=1)
                # for RTH Saturdays (5) and Sundays (6) bump to Monday (0)
                if trading_hours == "rth":
                    while td.weekday() in [5, 6]:
                        td = td + timedelta(days=1)
            if order == "previous":
                # Target date is today if time after target, else yesterday
                if this_time > tt:
                    td = this_date
                else:
                    td = this_date - timedelta(days=1)
                # Bump back for weekends
                if trading_hours == "eth":
                    if boundary == "open":
                        # Fridays(4) and Saturdays(5) fall back to Thursday(3)
                        while td.weekday() in [4, 5]:
                            td = td - timedelta(days=1)
                    if boundary == "close":
                        # Saturdays(5) and Sundays(6) fall back to Friday(4)
                        while td.weekday() in [5, 6]:
                            td = td - timedelta(days=1)
                if trading_hours == "rth":
                    # Saturdays(5) and Sundays(6) fall back to Friday(4)
                    while td.weekday() in [5, 6]:
                        td = td - timedelta(days=1)

            # Combine target date and target time into a datetime candidate
            r = dt.datetime.combine(td, tt)

            # Adjust for any closure events this might fall into by recursing
            # based on the end of any including event
            if adjust_for_events:
                for e in events:
                    if e.contains_datetime(r):
                        if order == "next":
                            new_target = e.end_dt
                        if order == "previous":
                            new_target = e.start_dt
                        r = self.get_market_boundary(
                                target_dt=new_target,
                                trading_hours=trading_hours,
                                boundary=boundary,
                                order=order,
                                adjust_for_events=adjust_for_events,
                                events=events,
                                )
        else:
            raise ValueError(f"Ticker {self.ticker} times have not yet been "
                             "defined, unable to calculate the open or close "
                             "datetime requested."
                             )

        return r

    def get_next_open(self,
                      target_dt,
                      trading_hours,
                      adjust_for_events: bool = True,
                      events: list = None,
                      ):
        """Simple wrapper for get_market_boundary()"""
        return self.get_market_boundary(target_dt=target_dt,
                                        trading_hours=trading_hours,
                                        boundary="open",
                                        order="next",
                                        adjust_for_events=adjust_for_events,
                                        events=events,
                                        )

    def get_previous_open(self,
                          target_dt,
                          trading_hours,
                          adjust_for_events: bool = True,
                          events: list = None,
                          ):
        """Simple wrapper for get_market_boundary()"""
        return self.get_market_boundary(target_dt=target_dt,
                                        trading_hours=trading_hours,
                                        boundary="open",
                                        order="previous",
                                        adjust_for_events=adjust_for_events,
                                        events=events,
                                        )

    def get_next_close(self,
                       target_dt,
                       trading_hours,
                       adjust_for_events: bool = True,
                       events: list = None,
                       ):
        """Simple wrapper for get_market_boundary()"""
        return self.get_market_boundary(target_dt=target_dt,
                                        trading_hours=trading_hours,
                                        boundary="close",
                                        order="next",
                                        adjust_for_events=adjust_for_events,
                                        events=events,
                                        )

    def get_previous_close(self,
                           target_dt,
                           trading_hours,
                           adjust_for_events: bool = True,
                           events: list = None,
                           ):
        """Simple wrapper for get_market_boundary()"""
        return self.get_market_boundary(target_dt=target_dt,
                                        trading_hours=trading_hours,
                                        boundary="close",
                                        order="previous",
                                        adjust_for_events=adjust_for_events,
                                        events=events,
                                        )


class Candle():
    """Represents a single OHLCV candlestick for a tradeable symbol.

    Intraday timeframes are shorter than e1d. Higher timeframes are e1d or
    longer, including e1d, e1w, and future e1mo/e1y timeframes.

    Derived size, direction, and wick attributes are computed automatically
    on creation.
    """

    _EQ_FIELDS: frozenset = frozenset({
        "c_datetime", "c_timeframe", "c_open",
        "c_high", "c_low", "c_close",
        "c_volume", "c_symbol",
        "c_tags", "name",
        # Derived from c_datetime
        "c_epoch", "c_date", "c_time",
        # Derived from c_datetime + c_timeframe
        "c_end_datetime",
        # Computed from OHLC values
        "c_size", "c_body_size",
        "c_upper_wick_size", "c_lower_wick_size",
        "c_body_perc", "c_upper_wick_perc",
        "c_lower_wick_perc", "c_direction",
    })
    _EQ_EXCLUDE: frozenset = frozenset({})

    def __init__(self,
                 c_datetime,
                 c_timeframe: str,
                 c_open: float,
                 c_high: float,
                 c_low: float,
                 c_close: float,
                 c_volume: int,
                 c_symbol,
                 c_tags: list = None,
                 c_epoch: int = None,
                 c_date: str = None,
                 c_time: str = None,
                 name: str = DEFAULT_OBJ_NAME,
                 ):
        # Precalculate datetime for calculating other attributes efficiently
        c_datetime_dt = dt_as_dt(c_datetime)

        # Passable attributes
        self.c_datetime = dt_as_str(c_datetime_dt)
        self.c_timeframe = c_timeframe
        valid_timeframe(self.c_timeframe)
        self.c_open = float(c_open)
        self.c_high = float(c_high)
        self.c_low = float(c_low)
        self.c_close = float(c_close)
        self.c_volume = int(c_volume)
        if isinstance(c_symbol, Symbol):
            self.c_symbol = c_symbol
        else:
            self.c_symbol = get_symbol_by_ticker(ticker=c_symbol)
        self.c_tags = normalize_list_of_strings(c_tags, "Candle.c_tags")
        if c_epoch is None:
            c_epoch = dt_to_epoch(c_datetime_dt)
        self.c_epoch = c_epoch
        if c_date is None:
            c_date = self.c_datetime[:10]
        self.c_date = c_date
        if c_time is None:
            c_time = self.c_datetime[11:19]
        self.c_time = c_time
        self.name = name

        # Calculated attributes
        if self.c_timeframe in {"e1mo", "e1y"}:
            next_key = next_candle_boundary(
                c_datetime_dt,
                self.c_timeframe,
            )
            self.c_end_datetime = dt_as_str(storage_label_for_session_key(
                next_key,
                self.c_timeframe,
            ))
        else:
            delta = timeframe_delta(self.c_timeframe)
            self.c_end_datetime = dt_as_str(c_datetime_dt + delta)
        self.c_size = abs(self.c_high - self.c_low)
        self.c_body_size = abs(self.c_open - self.c_close)
        self.c_upper_wick_size = self.c_high - max(self.c_open, self.c_close)
        self.c_lower_wick_size = min(self.c_open, self.c_close) - self.c_low
        if self.c_size == 0:
            self.c_body_perc: float = None
            self.c_upper_wick_perc: float = None
            self.c_lower_wick_perc: float = None
        else:
            self.c_body_perc: float = self.c_body_size/self.c_size
            self.c_upper_wick_perc: float = self.c_upper_wick_size/self.c_size
            self.c_lower_wick_perc: float = self.c_lower_wick_size/self.c_size

        if self.c_close > self.c_open:
            self.c_direction = 'bullish'
        elif self.c_close < self.c_open:
            self.c_direction = 'bearish'
        else:
            self.c_direction = 'unchanged'

    def to_json(self):
        """Return a JSON representation with custom types normalized.

        Converts datetime and other non-serializable types to
        strings for portability.
        """
        working = deepcopy(self.__dict__)
        working["c_symbol"] = working["c_symbol"].ticker

        return json.dumps(working)

    def to_clean_dict(self):
        """Converts to JSON string then back to a python dict.

        This helps to normalize types (I'm looking at YOU datetime) while
        ensuring a portable python data structure
        """
        return json.loads(self.to_json())

    def __str__(self):
        """Return string representation of this Candle."""
        return str(self.__dict__)

    def __repr__(self):
        """Return string representation of this Candle."""
        return str(self.__dict__)

    def pretty(self):
        """Return a formatted, indented string representation of this object.
        """
        return json.dumps(self.to_clean_dict(),
                          indent=4,
                          )

    def brief(self):
        """Return a single line summary string of this Candle's vitals."""
        if isinstance(self.c_symbol, str):
            ticker = self.c_symbol
        else:
            ticker = self.c_symbol.ticker
        return (f"{ticker} {self.c_timeframe} {self.c_datetime} | "
                f"O: {self.c_open} H: {self.c_high} L: {self.c_low} "
                f"C: {self.c_close} V: {self.c_volume}")

    def __eq__(self, other):
        """Return True if this candle equals the other candle."""
        # Guard: if other is not the same type (e.g. it is None or a list),
        # return NotImplemented so Python can try the comparison the other
        # way around.  If both sides give up, Python returns False safely.
        if not isinstance(other, Candle):
            return NotImplemented
        return all(
            getattr(self, f) == getattr(other, f)
            for f in self._EQ_FIELDS
        )

    def __ne__(self, other):
        """Return True if this candle does not equal the other candle."""
        return not self.__eq__(other)

    def contains_datetime(self, d):
        """Return True if the datetime provided occurs in this candle."""
        return (dt_as_dt(self.c_datetime) < dt_as_dt(d) and
                dt_as_dt(d) < dt_as_dt(self.c_end_datetime))

    def contains_price(self, p):
        """Return True if price falls within this candle's high/low range.
        """
        return self.c_low <= p <= self.c_high


class LeanCandle():
    """Minimal OHLC candle for memory-efficient calculation loops.

    Holds only what a typical calculation loop reads: the candle start
    datetime, its epoch and the four prices.  Volume, timeframe, symbol, tags
    and derived size/direction attributes are deliberately omitted, so callers
    that need them should use Candle.  It is not a Candle subclass and is
    never stored or serialized.

    Unlike Candle.c_datetime (a canonical string), c_datetime here is a
    datetime.datetime, parsed once on creation; use c_datetime_str for the
    canonical string form.  __slots__ removes the per-instance __dict__.

    Attributes:
        c_datetime (datetime.datetime): candle start datetime
        c_epoch (int): epoch time of c_datetime
        c_open (float): opening price
        c_high (float): highest price
        c_low (float): lowest price
        c_close (float): closing price
    """

    __slots__ = ("c_datetime", "c_epoch", "c_open", "c_high", "c_low",
                 "c_close")

    def __init__(self,
                 c_datetime,
                 c_epoch: int,
                 c_open: float,
                 c_high: float,
                 c_low: float,
                 c_close: float,
                 ):
        # Strings are accepted for convenience but only parsed when needed
        if not isinstance(c_datetime, dt.datetime):
            c_datetime = dt_as_dt(c_datetime)
        self.c_datetime = c_datetime
        self.c_epoch = int(c_epoch)
        self.c_open = float(c_open)
        self.c_high = float(c_high)
        self.c_low = float(c_low)
        self.c_close = float(c_close)

    @classmethod
    def from_candle(cls, candle):
        """Return a LeanCandle holding the matching values of a Candle."""
        if not isinstance(candle, Candle):
            log.critical(f"LeanCandle.from_candle: candle must be a Candle, "
                         f"got {type(candle)}")
            raise TypeError(
                f"candle {candle} must be a dhtypes.Candle object, "
                f"we got a {type(candle)} instead"
            )
        return cls(c_datetime=candle.c_datetime,
                   c_epoch=candle.c_epoch,
                   c_open=candle.c_open,
                   c_high=candle.c_high,
                   c_low=candle.c_low,
                   c_close=candle.c_close,
                   )

    @property
    def c_datetime_str(self):
        """Return c_datetime as a canonical datetime string."""
        return dt_as_str(self.c_datetime)

    def contains_price(self, p):
        """Return True if price falls within this candle's high/low range.
        """
        return self.c_low <= p <= self.c_high

    def __repr__(self):
        """Return string representation of this LeanCandle."""
        return (f"LeanCandle({self.c_datetime_str} | O: {self.c_open} "
                f"H: {self.c_high} L: {self.c_low} C: {self.c_close})")

    def __eq__(self, other):
        """Return True if this candle holds the same values as the other."""
        # NotImplemented lets Python try the reverse comparison before
        # falling back to False for other types
        if not isinstance(other, LeanCandle):
            return NotImplemented
        return all(getattr(self, f) == getattr(other, f)
                   for f in self.__slots__)


class Chart():
    """Collection of Candles for a given symbol, timeframe, and date range.

    Supports both regular and extended trading hours.
    """

    _EQ_FIELDS: frozenset = frozenset({
        "c_timeframe", "c_symbol", "c_start", "c_end", "c_candles",
        "c_trading_hours", "candles_count", "earliest_candle", "latest_candle",
    })
    _EQ_EXCLUDE: frozenset = frozenset({
        # Config flags, not chart data identity
        "autoload", "show_progress",
    })

    def __init__(self,
                 c_timeframe: str,
                 c_trading_hours: str,
                 c_symbol,
                 c_start: str = None,
                 c_end: str = None,
                 c_candles: list = None,
                 autoload: bool = False,
                 show_progress: bool = False,
                 ):
        if valid_timeframe(c_timeframe):
            self.c_timeframe = c_timeframe
        if valid_trading_hours(c_trading_hours):
            self.c_trading_hours = c_trading_hours
        if isinstance(c_symbol, str):
            self.c_symbol = get_symbol_by_ticker(ticker=c_symbol)
        else:
            self.c_symbol = c_symbol
        self.c_start = dt_as_str(c_start)
        self.c_end = dt_as_str(c_end)
        if c_candles is None:
            self.c_candles = []
        else:
            self.c_candles = c_candles
        self.autoload = autoload
        self.show_progress = show_progress
        if self.autoload:
            self.load_candles(show_progress=self.show_progress)
        else:
            self.review_candles()

    def __eq__(self, other):
        """Return True if this Chart equals the other Chart."""
        # Guard: if other is not the same type (e.g. it is None or a list),
        # return NotImplemented so Python can try the comparison the other
        # way around.  If both sides give up, Python returns False safely.
        if not isinstance(other, Chart):
            return NotImplemented
        return all(
            getattr(self, f) == getattr(other, f)
            for f in self._EQ_FIELDS
        )

    def __ne__(self, other):
        """Return True if this Chart does not equal the other Chart."""
        return not self.__eq__(other)

    def to_json(self,
                suppress_candles: bool = True,
                ):
        """Return a JSON representation with custom types normalized.

        Converts datetime and other non-serializable types to
        strings for portability.
        """
        working = deepcopy(self.__dict__)
        if suppress_candles:
            num = len(self.c_candles)
            clean_cans = [f"{num} Candles suppressed for output sanity"]
        else:
            clean_cans = []
            for c in working["c_candles"]:
                clean_cans.append(c.to_clean_dict())
        working["c_candles"] = clean_cans
        working["c_symbol"] = working["c_symbol"].ticker

        return json.dumps(working)

    def to_clean_dict(self,
                      suppress_candles: bool = True,
                      ):
        """Converts to JSON string then back to a python dict.

        This helps to normalize types (I'm looking at YOU datetime) while
        ensuring a portable python data structure
        """
        return json.loads(self.to_json(suppress_candles=suppress_candles))

    def __str__(self):
        """Return string representation of this Chart."""
        return str(self.to_clean_dict())

    def __repr__(self):
        """Return string representation of this Chart."""
        return str(self)

    def pretty(self,
               suppress_candles: bool = True,
               ):
        """Return a formatted, indented string representation of this object.
        """
        return json.dumps(self.to_clean_dict(
            suppress_candles=suppress_candles),
            indent=4,
            )

    def sort_candles(self):
        """Sort c_candles in ascending order by candle datetime."""
        self.c_candles.sort(key=lambda c: c.c_datetime)

    def add_candle(self, new_candle, sort=False):
        """Add a Candle to this Chart, optionally sorting after insertion."""
        if not isinstance(new_candle, Candle):
            raise TypeError(f"new_candle {type(new_candle)} must be a "
                            "<class dhtypes.Candle> object")
        if new_candle.c_timeframe != self.c_timeframe:
            raise ValueError(f"new_candle c_timeframe of "
                             f"{new_candle.c_timeframe} does not match "
                             f"chart c_timeframe of {self.c_timeframe}")
        self.c_candles.append(new_candle)
        if sort:
            self.sort_candles()
        # Update chart start or end if candle falls outside current range
        if self.c_start is not None:
            self.c_start = min(self.c_start, new_candle.c_datetime)
        else:
            self.c_start = new_candle.c_datetime
        if self.c_end is not None:
            self.c_end = max(self.c_end, new_candle.c_datetime)
        else:
            self.c_end = new_candle.c_datetime
        self.review_candles()

    def load_candles(self, show_progress: bool = False):
        """Load candles from central storage based on current attributes."""
        log.info(f"Loading candles for {self.c_symbol.ticker} "
                 f"{self.c_timeframe} ")
        cans = get_candles(
               start_epoch=dt_to_epoch(self.c_start),
               end_epoch=dt_to_epoch(self.c_end),
               timeframe=self.c_timeframe,
               symbol=self.c_symbol.ticker,
               )
        self.c_candles = []
        log.info("Getting events for market hours filtering...")
        events = get_events(symbol=self.c_symbol.ticker,
                            categories=["Closed"],
                            )
        log.info("Filtering candles for market hours and events...")
        if self.c_timeframe in ["e1d", "e1w", "e1mo", "e1y"]:
            # Aggregate labels are display dates, not session-open timestamps.
            candle_keys = [
                canonical_session_key(candle.c_datetime, self.c_timeframe)
                for candle in cans
            ]
            if self.c_timeframe in {"e1mo", "e1y"}:
                # A holiday may close the calendar boundary while later source
                # minutes make this calendar candle valid.
                open_keys = {
                    candle_key
                    for candle_key in candle_keys
                    if expected_candle_datetimes(
                        start_dt=candle_key,
                        end_dt=candle_key,
                        timeframe=self.c_timeframe,
                        symbol=self.c_symbol,
                        events=events,
                    )
                }
            else:
                open_keys = set(self.c_symbol.filter_open_datetimes(
                    target_dts=candle_keys,
                    trading_hours=self.c_trading_hours,
                    events=events,
                    start_dt=min(candle_keys, default=self.c_start),
                    end_dt=self.c_end,
                ))
            # Preserve raw storage labels after filtering by canonical keys.
            self.c_candles = [
                candle for candle, candle_key in zip(cans, candle_keys)
                if candle_key in open_keys
            ]
        else:
            self.c_candles = self.c_symbol.filter_open_candles(
                candles=cans,
                trading_hours=self.c_trading_hours,
                events=events,
                start_dt=self.c_start,
                end_dt=self.c_end,
                show_progress=show_progress,
                progress_desc="Candles filtered for market hours",
            )

        log.info("Sorting candles")
        self.sort_candles()
        log.info("Reviewing candles")
        self.review_candles()
        log.info("Finished loading candles into Chart")

    def review_candles(self):
        """Update candle summary attributes and return a summary dict."""
        if len(self.c_candles) > 0:
            self.candles_count = len(self.c_candles)
            self.earliest_candle = dt_as_str(self.c_candles[0].c_datetime)
            self.latest_candle = dt_as_str(self.c_candles[-1].c_datetime)
        else:
            self.candles_count = 0
            self.earliest_candle = None
            self.latest_candle = None

        return {"candles_count": self.candles_count,
                "earliest_candle": self.earliest_candle,
                "latest_candle": self.latest_candle,
                }

    def restrict_dates(self, new_start_dt: str, new_end_dt: str):
        """Reduce the Chart's date range and remove out-of-bounds Candles.
        """
        os = dt_as_dt(self.c_start)
        oe = dt_as_dt(self.c_end)
        ns = dt_as_dt(new_start_dt)
        ne = dt_as_dt(new_end_dt)
        ns_epoch = dt_to_epoch(new_start_dt)
        ne_epoch = dt_to_epoch(new_end_dt)
        # Ensure new dates don't expand the daterange, they should only reduce
        # or keep unchanged
        if ns < os:
            raise ValueError(f"new_start_dt {new_start_dt} cannot be earlier "
                             f"than the current self.c_start {self.c_start}")
        if ne > oe:
            raise ValueError(f"new_end_dt {new_end_dt} cannot be later "
                             f"than the current self.c_end {self.c_end}")
        # Update Chart dates
        self.c_start = new_start_dt
        self.c_end = new_end_dt
        # Remove any candles outside of the new range by rebuilding the list
        # with only candles that fall in the new range using epoch comparison
        self.c_candles = [c for c in self.c_candles
                          if ns_epoch <= c.c_epoch <= ne_epoch
                          ]
        self.review_candles()


class Event():
    """Classify notable time periods for correlation or exclusion in analysis.

    May include holiday closures, FOMC meetings, or any other substantial
    occurrences that have immediate market impact.  category is context
    dependent and user defined.  The combination of start_dt + category
    is used to prevent duplicate events in storage.
    """

    def __init__(self,
                 start_dt,
                 end_dt,
                 symbol,
                 category: str,
                 tags: list = None,
                 notes: str = "",
                 name: str = DEFAULT_OBJ_NAME,
                 ):
        self.start_dt = dt_as_str(start_dt)
        self.end_dt = dt_as_str(end_dt)
        if isinstance(symbol, Symbol):
            self.symbol = symbol
        else:
            self.symbol = get_symbol_by_ticker(ticker=symbol)
        self.category = category
        self.tags = normalize_list_of_strings(tags, "Event.tags")
        self.notes = notes
        self.start_epoch = dt_to_epoch(self.start_dt)
        self.end_epoch = dt_to_epoch(self.end_dt)
        self.name = name

    def to_json(self):
        """Return a JSON representation with custom types normalized.

        Converts datetime and other non-serializable types to
        strings for portability.
        """
        working = deepcopy(self.__dict__)
        working["symbol"] = working["symbol"].ticker

        return json.dumps(working)

    def to_clean_dict(self):
        """Converts to JSON string then back to a python dict.

        This helps to normalize types (I'm looking at YOU datetime) while
        ensuring a portable python data structure
        """
        return json.loads(self.to_json())

    def __str__(self):
        """Return string representation of this Event."""
        return str(self.to_clean_dict())

    def __repr__(self):
        """Return string representation of this Event."""
        return str(self)

    def pretty(self):
        """Return a formatted, indented string representation of this object.
        """
        return json.dumps(self.to_clean_dict(),
                          indent=4,
                          )

    def contains_datetime(self,
                          dt,
                          ):
        """Return True if the given dt falls within this Event's timeframe.
        """
        start = dt_as_dt(self.start_dt)
        end = dt_as_dt(self.end_dt)
        this = dt_as_dt(dt)
        if start <= this <= end:
            return True
        else:
            return False


class Day():
    """Represent a single trading day with ETH and RTH OHLCV data and charts.

    Combines extended (ETH) and regular (RTH) trading hours along with
    charts at various timeframes.
    """

    def __init__(self,
                 d_symbol,
                 d_date,
                 d_charts: list = None,
                 d_open_eth: float = None,
                 d_open_rth: float = None,
                 d_high_eth: float = None,
                 d_high_rth: float = None,
                 d_low_eth: float = None,
                 d_low_rth: float = None,
                 d_close_eth: float = None,
                 d_close_rth: float = None,
                 d_volume_eth: int = None,
                 d_volume_rth: int = None,
                 d_tags: list = None,
                 d_pattern_rth=None,  # brooks style day pattern for future use
                 ):
        eth_start_time = dt.datetime.strptime('2000-01-01 00:00:00',
                                              '%Y-%m-%d %H:%M:%S').time()
        rth_start_time = dt.datetime.strptime('2000-01-01 09:30:00',
                                              '%Y-%m-%d %H:%M:%S').time()
        eth_end_time = dt.datetime.strptime('2000-01-01 23:59:00',
                                            '%Y-%m-%d %H:%M:%S').time()
        # Get rth_close_time dynamically from symbol for the era of d_date
        target_dt = dt.datetime.combine(d_date, dt.time(16, 0, 0))
        era_times = d_symbol.get_times_for_era(d_symbol.get_era(target_dt))
        rth_end_time = era_times["rth_close"]

        # Setup class attributes
        self.d_symbol = d_symbol
        if not isinstance(self.d_symbol, Symbol):
            raise TypeError(f"d_symbol {type(d_symbol)} must be a "
                            "<class dhtypes.Symbol> object")
        self.d_date = d_date
        if not isinstance(self.d_date, dt.date):
            raise TypeError(f"d_date {type(d_date)} must be a"
                            "<class datetime.date> object")
        if d_charts is None:
            self.d_charts = []
        else:
            self.d_charts = d_charts
        for c in d_charts:
            if not isinstance(self.d_symbol, Symbol):
                raise TypeError(f"c {type(c)} must be a "
                                "<class dhtypes.Chart> object")
        self.d_open_eth = d_open_eth
        self.d_open_rth = d_open_rth
        self.d_high_eth = d_high_eth
        self.d_high_rth = d_high_rth
        self.d_low_eth = d_low_eth
        self.d_low_rth = d_low_rth
        self.d_close_eth = d_close_eth
        self.d_close_rth = d_close_rth
        self.d_volume_eth = d_volume_eth
        self.d_volume_rth = d_volume_rth
        if d_tags is None:
            self.d_tags = []
        else:
            self.d_tags = d_tags
        self.d_pattern_rth = d_pattern_rth

        # Combine self.d_date and time boundaries for date-specific boundaries
        self.eth_start = dt.datetime.combine(self.d_date, eth_start_time)
        self.rth_start = dt.datetime.combine(self.d_date, rth_start_time)
        self.eth_end = dt.datetime.combine(self.d_date, eth_end_time)
        self.rth_end = dt.datetime.combine(self.d_date, rth_end_time)

        # Run through the 1m chart to further develop attributes
        self.recalc_from_1m()

    def to_json(self):
        """Return a JSON representation with custom types normalized.

        Converts datetime and other non-serializable types to
        strings for portability.
        """
        return json.dumps(self.__dict__)

    def to_clean_dict(self):
        """Converts to JSON string then back to a python dict.

        This helps to normalize types (I'm looking at YOU datetime) while
        ensuring a portable python data structure
        """
        return json.loads(self.to_json())

    def __str__(self):
        """Return string representation of this Day."""
        return str(self.to_clean_dict())

    def __repr__(self):
        """Return string representation of this Day."""
        return str(self)

    def pretty(self):
        """Return a formatted, indented string representation of this object.
        """
        return json.dumps(self.to_clean_dict(),
                          indent=4,
                          )

    def recalc_from_1m(self):
        """Recalculate OHLCV attributes from the 1m Chart candle data."""
        # Ensure we have a 1m chart or fail out
        base_chart = self.get_chart('1m')
        if base_chart is None:
            sys.exit('No 1m chart found, cannot recalc Day object')
        else:
            for candle in base_chart.c_candles:
                if (candle.c_datetime >= self.rth_start
                        and candle.c_datetime <= self.rth_end):
                    in_rth = True
                else:
                    in_rth = False
                # Daily open
                if candle.c_datetime == self.eth_start:
                    self.d_open_eth = candle.c_open
                if candle.c_datetime == self.rth_start:
                    self.d_open_rth = candle.c_open
                # Daily close
                if candle.c_datetime == self.eth_end:
                    self.d_close_eth = candle.c_close
                if candle.c_datetime == self.rth_end:
                    self.d_close_rth = candle.c_close
                # Daily high
                if self.d_high_eth is None:
                    self.d_high_eth = candle.c_high
                else:
                    self.d_high_eth = max(self.d_high_eth, candle.c_high)
                if in_rth:
                    if self.d_high_rth is None:
                        self.d_high_rth = candle.c_high
                    else:
                        self.d_high_rth = max(self.d_high_rth, candle.c_high)
                # Daily low
                if self.d_low_eth is None:
                    self.d_low_eth = candle.c_low
                else:
                    self.d_low_eth = min(self.d_low_eth, candle.c_low)
                if in_rth:
                    if self.d_low_rth is None:
                        self.d_low_rth = candle.c_low
                    else:
                        self.d_low_rth = min(self.d_low_rth, candle.c_low)
                # Daily volume
                if self.d_volume_eth is None:
                    self.d_volume_eth = candle.c_volume
                else:
                    self.d_volume_eth += candle.c_volume
                if in_rth:
                    if self.d_volume_rth is None:
                        self.d_volume_rth = candle.c_volume
                    else:
                        self.d_volume_rth += candle.c_volume

    def add_chart(self, new_chart):
        """Add a Chart to this Day if no chart with that timeframe exists."""
        if not isinstance(new_chart, Chart):
            raise TypeError(f"new_chart {type(new_chart)} must be a "
                            "<class dhtypes.Chart> object")
        chart_exists = False
        for c in self.d_charts:
            if c.c_timeframe == new_chart.c_timeframe:
                chart_exists = True
        if not chart_exists:
            self.d_charts.append(new_chart)
        else:
            print('Unable to add chart with timeframe '
                  f"{new_chart['c_timeframe']} because a chart already exists"
                  ' using this timeframe.  Use update_chart() to overwrite.')

    def update_chart(self, new_chart):
        """Replace existing Chart with the same timeframe with new_chart."""
        if not isinstance(new_chart, Chart):
            raise TypeError(f"new_chart {type(new_chart)} must be a "
                            "<class dhtypes.Chart> object")
        to_remove = []
        for c in self.d_charts:
            if c.c_timeframe == new_chart.c_timeframe:
                to_remove.append(self.d_charts.index(c))
        to_remove.sort(reverse=True)
        for i in to_remove:
            self.d_charts.pop(i)
        self.d_charts.append(new_chart)
        if new_chart.c_timeframe == '1m':
            self.recalc_from_1m()

    def get_chart(self, timeframe: str):
        """Return the Chart matching the given timeframe, or None."""
        for c in self.d_charts:
            if c.c_timeframe == timeframe:
                return c
        return None


class IndicatorDataPoint():
    """Simple class to handle time series datapoints for indicators.

    I might swap this out for an even more generic TSDataPoint or similar
    if I find more uses for time series beyond this.
    """

    _EQ_FIELDS: frozenset = frozenset({
        "dt", "value", "ind_id", "epoch", "name"
    })
    _EQ_EXCLUDE: frozenset = frozenset({})

    def __init__(self,
                 dt: str,
                 value: float,
                 ind_id: str,
                 epoch: int = None,
                 name: str = DEFAULT_OBJ_NAME,
                 ):
        self.dt = dt_as_str(dt)
        self.value = value
        self.ind_id = ind_id
        if epoch is None:
            self.epoch = dt_to_epoch(dt)
        else:
            self.epoch = epoch
        self.name = name

    def to_json(self):
        """Return a JSON representation with custom types normalized.

        Converts datetime and other non-serializable types to
        strings for portability.
        """
        return json.dumps(self.__dict__)

    def to_clean_dict(self):
        """Converts to JSON string then back to a python dict.

        This helps to normalize types (I'm looking at YOU datetime) while
        ensuring a portable python data structure
        """
        return json.loads(self.to_json())

    def __str__(self):
        """Return a string representation of this datapoint."""
        return str(self.to_clean_dict())

    def __repr__(self):
        """Return the canonical string representation of this datapoint."""
        return str(self)

    def pretty(self):
        """Return a formatted, indented string representation of this object.
        """
        return json.dumps(self.to_clean_dict(),
                          indent=4,
                          )

    def __eq__(self, other):
        """Return True if this datapoint equals the other datapoint."""
        # Testing isinstance fails due to namespace differences when running
        # this as a script and it's a rabbithole to fix.  Since other types
        # are very unlikely to have these same attributes it's reasonably safe
        # to just treat any non-Exception result with matching values as good.
        # For example it gets an Exception when comparing to an empty list
        # which is returned from storage when there is no matching datapoint.
        try:
            return all(
                getattr(self, f) == getattr(other, f)
                for f in self._EQ_FIELDS
            )
        except Exception:
            return False

    def __ne__(self, other):
        """Return True if this datapoint does not equal other."""
        return not self.__eq__(other)


class Indicator():
    """Base class for technical indicators such as SMA and EMA.

    Names should be short and simple abbreviations used in tagging and
    storage, e.g. sma, hod, vwap.  This class is not intended to be used
    directly; use its subclasses which provide indicator type-specific
    logic.
    """

    _EQ_FIELDS: frozenset = frozenset({
        "name", "description", "timeframe",
        "trading_hours", "symbol", "calc_version",
        "calc_details", "start_dt", "end_dt",
        "ind_id", "candle_chart", "datapoints",
        # Subclass-specific fields; compared via sub_eq()
        "parameters",
        "class_name",   # type tag, not business identity
    })
    _EQ_EXCLUDE: frozenset = frozenset({
        "autoload_chart",  # config flag
    })

    def __init__(self,
                 name: str,
                 description: str,
                 timeframe: str,
                 trading_hours: str,
                 symbol,
                 calc_version: str,
                 calc_details: str,
                 start_dt=bot(),
                 end_dt=None,
                 ind_id=None,
                 autoload_chart=True,
                 candle_chart=None,
                 datapoints: list = None,
                 parameters={},
                 ):
        self.name = name
        self.description = description
        if not valid_timeframe(timeframe):
            raise ValueError(f"{timeframe} not valid for timeframe")
        self.timeframe = timeframe
        if not valid_trading_hours(trading_hours):
            raise ValueError(f"{trading_hours} not valid for trading_hours")
        self.trading_hours = trading_hours
        if isinstance(symbol, str):
            self.symbol = get_symbol_by_ticker(ticker=symbol)
        else:
            self.symbol = symbol
        self.calc_version = calc_version
        self.calc_details = calc_details
        self.start_dt = start_dt
        self.end_dt = end_dt
        if self.end_dt is None:
            self.end_dt = dt_as_str(dt.datetime.now())
        if datapoints is None:
            self.datapoints = []
        else:
            self.datapoints = datapoints
        self.parameters = parameters
        if ind_id is None:
            self.ind_id = (f"{self.symbol.ticker}_{self.trading_hours}_"
                           f"{self.timeframe}_{self.name}")
        else:
            self.ind_id = ind_id
        self.class_name = "Indicator"
        self.autoload_chart = autoload_chart
        self.candle_chart = candle_chart
        if self.candle_chart is None and self.autoload_chart:
            self.load_underlying_chart()
        self.sort_datapoints()

    def __eq__(self, other):
        """Return True if all indicator attributes and datapoints match."""
        # Guard: if other is not the same type (e.g. it is None or a list),
        # return NotImplemented so Python can try the comparison the other
        # way around.  If both sides give up, Python returns False safely.
        if not isinstance(other, Indicator):
            return NotImplemented
        return (
            all(
                getattr(self, f) == getattr(other, f)
                for f in self._EQ_FIELDS
            )
            and self.sub_eq(other)
        )

    def __ne__(self, other):
        """Return True if any indicator attribute or datapoint differs."""
        return not self.__eq__(other)

    def sub_eq(self, other):
        """Placeholder for subclasses to add extra __eq__ comparison logic.

        Any comparison of parameters should be done here as they are
        subclass specific.
        """
        return self.parameters == other.parameters

    def to_json(self,
                suppress_datapoints: bool = True,
                suppress_chart_candles: bool = True,
                ):
        """Return a JSON representation with custom types normalized.

        Converts datetime and other non-serializable types to
        strings for portability.
        """
        working = deepcopy(self.__dict__)
        working["candle_chart"] = working["candle_chart"].to_clean_dict(
                suppress_candles=suppress_chart_candles,
                )
        if suppress_datapoints:
            num = len(self.datapoints)
            clean_dps = [f"{num} Datapoints suppressed for output sanity"]
        else:
            clean_dps = []
            for d in working["datapoints"]:
                clean_dps.append(d.to_clean_dict())
        working["datapoints"] = clean_dps
        working["symbol"] = working["symbol"].ticker

        return json.dumps(working)

    def to_clean_dict(self,
                      suppress_datapoints: bool = True,
                      suppress_chart_candles: bool = True,
                      ):
        """Converts to JSON string then back to a python dict.

        This helps to normalize types (I'm looking at YOU datetime) while
        ensuring a portable python data structure
        """
        return json.loads(self.to_json(
                          suppress_datapoints=suppress_datapoints,
                          suppress_chart_candles=suppress_chart_candles,
                          ))

    def pretty(self,
               suppress_datapoints: bool = True,
               suppress_chart_candles: bool = True,
               ):
        """Return a formatted, indented string representation of this object.

        Optionally suppress_datapoints to reduce output size when not needed.
        """
        working = self.to_clean_dict(
                suppress_datapoints=suppress_datapoints,
                suppress_chart_candles=suppress_chart_candles,
                )

        return json.dumps(working,
                          indent=4,
                          )

    def __str__(self):
        """Return a string representation of this indicator."""
        return str(self.get_info())

    def __repr__(self):
        """Return the canonical string representation of this indicator."""
        return str(self)

    def get_info(self,
                 pretty: bool = False,
                 ):
        """Provide a basic overview of this object."""
        output = {"ind_id": self.ind_id,
                  "name": self.name,
                  "description": self.description,
                  "timeframe": self.timeframe,
                  "trading_hours": self.trading_hours,
                  "symbol": self.symbol.ticker,
                  "calc_version": self.calc_version,
                  "calc_details": self.calc_details,
                  "start_dt": self.start_dt,
                  "end_dt": self.end_dt,
                  "parameters": self.parameters,
                  "datapoints_count": len(self.datapoints)
                  }
        if pretty:
            return json.dumps(output,
                              indent=4,
                              )
        else:
            return output

    def load_underlying_chart(self):
        """Load the underlying candle chart from central storage."""
        if self.start_dt is None or self.end_dt is None:
            self.candle_chart = None
        else:
            self.candle_chart = Chart(c_timeframe=self.timeframe,
                                      c_trading_hours=self.trading_hours,
                                      c_symbol=self.symbol,
                                      c_start=self.start_dt,
                                      c_end=self.end_dt,
                                      autoload=True,
                                      )
        return self.candle_chart

    def load_datapoints(self):
        """Load datapoints from storage by ind_id, start_dt, and end_dt.
        """
        self.datapoints = get_indicator_datapoints(ind_id=self.ind_id,
                                                   earliest_dt=self.start_dt,
                                                   latest_dt=self.end_dt)
        self.sort_datapoints()

    def sort_datapoints(self):
        """Sort attached datapoints in chronological order."""
        if len(self.datapoints) == 0:
            return False
        self.datapoints.sort(key=lambda dp: dp.epoch)

    def datapoint_indexes_by_epoch(self):
        """Return a dict mapping each datapoint's epoch to its list index."""
        result = {}
        for i, dp in enumerate(self.datapoints):
            result[dp.epoch] = i
        return result

    def datapoint_indexes_by_candle_start(self):
        """Return a dict mapping canonical candle starts to list indexes.

        Higher-timeframe datapoints retain calendar storage labels, so their
        canonical session keys are used here. Intraday datapoint timestamps
        already represent their candle starts.

        Raises:
            ValueError: If multiple datapoints share a candle-start key.
        """
        higher_timeframes = {"e1d", "e1w", "e1mo", "e1y"}
        result = {}
        for index, datapoint in enumerate(self.datapoints):
            if self.timeframe in higher_timeframes:
                candle_start = canonical_session_key(
                    datapoint.dt,
                    self.timeframe,
                )
            else:
                candle_start = this_candle_start(
                    datapoint.dt,
                    self.timeframe,
                )
            if candle_start in result:
                log.critical(
                    "Indicator.datapoint_indexes_by_candle_start: "
                    "duplicate canonical key %s for indicator %s",
                    candle_start,
                    self.ind_id,
                )
                raise ValueError(f"duplicate canonical key: {candle_start}")
            result[candle_start] = index
        return result

    def calculate(self):
        """This method will be specific to each type of indicator.

        It should accept only a list of Candles, sort it, and calculate new
        indicator datapoints from the candles.  Copy and modify this method
        as needed in subclasses.
        """
        if self.candle_chart is None:
            self.load_underlying_chart()
        if not isinstance(self.candle_chart, Chart):
            raise TypeError(f"candle_chart {type(self.candle_chart)} must be a"
                            " <class dhtypes.Chart> object")
        self.candle_chart.sort_candles()

        # Subclass specific functionality starts here

        # The code below is used for testing and demonstration only as this
        # class is not meant to be used directly.  You should create a
        # subclass and rewrite this method based on the specific needs of
        # your target indicator.
        log_say("Parent class calculations are for testing purposes only")
        # For demo purposes, let's calculate the high of the day
        self.datapoints = []
        hod = 0
        prev_day = dt_as_dt("1900-01-01 00:00:00").date()
        for c in self.candle_chart.c_candles:
            today = dt_as_dt(c.c_datetime).date()
            # Reset HOD for first candle of a new day
            if today > prev_day:
                prev_day = today
                hod = c.c_high
            else:
                hod = max(hod, c.c_high)
            self.datapoints.append(IndicatorDataPoint(dt=c.c_datetime,
                                                      value=hod,
                                                      ind_id=self.ind_id,
                                                      name=self.name,
                                                      ))
        self.sort_datapoints()

        return True

    def get_datapoint(self,
                      dt,
                      offset: int = 0,
                      ):
        """Return a datapoint for a timestamp in this indicator's period.

        Because this is typically based on candle close, we often want the
        previous datapoint from the candle we are working through in a
        backtest so offset is allowed to go back or forward in the list by
        the provided value.  Wrapper methods assist with the most common
        previous and next requests.

        Intraday indicators match their raw datapoint timestamp directly.
        Higher-timeframe ETH indicators (e1d, e1w, e1mo, and e1y) instead
        match a canonical session key. Their raw datapoint timestamp is a
        chart label such as daily midnight or weekly Monday midnight, while the
        canonical session key is the associated 18:00 session boundary.

        Args:
            dt: A timestamp within the requested indicator period.
            offset: Number of chronological datapoints to move after lookup.

        Returns:
            The matched datapoint adjusted by offset, or None when absent.

        Raises:
            ValueError: If multiple datapoints share one canonical
            higher-timeframe session key, or offset moves before the first
            datapoint.
        """
        # Normalize the request to its candle/session boundary first.
        can_dt = this_candle_start(dt=dt, timeframe=self.timeframe)
        higher_timeframes = {"e1d", "e1w", "e1mo", "e1y"}
        # Higher-timeframe labels must be normalized before comparison;
        # intraday labels already represent their actual candle start.
        matching_indexes = [
            index
            for index, datapoint in enumerate(self.datapoints)
            if (
                canonical_session_key(
                    datapoint.dt,
                    self.timeframe,
                ) == can_dt
                if self.timeframe in higher_timeframes
                else dt_as_dt(datapoint.dt) == dt_as_dt(can_dt)
            )
        ]
        # A canonical key must identify exactly one aggregate datapoint.
        if len(matching_indexes) > 1:
            log.critical(
                "Indicator.get_datapoint: duplicate canonical key %s for "
                "indicator %s",
                can_dt,
                self.ind_id,
            )
            raise ValueError(f"duplicate canonical key: {can_dt}")
        index = matching_indexes[0] if matching_indexes else None
        if index is None:
            # If no datapoint was found, confirm that the market was closed
            # before returning None.  If it was open, raise an error.
            events = get_events(
                symbol=self.symbol,
                categories=["Closed"],
            )
            if self.symbol.market_is_open(
                    trading_hours=self.trading_hours,
                    target_dt=dt,
                    events=events,
                    ):
                log.critical(
                    "Indicator.get_datapoint: no datapoint for open "
                    "session key %s for indicator %s",
                    can_dt,
                    self.ind_id,
                )
                raise ValueError(f"no datapoint for open session: {can_dt}")
            return None
        index += offset
        if index < 0:
            raise ValueError(f"index cannot be < 0, we got {index}.  "
                             "Something has gone terribly awry!",
                             )

        return self.datapoints[index]

    def next_datapoint(self,
                       dt,
                       ):
        """Wrapper for get_datapoint."""
        return self.get_datapoint(dt=dt, offset=1)

    def prev_datapoint(self,
                       dt,
                       ):
        """Wrapper for get_datapoint."""
        return self.get_datapoint(dt=dt, offset=-1)


class IndicatorSMA(Indicator):
    """Subclass of Indicator() specifically used for simple moving avg.

    Requires 'length' (int) in parameters. Optionally accepts 'method'
    (default: 'close') to specify which candle value to average.
    """

    def __init__(self,
                 description,
                 timeframe,
                 trading_hours,
                 symbol,
                 calc_version,
                 calc_details,
                 start_dt=bot(),
                 end_dt=None,
                 ind_id=None,
                 autoload_chart=True,
                 candle_chart=None,
                 name="SMA",
                 datapoints=None,
                 parameters={},
                 ):
        super().__init__(name=name,
                         description=description,
                         timeframe=timeframe,
                         trading_hours=trading_hours,
                         symbol=symbol,
                         calc_version=calc_version,
                         calc_details=calc_details,
                         start_dt=start_dt,
                         end_dt=end_dt,
                         ind_id=ind_id,
                         autoload_chart=autoload_chart,
                         candle_chart=candle_chart,
                         datapoints=datapoints,
                         parameters=parameters,
                         )
        # Confirm that parameters includes the subclass specific arguments
        # needed for this type of indicator
        # For simple SMA we just need a length and a method/value to use
        if "length" in parameters.keys():
            self.length = int(parameters["length"])
        else:
            raise ValueError("Must provide length in parameters")
        if "method" in parameters.keys():
            self.method = parameters["method"]
        else:
            self.method = "close"
        supported_methods = ["close"]
        if not parameters["method"] in supported_methods:
            raise TypeError(f"Method {parameters['method']} not supported, "
                            f"must be one of: f{supported_methods}"
                            )
        # Ensure ind_id has all optional parameters needed for this subclass
        # These may already be appended if this was retrieved from storage
        ind_id_suffix = f"_{self.method}_l{str(self.length)}"
        if ind_id_suffix not in self.ind_id:
            self.ind_id += ind_id_suffix
        self.class_name = "IndicatorSMA"

    def calculate(self):
        """Calculate a simple moving average over time.

        Defaults to using the 'close' value of each candle.
        """
        if self.candle_chart is None:
            self.load_underlying_chart()
        if not isinstance(self.candle_chart, Chart):
            raise TypeError(f"candle_chart {type(self.candle_chart)} must be a"
                            " <class dhtypes.Chart> object")
        self.candle_chart.sort_candles()

        # Subclass specific functionality starts here
        self.datapoints = []
        counter = 0
        # Build a working list of the same length as our SMA
        values = []
        while counter < self.length:
            values.append(0)
            counter += 1
        counter = 0
        # Work through candles, updating/calcing from the working list
        for c in self.candle_chart.c_candles:
            # Drop the oldest value and add the current to the end of the list
            values = values[1:]
            if self.method == "close":
                values.append(c.c_close)
            else:
                raise ValueError(f"Unsupported method: {self.method}")
            # Once enough candles are in the working list, calc the datapoint
            if counter >= (self.length - 1):
                dp = IndicatorDataPoint(dt=dt_as_str(c.c_datetime),
                                        value=round(fmean(values), 2),
                                        ind_id=self.ind_id,
                                        name=self.name,
                                        )
                self.datapoints.append(dp)
            counter += 1

        return True


class IndicatorEMA(Indicator):
    """Subclass of Indicator() used for exponential moving averages.

    Requires a length, method (default: close) and smoothing (default: 2).
    The first 4*length calculated values will not be kept as the early part
    of the calculation has to start with a simple average and does not
    reach true EMA values until it has substantial history to effectively
    factor out the initial non-EMA baseline. Spot testing found roughly 4
    times the length is when accuracy reaches +/- $0.01 vs the same
    timestamp datapoints when the series is started at a much earlier point
    in time.
    """

    def __init__(self,
                 description,
                 timeframe,
                 trading_hours,
                 symbol,
                 calc_version,
                 calc_details,
                 start_dt=bot(),
                 end_dt=None,
                 ind_id=None,
                 autoload_chart=True,
                 candle_chart=None,
                 name="EMA",
                 datapoints=None,
                 parameters={},
                 ):
        super().__init__(name=name,
                         description=description,
                         timeframe=timeframe,
                         trading_hours=trading_hours,
                         symbol=symbol,
                         calc_version=calc_version,
                         calc_details=calc_details,
                         start_dt=start_dt,
                         end_dt=end_dt,
                         ind_id=ind_id,
                         autoload_chart=autoload_chart,
                         candle_chart=candle_chart,
                         datapoints=datapoints,
                         parameters=parameters,
                         )
        # Confirm that parameters includes the subclass specific arguments
        # needed for this type of indicator
        # For EMA we just need a length, method, and smoothing factor
        if "length" in parameters.keys():
            self.length = int(parameters["length"])
        else:
            raise ValueError("Must provide length in parameters")
        if "method" in parameters.keys():
            self.method = parameters["method"]
        else:
            self.method = "close"
        supported_methods = ["close"]
        if self.method not in supported_methods:
            raise TypeError(f"self.method {self.method} not supported, "
                            f"must be one of: f{supported_methods}"
                            )
        if "smoothing" in parameters.keys():
            self.smoothing = int(parameters["smoothing"])
        else:
            self.smoothing = 2
        # Ensure ind_id has all optional parameters needed for this subclass
        # These may already be appended if this was retrieved from storage
        ind_id_suffix = (f"_{self.method}_l{str(self.length)}"
                         f"_s{str(self.smoothing)}")
        if ind_id_suffix not in self.ind_id:
            self.ind_id += ind_id_suffix
        self.class_name = "IndicatorEMA"

    def calculate(self):
        """Calculate an exponential simple moving average over time.

        Defaults to using the 'close' value of each candle and a smoothing
        factor of 2.
        """
        if self.candle_chart is None:
            self.load_underlying_chart()
        if not isinstance(self.candle_chart, Chart):
            raise TypeError(f"candle_chart {type(self.candle_chart)} must be a"
                            " <class dhtypes.Chart> object")
        self.candle_chart.sort_candles()
        # Subclass specific functionality starts here
        self.datapoints = []
        counter = 0
        # Build an initial SMA to use on the first EMA datapoint
        starting_values = []
        counter = 0
        min_cans = self.length * 4
        # Work through candles, updating/calcing from the working list
        for c in self.candle_chart.c_candles:
            # Until we reach length only build list of the initial candles
            # which will be averaged to fudge a "prior_ema" for the first calc
            if counter < self.length:
                if self.method == "close":
                    starting_values.append(c.c_close)
                counter += 1
            else:
                # Use the initial simple average for the first prior_ema
                # After this we'll always have a prior_ema from the prev calc
                if counter == self.length:
                    prior_ema = round(fmean(starting_values), 2)
                if self.method == "close":
                    v = c.c_close
                s = self.smoothing
                ln = self.length + 1
                p = prior_ema
                # Calculate
                # ref: https://www.investopedia.com/terms/e/ema.asp
                this_ema = (v * (s / ln)) + (p * (1 - (s / ln)))
                # Only keep/ store once we reach the minimum needed to ensure
                # accurate values.  See docstring for details.
                if counter >= min_cans:
                    dp = IndicatorDataPoint(dt=dt_as_str(c.c_datetime),
                                            value=round(this_ema, 2),
                                            ind_id=self.ind_id,
                                            name=self.name,
                                            )
                    self.datapoints.append(dp)
                # Update vars for next candle
                prior_ema = this_ema
                counter += 1


class IndicatorRSI(Indicator):
    """Subclass of Indicator() used for relative strength index.

    Parameters:
        - period: Number of candles in the averaging window
                  (default: 14).
        - method: Candle value to use (default: close).
        - smoothing: Averaging mode for gains/losses:
                    wilder (default), simple, exponential.
    """

    def __init__(self,
                 description,
                 timeframe,
                 trading_hours,
                 symbol,
                 calc_version,
                 calc_details,
                 start_dt=bot(),
                 end_dt=None,
                 ind_id=None,
                 autoload_chart=True,
                 candle_chart=None,
                 name="RSI",
                 datapoints=None,
                 parameters={},
                 ):
        super().__init__(name=name,
                         description=description,
                         timeframe=timeframe,
                         trading_hours=trading_hours,
                         symbol=symbol,
                         calc_version=calc_version,
                         calc_details=calc_details,
                         start_dt=start_dt,
                         end_dt=end_dt,
                         ind_id=ind_id,
                         autoload_chart=autoload_chart,
                         candle_chart=candle_chart,
                         datapoints=datapoints,
                         parameters=parameters,
                         )
        self.period = int(parameters.get("period", 14))
        if self.period <= 0:
            raise ValueError("period must be a positive integer")

        self.method = parameters.get("method", "close")
        supported_methods = ["close"]
        if self.method not in supported_methods:
            raise TypeError(f"self.method {self.method} not supported, "
                            f"must be one of: {supported_methods}"
                            )

        self.smoothing = parameters.get("smoothing", "wilder")
        supported_smoothing = ["wilder", "simple", "exponential"]
        if self.smoothing not in supported_smoothing:
            raise TypeError(
                f"self.smoothing {self.smoothing} not supported, "
                f"must be one of: {supported_smoothing}"
            )

        ind_id_suffix = (f"_{self.method}_p{str(self.period)}"
                         f"_s{self.smoothing}")
        if ind_id_suffix not in self.ind_id:
            self.ind_id += ind_id_suffix
        self.class_name = "IndicatorRSI"

    def _calc_rsi(self,
                  avg_gain: float,
                  avg_loss: float,
                  ) -> float:
        """Return RSI for the given average gain/loss pair."""
        if avg_loss == 0 and avg_gain == 0:
            return 50.0
        if avg_loss == 0:
            return 100.0
        if avg_gain == 0:
            return 0.0
        rs = avg_gain / avg_loss
        return 100.0 - (100.0 / (1.0 + rs))

    def calculate(self):
        """Calculate relative strength index over time.

        Defaults to close values, period=14, and Wilder smoothing.
        """
        if self.candle_chart is None:
            self.load_underlying_chart()
        if not isinstance(self.candle_chart, Chart):
            raise TypeError(f"candle_chart {type(self.candle_chart)} must be "
                            "a <class dhtypes.Chart> object")
        self.candle_chart.sort_candles()

        self.datapoints = []
        closes = []
        for c in self.candle_chart.c_candles:
            if self.method == "close":
                closes.append(c.c_close)

        if len(closes) <= self.period:
            return True

        deltas = []
        for i in range(1, len(closes)):
            deltas.append(closes[i] - closes[i - 1])

        gains = [max(d, 0.0) for d in deltas]
        losses = [max(-d, 0.0) for d in deltas]

        avg_gain = fmean(gains[:self.period])
        avg_loss = fmean(losses[:self.period])

        first_candle = self.candle_chart.c_candles[self.period]
        first_rsi = self._calc_rsi(avg_gain, avg_loss)
        self.datapoints.append(
            IndicatorDataPoint(dt=dt_as_str(first_candle.c_datetime),
                               value=round(first_rsi, 2),
                               ind_id=self.ind_id,
                               name=self.name,
                               )
        )

        if self.smoothing == "simple":
            for idx in range(self.period + 1, len(closes)):
                start = idx - self.period
                end = idx
                avg_gain = fmean(gains[start:end])
                avg_loss = fmean(losses[start:end])
                rsi = self._calc_rsi(avg_gain, avg_loss)
                c = self.candle_chart.c_candles[idx]
                self.datapoints.append(
                    IndicatorDataPoint(dt=dt_as_str(c.c_datetime),
                                       value=round(rsi, 2),
                                       ind_id=self.ind_id,
                                       name=self.name,
                                       )
                )
            return True

        if self.smoothing == "wilder":
            alpha = 1 / self.period
        else:
            alpha = 2 / (self.period + 1)

        for idx in range(self.period, len(deltas)):
            gain = gains[idx]
            loss = losses[idx]
            avg_gain = (gain * alpha) + (avg_gain * (1 - alpha))
            avg_loss = (loss * alpha) + (avg_loss * (1 - alpha))
            rsi = self._calc_rsi(avg_gain, avg_loss)
            c = self.candle_chart.c_candles[idx + 1]
            self.datapoints.append(
                IndicatorDataPoint(dt=dt_as_str(c.c_datetime),
                                   value=round(rsi, 2),
                                   ind_id=self.ind_id,
                                   name=self.name,
                                   )
            )

        return True


class IndicatorDerived(Indicator, ABC):
    """Base class for indicators calculated from another indicator series."""

    def __init__(self,
                 description,
                 timeframe,
                 trading_hours,
                 symbol,
                 calc_version,
                 calc_details,
                 name,
                 start_dt=bot(),
                 end_dt=None,
                 ind_id=None,
                 autoload_chart=False,
                 candle_chart=None,
                 datapoints=None,
                 parameters={},
                 ):
        super().__init__(name=name,
                         description=description,
                         timeframe=timeframe,
                         trading_hours=trading_hours,
                         symbol=symbol,
                         calc_version=calc_version,
                         calc_details=calc_details,
                         start_dt=start_dt,
                         end_dt=end_dt,
                         ind_id=ind_id,
                         autoload_chart=autoload_chart,
                         candle_chart=candle_chart,
                         datapoints=datapoints,
                         parameters=parameters,
                         )
        self.class_name = "IndicatorDerived"
        if "source_ind_id" not in parameters:
            log.critical("IndicatorDerived.__init__: missing source_ind_id")
            raise ValueError("Must provide source_ind_id in parameters")
        self.source_ind_id = parameters["source_ind_id"]
        if not isinstance(self.source_ind_id, str) or not self.source_ind_id:
            log.critical("IndicatorDerived.__init__: invalid source_ind_id=%r",
                         self.source_ind_id)
            raise ValueError("source_ind_id must be a non-empty string")
        self.source_indicator = get_indicator(
            ind_id=self.source_ind_id,
            autoload_chart=False,
            autoload_datapoints=False,
        )
        if self.source_indicator is None:
            log.critical("IndicatorDerived.__init__: source not found in "
                         "storage source_ind_id=%r", self.source_ind_id)
            raise ValueError("source_ind_id was not found in storage")

    @abstractmethod
    def calculate(self):
        """Calculate datapoints from the configured source indicator.

        IndicatorDerived supplies shared source retrieval, validation, and
        serialization, but cannot define a calculation because each derived
        indicator applies a different transformation.  The abstractmethod
        decorator prevents this base class, or a subclass without its own
        calculation, from being instantiated or persisted as a usable
        indicator.
        """
        log.critical("IndicatorDerived.calculate called on abstract base")
        raise NotImplementedError("Concrete derived indicators must calculate")

    def to_json(self,
                suppress_datapoints: bool = True,
                suppress_chart_candles: bool = True,
                ):
        """Serialize durable lineage while omitting the live source object."""
        working = self.__dict__.copy()
        # Do not include the live source_indicator object in the JSON output
        working.pop("source_indicator")
        working = deepcopy(working)
        if working["candle_chart"] is not None:
            working["candle_chart"] = working["candle_chart"].to_clean_dict(
                suppress_candles=suppress_chart_candles,
            )
        if suppress_datapoints:
            count = len(self.datapoints)
            working["datapoints"] = [
                f"{count} Datapoints suppressed for output sanity"
            ]
        else:
            working["datapoints"] = [
                datapoint.to_clean_dict()
                for datapoint in self.datapoints
            ]
        working["symbol"] = working["symbol"].ticker
        return json.dumps(working)

    def _source_datapoints(self):
        """Return compatible, chronological datapoints from the source."""
        source = self.source_indicator
        if source.ind_id != self.source_ind_id:
            log.critical("IndicatorDerived._source_datapoints: source "
                         "ind_id=%r expected=%r", source.ind_id,
                         self.source_ind_id)
            raise ValueError("source_indicator ind_id does not match")
        if (source.symbol.ticker != self.symbol.ticker or
                source.timeframe != self.timeframe or
                source.trading_hours != self.trading_hours):
            log.critical("IndicatorDerived._source_datapoints: incompatible "
                         "source_ind_id=%r", self.source_ind_id)
            raise ValueError("source_indicator market settings do not match")
        if len(source.datapoints) == 0:
            source.load_datapoints()
        if len(source.datapoints) == 0:
            log.critical("IndicatorDerived._source_datapoints: no datapoints "
                         "for source_ind_id=%r", self.source_ind_id)
            raise ValueError("source_indicator has no datapoints")
        return sorted(source.datapoints, key=lambda datapoint: datapoint.epoch)


class IndicatorDerivedSMA(IndicatorDerived):
    """Simple moving average calculated from another indicator's values."""

    def __init__(self,
                 description,
                 timeframe,
                 trading_hours,
                 symbol,
                 calc_version,
                 calc_details,
                 start_dt=bot(),
                 end_dt=None,
                 ind_id=None,
                 autoload_chart=False,
                 candle_chart=None,
                 name="DerivedSMA",
                 datapoints=None,
                 parameters={},
                 ):
        super().__init__(description=description,
                         timeframe=timeframe,
                         trading_hours=trading_hours,
                         symbol=symbol,
                         calc_version=calc_version,
                         calc_details=calc_details,
                         start_dt=start_dt,
                         end_dt=end_dt,
                         ind_id=ind_id,
                         autoload_chart=autoload_chart,
                         candle_chart=candle_chart,
                         name=name,
                         datapoints=datapoints,
                         parameters=parameters,
                         )
        if "length" not in parameters:
            log.critical("IndicatorDerivedSMA.__init__: missing length")
            raise ValueError("Must provide length in parameters")
        self.length = int(parameters["length"])
        if self.length <= 0:
            log.critical("IndicatorDerivedSMA.__init__: invalid length=%r",
                         self.length)
            raise ValueError("length must be a positive integer")
        source_suffix = self.source_ind_id.split("_", 3)[-1]
        ind_id_suffix = f"_DerivedSMA{self.length}_{source_suffix}"
        prefix = (f"{self.symbol.ticker}_{self.trading_hours}_"
                  f"{self.timeframe}")
        if self.ind_id == prefix + "_" + self.name:
            self.ind_id = prefix + ind_id_suffix
        self.class_name = "IndicatorDerivedSMA"

    def calculate(self):
        """Calculate SMA values from the supplied source indicator series."""
        source_datapoints = self._source_datapoints()
        self.datapoints = []
        values = []
        for source_datapoint in source_datapoints:
            values.append(source_datapoint.value)
            if len(values) > self.length:
                values.pop(0)
            if len(values) == self.length:
                self.datapoints.append(
                    IndicatorDataPoint(dt=source_datapoint.dt,
                                       value=round(fmean(values), 2),
                                       ind_id=self.ind_id,
                                       name=self.name,
                                       )
                )
        return True


class Trade():
    """Represents a single trade that could have been made.

    Attributes:
        open_dt (str): datetime trade was initiated
        open_epoch (int): epoch time of open_dt for sorting (autocalculated)
        direction (str): 'long' or 'short'
        timeframe (str): timeframe of the chart the Trade was created from
        trading_hours (str): regular trading hours (rth)
            or extended/globex (eth) of the underlying chart
        entry_price (float): price at which trade was initiated
        close_dt (str): datetime trade was closed
        created_dt (str): datetime this object was created
        high_price (float): highest price seen during trade
        low_price (float): lowest price seen during trade
        exit_price (float): price at which trade was closed
        stop_target (float): Target price at which trade should exit at a loss
        prof_target (float): Target price at which trade should exit at a gain
        stop_ticks (float): number of ticks to reach stop_target from entry,
            primarily used as trade rules identification during analysis
        prof_ticks (float): number of ticks to reach prof_target from entry,
            primarily used as trade rules identification during analysis
        offset_ticks (float): number of ticks away from target price that
            this trade made entry, primarily used as trade rules
            identification during analysis
        symbol (str): ticker being traded
        is_open (bool): True if trade has not yet been closed via .close()
        profitable (bool): True if trade made money
        name (str): Label for identifying groups of similar trades
            such as those run by the same backtester
        version (str): Version of trade (for future use)
        ts_id (str): unique id of associated TradeSeries this was created by
        bt_id (str): unique id of associated Backtest this was created by
        trade_id (str): Stable unique ID, uuid (no hyphens), auto-generated
            at construction.  A stored value may be passed to preserve it.
        trade_id_short (str): Last 8 hex chars of trade_id; use in logs.
        created_epoch (int): Unix timestamp derived from created_dt.
    """

    _EQ_FIELDS: frozenset = frozenset({
        "open_dt", "timeframe", "trading_hours",
        "direction", "entry_price", "high_price",
        "low_price", "stop_target", "prof_target",
        "close_dt", "created_dt", "open_epoch",
        "exit_price", "stop_ticks", "prof_ticks",
        "offset_ticks", "symbol", "is_open",
        "profitable", "name", "version",
        "ts_id", "bt_id", "trade_id",
        # Derived from open_dt via _sync_trade_identity()
        "open_date", "open_time",
        # Derived from close_dt
        "close_date", "close_time",
        # Derived from uniq_id
        "trade_id_short",
        # trade_id and uniq_id are always equal; uniq_id is redundant
        "uniq_id",
        # Derived from created_dt
        "created_epoch",
        # Derived from direction
        "flipper",
        # Derived from timeframe + open_dt
        "first_min_open",
        # Metadata; not currently part of equality
        "tags",
    })
    _EQ_EXCLUDE: frozenset = frozenset({})

    @staticmethod
    def _normalize_ts_id(ts_id):
        """Return normalized ts_id, mapping None/blank to None."""
        if ts_id is None:
            return None
        if not isinstance(ts_id, str):
            raise ValueError("ts_id must be a string or None")
        normalized = ts_id.strip()
        if normalized == "":
            return None
        return normalized

    def _sync_trade_identity(self):
        """Sync identity-derived fields from open_dt and ts_id."""
        if "open_dt" not in self.__dict__:
            return
        expected_open_epoch = dt_to_epoch(self.open_dt)
        object.__setattr__(self, "open_epoch", expected_open_epoch)
        open_as_dt = dt_as_dt(self.open_dt)
        object.__setattr__(self, "open_date", str(open_as_dt.date()))
        object.__setattr__(self, "open_time", str(open_as_dt.time()))

    def __setattr__(self, name, value):
        """Intercept identity field changes to keep derived values in sync."""
        if name == "ts_id":
            value = self._normalize_ts_id(value)

        object.__setattr__(self, name, value)

        if name in {"open_dt", "ts_id"} and not self.__dict__.get(
            "_identity_sync_lock", False
        ):
            self._sync_trade_identity()

    def __init__(self,
                 open_dt: str,
                 direction: str,
                 timeframe: str,
                 trading_hours: str,
                 entry_price: float,
                 close_dt: str = None,
                 created_dt: str = None,
                 open_epoch: int = None,
                 high_price: float = None,
                 low_price: float = None,
                 exit_price: float = None,
                 stop_target: float = None,
                 prof_target: float = None,
                 stop_ticks: int = None,
                 prof_ticks: int = None,
                 offset_ticks: int = 0,
                 symbol="ES",
                 is_open: bool = True,
                 profitable: bool = None,
                 name: str = DEFAULT_OBJ_NAME,
                 version: str = "1.0.0",
                 ts_id: str = None,
                 bt_id: str = None,
                 uniq_id: str = None,
                 trade_id: str = None,
                 tags: list = None,
                 ):
        # Allow attributes to be set without dynamic syncing through init
        object.__setattr__(self, "_identity_sync_lock", True)
        # Passable attributes
        self.open_dt = open_dt
        self.close_dt = close_dt
        if created_dt is None:
            self.created_dt = dt_as_str(dt.datetime.now())
        else:
            self.created_dt = created_dt
        self.created_epoch = dt_to_epoch(self.created_dt)
        if direction in ['long', 'short']:
            self.direction = direction
        else:
            raise ValueError(f"invalid value for direction of {direction} "
                             "received, must be in ['long', 'short'] only."
                             )
        if valid_timeframe(timeframe):
            self.timeframe = timeframe
        if valid_trading_hours(trading_hours):
            self.trading_hours = trading_hours
        self.entry_price = entry_price
        self.stop_target = stop_target
        self.prof_target = prof_target
        if high_price is None:
            self.high_price = entry_price
        else:
            self.high_price = high_price
        if low_price is None:
            self.low_price = entry_price
        else:
            self.low_price = low_price
        self.exit_price = exit_price
        self.stop_ticks = stop_ticks
        self.prof_ticks = prof_ticks
        self.offset_ticks = offset_ticks
        if isinstance(symbol, str):
            self.symbol = get_symbol_by_ticker(ticker=symbol)
        else:
            self.symbol = symbol
        self.is_open = is_open
        self.profitable = profitable
        self.name = name
        self.version = version
        self.ts_id = ts_id
        self.bt_id = bt_id
        self.tags = normalize_list_of_strings(tags, "Trade.tags")

        # Calculated attributes
        if self.direction == "long":
            self.flipper = 1
        elif self.direction == "short":
            self.flipper = -1
        else:
            self.flipper = 0  # If this happens there's a bug somewhere

        # Reenable dynamic syncing and sync identity-derived fields
        object.__setattr__(self, "_identity_sync_lock", False)
        self._sync_trade_identity()

        # Validate open_epoch if explicitly provided. It must match the
        # epoch already computed from open_dt by _sync_trade_identity().
        if open_epoch is not None:
            try:
                parsed_open_epoch = int(open_epoch)
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    "open_epoch must be an integer when provided"
                ) from exc
            if parsed_open_epoch != self.open_epoch:
                raise ValueError(
                    f"open_epoch {parsed_open_epoch} does not match open_dt "
                    f"{self.open_dt}"
                )

        # Assign a stable unique uniq_id.  uniq_id takes precedence;
        # trade_id is accepted as an alias for loading from storage.
        # Neither provided: generate a new uuid.
        self.uniq_id = (
            uniq_id if uniq_id is not None
            else new_uuid()
        )
        self.trade_id = trade_id if trade_id is not None else self.uniq_id
        if self.trade_id != self.uniq_id:
            raise ValueError(
                "trade_id must match uniq_id if provided.  "
                f"Got trade_id={trade_id} and uniq_id={uniq_id}"
            )
        # Short form: last 8 hex chars of uniq_id for log messages.
        self.trade_id_short = self.uniq_id[-8:]

        del self._identity_sync_lock

        if self.close_dt is not None:
            self.close_date = str(dt_as_dt(self.close_dt).date())
            self.close_time = str(dt_as_dt(self.close_dt).time())
            self.close_time = self.close_time.split(".")[0]
        else:
            self.close_date = None
            self.close_time = None
        # Mark Trades that open in the first minute of their timeframe bar
        # These can be difficult to trade quickly against changing indicators
        if self.timeframe == "5m":
            start_mins = [0, 5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 55]
        elif self.timeframe == "15m":
            start_mins = [0, 15, 30, 45]
        elif self.timeframe == "e1h":
            start_mins = [0]
        elif self.timeframe == "r1h":
            start_mins = [30]
        else:
            start_mins = None
            self.first_min_open = False
        if start_mins is not None:
            if dt_as_dt(self.open_dt).minute in start_mins:
                self.first_min_open = True
            else:
                self.first_min_open = False
        # Calc or confirm ticks and targets to prevent later innaccuracies
        if self.prof_ticks is None:
            if self.prof_target is None:
                # If neither provided we can't continue
                raise ValueError("Must provide either prof_ticks or "
                                 "prof_target (or both).  Neither was passed")
            else:
                # Need to calculate prof_ticks
                self.prof_ticks = ((self.prof_target - self.entry_price)
                                   * self.flipper
                                   / self.symbol.tick_size)
        else:
            if self.prof_target is None:
                # Need to calculate prof_target
                self.prof_target = self.entry_price + ((self.prof_ticks
                                                       * self.flipper)
                                                       * self.symbol.tick_size)
            else:
                # Both provided, make sure they math out correctly
                pt = self.entry_price + ((self.prof_ticks
                                         * self.flipper)
                                         * self.symbol.tick_size)
                if not pt == self.prof_target:
                    msg = (f"Provided prof_target does not match prof_ticks "
                           "calculation against entry_price.  These numbers "
                           "cannot be trusted for later calculations.  "
                           f"entry_price={self.entry_price} "
                           f"prof_ticks={self.prof_ticks} "
                           f"direction={self.direction} "
                           f"should get prof_target of {pt} but we got "
                           f"prof_target={self.prof_target} instead."
                           )
                    raise ValueError(msg)
        if self.stop_ticks is None:
            if self.stop_target is None:
                # If neither provided we can't continue
                raise ValueError("Must provide either stop_ticks or "
                                 "stop_target (or both).  Neither was passed")
            else:
                # Need to calculate stop_ticks
                self.stop_ticks = ((self.entry_price - self.stop_target)
                                   * self.flipper
                                   / self.symbol.tick_size)
        else:
            if self.stop_target is None:
                # Need to calculate stop_target
                self.stop_target = self.entry_price - ((self.stop_ticks
                                                       * self.flipper)
                                                       * self.symbol.tick_size)
            else:
                # Both provided, make sure they math out correctly
                st = self.entry_price - ((self.stop_ticks
                                         * self.flipper)
                                         * self.symbol.tick_size)
                if not st == self.stop_target:
                    msg = (f"Provided stop_target does not match stop_ticks "
                           "calculation against entry_price.  These numbers "
                           "cannot be trusted for later calculations.  "
                           f"entry_price={self.entry_price} "
                           f"stop_ticks={self.stop_ticks} "
                           f"direction={self.direction} "
                           f"should get stop_target of {st} but we got "
                           f"stop_target={self.stop_target} instead."
                           )
                    raise ValueError(msg)
        # Make sure ticks end up integers, no decimals allowed
        if self.prof_ticks == int(self.prof_ticks):
            self.prof_ticks = int(self.prof_ticks)
        else:
            raise ValueError("prof_ticks must be an integer but we got "
                             f"{self.prof_ticks}")
        if self.stop_ticks == int(self.stop_ticks):
            self.stop_ticks = int(self.stop_ticks)
        else:
            raise ValueError("stop_ticks must be an integer but we got "
                             f"{self.stop_ticks}")

        # If closing attributes were passed, run close() to ensure all
        # related attributes that may not have been passed in are finalized.
        if self.exit_price is not None:
            self.close(price=self.exit_price,
                       dt=self.close_dt,
                       )

    def __str__(self):
        """Return the string representation of this Trade."""
        return str(self.to_clean_dict())

    def __repr__(self):
        """Return the repr string of this Trade."""
        return str(self)

    def __eq__(self, other):
        """Return True if all Trade attributes are equal."""
        # Guard: if other is not the same type (e.g. it is None or a list),
        # return NotImplemented so Python can try the comparison the other
        # way around.  If both sides give up, Python returns False safely.
        if not isinstance(other, Trade):
            return NotImplemented
        return all(
            getattr(self, f) == getattr(other, f)
            for f in self._EQ_FIELDS
        )

    def __ne__(self, other):
        """Return True if any Trade attribute differs."""
        return not self.__eq__(other)

    def to_json(self):
        """Return a JSON dict of this Trade with datetimes as strings.
        """
        # Make sure dates are strings not datetimes
        working = deepcopy(self.__dict__)
        if self.open_dt is not None:
            working["open_dt"] = dt_as_str(self.open_dt)
        if self.close_dt is not None:
            working["close_dt"] = dt_as_str(self.close_dt)
        if self.created_dt is not None:
            working["created_dt"] = dt_as_str(self.created_dt)
        # Change symbol to string of ticker
        working["symbol"] = working["symbol"].ticker

        return json.dumps(working)

    def to_clean_dict(self):
        """Converts to JSON string then back to a python dict.

        This helps to normalize types (I'm looking at YOU datetime) while
        ensuring a portable python data structure
        """
        return json.loads(self.to_json())

    def pretty(self):
        """Return a formatted, indented string representation of this object.

        Optionally suppress_datapoints to reduce output size when not needed.
        """
        return json.dumps(self.to_clean_dict(), indent=4)

    def brief(self):
        """Return a single line summary string of this Trade's vitals."""
        return (f"{self.open_dt} - {self.close_dt} | "
                f"{dt_as_dt(self.open_dt).strftime('%A')} | "
                f"{self.direction} | "
                f"entry={self.entry_price} | exit={self.exit_price} | "
                f"profitable={self.profitable}")

    def parent_bar_dt(self):
        """Return the opening datetime of the timeframe-specific parent bar.

        The parent bar is the bar in the configured timeframe within which
        this Trade opened.
        """
        return this_candle_start(self.open_dt,
                                 timeframe=self.timeframe)

    def parent_bar_secs(self):
        """Return seconds elapsed between the parent bar open and Trade open.

        The parent bar is the timeframe-specific bar within which this
        Trade opened.
        """
        start = dt_to_epoch(self.parent_bar_dt())
        return self.open_epoch - start

    def closed_intraday(self):
        """Return True if this Trade closes on the same day it was opened.
        """
        # Return False if the trade is still open
        if self.is_open:
            return False
        else:
            next_close = self.symbol.get_next_close(
                            target_dt=self.open_dt,
                            trading_hours=self.trading_hours)
            if dt_as_dt(self.close_dt) <= next_close:
                return True
            else:
                return False

    def candle_update(self,
                      candle,
                      ):
        """Update an open Trade with a new candle, checking for close triggers.

        Updates low and high price attributes and checks for trade closing
        triggers.
        """
        if not self.is_open:
            raise Exception("Cannot run update() on a closed Trade, this "
                            "would break reality.")
        if not isinstance(candle, (Candle, LeanCandle)):
            raise TypeError(
                f"candle {candle} must be a dhtypes.Candle or "
                f"dhtypes.LeanCandle object, "
                f"we got a {type(candle)} instead"
            )
        # Set short var names for calcs in this method
        tick = self.symbol.tick_size
        close_price = None
        # Calculate updates based on direction
        if self.direction == "long":
            # Close on stop to be conservative even if profit_target hit
            if candle.c_low <= self.stop_target:
                close_price = self.stop_target
                self.low_price = min(self.low_price, self.stop_target)
            else:
                self.low_price = min(self.low_price, candle.c_low)
            # Now if we passed the profit target we can close at a gain
            # Exact tag doesn't guarantee fill so we must see a tick past
            if dt_as_dt(self.open_dt) == dt_as_dt(candle.c_datetime):
                # if we're still in the entry minute, we need to compare the
                # closing price to be sure it tagged profit after the entry
                if candle.c_close >= (self.prof_target + tick):
                    if close_price is None:
                        close_price = self.prof_target
                    self.high_price = max(self.high_price, self.prof_target)
                else:
                    self.high_price = max(self.high_price, candle.c_close)
            else:
                # Otherwise we compare against the candle high
                if candle.c_high >= (self.prof_target + tick):
                    if close_price is None:
                        close_price = self.prof_target
                    # Even if we closed on a stop, assume the worst case that
                    # we got to profit_target but did not get filled before
                    # falling to stop_target.  This has the most conservative
                    # /worst case effect on drawdown impacts.
                    self.high_price = max(self.high_price, self.prof_target)
                else:
                    self.high_price = max(self.high_price, candle.c_high)
        elif self.direction == "short":
            # Close on stop to be conservative even if profit_target hit
            if candle.c_high >= self.stop_target:
                close_price = self.stop_target
                self.high_price = max(self.high_price, self.stop_target)
            else:
                self.high_price = max(self.high_price, candle.c_high)
            # Now if we passed the profit target we can close at a gain
            # Exact tag doesn't guarantee fill so we must see a tick past
            if dt_as_dt(self.open_dt) == dt_as_dt(candle.c_datetime):
                # if we're still in the entry minute, we need to compare the
                # closing price to be sure it tagged profit after the entry
                if candle.c_close <= (self.prof_target - tick):
                    if close_price is None:
                        close_price = self.prof_target
                    self.low_price = min(self.low_price, self.prof_target)
                else:
                    self.low_price = min(self.low_price, candle.c_close)
            else:
                # Otherwise we compare against the candle low
                if candle.c_low <= (self.prof_target - tick):
                    if close_price is None:
                        close_price = self.prof_target
                    # Even if we closed on a stop_target, assume worst case
                    # that we got to profit_target but did not get filled
                    # before falling to stop_target.  This has the most
                    # conservative/worst case effect on drawdown impacts.
                    self.low_price = min(self.low_price, self.prof_target)
                else:
                    self.low_price = min(self.low_price, candle.c_low)

        # Close the trade if we hit a target
        if close_price is not None:
            self.close(close_price, candle.c_datetime)
            return {"closed": True}
        else:
            return {"closed": False}

    def drawdown_impact(self,
                        drawdown_open: float,
                        drawdown_limit: float,
                        contracts: int,
                        contract_value: float,
                        contract_fee: float
                        ):
        """Calculate drawdown range and ending values for the series inputs.

        Primarily used by TradeSeries when checking for drawdown liquidations.
        """
        # Until I find a reasonable need, assume we don't care about drawdowns
        # until the trade is closed.  Returning results could cause mistakes.
        if self.is_open:
            return None
        fees = contracts * contract_fee
        # Determine max gain and loss prices seen during trade
        if self.direction == "long":
            max_gain = self.high_price - self.entry_price
            max_loss = self.entry_price - self.low_price
        elif self.direction == "short":
            max_gain = self.entry_price - self.low_price
            max_loss = self.high_price - self.entry_price
        # Use these to calculate highest and lowest drawdown distances seen
        cmult = contracts * contract_value
        drawdown_high = drawdown_open + (max_gain * cmult)
        drawdown_low = drawdown_open - (max_loss * cmult)
        if drawdown_high > drawdown_limit:
            drawdown_trail_increase = drawdown_high - drawdown_limit
        else:
            drawdown_trail_increase = 0
        # Calculate the closing drawdown level i.e. where it will be after
        # the trade is finished including any adjustment for trailing increase
        drawdown_close = (((self.exit_price - self.entry_price)
                          * self.flipper
                          * cmult)
                          + drawdown_open
                          - drawdown_trail_increase
                          - fees)
        # Closing drawdown cannot exceed drawdown limit on account
        drawdown_close = min(drawdown_close, drawdown_limit)
        # Round results because float math anomalies create trailing decimals
        drawdown_open = round(drawdown_open, 2)
        drawdown_close = round(drawdown_close, 2)
        drawdown_high = round(drawdown_high, 2)
        drawdown_low = round(drawdown_low, 2)
        drawdown_trail_increase = round(drawdown_trail_increase, 2)

        return {"drawdown_open": drawdown_open,
                "drawdown_close": drawdown_close,
                "drawdown_trail_increase": drawdown_trail_increase,
                "drawdown_high": drawdown_high,
                "drawdown_low": drawdown_low,
                }

    def balance_impact(self,
                       balance_open: float,
                       contracts: int,
                       contract_value: float,
                       contract_fee: float,
                       ):
        """Calculate ending balance and gain/loss for series-specific inputs.

        Primarily used by TradeSeries when evaluating ending gains and
        balances.
        """
        # Cannot return balance impact until trade is closed
        if self.is_open:
            return None
        fees = contracts * contract_fee
        # Determine max gain and loss prices seen during trade
        if self.direction == "long":
            max_gain = self.high_price - self.entry_price
            max_loss = self.entry_price - self.low_price
        elif self.direction == "short":
            max_gain = self.entry_price - self.low_price
            max_loss = self.high_price - self.entry_price
        # Use these to calculate highest and lowest balances seen
        cmult = contracts * contract_value
        balance_high = balance_open + (max_gain * cmult) - fees
        balance_low = balance_open - (max_loss * cmult) - fees
        # Calculate gain/loss of the trade
        gain_loss = (((self.exit_price - self.entry_price)
                     * contracts * contract_value * self.flipper)
                     - fees)
        # Closing balance is just the difference from opening balance
        balance_close = round((balance_open + gain_loss), 2)
        # Round results because float math anomalies create trailing decimals
        balance_close = round(balance_close, 2)
        balance_high = round(balance_high, 2)
        balance_low = round(balance_low, 2)
        gain_loss = round(gain_loss, 2)

        return {"balance_open": balance_open,
                "balance_close": balance_close,
                "balance_high": balance_high,
                "balance_low": balance_low,
                "gain_loss": gain_loss,
                }

    def close(self,
              price: float,
              dt,
              ):
        """Close the trade at the given price, finalizing related attributes.
        """
        self.is_open = False
        self.close_dt = dt_as_str(dt)
        self.close_date = str(dt_as_dt(self.close_dt).date())
        self.close_time = str(dt_as_dt(self.close_dt).time()).split(".")[0]
        self.exit_price = price
        if (self.exit_price - self.entry_price) * self.flipper > 0:
            self.profitable = True
        else:
            self.profitable = False

    def gain_loss(self,
                  contracts: int = 1):
        """Return gross gain/loss for a given number of contracts before fees.
        """
        if self.is_open:
            return None
        return ((self.exit_price - self.entry_price) * self.flipper
                * contracts * self.symbol.leverage_ratio)

    def duration(self):
        """Return this Trade's duration in seconds (open_dt to close_dt).

        The value is the integer difference of the close and open epochs, so
        it is negative if close_dt precedes open_dt. Returns None while the
        Trade is still open.
        """
        if self.is_open:
            return None
        else:
            return (dt_to_epoch(self.close_dt)
                    - dt_to_epoch(self.open_dt))


class TradeSeries():
    """Represents a series of trades presumably following the same rules.

    Attributes:
        start_dt (str or datetime): Beginning of time period evaluated which
            may be earlier than the first trade datetime
        end_dt (str or datetime): End of time period evaluated
        timeframe (str): timeframe of underlying chart trades were evaluated
            from
        trading_hours (str): trading_hours of underlying chart trades were
            evaluated from
        symbol (str): The symbol or "ticker" being evaluated
        name (str): Human friendly label representing this object
        params_str (str): Represents Backtest or trade specific parameters
            to be passed in by creating objects and functions.  This is
            used to generate a unique ts_id in backtesting strategies so that
            multiple similar and related TradeSeries can be differentiated,
            stored, and retrieved effectively where needed even if created
            simultaneously with the same epoch value.
        ts_id (str): unique ID used for storage and analysis purposes,
            can be used to link related Trade() and Backtest() objects
        bt_id (str): bt_id of the Backtest() object that created this if any
        trades (list): list of trades in the series
    """
    # Categorize .stats() output fields into meaningful groups for analysis
    _STATS_FIELDS = (
        "gl_sequence", "profitable_trades", "avg_gain_per_con",
        "losing_trades", "avg_loss_per_con", "total_trades",
        "success_percent", "duration_sec_p20", "duration_sec_median",
        "duration_sec_p80", "setup_risk_reward", "effective_risk_reward",
        "min_risk_reward", "max_risk_reward", "trading_days", "total_days",
        "total_weeks", "trades_per_week", "trades_per_day",
        "trades_per_trading_day", "trade_ticks",
    )
    _ALL_STATS = frozenset(_STATS_FIELDS)
    _STATS_CATEGORIES = {
        "activity": frozenset({
            "profitable_trades", "losing_trades", "total_trades",
            "success_percent", "trading_days", "total_days", "total_weeks",
            "trades_per_week", "trades_per_day", "trades_per_trading_day",
        }),
        "setup_risk_reward": frozenset({
            "setup_risk_reward", "min_risk_reward", "max_risk_reward",
        }),
        "profit_loss": frozenset({
            "gl_sequence", "avg_gain_per_con", "avg_loss_per_con",
            "effective_risk_reward",
        }),
        "durations": frozenset({
            "duration_sec_p20", "duration_sec_median", "duration_sec_p80",
        }),
        "trade_ticks": frozenset({"trade_ticks"}),
    }
    # Validate all stats fields are categorized
    uncategorized = _ALL_STATS - frozenset().union(*_STATS_CATEGORIES.values())
    if uncategorized:
        raise ValueError("Some stats fields are not categorized: "
                         f"{uncategorized}")

    _EQ_FIELDS: frozenset = frozenset({
        "start_dt", "end_dt", "timeframe",
        "symbol", "name", "params_str",
        "ts_id", "bt_id", "trades",
        "trading_hours",
        "tags",
    })
    _EQ_EXCLUDE: frozenset = frozenset({})

    def __init__(self,
                 start_dt,
                 end_dt,
                 timeframe: str,
                 trading_hours: str,
                 symbol="ES",
                 name: str = DEFAULT_OBJ_NAME,
                 params_str: str = "",
                 ts_id: str = None,
                 bt_id: str = None,
                 trades: list = None,
                 tags: list = None,
                 ):
        self.start_dt = dt_as_str(start_dt)
        self.end_dt = dt_as_str(end_dt)
        if valid_timeframe(timeframe):
            self.timeframe = timeframe
        if valid_trading_hours(trading_hours):
            self.trading_hours = trading_hours
        if isinstance(symbol, str):
            self.symbol = get_symbol_by_ticker(ticker=symbol)
        else:
            self.symbol = symbol
        self.name = name
        self.params_str = params_str
        if ts_id is None:
            self.ts_id = "_".join([self.name,
                                   self.params_str,
                                   ])
        else:
            self.ts_id = ts_id
        self.bt_id = bt_id
        if trades is None:
            self.trades = []
        else:
            self.trades = trades.copy()
            for t in self.trades:
                t.ts_id = self.ts_id
                t.bt_id = self.bt_id
        self.tags = normalize_list_of_strings(tags, "TradeSeries.tags")

    def __eq__(self, other):
        """Return True if all TradeSeries attributes are equal."""
        # Guard: if other is not the same type (e.g. it is None or a list),
        # return NotImplemented so Python can try the comparison the other
        # way around.  If both sides give up, Python returns False safely.
        if not isinstance(other, TradeSeries):
            return NotImplemented
        return all(
            getattr(self, f) == getattr(other, f)
            for f in self._EQ_FIELDS
        )

    def __ne__(self, other):
        """Return True if any TradeSeries attribute differs."""
        return not self.__eq__(other)

    def to_json(self,
                suppress_trades: bool = True,
                ):
        """Return a JSON representation with custom types normalized.

        Converts datetime and other non-serializable types to
        strings for portability.
        """
        working = deepcopy(self.__dict__)
        # trade_configurations (if set) is an implementation-repo-managed,
        # transient in-memory attribute used during backtest/analysis
        # workflows and must never be persisted in a TradeSeries document.
        working.pop("trade_configurations", None)
        clean_trades = []
        if suppress_trades:
            num = len(self.trades)
            clean_trades = [f"{num} Trades suppressed for output sanity"]
        else:
            for t in self.trades:
                clean_trades.append(t.to_clean_dict())
        working["trades"] = clean_trades
        working["symbol"] = working["symbol"].ticker

        return json.dumps(working)

    def to_clean_dict(self,
                      suppress_trades: bool = True,
                      ):
        """Converts to JSON string then back to a python dict.

        This helps to normalize types (I'm looking at YOU datetime) while
        ensuring a portable python data structure
        """
        return json.loads(self.to_json(suppress_trades=suppress_trades))

    def __str__(self):
        """Return the string representation of this TradeSeries."""
        return str(self.to_clean_dict())

    def __repr__(self):
        """Return the repr string of this TradeSeries."""
        return str(self)

    def pretty(self,
               suppress_trades: bool = True,
               ):
        """Return a formatted, indented string representation of this object.

        Optionally suppress_datapoints to reduce output size when not needed.
        """
        return json.dumps(self.to_clean_dict(suppress_trades=suppress_trades),
                          indent=4,
                          )

    def trades_brief(self):
        """Return one-line summary strings for all Trades in this TradeSeries.
        """
        result = []
        for t in self.trades:
            result.append(t.brief())

        return result

    def list_trades(self):
        """Prints the results of trades_brief()"""
        for t in self.trades_brief():
            print(t)

    def update_bt_id(self, bt_id):
        """Update bt_id on this and any attached Trade objects.

        Typicaly called by a Backtest when adding this object to it's list.
        """
        self.bt_id = bt_id
        for t in self.trades:
            t.bt_id = bt_id

    def load_trades(self, *,
                    start_dt=_USE_SERIES_DATES,
                    end_dt=_USE_SERIES_DATES):
        """Reload Trades using this series' dates unless others are supplied.

        Dates may be strings or datetime objects.  Bounds are inclusive and
        apply to Trade open dates without changing this series' dates.
        Pass None to leave that bound unrestricted, or pass None for both
        start_dt and end_dt to load all stored Trades for this series.
        """
        # _USE_SERIES_DATES is needed because self.start_dt does not exist when
        # the class in instantiated but before start_dt and end_dt are set, so
        # they cannot be set as the default values.  It is a placeholder to
        # indicate that the series' own dates should be used for loading trades
        # within the series' own date range.
        if start_dt is _USE_SERIES_DATES:
            start_dt = self.start_dt
        if end_dt is _USE_SERIES_DATES:
            end_dt = self.end_dt
        date_bounds = {}
        if start_dt is not None:
            date_bounds["start_dt"] = start_dt
        if end_dt is not None:
            date_bounds["end_dt"] = end_dt
        self.trades = get_trades_by_field(field="ts_id",
                                          values=self.ts_id,
                                          **date_bounds)
        self.sort_trades()

    def delete_from_storage(self,
                            include_trades: bool = True,
                            ):
        """Delete this object from central storage if it exists by ts_id.

        Optionally (default=True) also remove all Trade objects matching
        this object's ts_id.
        """
        result = {"tradeseries": None, "trades": []}

        result["tradeseries"] = delete_tradeseries_by_field(
                symbol=self.symbol,
                field="ts_id",
                value=self.ts_id,
                )
        if include_trades:
            result["trades"] = delete_trades_by_field(symbol=self.symbol,
                                                      field="ts_id",
                                                      value=self.ts_id,
                                                      )

        return result

    def add_trade(self,
                  trade,
                  ):
        """Append a Trade to this TradeSeries, setting its ts_id."""
        # Associate this Trade with this Backtest
        trade.ts_id = self.ts_id
        self.trades.append(trade)

    def sort_trades(self):
        """Sort attached Trades in ascending open_epoch order."""
        self.trades.sort(key=lambda t: t.open_epoch)

    def direction(self):
        """Return the directional makeup of attached trades.

        Returns one of "long", "short", or "mixed".
        """
        saw_long = False
        saw_short = False
        for trade in self.trades:
            if trade.direction == "long":
                saw_long = True
            elif trade.direction == "short":
                saw_short = True

            # Early-exit as soon as both directions are present.
            if saw_long and saw_short:
                return "mixed"

        if saw_long:
            return "long"
        if saw_short:
            return "short"
        return "mixed"

    def get_trade_by_open_dt(self, dt):
        """Return the first Trade matching the given open_dt, or None.
        """
        for t in self.trades:
            if dt_as_dt(t.open_dt) == dt_as_dt(dt):
                return t

        return None

    def count_trades(self):
        """Return the number of Trades currently attached."""
        if self.trades is None:
            return 0
        else:
            return len(self.trades)

    def restrict_dates(self,
                       new_start_dt: str,
                       new_end_dt: str,
                       update_storage: bool = False,
                       ):
        """Reduce the TradeSeries date range and remove out-of-bounds Trades.
        """
        os = dt_as_dt(self.start_dt)
        oe = dt_as_dt(self.end_dt)
        ns = dt_as_dt(new_start_dt)
        ne = dt_as_dt(new_end_dt)
        ns_epoch = dt_to_epoch(new_start_dt)
        ne_epoch = dt_to_epoch(new_end_dt)
        # Ensure new dates don't expand the daterange, they should only reduce
        # or keep unchanged
        if ns < os:
            raise ValueError(f"new_start_dt {new_start_dt} cannot be earlier "
                             f"than the current self.start_dt {self.start_dt}")
        if ne > oe:
            raise ValueError(f"new_end_dt {new_end_dt} cannot be later "
                             f"than the current self.end_dt {self.end_dt}")
        # Update TradeSeries dates
        self.start_dt = new_start_dt
        self.end_dt = new_end_dt
        if update_storage:
            # Store (update) the TradeSeries
            _dhstore('store_tradeseries', series=[self])
            # Remove all trades from storage that are no longer in bounds
            remove_trades = [t for t in self.trades
                             if (t.open_epoch < ns_epoch
                                 or t.open_epoch > ne_epoch)
                             ]
            delete_trades(remove_trades)
        # Remove trades from the current object's list as well by rebuilding
        # with only trades inside the new datetime range
        self.trades = [t for t in self.trades
                       if ns_epoch <= t.open_epoch <= ne_epoch
                       ]

    def balance_impact(self,
                       balance_open: float,
                       contracts: int,
                       contract_value: float,
                       contract_fee: float,
                       include_first_min: bool = True,
                       ):
        """Calculate running account balance changes across all current Trades.

        Returns high, low, and ending balance starting from balance_open.
        """
        # Make sure trades are in order or results can't be trusted
        self.sort_trades()
        # All vars start at the opening balance provided
        balance_close = balance_open
        balance_high = balance_open
        balance_low = balance_open
        liquidated = False
        gain_loss = 0.0
        for t in self.trades:
            if not t.first_min_open or include_first_min:
                r = t.balance_impact(balance_open=balance_close,
                                     contracts=contracts,
                                     contract_value=contract_value,
                                     contract_fee=contract_fee,
                                     )
                balance_high = max(balance_high, r["balance_high"])
                balance_low = min(balance_low, r["balance_low"])
                balance_close = r["balance_close"]
                gain_loss += r["gain_loss"]
        if balance_low <= 0:
            liquidated = True

        return {"balance_open": balance_open,
                "balance_close": balance_close,
                "balance_high": balance_high,
                "balance_low": balance_low,
                "liquidated": liquidated,
                "gain_loss": round(gain_loss, 2),
                }

    def drawdown_impact(self,
                        drawdown_open: float,
                        drawdown_limit: float,
                        contracts: int,
                        contract_value: float,
                        contract_fee: float,
                        include_first_min: bool = True,
                        ):
        """Calculate running drawdown changes across all current Trades.

        Returns high, low, and ending drawdown starting from drawdown_open.
        """
        # Make sure trades are in order or results can't be trusted
        self.sort_trades()
        drawdown_close = drawdown_open
        drawdown_high = drawdown_open
        drawdown_low = drawdown_open
        liquidated = False
        for t in self.trades:
            if not t.first_min_open or include_first_min:
                r = t.drawdown_impact(drawdown_open=drawdown_close,
                                      drawdown_limit=drawdown_limit,
                                      contracts=contracts,
                                      contract_value=contract_value,
                                      contract_fee=contract_fee,
                                      )
                drawdown_high = max(drawdown_high, r["drawdown_high"])
                drawdown_low = min(drawdown_low, r["drawdown_low"])
                drawdown_close = r["drawdown_close"]
        if drawdown_low <= 0:
            liquidated = True

        return {"drawdown_open": drawdown_open,
                "drawdown_close": drawdown_close,
                "drawdown_high": drawdown_high,
                "drawdown_low": drawdown_low,
                "liquidated": liquidated,
                }

    @classmethod
    def _requested_stat_fields(cls, stats_categories, requested_stats):
        """Resolve statistic requests before inspecting any Trades."""
        if stats_categories is not None and requested_stats is not None:
            message = (
                "TradeSeries.stats: requests are mutually exclusive: "
                f"stats_categories={stats_categories!r}, "
                f"requested_stats={requested_stats!r}"
            )
            log.critical(message)
            raise ValueError(message)
        if stats_categories is None and requested_stats is None:
            return cls._ALL_STATS
        if stats_categories is not None:
            names = stats_categories
            label = "stats_categories"
            allowed = cls._STATS_CATEGORIES
        else:
            names = requested_stats
            label = "requested_stats"
            allowed = cls._ALL_STATS
        if (
                not isinstance(names, Collection)
                or isinstance(names, (str, bytes, Mapping))
                or not names
                or any(
                    not isinstance(name, str) or name not in allowed
                    for name in names
                )):
            message = (
                f"TradeSeries.stats: {label}={names!r} must be a nonempty "
                f"collection of known names: {sorted(allowed)!r}"
            )
            log.critical(message)
            raise ValueError(message)
        if stats_categories is not None:
            return frozenset().union(*(
                cls._STATS_CATEGORIES[name] for name in names
            ))
        return frozenset(names)

    def stats(self, include_first_min=True, *,
              stats_categories=None, requested_stats=None):
        """Calculate Trade statistics, optionally by category or field(s).

        Omit both request arguments to provide complete statistics. Otherwise
        provide one nonempty collection of category names or existing output
        field names. Categories are:

        - 'activity' (counts, success and calendar)
        - 'setup_risk_reward' (setup/min/max)
        - 'profit_loss' (sequence, averages and effective risk/reward)
        - 'durations' (percentiles/median)
        - 'trade_ticks' (unique stop/profit/offset configurations)
        """
        fields = self._requested_stat_fields(stats_categories, requested_stats)
        duration_fields = fields & self._STATS_CATEGORIES["durations"]
        trading_day_fields = fields & {
            "trading_days", "trades_per_trading_day",
        }
        calendar_fields = fields & {
            "total_days", "total_weeks", "trades_per_week", "trades_per_day",
        }
        sequence = ""
        total_trades = 0
        profits = 0
        losses = 0
        days_traded = set() if trading_day_fields else None
        ticks = set() if "trade_ticks" in fields else None
        rr = {"max": None, "min": None, "total_risk": 0, "total_reward": 0}
        err = {"total_risk": 0, "total_reward": 0}
        durations = [] if duration_fields else None
        for t in self.trades:
            if not t.first_min_open or include_first_min:
                total_trades += 1
                duration = t.duration()
                if durations is not None:
                    durations.append(duration)
                # Risk reward calcs
                if ticks is not None:
                    ticks.add((("stop", t.stop_ticks),
                              ("prof", t.prof_ticks),
                              ("offset", t.offset_ticks)))
                this_rr = round(t.stop_ticks/t.prof_ticks, 2)
                if rr["max"] is None:
                    rr["max"] = this_rr
                else:
                    rr["max"] = max(rr["max"], this_rr)
                if rr["min"] is None:
                    rr["min"] = this_rr
                else:
                    rr["min"] = min(rr["min"], this_rr)
                rr["total_risk"] += t.stop_ticks
                rr["total_reward"] += t.prof_ticks
                # Add date to days_traded set
                if days_traded is not None:
                    days_traded.add(dt_as_dt(t.open_dt).date())
                # Update profitability
                if t.profitable:
                    profits += 1
                    if "gl_sequence" in fields:
                        sequence = "".join([sequence, "g"])
                    err["total_reward"] += t.gain_loss()
                else:
                    losses += 1
                    if "gl_sequence" in fields:
                        sequence = "".join([sequence, "L"])
                    err["total_risk"] -= t.gain_loss()
        if durations is not None:
            durations.sort()
        values = {
            "gl_sequence": sequence,
            "profitable_trades": profits,
            "losing_trades": losses,
            "total_trades": total_trades,
            "success_percent": (
                round(profits/total_trades, 4)*100 if total_trades else 0
            ),
            "min_risk_reward": rr["min"],
            "max_risk_reward": rr["max"],
        }
        if days_traded is not None:
            trading_days = len(days_traded)
            values["trading_days"] = trading_days
            if "trades_per_trading_day" in fields:
                values["trades_per_trading_day"] = (
                    round(total_trades/trading_days, 2) if total_trades else 0
                )
        if calendar_fields:
            # total_days is fuzzy because start_dt and/or end_dt may be at a
            # day boundary and either may or may not have valid trading hours.
            # There are also edge cases around eth vs rth hours.  For
            # simplicity, we assume both dates have valid hours and count them
            # both from midnight to midnight using .date(), then add 1 to
            # include the end date as a full day.  This may overstate
            # total_days by up to 2 days in some cases which is typically not
            # statistically meaningful for analysis on long time frames.
            total_days = (
                (dt_as_dt(self.end_dt).date()
                 - dt_as_dt(self.start_dt).date()).days + 1
                if total_trades else 0
            )
            values["total_days"] = total_days
            if fields & {"total_weeks", "trades_per_week"}:
                total_weeks = round(total_days/7, 2) if total_trades else 0
                values["total_weeks"] = total_weeks
            if "trades_per_day" in fields:
                values["trades_per_day"] = (
                    round(total_trades/total_days, 2) if total_trades else 0
                )
            if "trades_per_week" in fields:
                values["trades_per_week"] = (
                    round(total_trades/total_weeks, 2) if total_trades else 0
                )
        if durations is not None:
            if "duration_sec_p20" in fields:
                values["duration_sec_p20"] = (
                    round(np.percentile(durations, 20)) if total_trades else 0
                )
            if "duration_sec_median" in fields:
                values["duration_sec_median"] = (
                    round(np.median(durations)) if total_trades else 0
                )
            if "duration_sec_p80" in fields:
                values["duration_sec_p80"] = (
                    round(np.percentile(durations, 80)) if total_trades else 0
                )
        if "setup_risk_reward" in fields:
            values["setup_risk_reward"] = (
                round(rr["total_risk"] / rr["total_reward"], 2)
                if rr["total_reward"] > 0 else None
            )
        if fields & {"avg_gain_per_con", "effective_risk_reward"}:
            avg_gain = err["total_reward"] / profits if profits else None
        if fields & {"avg_loss_per_con", "effective_risk_reward"}:
            avg_loss = err["total_risk"] / losses if losses else None
        if "effective_risk_reward" in fields:
            # Effective risk/reward uses averages before display rounding.
            values["effective_risk_reward"] = (
                round(avg_loss / avg_gain, 2)
                if avg_gain is not None and avg_loss is not None else None
            )
        if "avg_gain_per_con" in fields:
            values["avg_gain_per_con"] = (
                round(avg_gain, 2) if avg_gain is not None else None
            )
        if "avg_loss_per_con" in fields:
            values["avg_loss_per_con"] = (
                round(avg_loss, 2) if avg_loss is not None else None
            )
        if ticks is not None:
            values["trade_ticks"] = sorted(
                [dict(tick) for tick in ticks],
                key=lambda tick: (tick["stop"], tick["prof"], tick["offset"]),
            )
        return {
            field: values[field] for field in self._STATS_FIELDS
            if field in fields
        }

    def weekly_stats(self, include_first_min: bool = True):
        """Return trade statistics grouped into weekly buckets.

        Uses the canonical Sunday 18:00 session boundary for membership and
        emits the following Monday midnight storage label for each week.
        """
        # Build a dict of weeks with zeroes as default values to ensure we
        # represent non-traded weeks in the result rather than leave gaps
        template = {"total_trades": 0,
                    "profitable_trades": 0,
                    "losing_trades": 0,
                    "gl_in_ticks": 0,
                    "success_rate": "nil",
                    }
        # If no Trades, no stats can be gleaned
        if len(self.trades) == 0:
            return {}
        self.sort_trades()
        w_start = canonical_session_key(self.trades[0].open_dt, "e1w")
        w_end = canonical_session_key(self.trades[-1].open_dt, "e1w")
        result = {}
        current_week = w_start
        while current_week <= w_end:
            label = storage_label_for_session_key(current_week, "e1w")
            result[label.date().isoformat()] = deepcopy(template)
            current_week += timedelta(weeks=1)
        # Loop through trades to aggregate stats
        for t in self.trades:
            if not t.first_min_open or include_first_min:
                session_key = canonical_session_key(t.open_dt, "e1w")
                label = storage_label_for_session_key(
                    session_key,
                    "e1w",
                )
                week = label.date().isoformat()
                result[week]["total_trades"] += 1
                if t.profitable:
                    result[week]["profitable_trades"] += 1
                else:
                    result[week]["losing_trades"] += 1
                result[week]["gl_in_ticks"] += ((t.exit_price - t.entry_price)
                                                / self.symbol.tick_size
                                                * t.flipper)
        # Calculate success rates
        for k in result.keys():
            if result[k]["total_trades"] > 0:
                srate = round(result[k]["profitable_trades"]
                              / result[k]["total_trades"]
                              * 100, 0)
                result[k]["success_rate"] = srate

        return result

    def daily_stats(self, include_first_min: bool = True):
        """Return trade statistics grouped into canonical session days.

        The returned additive fields use the same trade inclusion and signed
        tick calculation as weekly_stats(). Each session runs from 18:00:00
        through 17:59:59 of the following calendar date. Keys use the
        date-only storage label for each session. Zero-trade sessions are
        retained so callers can use the result for exact boundaries.
        """
        template = {
            "total_trades": 0,
            "profitable_trades": 0,
            "losing_trades": 0,
            "gl_in_ticks": 0,
            "success_rate": "nil",
        }
        if len(self.trades) == 0:
            return {}
        self.sort_trades()
        first_day = canonical_session_key(
            self.trades[0].open_dt,
            "e1d",
        )
        last_day = canonical_session_key(
            self.trades[-1].open_dt,
            "e1d",
        )
        result = {}
        current_session = first_day
        while current_session <= last_day:
            label = storage_label_for_session_key(
                current_session,
                "e1d",
            )
            result[label.date().isoformat()] = deepcopy(template)
            current_session += timedelta(days=1)
        for t in self.trades:
            if not t.first_min_open or include_first_min:
                session_key = canonical_session_key(t.open_dt, "e1d")
                label = storage_label_for_session_key(
                    session_key,
                    "e1d",
                )
                day = label.date().isoformat()
                result[day]["total_trades"] += 1
                if t.profitable:
                    result[day]["profitable_trades"] += 1
                else:
                    result[day]["losing_trades"] += 1
                result[day]["gl_in_ticks"] += (
                    (t.exit_price - t.entry_price)
                    / self.symbol.tick_size
                    * t.flipper
                )
        for values in result.values():
            if values["total_trades"] > 0:
                values["success_rate"] = round(
                    values["profitable_trades"]
                    / values["total_trades"]
                    * 100,
                    0,
                )
        return result


class Backtest():
    """Base class for backtests; subclass to implement specific strategy rules.

    Contains core functionality but is not intended to run backtests
    directly.  Create subclasses with methods and parameters representing
    the specific rules of the backtests being performed.

    Attributes:
        start_dt (str or None): Beginning of the committed coverage, the
            period for which every TradeSeries is fully calculated.  This is
            not the first trade datetime because trades are sparse.  None,
            together with end_dt, for a backtest that has never completed a
            calculation.  Only commit_calculated_range() changes it.
        end_dt (str or None): End of the committed coverage, handled like
            start_dt.
        requested_start_dt (str or datetime): Beginning of the time period
            this backtest was asked to cover.  Unlike start_dt it is never
            adjusted by load_charts() or restrict_dates(); only the code that
            owns the backtest's definition sets it.  Required.
        requested_end_dt (str or datetime): End of the time period this
            backtest was asked to cover, handled like requested_start_dt.
            Required.
        timeframe (str): timeframe of underlying chart trades were evaluated
            on
        trading_hours (str): whether to run trades during regular trading
            hours only ('rth') or include extended/globex hours ('eth')
        symbol (str or Symbol): The symbol or "ticker" being
            evaluated.  If passed as a str, the object will fetch the symbol
            with a matching 'name'.
        name (str): Human friendly label representing this object
        class_name (str): attrib to identify subclass, primarily used by
            storage functions to reassemble retrieved data into the correct
            object type
        parameters (dict): Backtest specific parameters needed to evaluate.
            These will vary and be handled by subclases typically.
        bt_id (str): unique ID used for storage and analysis purposes,
            can be used to link related TradeSeries() and Analyzer() objects
        chart_tf (Chart): Underlying chart used for evaluation at
            same tf as Backtest object.  This is typically used to evaluate
            timeframe specific candle patterns and attributes that may be
            needed by the specific backtest rules.
        chart_1m (Chart): underlying 1m chart is tyipcally used in
            combination with chart_tf to find specific entries and exits and
            build Trade() objects.
        autoload_charts (bool): Whether to automatically load chart_tf and
            chart_1m from central storage at creation
            at creation (default True)
        prefer_stored (bool): If a backtest with the same bt_id is in storage,
            configure this object with its stored configuration rather than
            the arguments passed in, loading stored charts and TradeSeries
            too (default False).  Types that should reuse a stored backtest
            by default declare their own True default.  Never change the
            default on this base class to True, for these reasons:
            a stored backtest with the same bt_id silently replaces the
            new arguments, so changed settings are lost without any error;
            every construction of every subclass reads storage, including
            types and tests that never expected to; and
            the stored values are applied inside this __init__, before any
            subclass __init__ code that follows its super().__init__() call,
            so a subclass cannot count on its own later setup having run.  No
            pure Backtest should ever be stored so there is no reason to ever
            configure this base class from storage unless something terrible
            has happened.
        tradeseries (list): List of TradeSeries() objects which will be
            created when the Backtest is run
    """

    _EQ_FIELDS: frozenset = frozenset({
        "start_dt", "end_dt", "timeframe",
        "trading_hours", "symbol", "name",
        "bt_id", "class_name", "chart_tf",
        "chart_1m", "tradeseries", "trade_family",
        "requested_start_dt", "requested_end_dt",
    })
    _EQ_EXCLUDE: frozenset = frozenset({
        # Subclass-specific fields; a subclass compares them in its sub_eq()
        # (the base sub_eq() compares nothing)
        "parameters",
        # Config flags, not identity
        "prefer_stored", "autoload_charts",
    })

    def __init__(self,
                 timeframe: str,
                 trading_hours: str,
                 symbol,
                 name: str,
                 parameters: dict,
                 bt_id: str = None,
                 class_name: str = "Backtest",
                 chart_tf=None,
                 chart_1m=None,
                 autoload_charts: bool = False,
                 prefer_stored: bool = False,  # Never set True, see docstring
                 tradeseries: list = None,
                 trade_family: str = None,
                 *,
                 start_dt=None,
                 end_dt=None,
                 requested_start_dt,
                 requested_end_dt,
                 ):
        """Initialize a Backtest and finish setup through the type's hooks.

        Setup runs in this order: attributes, then either
        config_from_storage() (prefer_stored True) or
        incorporate_parameters(), then optional chart loading, then
        finish_backtest_setup().  The two hooks therefore run while this
        __init__ is still executing, before any subclass __init__ code that
        follows its super().__init__() call, so they must not rely on
        attributes a subclass sets after calling it.

        requested_start_dt and requested_end_dt are keyword-only and
        required, so a caller always states the range being asked for.
        Either one being None raises ValueError.  start_dt and end_dt are
        optional keyword-only coverage; omit both for a backtest that has not
        calculated anything yet, otherwise give both (see
        commit_calculated_range()).
        """
        for label, requested in (("requested_start_dt", requested_start_dt),
                                 ("requested_end_dt", requested_end_dt)):
            if requested is None:
                log.critical(f"Backtest.__init__: {label} is None for "
                             f"name={name!r}")
                raise ValueError(f"{label} is required, got None for "
                                 f"Backtest {name!r}")
        self.commit_calculated_range(start_dt, end_dt)
        self.requested_start_dt = dt_as_str(requested_start_dt)
        self.requested_end_dt = dt_as_str(requested_end_dt)
        if valid_timeframe(timeframe):
            self.timeframe = timeframe
        if valid_trading_hours(trading_hours):
            self.trading_hours = trading_hours
        check_tf_th_compatibility(tf=timeframe, th=trading_hours)
        if isinstance(symbol, str):
            self.symbol = get_symbol_by_ticker(ticker=symbol)
        else:
            self.symbol = symbol
        self.name = name
        if bt_id is None:
            self.bt_id = name
        else:
            self.bt_id = bt_id
        self.class_name = class_name
        self.trade_family = trade_family
        self.parameters = deepcopy(parameters)
        self.chart_tf = chart_tf
        self.chart_1m = chart_1m
        if tradeseries is None:
            self.tradeseries = []
        else:
            self.tradeseries = tradeseries.copy()
            for ts in self.tradeseries:
                ts.update_bt_id(self.bt_id)
        self.prefer_stored = prefer_stored
        if self.prefer_stored:
            from_store = self.config_from_storage()
        else:
            from_store = False
        if not from_store:
            # config_from_storage() has already incorporated the parameters
            # when it configured this object from a stored backtest.
            self.incorporate_parameters()
        self.autoload_charts = autoload_charts
        # Only load charts if this copy wasn't configured from storage as
        # config_from_storage() loads them itself
        if self.autoload_charts and not from_store:
            self.load_charts()
        self.finish_backtest_setup()

    def __eq__(self, other):
        """Return True if all Backtest attributes are equal."""
        # Guard: if other is not the same type (e.g. it is None or a list),
        # return NotImplemented so Python can try the comparison the other
        # way around.  If both sides give up, Python returns False safely.
        if not isinstance(other, Backtest):
            return NotImplemented
        return (
            all(
                getattr(self, f) == getattr(other, f)
                for f in self._EQ_FIELDS
            )
            and self.sub_eq(other)
        )

    def __ne__(self, other):
        """Return True if any Backtest attribute differs."""
        return not self.__eq__(other)

    def sub_eq(self, other):
        """Hook for subclasses to add extra __eq__ comparison logic.

        This base class compares no ``parameters``, because the keys inside
        them belong to each subclass, so it returns True and two plain
        Backtests that differ only in ``parameters`` are equal.  A subclass
        whose ``parameters`` should affect equality overrides this, compares
        the keys it owns and calls ``super().sub_eq(other)``.  A subclass
        that does not override it silently ignores its ``parameters``.

        Args:
            other: Another Backtest being compared with this one.

        Returns:
            bool: True when nothing extra differs, which is always the case
            on this base class.
        """
        return True

    def sub_to_json(self, working):
        """Placeholder for subclasses to normalize extra attributes for JSON.
        """
        return working

    def to_json(self,
                suppress_tradeseries: bool = True,
                suppress_trades: bool = True,
                suppress_charts: bool = True,
                suppress_chart_candles: bool = True,
                ):
        """Return a JSON representation with custom types normalized.

        Converts datetime and other non-serializable types to
        strings for portability.
        """
        working = deepcopy(self.__dict__)
        working["symbol"] = working["symbol"].ticker
        if suppress_charts:
            working["chart_tf"] = "Chart suppressed for output sanity"
            working["chart_1m"] = "Chart suppressed for output sanity"
        else:
            if self.chart_tf is not None:
                working["chart_tf"] = self.chart_tf.to_clean_dict(
                        suppress_candles=suppress_chart_candles,
                        )
            if self.chart_1m is not None:
                working["chart_1m"] = self.chart_1m.to_clean_dict(
                        suppress_candles=suppress_chart_candles,
                        )
        if suppress_tradeseries:
            num = len(self.tradeseries)
            m = f"{num} Tradeseries suppressed for output sanity"
            clean_tradeseries = [m]
        else:
            clean_tradeseries = []
            for t in self.tradeseries:
                clean_tradeseries.append(t.to_clean_dict(
                    suppress_trades=suppress_trades,
                    ))
        working["tradeseries"] = clean_tradeseries

        return json.dumps(self.sub_to_json(working))

    def to_clean_dict(self,
                      suppress_tradeseries: bool = True,
                      suppress_trades: bool = True,
                      suppress_charts: bool = True,
                      suppress_chart_candles: bool = True,
                      ):
        """Converts to JSON string then back to a python dict.

        This helps to normalize types (I'm looking at YOU datetime) while
        ensuring a portable python data structure
        """
        return json.loads(self.to_json(
            suppress_tradeseries=suppress_tradeseries,
            suppress_trades=suppress_trades,
            suppress_charts=suppress_charts,
            suppress_chart_candles=suppress_chart_candles,
            ))

    def __str__(self):
        """Return the string representation of this Backtest."""
        return str(self.to_clean_dict())

    def __repr__(self):
        """Return the repr string of this Backtest."""
        return str(self)

    def pretty(self,
               suppress_tradeseries: bool = True,
               suppress_trades: bool = True,
               suppress_charts: bool = True,
               suppress_chart_candles: bool = True,
               ):
        """Return a formatted, indented string representation of this object.

        Optionally suppress_datapoints to reduce output size when not needed.
        """
        return json.dumps(self.to_clean_dict(
            suppress_tradeseries=suppress_tradeseries,
            suppress_trades=suppress_trades,
            suppress_charts=suppress_charts,
            suppress_chart_candles=suppress_chart_candles,
            ),
            indent=4,
            )

    def commit_calculated_range(self, start_dt, end_dt):
        """Set the committed coverage; the only code that changes it.

        The coverage is the period for which every TradeSeries is fully
        calculated, so callers commit it only after the work it describes is
        verified.  Both values are datetimes or strings, or both are None to
        say nothing has been calculated.  They are stored as text.

        Raises:
            ValueError: if only one value is None or start_dt is after
                end_dt.  Nothing is changed in that case.
        """
        class_name = type(self).__name__
        if (start_dt is None) != (end_dt is None):
            log.critical(f"{class_name}.commit_calculated_range: start_dt="
                         f"{start_dt!r} and end_dt={end_dt!r} must both be "
                         "None or both be dates")
            raise ValueError("Coverage start_dt and end_dt must both be "
                             f"None or both be dates, got {start_dt!r} and "
                             f"{end_dt!r}")
        new_start = dt_as_str(start_dt)
        new_end = dt_as_str(end_dt)
        if new_start is not None and dt_as_dt(new_start) > dt_as_dt(new_end):
            log.critical(f"{class_name}.commit_calculated_range: start_dt="
                         f"{new_start} is after end_dt={new_end}")
            raise ValueError(f"Coverage start_dt {new_start} cannot be "
                             f"after end_dt {new_end}")
        self.start_dt = new_start
        self.end_dt = new_end

    def load_charts(self, start_dt=None, end_dt=None):
        """Load the Chart for this Backtest based on its range and symbol.

        This is the base data for calculating trades.  Charts load the
        explicit start_dt and end_dt range when both are given, otherwise
        the requested range.  Each Chart's own dates are set to the earliest
        and latest 1m candles available from storage.  The Backtest's
        coverage (start_dt and end_dt) and requested range are left
        unchanged.

        Raises:
            ValueError: if only one of start_dt and end_dt is given.
        """
        if (start_dt is None) != (end_dt is None):
            log.critical(f"{type(self).__name__}.load_charts: bt_id="
                         f"{self.bt_id} start_dt={start_dt!r} and end_dt="
                         f"{end_dt!r} must both be given or both be None")
            raise ValueError("start_dt and end_dt must both be given or "
                             f"both be None, got {start_dt!r} and "
                             f"{end_dt!r}")
        if start_dt is None:
            start_dt = self.requested_start_dt
            end_dt = self.requested_end_dt
        load_start = dt_as_str(start_dt)
        load_end = dt_as_str(end_dt)
        # Build candle charts, retrieving candles from storage
        self.chart_tf = Chart(c_timeframe=self.timeframe,
                              c_trading_hours=self.trading_hours,
                              c_symbol=self.symbol,
                              c_start=load_start,
                              c_end=load_end,
                              autoload=True,
                              )
        self.chart_1m = Chart(c_timeframe="1m",
                              c_trading_hours=self.trading_hours,
                              c_symbol=self.symbol,
                              c_start=load_start,
                              c_end=load_end,
                              autoload=True)
        first_candle_dt = self.chart_1m.c_candles[0].c_datetime
        last_candle_dt = self.chart_1m.c_candles[-1].c_datetime
        # Adjust the chart timeframes to match the loaded candles
        self.chart_tf.c_start = first_candle_dt
        self.chart_tf.c_end = last_candle_dt
        self.chart_1m.c_start = first_candle_dt
        self.chart_1m.c_end = last_candle_dt

    def load_lean_candles_1m(self, start_dt=None, end_dt=None):
        """Return open-market 1m LeanCandle objects for this Backtest.

        Candles cover the explicit start_dt to end_dt range when both are
        given, otherwise this Backtest's coverage (start_dt and end_dt), and
        are filtered for trading hours and closure events exactly as
        Chart.load_candles does for a 1m Chart, but are streamed from storage
        straight into LeanCandle objects for high throughput calculation
        operations.  Unlike load_charts() this builds no Chart and leaves the
        Backtest's dates untouched, nor does it attach the result to the
        Backtest.

        Raises:
            ValueError: if only one of start_dt and end_dt is given, or if
                neither is given and the Backtest has no coverage.
        """
        if (start_dt is None) != (end_dt is None):
            log.critical(f"{type(self).__name__}.load_lean_candles_1m: "
                         f"bt_id={self.bt_id} start_dt={start_dt!r} and "
                         f"end_dt={end_dt!r} must both be given or both be "
                         "None")
            raise ValueError("start_dt and end_dt must both be given or "
                             f"both be None, got {start_dt!r} and "
                             f"{end_dt!r}")
        if start_dt is None:
            start_dt = self.start_dt
            end_dt = self.end_dt
        if start_dt is None:
            log.critical(f"{type(self).__name__}.load_lean_candles_1m: "
                         f"bt_id={self.bt_id} has no coverage to load and "
                         "no explicit range was given")
            raise ValueError(f"Backtest {self.bt_id} has no coverage and "
                             "no explicit range was given")
        load_start = dt_as_str(start_dt)
        load_end = dt_as_str(end_dt)
        candles = get_lean_candles(
            start_epoch=dt_to_epoch(load_start),
            end_epoch=dt_to_epoch(load_end),
            timeframe="1m",
            symbol=self.symbol.ticker,
        )
        events = get_events(symbol=self.symbol.ticker,
                            categories=["Closed"],
                            )
        return self.symbol.filter_open_candles(
            candles=candles,
            trading_hours=self.trading_hours,
            events=events,
            start_dt=load_start,
            end_dt=load_end,
        )

    def delete_from_storage(self,
                            include_tradeseries: bool = True,
                            include_trades: bool = True,
                            ):
        """Delete this object from central storage if it exists by bt_id.

        Optionally (default=True) also remove all TradeSeries and Trade
        objects matching this object's bt_id.
        """
        result = {"backtest": None, "tradeseries": []}

        result["backtest"] = delete_backtests_by_field(
                symbol=self.symbol,
                field="bt_id",
                value=self.bt_id,
                )
        if include_tradeseries:
            for ts in self.tradeseries:
                result["tradeseries"].append(ts.delete_from_storage(
                    include_trades=include_trades,
                    ))

        return result

    def count_tradeseries(self):
        """Return the number of TradeSeries currently attached."""
        if self.tradeseries is None:
            return 0
        else:
            return len(self.tradeseries)

    def count_trades(self):
        """Return the number of Trades currently attached."""
        count = 0
        for ts in self.tradeseries:
            count += ts.count_trades()
        return count

    def update_tradeseries(self,
                           ts,
                           clear_storage: bool = True):
        """Add an existing TradeSeries to this Backtest.

        Typically used for pulling results from previous runs to update
        with new data.  If a TradeSeries with the same ts_id is already
        attached, this will replace it.  clear_storage controls whether
        the replaced TradeSeries is deleted from storage.
        """
        if self.tradeseries is None:
            self.tradeseries = []
        # Associate this TradeSeries with this Backtest
        ts.update_bt_id(self.bt_id)
        # Remove any existing TradeSeries with the same ts_id in case this
        # is an update rather than new addition
        self.remove_tradeseries(ts.ts_id, clear_storage=clear_storage)
        # Add the tradeseries to the Backtest
        self.tradeseries.append(ts)
        self.sort_tradeseries()

    def remove_tradeseries(self,
                           ts_id,
                           clear_storage: bool = True):
        """Removes any TradeSeries with the given ts_id from the Backtest.

        Optionally remove TradeSeries and it's Trades from storage as well
        (default = True).
        """
        # Delete TradeSeries and associated Trades from storage
        if clear_storage:
            delete_tradeseries_by_field(symbol=self.symbol.ticker,
                                        field="ts_id",
                                        value=ts_id,
                                        )
            delete_trades_by_field(symbol=self.symbol.ticker,
                                   field="ts_id",
                                   value=ts_id,
                                   )
        # Rebuild Backtest's list of TradeSeries, excluding any matching ts_id
        self.tradeseries = [ts for ts in self.tradeseries if ts.ts_id != ts_id]
        return True

    def sort_tradeseries(self):
        """Sort attached TradeSeries in ascending ts_id order."""
        self.tradeseries.sort(key=lambda t: t.ts_id)

    def load_tradeseries(self, include_trades=True, *,
                         start_dt=None, end_dt=None,
                         trade_series_ids=None):
        """Load and attach all TradeSeries matching this bt_id from storage.

        This will replace any currently attached tradeseries.
        Optional trade_series_ids restricts the loaded series. An empty or
        omitted list loads all series for this Backtest.
        Optional dates bound Trade opens inclusively when include_trades=True,
        without changing stored backtest or series date-range metadata.
        """
        date_bounds = {}
        if start_dt is not None:
            date_bounds["start_dt"] = start_dt
        if end_dt is not None:
            date_bounds["end_dt"] = end_dt
        self.tradeseries = get_tradeseries_by_field(
            field="bt_id",
            value=self.bt_id,
            include_trades=include_trades,
            **(
                {"trade_series_ids": trade_series_ids}
                if trade_series_ids else {}
            ),
            **date_bounds,
            )
        self.sort_tradeseries()

    def restrict_dates(self,
                       new_start_dt: str,
                       new_end_dt: str,
                       update_storage: bool = False,
                       ):
        """Trim the Backtest's datetime range and all attached TradeSeries.

        Removes Trades outside the new range.  Pass update_storage=True to
        also persist the changes (destructive).  Typically used to clean up
        failed partial runs or to analyze a targeted sub-range.  The new range
        becomes both the committed coverage (start_dt and end_dt) and the
        requested range, recording the trimmed range as the new intent.

        Every range check runs before anything changes, so a rejected call
        leaves the Backtest, its charts and its TradeSeries untouched.  With
        update_storage=True the narrower Backtest is stored before any stored
        TradeSeries or Trades are trimmed, so a stored Backtest never claims
        more than its stored TradeSeries hold and an interrupted run can be
        repeated with the same dates.

        Raises:
            ValueError: if the backtest has no coverage or the new range is
                not inside the coverage of the Backtest and the range of
                every loaded Chart and attached TradeSeries.
        """
        if self.start_dt is None:
            log.critical(f"{type(self).__name__}.restrict_dates: bt_id="
                         f"{self.bt_id} has no coverage to restrict")
            raise ValueError(f"Backtest {self.bt_id} has no coverage to "
                             "restrict")
        new_start = dt_as_str(new_start_dt)
        new_end = dt_as_str(new_end_dt)
        ns = dt_as_dt(new_start)
        ne = dt_as_dt(new_end)
        # Ensure new dates don't expand the daterange, they should only reduce
        # or keep unchanged
        if ns < dt_as_dt(self.start_dt):
            raise ValueError(f"new_start_dt {new_start_dt} cannot be earlier "
                             f"than the current self.start_dt {self.start_dt}")
        if ne > dt_as_dt(self.end_dt):
            raise ValueError(f"new_end_dt {new_end_dt} cannot be later "
                             f"than the current self.end_dt {self.end_dt}")
        # Check the charts and each TradeSeries up front so a failure there
        # cannot leave the Backtest trimmed while they are not
        for chart in (self.chart_tf, self.chart_1m):
            if chart is not None and (ns < dt_as_dt(chart.c_start)
                                      or ne > dt_as_dt(chart.c_end)):
                raise ValueError(
                    f"new range {new_start} to {new_end} is not inside "
                    f"the {chart.c_timeframe} chart range {chart.c_start} "
                    f"to {chart.c_end}")
        for ts in self.tradeseries:
            if (ns < dt_as_dt(ts.start_dt)
                    or ne > dt_as_dt(ts.end_dt)):
                raise ValueError(
                    f"new range {new_start} to {new_end} is not inside "
                    f"TradeSeries {ts.ts_id} range {ts.start_dt} to "
                    f"{ts.end_dt}")
        # Commit the new coverage and request together, then store the
        # narrower Backtest before the stored TradeSeries are trimmed
        self.commit_calculated_range(new_start, new_end)
        self.requested_start_dt = new_start
        self.requested_end_dt = new_end
        if update_storage:
            self.delete_from_storage(
                include_tradeseries=False, include_trades=False)
            _dhstore('store_backtests', backtests=[self])
        # Update the attached Charts for the new dates as well if loaded
        if self.chart_tf is not None:
            self.chart_tf.restrict_dates(new_start_dt=new_start,
                                         new_end_dt=new_end,
                                         )
        if self.chart_1m is not None:
            self.chart_1m.restrict_dates(new_start_dt=new_start,
                                         new_end_dt=new_end,
                                         )
        # Update all attached TradeSeries
        for ts in self.tradeseries:
            ts.restrict_dates(new_start_dt=new_start,
                              new_end_dt=new_end,
                              update_storage=update_storage,
                              )

    def get_autoclose_time_by_date(self,
                                   candle_date,
                                   closed_events,
                                   default_autoclose):
        """Determine autoclose time for a date, accounting for early closures.

        Returns adjusted time (5 min before close) only when earlier than
        the default autoclose.  Autoclose may not be used in all subclasses.

        Args:
            candle_date (datetime.date): Date to check (must be datetime.date)
            closed_events (list): List of Event objects with Closed category
            default_autoclose: Default autoclose time, can be datetime.time or
                               str in "HH:MM:SS" format

        Returns:
            datetime.time: Adjusted autoclose time (5 minutes before actual
                          close) if closure is before default, or
                          default_autoclose if no early close event found or
                          if closure time is after the default autoclose.
        """
        # Ensure default_autoclose is a datetime.time object
        if isinstance(default_autoclose, str):
            default_autoclose = dt_as_dt(
                f"2000-01-01 {default_autoclose}").time()

        # Ensure candle_date is a datetime.date object
        if not isinstance(candle_date, dt.date):
            raise TypeError(f"candle_date must be datetime.date, got "
                            f"{type(candle_date).__name__}")

        # Find events that start on this date with Closed category
        for event in closed_events:
            event_start_date = dt_as_dt(event.start_dt).date()
            # Check if event starts on this date and is a Closed event
            if (event_start_date == candle_date and
                    event.category == "Closed"):
                close_time = dt_as_dt(event.start_dt).time()
                # Only apply early close if it's actually before default
                if close_time < default_autoclose:
                    # Calculate autoclose as 5 minutes before
                    close_dt = dt.datetime.combine(
                        candle_date, close_time
                    ) - timedelta(minutes=5)
                    autoclose_time = close_dt.time()
                    log.info(f"Early close event detected for {candle_date}:"
                             f" market closes at {close_time}.  Setting "
                             f"autoclose to {autoclose_time}")
                    return autoclose_time
        # If no early close event found for this date, or if closure is after
        # default autoclose, return default autoclose time
        return default_autoclose

    def close_if_past_autoclose(self,
                                trade,
                                current_candle,
                                prev_candle,
                                autoclose_time,
                                current_time,
                                log_id=""):
        """Close an open trade if the current candle exceeds autoclose_time.

        Failsafe to catch edge cases where trades extend past autoclose
        (e.g., from overnight sessions).  Uses prev candle's open as exit.

        Args:
            trade: Trade object to potentially close
            current_candle: Current Candle object being evaluated
            prev_candle: Previous Candle object (or None on first iteration)
            autoclose_time (datetime.time): Expected autoclose time
            current_time (datetime.time): Current candle time
            log_id (str): Backtest ID for logging

        Returns:
            bool: True if trade was closed by this method, False otherwise
        """
        if current_time > autoclose_time and trade.is_open:
            cnow = f"candle={dt_as_str(prev_candle.c_datetime)}"
            log.warn(f"{log_id} {cnow} action=failsafe_autoclose msg='"
                     f"Forcing close: current time {current_time} exceeds"
                     f" autoclose {autoclose_time}. Closing at previous"
                     f" candle open: {prev_candle.c_open}'")
            trade.close(price=prev_candle.c_open, dt=prev_candle.c_datetime)
            trade.tags.append("autoclosed")
            trade.tags.append("failsafe_close")
            return True
        return False

    def config_from_storage(self,
                            bt_id: str = None,
                            load_charts: bool = True,
                            load_tradeseries: bool = True,
                            ):
        """Reconfigure this instance from a stored backtest matching bt_id.

        Retrieves the stored backtest with the same bt_id and copies its
        attributes onto this object, restoring dates (including
        requested_start_dt and requested_end_dt) to str and the symbol to
        a Symbol, then runs incorporate_parameters().  The coverage is
        restored through commit_calculated_range(), so a stored backtest that
        never completed a calculation keeps start_dt and end_dt as None.
        Optionally provide a
        bt_id if the stored bt_id differs from this one.  Optionally also
        load charts and any TradeSeries (and their attached Trade() objects)
        matching by bt_id and ts_id respectively.

        Returns:
            bool: True if a stored backtest was found and applied, False if
                none was found and this object keeps the configuration it was
                called with (its parameters are not incorporated here).

        Raises:
            Exception: if more than one stored backtest matches bt_id.
            KeyError: if the stored backtest lacks requested_start_dt or
                requested_end_dt.  Nothing is applied to this object in that
                case; the stored document must be migrated first.
        """
        class_name = type(self).__name__
        time_config_from_storage = tpc()
        log.info(f"bt_id={self.bt_id} Starting storage-based configuration")
        if bt_id is None:
            bt_id = self.bt_id
        log.info(f"bt_id={self.bt_id} Getting backtest from storage by bt_id")
        bts = get_backtests_by_field(field="bt_id",
                                     value=bt_id,
                                     )
        if len(bts) < 1:
            log.info(f"bt_id={self.bt_id} No backtest found in storage with "
                     f"bt_id={bt_id} to configure this instance from.  Will "
                     "use config as called")
            log.info(f"bt_id={self.bt_id} Finished storage-based "
                     "configuration")
            self.sort_tradeseries()
            return False
        if len(bts) > 1:
            log.critical(f"{class_name}.config_from_storage: "
                         f"{len(bts)} backtests found for bt_id={bt_id}")
            raise Exception("Too many backtests found in storage with "
                            f"bt_id={bt_id}, there can be only one!  (but we "
                            f"found {len(bts)})")
        bt = bts[0]
        # A stored document from before the requested range existed has to be
        # migrated; silently reusing this object's values would hide that.
        missing_keys = [key for key in ("requested_start_dt",
                                        "requested_end_dt")
                        if key not in bt]
        if missing_keys:
            log.critical(f"{class_name}.config_from_storage: stored "
                         f"backtest bt_id={bt_id} lacks {missing_keys}")
            raise KeyError(f"Stored backtest bt_id={bt_id} lacks "
                           f"{missing_keys}; migrate the stored document")
        log.info(f"bt_id={self.bt_id} Matching bt_id found stored, "
                 "reconfiguring this Backtest to match stored settings")

        # Define attributes that should NOT be restored from storage dict
        EXCLUDE_FROM_RESTORE = {
            '_id',             # MongoDB unique record identifier
            'chart_tf',       # Reset to None, optionally loaded later
            'chart_1m',       # Reset to None, optionally loaded later
            'tradeseries',    # Reset to [], optionally loaded later
            'prefer_stored',  # Behavior flag, set to False after config
            'autoload_charts',  # Behavior flag if present
        }

        # Apply all stored attributes except excluded ones; the coverage goes
        # through its writer so it is validated and stored as text
        self.commit_calculated_range(bt["start_dt"], bt["end_dt"])
        for key, value in bt.items():
            if key in EXCLUDE_FROM_RESTORE or key in ("start_dt", "end_dt"):
                continue
            setattr(self, key, value)

        # Stored documents hold plain values, so restore the proper types
        if not isinstance(self.requested_start_dt, str):
            self.requested_start_dt = dt_as_str(self.requested_start_dt)
        if not isinstance(self.requested_end_dt, str):
            self.requested_end_dt = dt_as_str(self.requested_end_dt)
        if isinstance(self.symbol, str):
            self.symbol = get_symbol_by_ticker(ticker=self.symbol)

        # Reset prefer_stored after successful config to prevent recursive
        # reconfiguration if config_from_storage() is called again
        self.prefer_stored = False

        # Incorporate parameters now that we've reconfigured self.parameters
        self.incorporate_parameters()
        log.info(f"bt_id={self.bt_id} Finished reconfiguring self to match")
        if load_charts:
            log.info(f"bt_id={self.bt_id} load_charts=True Running self"
                     ".load_charts()")
            self.load_charts()
            log.info(f"bt_id={self.bt_id} Finished running self"
                     ".load_charts()")
        if load_tradeseries:
            log.info(f"bt_id={self.bt_id} load_tradeseries=True Running self"
                     ".load_tradeseries()")
            self.load_tradeseries()
            log.info(f"bt_id={self.bt_id} Finished running self."
                     "load_tradeseries()")
        log.info(f"bt_id={self.bt_id} Sorting tradeseries with self"
                 ".sort_tradeseries()")
        self.sort_tradeseries()
        log.info(f"bt_id={self.bt_id} Finished self.sort_tradeseries()")
        elapsed_config_from_storage = tpc() - time_config_from_storage
        log.info(
            f"TIMING_config_from_storage: {elapsed_config_from_storage:.2f}s"
        )
        log.info(f"bt_id={self.bt_id} Finished {class_name}"
                 ".config_from_storage()")

        return True

    def incorporate_parameters(self):
        """Placeholder for subclasses to validate and set up custom parameters.

        This will vary greatly from one type of backtest to another.  It runs
        during __init__ (see there for when), so it must work from
        self.parameters and the attributes the base sets, not from anything a
        subclass sets after calling super().__init__().
        """
        pass

    def finish_backtest_setup(self):
        """Placeholder for subclasses to finish their own setup.

        Runs last in __init__, after the parameters are incorporated (or the
        object was configured from storage) and any charts were loaded.  Use
        it for values that depend on the incorporated parameters, such as a
        trade_family label.
        """
        pass

    def calculate(self):
        """Placeholder for subclasses to calculate TradeSeries from chart data.

        This will vary greatly from one type of backtest to another.  At
        the end of the run it will likely need to store the Backtest along
        with its child TradeSeries and grandchild Trades.
        """
        pass


class TradePlan():
    """Core data type for a trade plan with an attached TradeSeries.

    Stores identity, parameters, and serialization behavior. Analysis,
    reporting, and visualization behavior are provided by backtesting
    subclasses.

    Args:
        contracts: Number of contracts this plan is calculated with.
        con_fee: Per-contract fee as a float.
        tp_id: Optional unique trade plan identifier string.  If None,
            generated from other attributes and a uuid suffix.
        tp_id_short: Human-readable prefix of tp_id with the uuid shortened to
            it's last 8 characters.
        name: Name string used for integrity checks and cleanup.
        id_slug: Short identifier string used in output labels.
        tags: Optional list of machine-oriented classifier tags.
        cfg_label: Descriptive configuration label string for this plan.
        profit_perc: Profit percentage target for this plan.
        start_dt: Start datetime string for the analysis window.
        end_dt: End datetime string for the analysis window.
        drawdown_open: Opening drawdown distance.
        drawdown_limit: Maximum drawdown distance.
        notes: Optional list of human-readable notes.
        thresholds: Thresholds dict or instance applied to this plan.
        tradeseries: TradeSeries object attached to this plan.
        trade_configurations: List of dicts describing how a trader
            would configure an external trading tool to reproduce this
            plan.
        how_gl_heatmap_viz: Optional path to hour-of-week heatmap.
        weekly_price_overlay_visuals: Optional list of visual paths.
        created_dt: ISO datetime string set at creation.  Defaults to now.
        created_epoch: Integer Unix timestamp set at creation.
        uniq_id: Raw 32-char hex uuid.  Generated if None.
    """

    def __init__(self,
                 contracts: int,
                 con_fee=float(0),
                 tp_id=None,
                 name: str = DEFAULT_OBJ_NAME,
                 id_slug=None,
                 tags=None,
                 cfg_label=None,
                 profit_perc=100,
                 start_dt=None,
                 end_dt=None,
                 drawdown_open=None,
                 drawdown_limit=None,
                 notes=None,
                 thresholds=None,
                 tradeseries=None,
                 trade_configurations: list = None,
                 how_gl_heatmap_viz=None,
                 weekly_price_overlay_visuals=None,
                 created_dt=None,
                 created_epoch=None,
                 uniq_id: str = None,
                 ):
        """Initialize a TradePlan instance."""
        self.contracts = contracts
        self.con_fee = con_fee
        self.tp_id = tp_id
        self.override_tp_id = False if self.tp_id is None else True
        # Generate uniq_id first; all other ID fields derive from it.
        self.uniq_id = (
            uniq_id if uniq_id is not None
            else new_uuid()
        )
        self.name = name
        self.id_slug = id_slug
        self.tags = normalize_list_of_strings(tags, "TradePlan.tags")
        self.cfg_label = cfg_label
        self.profit_perc = profit_perc
        self.start_dt = start_dt
        self.end_dt = end_dt
        self.drawdown_open = drawdown_open
        self.drawdown_limit = drawdown_limit
        self.notes = normalize_list_of_strings(notes, "TradePlan.notes")
        self.thresholds = {} if thresholds is None else thresholds
        self.replace_tradeseries(tradeseries)
        self.trade_configurations = self.validate_trade_configurations(
            trade_configurations
        )
        self.how_gl_heatmap_viz = how_gl_heatmap_viz
        self.weekly_price_overlay_visuals = weekly_price_overlay_visuals
        if self.weekly_price_overlay_visuals is None:
            self.weekly_price_overlay_visuals = []
        if created_dt is not None:
            self.created_dt = created_dt
        else:
            self.created_dt = dt_as_str(dt.datetime.now())
        if created_epoch is not None:
            self.created_epoch = created_epoch
        else:
            self.created_epoch = dt_to_epoch(self.created_dt)
        # If both tp_id and uuid are explicitly provided, tp_id must contain
        # the uuid value.
        if tp_id is not None and uniq_id is not None:
            if self.uniq_id not in self.tp_id:
                raise ValueError(
                    f"TradePlan tp_id {self.tp_id!r} does not contain "
                    f"uniq_id {self.uniq_id!r}"
                )

    @classmethod
    def validate_trade_configurations(cls, value):
        """Validate and normalize a trade_configurations list.

        Enforces only the generic structural contract shared by all
        trade types: a list of dicts, each with a non-blank
        "trade_type" string and a non-blank "ts_id".  Trade-type-
        specific validation (e.g. a registry of known trade_type
        values) is intentionally left to calling code outside this
        library.  Subclasses may override this to apply additional or
        stricter rules.
        """
        if value is None:
            return []
        if not isinstance(value, list):
            raise ValueError(
                f"trade_configurations must be a list, got {type(value)!r}"
            )
        for i, entry in enumerate(value):
            if not isinstance(entry, dict):
                raise ValueError(
                    f"trade_configurations[{i}] must be a dict, got "
                    f"{type(entry)!r}"
                )
            trade_type = entry.get("trade_type")
            if not trade_type or not str(trade_type).strip():
                raise ValueError(
                    f"trade_configurations[{i}] must include a non-blank "
                    "'trade_type'"
                )
            if not entry.get("ts_id"):
                raise ValueError(
                    f"trade_configurations[{i}] must include a non-blank "
                    "'ts_id'"
                )
        return list(value)

    def replace_tradeseries(self, ts):
        """Replace attached TradeSeries and update tp_id accordingly."""
        self.tradeseries = deepcopy(ts)
        if not self.override_tp_id:
            if ts is None:
                prefix = (
                    f"NoTradeSeries_{self.id_slug}_{self.cfg_label}"
                )
            else:
                prefix = (
                    f"{ts.ts_id}_{self.id_slug}_{self.cfg_label}"
                )
            self.tp_id = f"{prefix}_{self.uniq_id}"
            # Short form: preserve human-readable prefix, shorten uniq_id.
            self.tp_id_short = f"{prefix}_{self.uniq_id[-8:]}"
        else:
            # override_tp_id: tp_id provided externally; build short form.
            # Strip the uuid suffix to recover the human-readable prefix.
            if (self.tp_id and self.uniq_id
                    and self.tp_id.endswith(f"_{self.uniq_id}")):
                prefix = self.tp_id[: -(len(self.uniq_id) + 1)]
                self.tp_id_short = f"{prefix}_{self.uniq_id[-8:]}"
            else:
                self.tp_id_short = self.tp_id

    def source_ts_ids(self):
        """Return sorted unique source ts_ids from trades in real time."""
        if self.tradeseries is None or self.tradeseries.trades is None:
            return []
        return sorted({str(t.ts_id) for t in self.tradeseries.trades})

    def to_json(self):
        """Return a JSON string of this TradePlan, normalizing types."""
        w = deepcopy(self.__dict__)
        w["trade_ids"] = []
        if w["tradeseries"] is not None:
            w["tradeseries"] = self.tradeseries.to_clean_dict(
                suppress_trades=True,
            )
            trade_ids = []
            for t in self.tradeseries.trades:
                if not hasattr(t, "trade_id"):
                    raise ValueError(
                        "TradePlan serialization requires each trade to "
                        "have trade_id"
                    )
                if not isinstance(t.trade_id, str) or not t.trade_id:
                    raise ValueError(
                        "TradePlan serialization found invalid trade_id"
                    )
                trade_ids.append(t.trade_id)
            w["trade_ids"] = trade_ids
        if not isinstance(w["thresholds"], dict):
            w["thresholds"] = w["thresholds"].to_clean_dict()
        return json.dumps(w)

    def to_clean_dict(self):
        """Return normalized plain dict by round-tripping through JSON."""
        return json.loads(self.to_json())

    def __str__(self):
        """Return string representation of this TradePlan's __dict__."""
        return str(self.__dict__)

    def __repr__(self):
        """Return a detailed string representation for debugging."""
        return str(self.__dict__)

    def pretty(self):
        """Return a pretty-printed JSON string of this TradePlan."""
        return json.dumps(self.to_clean_dict(), indent=4)

    def list_trades(self, one_line=True, out_console=False,
                    out_path=None, out_file=None):
        """Return all Trades in single-line or pretty-printed format."""
        results = []
        for t in self.tradeseries.trades:
            if one_line:
                results.append(t.brief())
            else:
                results.append(t.pretty())
        if out_console:
            print(results)
        if out_path is not None:
            if out_file is None:
                out_file = (f"tradeslist.{self.id_slug}.{self.cfg_label}"
                            f".perc{self.profit_perc}.txt")
            out_file = Path(out_path) / out_file
            with open(out_file, "w") as f:
                for line in results:
                    f.write("".join([line, "\n"]))
            log_say(f"Wrote {out_file}")
        return results


class StoredImage():
    """Image stored in MongoDB GridFS with a metadata record.

    Binary data lives in GridFS and is retrieved on demand via
    load_data() or dhstore.get_image_data(image_id).  This class
    holds metadata only; no binary attribute is stored here.

    Args:
        name: Descriptive name matching the role of the image
            (e.g., the chart filename stem).  Must be a non-blank,
            non-None string; raises ValueError at construction if
            blank or None.  Defaults to DEFAULT_OBJ_NAME.  Test
            objects must include "DELETEME" in this field.
        image_id: Stable unique ID generated at object creation as
            f"{name}_{uuid_no_hyphens}".  Set before storage;
            never changes after creation.  Used as the primary key
            for all retrieval and deletion operations.  If None,
            generated automatically.
        image_id_short: Short form of image_id with the uuid
            portion abbreviated to its last 8 hex chars, prefixed
            by the name (e.g. ``f"{name}_{uuid[-8:]}"``).  Set
            automatically; use in log messages for brevity.
        content_type: MIME type string (e.g., "image/jpeg").
        filename: Original filename string for reference.
        description: Optional human-readable description.
        parent_collection: Collection name of the parent document.
        parent_id_field: Field name of the parent's unique ID.
        parent_id_value: Value of the parent's unique ID.
        created_epoch: Integer Unix timestamp set at creation.
            Defaults to now.  Not used in image_id generation.
        created_dt: ISO datetime string derived from created_epoch.
            Set automatically from created_epoch if not supplied.
        tags: Optional list of string tags.
        uniq_id: Raw 32-char hex uuid.  Generated if None.
    """

    _EQ_FIELDS: frozenset = frozenset({
        "image_id", "name", "content_type", "description", "tags",
    })
    _EQ_EXCLUDE: frozenset = frozenset({
        "created_epoch", "created_dt", "uniq_id", "image_id_short", "filename",
        "parent_collection", "parent_id_field", "parent_id_value",
    })

    def __init__(
            self,
            name: str = DEFAULT_OBJ_NAME,
            image_id: str = None,
            content_type: str = "image/jpeg",
            filename: str = None,
            description: str = None,
            parent_collection: str = None,
            parent_id_field: str = None,
            parent_id_value=None,
            created_epoch: int = None,
            created_dt: str = None,
            tags: list = None,
            uniq_id: str = None,
            ):
        """Initialize a StoredImage instance."""
        # Enforce non-blank name so integrity checks always identify it.
        if not name or not str(name).strip():
            raise ValueError(
                "StoredImage name must be a non-blank, non-None string; "
                f"got {name!r}"
            )
        self.name = name
        if created_epoch is None:
            self.created_epoch = int(dt.datetime.now().timestamp())
        else:
            self.created_epoch = created_epoch
        # Derive ISO datetime string from the stored epoch.
        if created_dt is None:
            self.created_dt = dt_as_str(
                dt_from_epoch(self.created_epoch)
            )
        else:
            self.created_dt = created_dt
        # Generate uniq_id first; all other ID fields derive from it.
        self.uniq_id = (
            uniq_id if uniq_id is not None
            else new_uuid()
        )
        if image_id is None:
            self.image_id = f"{self.name}_{self.uniq_id}"
        else:
            self.image_id = image_id
        # Short form: prefix + last 8 hex chars of uniq_id for log messages.
        self.image_id_short = f"{self.name}_{self.uniq_id[-8:]}"
        # Sanity: if both image_id and uniq_id are explicitly provided, they
        # must be consistent — image_id must contain the uniq_id value.
        if image_id is not None and uniq_id is not None:
            if self.uniq_id not in self.image_id:
                raise ValueError(
                    f"StoredImage image_id {self.image_id!r} does not "
                    f"contain uniq_id {self.uniq_id!r}"
                )
        self.content_type = content_type
        self.filename = filename
        self.description = description
        self.parent_collection = parent_collection
        self.parent_id_field = parent_id_field
        self.parent_id_value = parent_id_value
        self.tags = normalize_list_of_strings(tags, "StoredImage.tags")

    def __eq__(self, other):
        """Return True if image_id and name match."""
        # Guard: if other is not a StoredImage (e.g. it is None or a list),
        # isinstance returns False and Python short-circuits here without
        # calling getattr on the wrong type, so no AttributeError can occur.
        return isinstance(other, StoredImage) and all(
            getattr(self, f) == getattr(other, f)
            for f in self._EQ_FIELDS
        )

    def __repr__(self):
        """Return a concise developer-facing representation."""
        return (
            f"StoredImage(name={self.name!r}, "
            f"image_id={self.image_id!r})"
        )

    def __str__(self):
        """Return string form of the clean metadata dict."""
        return str(self.to_clean_dict())

    def to_json(self):
        """Return a JSON representation with custom types normalized.

        Converts non-serializable types to strings for portability.
        All fields on this class are already JSON-compatible; this method
        is provided to follow the standard to_json/to_clean_dict pattern.
        Binary data is not included; call load_data() to retrieve bytes.
        """
        return json.dumps(deepcopy(self.__dict__))

    def to_clean_dict(self):
        """Return a plain dict of all metadata fields (no binary).

        Suitable for JSON serialization and MongoDB storage.
        Binary data is not included; call load_data() for bytes.
        """
        return json.loads(self.to_json())

    @classmethod
    def from_dict(cls, d: dict):
        """Reconstruct a StoredImage from a metadata dict.

        Suitable for rebuilding from MongoDB documents returned by
        dhstore.get_images_metadata_by_field() or list_images().

        Args:
            d: Dict with StoredImage metadata keys.

        Returns:
            StoredImage instance.
        """
        return cls(
            name=d.get("name", DEFAULT_OBJ_NAME),
            image_id=d.get("image_id"),
            content_type=d.get("content_type", "image/jpeg"),
            filename=d.get("filename"),
            description=d.get("description"),
            parent_collection=d.get("parent_collection"),
            parent_id_field=d.get("parent_id_field"),
            parent_id_value=d.get("parent_id_value"),
            created_epoch=d.get("created_epoch"),
            created_dt=d.get("created_dt"),
            tags=d.get("tags"),
            uniq_id=d.get("uniq_id"),
        )

    def load_data(self) -> bytes:
        """Return the raw binary data for this image from GridFS.

        Delegates to dhstore.get_image_data() via the lazy import
        wrapper to avoid circular imports.

        Returns:
            bytes: Raw binary content of the stored image.
        """
        # Import dhstore lazily to avoid circular import at module load.
        import dhtrader.dhstore as dhstore
        return dhstore.get_image_data(self.image_id)


__all__ = [
    "CANDLE_TIMEFRAMES",
    "BEGINNING_OF_TIME",
    "MARKET_ERAS",
    "bot",
    "get_symbol_by_ticker",
    "get_candles",
    "get_lean_candles",
    "get_events",
    "get_indicator_datapoints",
    "store_indicator_datapoints",
    "store_indicator",
    "get_trades_by_field",
    "get_tradeseries_by_field",
    "delete_tradeseries_by_field",
    "delete_tradeseries",
    "delete_trades_by_field",
    "delete_trades",
    "delete_backtests_by_field",
    "delete_backtests",
    "Symbol",
    "Candle",
    "LeanCandle",
    "Chart",
    "Event",
    "Day",
    "IndicatorDataPoint",
    "Indicator",
    "IndicatorSMA",
    "IndicatorEMA",
    "IndicatorRSI",
    "Trade",
    "TradePlan",
    "TradeSeries",
    "Backtest",
    "StoredImage",
]

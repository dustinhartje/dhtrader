"""Tests for dhcommon utility functions and constants."""
import json
import inspect
import logging
from pathlib import Path
from types import SimpleNamespace
import pytest
import signal
from datetime import datetime, timedelta, date
from dhtrader import (
    bot,
    check_tf_th_compatibility,
    diff_dicts,
    dow_name,
    dt_as_date,
    dt_as_dt,
    dt_as_str,
    dt_as_time,
    dt_from_epoch,
    dt_to_epoch,
    Event,
    expected_candle_datetimes,
    log_say,
    next_candle_boundary,
    next_candle_start,
    OperationTimer,
    previous_candle_boundary,
    rangify_candle_times,
    sort_dict,
    summarize_candles,
    Symbol,
    this_candle_start,
    timeframe_delta,
    valid_timeframe,
    valid_trading_hours,
)
from dhtrader.dhcommon import (
    _range_has_open_minute,
    canonical_session_key,
    dict_of_weeks,
    EVENT_CATEGORIES,
    storage_label_for_session_key,
    start_of_week_date,
    summarize_candle_datetimes,
    TIMEFRAMES,
    valid_event_category,
)


@pytest.mark.suppress_stdout
def test_log_say(capsys):
    """Verify log_say prints message at each supported log level."""
    for level in ["info", "debug", "warn", "error", "critical"]:
        log_say(f"test {level} message", level=level)
        captured = capsys.readouterr()
        assert f"test {level} message" in captured.out


@pytest.mark.parametrize("level, expected_level", [
    ("debug", logging.DEBUG),
    ("info", logging.INFO),
    ("warn", logging.WARNING),
    ("warning", logging.WARNING),
    ("error", logging.ERROR),
    ("critical", logging.CRITICAL),
])
def test_log_say_attributes_record_to_caller(
        caplog, capsys, level, expected_level):
    """All severities retain output and logger identity but cite the caller."""
    with caplog.at_level(logging.DEBUG, logger="dhcommon"):
        line = inspect.currentframe().f_lineno + 1
        log_say("message", level, "prefix", "suffix")

    assert capsys.readouterr().out == "prefix message suffix\n"
    record, = caplog.records
    assert record.getMessage() == "prefix message suffix"
    assert record.levelno == expected_level
    assert record.name == "dhcommon"
    assert record.funcName == "test_log_say_attributes_record_to_caller"
    assert Path(record.pathname).resolve() == Path(__file__).resolve()
    assert record.module == Path(__file__).stem
    assert record.lineno == line


def test_log_say_stacklevel_skips_wrapper(caplog, capsys):
    """A wrapper can request attribution to its caller without frame logic."""
    def wrapper():
        log_say("wrapped message", stacklevel=2)

    with caplog.at_level(logging.INFO, logger="dhcommon"):
        line = inspect.currentframe().f_lineno + 1
        wrapper()

    assert capsys.readouterr().out == "wrapped message\n"
    record, = caplog.records
    assert record.funcName == "test_log_say_stacklevel_skips_wrapper"
    assert record.lineno == line
    assert Path(record.pathname).resolve() == Path(__file__).resolve()


@pytest.mark.suppress_stdout
def test_OperationTimer_init():
    """Verify OperationTimer starts or does not start based on auto_start."""
    # Auto start (default True)
    t = OperationTimer(name="test_op")
    assert t.name == "test_op"
    assert t.start_dt is not None
    assert isinstance(t.start_dt, datetime)
    # auto_start=False should not set start_dt
    t2 = OperationTimer(name="test_op", auto_start=False)
    assert t2.start_dt is None


@pytest.mark.suppress_stdout
def test_OperationTimer_stop():
    """Verify OperationTimer.stop sets end_dt and calculates elapsed."""
    t = OperationTimer(name="test_stop")
    t.stop()
    assert t.end_dt is not None
    assert isinstance(t.end_dt, datetime)
    assert t.elapsed_dt is not None
    assert isinstance(t.elapsed_str, str)
    assert len(t.elapsed_str) > 0


@pytest.mark.suppress_stdout
def test_OperationTimer_update_elapsed():
    """Verify update_elapsed calculates elapsed from start to now."""
    t = OperationTimer(name="test_elapsed")
    t.update_elapsed()
    assert t.elapsed_dt is not None
    assert isinstance(t.elapsed_str, str)


@pytest.mark.suppress_stdout
def test_OperationTimer_create_and_verify_common_methods():
    """Test OperationTimer __init__ values, __str__, __repr__, to_clean_dict,
    to_json, and pretty.

    OperationTimer does not define __eq__, __ne__, or brief.
    """
    t = OperationTimer(name="test_common")
    assert isinstance(t, OperationTimer)
    # __init__
    assert t.name == "test_common"
    assert t.start_dt is not None
    assert isinstance(t.start_dt, datetime)
    assert t.end_dt is None
    assert t.elapsed_dt is None
    assert t.elapsed_str == ""
    assert t.auto_start is True
    expected_attrs = {
        "auto_start", "elapsed_dt", "elapsed_str",
        "end_dt", "name", "start_dt",
    }
    actual_attrs = set(vars(t).keys())
    added = actual_attrs - expected_attrs
    removed = expected_attrs - actual_attrs
    assert actual_attrs == expected_attrs, (
        "OperationTimer attributes changed. Update this "
        "test's __init__ section. "
        f"New attrs needing assertions: {sorted(added)}. "
        f"Removed attrs: {sorted(removed)}."
    )
    t.stop()
    # __str__
    assert isinstance(str(t), str)
    assert len(str(t)) > 0
    # __repr__
    assert isinstance(repr(t), str)
    assert str(t) == repr(t)
    # to_clean_dict
    d = t.to_clean_dict()
    assert isinstance(d, dict)
    assert d["name"] == "test_common"
    assert "start_dt" in d
    assert "end_dt" in d
    assert "elapsed_dt" in d
    # to_json
    j = t.to_json()
    assert isinstance(j, str)
    parsed = json.loads(j)
    assert isinstance(parsed, dict)
    assert parsed["name"] == "test_common"
    assert "start_dt" in parsed
    assert "end_dt" in parsed
    assert "elapsed_dt" in parsed
    # pretty
    p = t.pretty()
    assert isinstance(p, str)
    assert "\n" in p
    assert "test_common" in p


@pytest.mark.suppress_stdout
def test_OperationTimer_summary():
    """Verify OperationTimer.summary returns a one-line string."""
    t = OperationTimer(name="test_summary")
    t.stop()
    s = t.summary()
    assert isinstance(s, str)
    assert "test_summary" in s


@pytest.mark.suppress_stdout
def test_sort_dict():
    """Verify sort_dict returns keys in ascending order."""
    # Basic sorting
    d = {"z": 3, "a": 1, "m": 2}
    result = sort_dict(d)
    assert list(result.keys()) == ["a", "m", "z"]
    # Preserves values
    d2 = {"z": 30, "a": 10, "m": 20}
    result2 = sort_dict(d2)
    assert result2["a"] == 10
    assert result2["z"] == 30
    # Empty dict
    assert sort_dict({}) == {}
    # Single entry
    assert sort_dict({"only": "value"}) == {"only": "value"}
    # Already sorted
    d3 = {"a": 1, "b": 2, "c": 3}
    assert list(sort_dict(d3).keys()) == ["a", "b", "c"]


@pytest.mark.suppress_stdout
def test_diff_dicts():
    """Verify diff_dicts returns correct difference tuples between dicts."""
    # No difference
    assert diff_dicts({"a": 1, "b": 2}, {"a": 1, "b": 2}) == {}
    # Value difference
    assert diff_dicts(
        {"a": 1, "b": 2}, {"a": 1, "b": 3}
    ) == {"b": (2, 3)}
    # Key missing from first dict
    assert diff_dicts(
        {"a": 1}, {"a": 1, "b": 2}
    ) == {"b": (None, 2)}
    # Key missing from second dict
    assert diff_dicts(
        {"a": 1, "b": 2}, {"a": 1}
    ) == {"b": (2, None)}
    # Both empty
    assert diff_dicts({}, {}) == {}
    # Multiple differences
    result = diff_dicts(
        {"a": 1, "b": 2, "c": 3}, {"a": 9, "b": 2, "c": 8}
    )
    assert result == {"a": (1, 9), "c": (3, 8)}


@pytest.mark.suppress_stdout
def test_valid_timeframe():
    """Verify valid_timeframe accepts valid and rejects invalid timeframes."""
    valid_tfs = TIMEFRAMES
    for tf in valid_tfs:
        assert valid_timeframe(tf) is True
    # Invalid raises ValueError by default (exit=True)
    with pytest.raises(ValueError):
        valid_timeframe("invalid_tf")
    # Empty string raises ValueError
    with pytest.raises(ValueError):
        valid_timeframe("")
    # Returns False without raising when exit=False
    assert valid_timeframe("bad_tf", exit=False) is False


@pytest.mark.suppress_stdout
def test_valid_trading_hours():
    """Verify valid_trading_hours accepts rth/eth and rejects other values."""
    assert valid_trading_hours("rth") is True
    assert valid_trading_hours("eth") is True
    with pytest.raises(ValueError):
        valid_trading_hours("invalid")
    assert valid_trading_hours("bad", exit=False) is False


@pytest.mark.suppress_stdout
def test_check_tf_th_compatibility():
    """Verify check_tf_th_compatibility rejects incompatible tf/th combos."""
    # Compatible ETH timeframes
    for tf in ["1m", "5m", "15m", "e1h", "e1d", "e1mo", "e1y"]:
        assert check_tf_th_compatibility(tf, "eth") is True
    # Compatible RTH timeframes
    for tf in ["1m", "5m", "15m", "r1h", "r1d"]:
        assert check_tf_th_compatibility(tf, "rth") is True
    # RTH-only timeframes with ETH raises ValueError
    for tf in ["r1h", "r1d", "r1w", "r1mo"]:
        with pytest.raises(ValueError):
            check_tf_th_compatibility(tf, "eth")
    # ETH-only timeframes with RTH raises ValueError
    for tf in ["e1h", "e1d", "e1w", "e1mo", "e1y"]:
        with pytest.raises(ValueError):
            check_tf_th_compatibility(tf, "rth")
    # Returns False without raising when exit=False
    assert check_tf_th_compatibility("r1h", "eth", exit=False) is False


@pytest.mark.suppress_stdout
def test_valid_event_category():
    """Verify valid_event_category accepts valid and rejects invalid values."""
    valid_cats = EVENT_CATEGORIES
    for cat in valid_cats:
        assert valid_event_category(cat) is True
    with pytest.raises(ValueError):
        valid_event_category("BadCategory")
    assert valid_event_category("BadCategory", exit=False) is False


@pytest.mark.suppress_stdout
def test_dt_as_date_accepts_date_datetime_and_date_strings():
    """Verify dt_as_date normalizes all supported date input shapes."""
    expected = date(2021, 2, 15)
    assert dt_as_date(expected) == expected
    assert dt_as_date(datetime(2021, 2, 15, 18, 0, 0)) == expected
    assert dt_as_date("2021-02-15 18:00:00") == expected
    assert dt_as_date("2021-02-15") == expected


def test_dt_as_dt():
    """Verify dt_as_dt converts various inputs to datetime or None."""
    # None returns None
    assert dt_as_dt(None) is None
    # datetime returns same datetime
    d = datetime(2099, 1, 15, 10, 30, 0)
    assert dt_as_dt(d) == d
    assert isinstance(dt_as_dt(d), datetime)
    # Canonical string parses correctly
    assert dt_as_dt("2099-01-15 10:30:00") == datetime(2099, 1, 15, 10, 30)
    # Flex string with two-digit year is treated as 2000+year
    assert dt_as_dt("99-1-15 10:30:00") == datetime(2099, 1, 15, 10, 30)
    # Flex string without leading zeroes
    assert dt_as_dt("2099-1-5 9:5:0") == datetime(2099, 1, 5, 9, 5, 0)
    # Unsupported string raises ValueError
    with pytest.raises(ValueError):
        dt_as_dt("not-a-date")
    # Non-string, non-datetime raises TypeError
    with pytest.raises(TypeError):
        dt_as_dt(12345)


@pytest.mark.parametrize("text", [
    "2024-02-29 00:00:00",
    "2025-01-01 00:00:00",
    "2025-03-09 02:30:00",
    "2025-12-31 23:59:59",
    "0001-01-01 00:00:00",
    "9999-12-31 23:59:59",
    # Non-ASCII digits are accepted by strptime but not fromisoformat
    "\u0662\u0660\u0662\u0665-01-01 00:00:00",
])
def test_dt_as_dt_canonical_string_matches_strptime(text):
    """Canonical strings parse exactly as strptime did, including edge cases.

    This confirms the switch from strptime to fromisoformat in dt_as_dt for
    performance does not change the parsing behavior for canonical strings.
    """
    assert dt_as_dt(text) == datetime.strptime(text, "%Y-%m-%d %H:%M:%S")


@pytest.mark.parametrize("text", [
    "2025-02-30 00:00:00",
    "2025-13-01 00:00:00",
    "2025-01-01 24:00:00",
    "2025-01-01 00:60:00",
    "2025-01-01 00:00:60",
    "0000-01-01 00:00:00",
])
def test_dt_as_dt_canonical_shape_with_invalid_values_raises(text):
    """Canonical-looking strings with impossible values raise ValueError."""
    with pytest.raises(ValueError):
        dt_as_dt(text)


@pytest.mark.suppress_stdout
def test_dt_as_str():
    """Verify dt_as_str converts various inputs to canonical string or None."""
    # None returns None
    assert dt_as_str(None) is None
    # datetime returns canonical string
    assert dt_as_str(datetime(2099, 1, 15, 10, 30, 0)) == (
        "2099-01-15 10:30:00"
    )
    # Canonical string returns same string unchanged
    assert dt_as_str("2099-01-15 10:30:00") == "2099-01-15 10:30:00"
    # Flex string is normalized to canonical format
    assert dt_as_str("99-1-5 9:5:0") == "2099-01-05 09:05:00"
    # Non-string, non-datetime raises TypeError
    with pytest.raises(TypeError):
        dt_as_str(12345)


@pytest.mark.suppress_stdout
def test_dt_as_time():
    """Verify dt_as_time converts HH:MM:SS strings to time objects."""
    from datetime import time
    # None returns None
    assert dt_as_time(None) is None
    # Valid string returns time object with correct fields
    result = dt_as_time("10:30:00")
    assert isinstance(result, time)
    assert result.hour == 10
    assert result.minute == 30
    assert result.second == 0
    # Midnight parses correctly
    assert dt_as_time("00:00:00") == time(0, 0, 0)


@pytest.mark.suppress_stdout
def test_dow_name():
    """Verify dow_name returns correct weekday name for each index 0-6."""
    assert dow_name(0) == "Monday"
    assert dow_name(1) == "Tuesday"
    assert dow_name(2) == "Wednesday"
    assert dow_name(3) == "Thursday"
    assert dow_name(4) == "Friday"
    assert dow_name(5) == "Saturday"
    assert dow_name(6) == "Sunday"


@pytest.mark.suppress_stdout
def test_dt_to_epoch():
    """Verify dt_to_epoch converts datetime or string to epoch int or None."""
    assert dt_to_epoch(None) is None
    result = dt_to_epoch("2099-01-01 00:00:00")
    assert isinstance(result, int)
    expected_epoch = int(datetime(2099, 1, 1, 0, 0, 0).timestamp())
    assert result == expected_epoch


@pytest.mark.suppress_stdout
def test_dt_from_epoch():
    """Verify dt_from_epoch converts epoch to datetime, with roundtrip."""
    assert dt_from_epoch(None) is None
    epoch = dt_to_epoch("2099-01-15 10:30:00")
    result = dt_from_epoch(epoch)
    assert isinstance(result, datetime)
    # Roundtrip: epoch → datetime → string should equal original
    assert dt_as_str(result) == "2099-01-15 10:30:00"


@pytest.mark.suppress_stdout
def test_timeframe_delta():
    """Verify timeframe_delta returns correct timedelta for each timeframe."""
    assert timeframe_delta("1m") == timedelta(minutes=1)
    assert timeframe_delta("5m") == timedelta(minutes=5)
    assert timeframe_delta("15m") == timedelta(minutes=15)
    assert timeframe_delta("e1h") == timedelta(hours=1)
    assert timeframe_delta("r1h") == timedelta(hours=1)
    with pytest.raises(ValueError):
        timeframe_delta("invalid")


@pytest.mark.suppress_stdout
def test_start_of_week_date():
    """Verify start_of_week_date returns the Sunday starting the week."""
    # 2099-01-05 is Monday → prior Sunday 2099-01-04
    assert start_of_week_date("2099-01-05 10:00:00") == date(2099, 1, 4)
    # 2099-01-04 is Sunday → same day
    assert start_of_week_date("2099-01-04 10:00:00") == date(2099, 1, 4)
    # 2099-01-10 is Saturday → prior Sunday 2099-01-04
    assert start_of_week_date("2099-01-10 10:00:00") == date(2099, 1, 4)
    # 2099-01-09 is Friday → prior Sunday 2099-01-04
    assert start_of_week_date("2099-01-09 10:00:00") == date(2099, 1, 4)
    # Returns a date object
    assert isinstance(start_of_week_date("2099-01-07 10:00:00"), date)


@pytest.mark.suppress_stdout
def test_dict_of_weeks():
    """Verify dict_of_weeks returns correct week-keyed template dictionary."""
    template = {"count": 0}
    # Single week: Mon 2099-01-05 to Fri 2099-01-09
    result = dict_of_weeks(
        "2099-01-05 00:00:00", "2099-01-09 00:00:00", template
    )
    assert isinstance(result, dict)
    assert len(result) == 1
    # Multiple weeks (2099-01-04, 2099-01-11, 2099-01-18, 2099-01-25)
    result2 = dict_of_weeks(
        "2099-01-05 00:00:00", "2099-01-30 00:00:00", template
    )
    assert len(result2) == 4
    # Template is deep copied so each week has its own independent copy
    result3 = dict_of_weeks(
        "2099-01-05 00:00:00", "2099-01-17 00:00:00", template
    )
    weeks = list(result3.keys())
    result3[weeks[0]]["count"] = 99
    assert result3[weeks[1]]["count"] == 0
    # Keys are date strings starting on Sunday
    result4 = dict_of_weeks(
        "2099-01-05 00:00:00", "2099-01-11 00:00:00", {}
    )
    assert list(result4.keys())[0] == "2099-01-04"


@pytest.mark.suppress_stdout
def test_this_candle_start():
    """Verify this_candle_start returns correct parent candle start time."""
    # 1m: floors to the minute
    assert this_candle_start("2099-01-15 10:37:45", "1m") == (
        datetime(2099, 1, 15, 10, 37, 0)
    )
    # 5m: floors to 5m boundary
    assert this_candle_start("2099-01-15 10:37:45", "5m") == (
        datetime(2099, 1, 15, 10, 35, 0)
    )
    assert this_candle_start("2099-01-15 10:35:00", "5m") == (
        datetime(2099, 1, 15, 10, 35, 0)
    )
    # 15m: floors to 15m boundary
    assert this_candle_start("2099-01-15 10:37:45", "15m") == (
        datetime(2099, 1, 15, 10, 30, 0)
    )
    assert this_candle_start("2099-01-15 10:30:00", "15m") == (
        datetime(2099, 1, 15, 10, 30, 0)
    )
    # r1h: starts at :30
    assert this_candle_start("2099-01-15 10:37:45", "r1h") == (
        datetime(2099, 1, 15, 10, 30, 0)
    )
    assert this_candle_start("2099-01-15 10:30:00", "r1h") == (
        datetime(2099, 1, 15, 10, 30, 0)
    )
    # e1h: starts at :00
    assert this_candle_start("2099-01-15 10:37:45", "e1h") == (
        datetime(2099, 1, 15, 10, 0, 0)
    )
    assert this_candle_start("2099-01-15 10:00:00", "e1h") == (
        datetime(2099, 1, 15, 10, 0, 0)
    )
    # e1d: before 6pm returns yesterday 18:00
    assert this_candle_start("2099-01-15 10:00:00", "e1d") == (
        datetime(2099, 1, 14, 18, 0, 0)
    )
    # e1d: after 6pm returns today 18:00
    assert this_candle_start("2099-01-15 19:00:00", "e1d") == (
        datetime(2099, 1, 15, 18, 0, 0)
    )
    # e1d: at exactly 18:00 returns that time
    assert this_candle_start("2099-01-15 18:00:00", "e1d") == (
        datetime(2099, 1, 15, 18, 0, 0)
    )
    # e1w: Sunday at/after 6pm returns that Sunday 18:00
    # 2099-01-04 is a Sunday
    assert this_candle_start("2099-01-04 19:00:00", "e1w") == (
        datetime(2099, 1, 4, 18, 0, 0)
    )
    # e1w: mid-week returns prior Sunday 18:00
    # 2099-01-07 is Wednesday, prior Sunday is 2099-01-04
    assert this_candle_start("2099-01-07 10:00:00", "e1w") == (
        datetime(2099, 1, 4, 18, 0, 0)
    )
    # e1w: Sunday before 6pm returns previous Sunday 18:00
    # 2099-01-04 is Sunday, prior Sunday is 2098-12-28
    assert this_candle_start("2099-01-04 10:00:00", "e1w") == (
        datetime(2098, 12, 28, 18, 0, 0)
    )
    # Invalid timeframe raises ValueError
    with pytest.raises(ValueError):
        this_candle_start("2099-01-15 10:00:00", "invalid")


@pytest.mark.parametrize(
    ("timeframe", "timestamp", "expected_key", "expected_label"),
    [
        # Daily intraperiod timestamp maps to the preceding session open.
        ("e1d", "2026-03-02 10:00:00", "2026-03-01 18:00:00",
         "2026-03-02 00:00:00"),
        # Daily session-open timestamp starts the next chart-date candle.
        ("e1d", "2026-03-02 18:00:00", "2026-03-02 18:00:00",
         "2026-03-03 00:00:00"),
        # Weekly intraperiod timestamp maps to the preceding Sunday open.
        ("e1w", "2026-03-04 10:00:00", "2026-03-01 18:00:00",
         "2026-03-02 00:00:00"),
        # Monthly intraperiod timestamp maps to the prior month-end session.
        ("e1mo", "2026-03-15 10:00:00", "2026-02-28 18:00:00",
         "2026-03-01 00:00:00"),
        # Month-end session open maps forward to the next month's label.
        ("e1mo", "2026-02-28 19:00:00", "2026-02-28 18:00:00",
         "2026-03-01 00:00:00"),
        # Yearly intraperiod timestamp retains the represented calendar year.
        ("e1y", "2026-06-15 10:00:00", "2026-01-01 18:00:00",
         "2026-01-01 00:00:00"),
        # New Year's session boundary retains the same year label and key.
        ("e1y", "2026-01-01 18:00:00", "2026-01-01 18:00:00",
         "2026-01-01 00:00:00"),
    ],
)
def test_aggregate_session_key_and_storage_label(
    timeframe,
    timestamp,
    expected_key,
    expected_label,
):
    """Higher-timeframe keys round trip to prescribed chart labels."""
    key = canonical_session_key(timestamp, timeframe)

    assert key == datetime.fromisoformat(expected_key)
    assert storage_label_for_session_key(key, timeframe) == (
        datetime.fromisoformat(expected_label)
    )


@pytest.mark.parametrize(
    ("timeframe", "timestamp", "expected"),
    [
        ("e1mo", "2026-02-28 18:00:00", "2026-03-31 18:00:00"),
        ("e1mo", "2026-12-15 10:00:00", "2026-12-31 18:00:00"),
        ("e1y", "2026-01-01 00:00:00", "2027-01-01 18:00:00"),
        ("e1y", "2026-12-31 10:00:00", "2027-01-01 18:00:00"),
    ],
)
def test_next_candle_boundary_uses_calendar_periods(
    timeframe,
    timestamp,
    expected,
):
    """Monthly and yearly boundaries remain exact across calendar changes."""
    assert next_candle_boundary(timestamp, timeframe) == (
        datetime.fromisoformat(expected)
    )


@pytest.mark.parametrize(
    ("timeframe", "timestamp", "expected"),
    [
        ("e1mo", "2026-03-31 18:00:00", "2026-02-28 18:00:00"),
        ("e1mo", "2026-01-31 18:00:00", "2025-12-31 18:00:00"),
        ("e1y", "2027-01-01 18:00:00", "2026-01-01 18:00:00"),
    ],
)
def test_previous_candle_boundary_uses_calendar_periods(
    timeframe,
    timestamp,
    expected,
):
    """Monthly and yearly previous boundaries remain calendar exact."""
    assert previous_candle_boundary(timestamp, timeframe) == (
        datetime.fromisoformat(expected)
    )


@pytest.mark.parametrize(
    ("timeframe", "timestamp", "expected"),
    [
        ("e1mo", "2026-03-15 10:00:00", "2026-03-31 18:00:00"),
        ("e1y", "2026-06-15 10:00:00", "2027-01-01 18:00:00"),
    ],
)
def test_next_candle_start_uses_calendar_boundary(
    timeframe,
    timestamp,
    expected,
):
    """Monthly and yearly next starts use their calendar boundaries."""
    class AlwaysOpenSymbol:
        """Minimal Symbol-like object that keeps this boundary test local."""

        @staticmethod
        def market_is_open(**kwargs):
            return True

    assert next_candle_start(
        dt=timestamp,
        trading_hours="eth",
        symbol=AlwaysOpenSymbol(),
        timeframe=timeframe,
    ) == datetime.fromisoformat(expected)


def _closed_event(symbol, start_dt, end_dt):
    """Return a Closed Event used to simulate holidays or outages."""
    return Event(start_dt=start_dt,
                 end_dt=end_dt,
                 symbol=symbol,
                 category="Closed",
                 )


@pytest.mark.parametrize(
    ("timeframe", "dt", "closures", "expected"),
    [
        # e1d: Friday 18:00 key and the Saturday bucket have no open
        # minutes, so the next bucket with data is Sunday 18:00.
        ("e1d", "2026-10-30 00:00:00", [], "2026-11-01 18:00:00"),
        # e1d: a full-session holiday closure omits that day's bucket.
        ("e1d", "2026-11-25 00:00:00",
         [("2026-11-25 18:00:00", "2026-11-26 17:59:00")],
         "2026-11-26 18:00:00"),
        # e1d: a holiday closure ending at 16:59 joins the daily
        # maintenance break with no open minutes before the next key.
        ("e1d", "2026-11-25 00:00:00",
         [("2026-11-25 18:00:00", "2026-11-26 16:59:00")],
         "2026-11-26 18:00:00"),
        # e1d: an intraday Friday dt skips the closed weekend buckets.
        ("e1d", "2026-10-30 10:00:00", [], "2026-11-01 18:00:00"),
        # e1d: the key is closed but the session opens later, so the
        # bucket still holds data and its closed key must be returned.
        ("e1d", "2026-11-02 00:00:00",
         [("2026-11-02 18:00:00", "2026-11-03 09:29:00")],
         "2026-11-02 18:00:00"),
        # e1w: a full-week closure omits that week's bucket.
        ("e1w", "2026-10-26 00:00:00",
         [("2026-11-01 18:00:00", "2026-11-06 16:59:00")],
         "2026-11-08 18:00:00"),
        # e1w: the Sunday 18:00 key is closed but the week later opens.
        ("e1w", "2026-10-26 00:00:00",
         [("2026-11-01 18:00:00", "2026-11-02 09:29:00")],
         "2026-11-01 18:00:00"),
        # e1mo: November's key is Saturday 2026-10-31 18:00 (weekend).
        ("e1mo", "2026-10-01 00:00:00", [], "2026-10-31 18:00:00"),
        # e1mo: a fully closed month is omitted.
        ("e1mo", "2026-10-01 00:00:00",
         [("2026-10-31 18:00:00", "2026-11-30 17:59:00")],
         "2026-11-30 18:00:00"),
        # e1y: the 2027 key is Friday 2027-01-01 18:00 (weekend).
        ("e1y", "2026-01-01 00:00:00", [], "2027-01-01 18:00:00"),
    ],
)
def test_next_candle_start_returns_closed_keys_for_open_buckets(
    timeframe,
    dt,
    closures,
    expected,
):
    """Higher timeframes return the next key whose bucket has open minutes.

    Canonical session keys can land on closed times (weekends, holidays).
    The returned key must be the next bucket containing any open minute,
    even when the key itself is closed, and must never hang.
    """
    symbol = Symbol(ticker="ES", name="ES", leverage_ratio=50,
                    tick_size=0.25)
    events = [_closed_event(symbol, s, e) for s, e in closures]

    def _timeout(signum, frame):
        raise TimeoutError(f"next_candle_start hung for {timeframe} {dt}")

    # Guard against the infinite loop regression failing by hanging
    previous = signal.signal(signal.SIGALRM, _timeout)
    signal.alarm(10)
    try:
        result = next_candle_start(dt=dt,
                                   trading_hours="eth",
                                   symbol=symbol,
                                   timeframe=timeframe,
                                   events=events,
                                   )
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, previous)

    assert result == datetime.fromisoformat(expected)


@pytest.mark.parametrize(
    ("timeframe", "trading_hours"),
    [
        ("1m", "eth"), ("5m", "eth"), ("15m", "eth"), ("e1h", "eth"),
        ("1m", "rth"), ("5m", "rth"), ("15m", "rth"), ("r1h", "rth"),
    ],
)
@pytest.mark.parametrize(
    ("context_start", "context_end"),
    [
        # Wide range covering every lookup below
        ("2026-11-20 00:00:00", "2026-12-31 00:00:00"),
        # Narrow range so later lookups fall outside and rebuild
        ("2026-11-24 00:00:00", "2026-11-26 00:00:00"),
        # Range entirely before the lookups
        ("2026-11-01 00:00:00", "2026-11-05 00:00:00"),
    ],
)
def test_next_candle_start_context_matches_fresh_lookup(
    timeframe,
    trading_hours,
    context_start,
    context_end,
):
    """A passed context never changes the result of a lookup.

    Lookups cross a weekend, a Thanksgiving closure, an early close, a
    multi-day closure and the daylight saving change, with the passed
    context covering all, some or none of them.
    """
    symbol = Symbol(ticker="ES", name="ES", leverage_ratio=50,
                    tick_size=0.25)
    events = [
        _closed_event(symbol, "2026-11-26 00:00:00", "2026-11-26 23:59:00"),
        _closed_event(symbol, "2026-11-27 13:00:00", "2026-11-27 17:59:00"),
        _closed_event(symbol, "2026-12-08 09:00:00", "2026-12-10 08:59:00"),
    ]
    context = symbol.build_market_hours_context(
        trading_hours=trading_hours,
        events=events,
        start_dt=context_start,
        end_dt=context_end,
    )
    start = datetime.fromisoformat("2026-11-22 12:00:00")
    for step in range(0, 20 * 24 * 60, 97):
        lookup_dt = start + timedelta(minutes=step)
        expected = next_candle_start(dt=lookup_dt,
                                     trading_hours=trading_hours,
                                     symbol=symbol,
                                     timeframe=timeframe,
                                     events=events,
                                     )
        assert next_candle_start(dt=lookup_dt,
                                 trading_hours=trading_hours,
                                 symbol=symbol,
                                 timeframe=timeframe,
                                 events=events,
                                 context=context,
                                 ) == expected


def test_next_candle_start_rejects_context_for_other_trading_hours():
    """A context built for different trading hours is a caller error."""
    symbol = Symbol(ticker="ES", name="ES", leverage_ratio=50,
                    tick_size=0.25)
    context = symbol.build_market_hours_context(
        trading_hours="rth",
        start_dt="2026-11-20 00:00:00",
        end_dt="2026-11-30 00:00:00",
    )
    with pytest.raises(ValueError):
        next_candle_start(dt="2026-11-23 10:00:00",
                          trading_hours="eth",
                          symbol=symbol,
                          timeframe="5m",
                          context=context,
                          )


def test_next_candle_start_reuses_context_inside_its_range(monkeypatch):
    """A covering context is reused and no new context is built."""
    symbol = Symbol(ticker="ES", name="ES", leverage_ratio=50,
                    tick_size=0.25)
    context = symbol.build_market_hours_context(
        trading_hours="eth",
        start_dt="2026-11-20 00:00:00",
        end_dt="2026-12-31 00:00:00",
    )

    def _fail(*args, **kwargs):
        raise AssertionError("context was rebuilt")

    monkeypatch.setattr(symbol, "build_market_hours_context", _fail)
    assert next_candle_start(dt="2026-11-23 10:00:00",
                             trading_hours="eth",
                             symbol=symbol,
                             timeframe="5m",
                             context=context,
                             ) == datetime.fromisoformat("2026-11-23 10:05:00")


def test_range_has_open_minute_ignores_sub_minute_gaps():
    """Second-level gaps between closures are not open candle minutes."""
    def epoch(value):
        return dt_to_epoch(value)

    # Schedule closures end at :58 seconds and events end on an inclusive
    # minute, leaving sub-minute gaps before the next closure begins.
    closed_ranges = [
        (epoch("2026-10-30 17:00:00"), epoch("2026-10-30 23:59:58")),
        (epoch("2026-10-31 00:00:00"), epoch("2026-10-31 16:59:00")),
        (epoch("2026-10-31 17:00:00"), epoch("2026-10-31 17:59:58")),
    ]

    assert not _range_has_open_minute(start_dt="2026-10-30 18:00:00",
                                      end_dt="2026-10-31 17:59:00",
                                      closed_ranges=closed_ranges,
                                      )
    assert _range_has_open_minute(start_dt="2026-10-30 18:00:00",
                                  end_dt="2026-10-31 18:00:00",
                                  closed_ranges=closed_ranges,
                                  )


@pytest.mark.suppress_stdout
@pytest.mark.parametrize(
    ("timeframe", "start_dt", "end_dt", "expected"),
    [
        (
            "e1mo",
            "2026-11-30 18:00:00",
            "2027-01-01 00:00:00",
            ["2026-11-30 18:00:00", "2026-12-31 18:00:00"],
        ),
        (
            "e1y",
            "2025-01-01 18:00:00",
            "2026-01-02 00:00:00",
            ["2025-01-01 18:00:00", "2026-01-01 18:00:00"],
        ),
    ],
)
def test_expected_candle_datetimes_uses_calendar_boundaries(
    timeframe,
    start_dt,
    end_dt,
    expected,
):
    """Monthly and yearly expected dates remain calendar exact."""
    symbol = Symbol(ticker="ES", name="ES", leverage_ratio=50,
                    tick_size=0.25)

    result = expected_candle_datetimes(
        start_dt=start_dt,
        end_dt=end_dt,
        timeframe=timeframe,
        symbol=symbol,
    )

    assert result == [datetime.fromisoformat(value) for value in expected]


@pytest.mark.suppress_stdout
def test_expected_candle_datetimes_omits_fully_closed_month():
    """A closure covering an entire calendar period omits its candle."""
    symbol = Symbol(ticker="ES", name="ES", leverage_ratio=50,
                    tick_size=0.25)
    closed_month = Event(
        start_dt="2026-03-31 18:00:00",
        end_dt="2026-04-30 17:59:00",
        symbol=symbol,
        category="Closed",
    )

    result = expected_candle_datetimes(
        start_dt="2026-02-28 18:00:00",
        end_dt="2026-05-01 00:00:00",
        timeframe="e1mo",
        symbol=symbol,
        events=[closed_month],
    )

    assert result == [
        datetime(2026, 2, 28, 18, 0, 0),
        datetime(2026, 4, 30, 18, 0, 0),
    ]


@pytest.mark.suppress_stdout
def test_expected_candle_datetimes_omits_fully_closed_year():
    """A closure covering an entire calendar year omits its candle."""
    symbol = Symbol(ticker="ES", name="ES", leverage_ratio=50,
                    tick_size=0.25)
    closed_year = Event(
        start_dt="2025-01-01 18:00:00",
        end_dt="2026-01-01 17:59:00",
        symbol=symbol,
        category="Closed",
    )

    result = expected_candle_datetimes(
        start_dt="2024-01-01 18:00:00",
        end_dt="2026-01-02 00:00:00",
        timeframe="e1y",
        symbol=symbol,
        events=[closed_year],
    )

    assert result == [
        datetime(2024, 1, 1, 18, 0, 0),
        datetime(2026, 1, 1, 18, 0, 0),
    ]


@pytest.mark.suppress_stdout
def test_rangify_candle_times():
    """Verify rangify_candle_times aggregates consecutive times into ranges."""
    # Single time creates one range
    times = [datetime(2099, 1, 15, 10, 0, 0)]
    result = rangify_candle_times(times, "1m")
    assert len(result) == 1
    assert result[0]["start_dt"] == "2099-01-15 10:00:00"
    assert result[0]["end_dt"] == "2099-01-15 10:00:00"
    # Consecutive times collapse into one range
    times2 = [
        datetime(2099, 1, 15, 10, 0, 0),
        datetime(2099, 1, 15, 10, 1, 0),
        datetime(2099, 1, 15, 10, 2, 0),
    ]
    result2 = rangify_candle_times(times2, "1m")
    assert len(result2) == 1
    assert result2[0]["start_dt"] == "2099-01-15 10:00:00"
    assert result2[0]["end_dt"] == "2099-01-15 10:02:00"
    # Gap creates two separate ranges
    times3 = [
        datetime(2099, 1, 15, 10, 0, 0),
        datetime(2099, 1, 15, 10, 1, 0),
        datetime(2099, 1, 15, 10, 5, 0),
        datetime(2099, 1, 15, 10, 6, 0),
    ]
    result3 = rangify_candle_times(times3, "1m")
    assert len(result3) == 2
    assert result3[0]["end_dt"] == "2099-01-15 10:01:00"
    assert result3[1]["start_dt"] == "2099-01-15 10:05:00"
    # Unsorted input is sorted before ranging
    times4 = [
        datetime(2099, 1, 15, 10, 2, 0),
        datetime(2099, 1, 15, 10, 0, 0),
        datetime(2099, 1, 15, 10, 1, 0),
    ]
    result4 = rangify_candle_times(times4, "1m")
    assert len(result4) == 1
    assert result4[0]["start_dt"] == "2099-01-15 10:00:00"
    # 5m timeframe consecutive times collapse into one range
    times5 = [
        datetime(2099, 1, 15, 10, 0, 0),
        datetime(2099, 1, 15, 10, 5, 0),
        datetime(2099, 1, 15, 10, 10, 0),
    ]
    result5 = rangify_candle_times(times5, "5m")
    assert len(result5) == 1

    # Monthly and yearly calendar boundaries also collapse into ranges.
    monthly = rangify_candle_times([
        datetime(2026, 11, 30, 18, 0, 0),
        datetime(2026, 12, 31, 18, 0, 0),
    ], "e1mo")
    assert monthly == [{
        "start_dt": "2026-11-30 18:00:00",
        "end_dt": "2026-12-31 18:00:00",
    }]
    yearly = rangify_candle_times([
        datetime(2025, 1, 1, 18, 0, 0),
        datetime(2026, 1, 1, 18, 0, 0),
    ], "e1y")
    assert yearly == [{
        "start_dt": "2025-01-01 18:00:00",
        "end_dt": "2026-01-01 18:00:00",
    }]


@pytest.mark.suppress_stdout
def test_summarize_candle_datetimes_matches_summarize_candles():
    """String-based summary equals the candle-object summary, with expected.

    Covers single-digit and double-digit minutes and hours, several days of
    the week and datetimes that are stored but not expected.
    """
    stored = [
        "2024-03-04 09:30:00", "2024-03-04 09:35:00",
        "2024-03-05 00:05:00", "2024-03-06 18:00:00",
        "2024-03-08 17:15:00", "2024-03-10 18:05:00",
    ]
    expected = [
        "2024-03-04 09:30:00", "2024-03-04 09:35:00",
        "2024-03-06 18:00:00", "2024-03-10 18:00:00",
    ]
    candles = [SimpleNamespace(c_datetime=s) for s in stored]

    old = summarize_candles(timeframe="5m", candles=candles,
                            expected_dts=expected)
    new = summarize_candle_datetimes(stored, expected)
    without_expected = summarize_candle_datetimes(stored)

    assert new == old
    assert without_expected["summary_data"] == old["summary_data"]
    assert without_expected["summary_expected"] is None


@pytest.mark.suppress_stdout
def test_bot():
    """Verify bot() returns the expected beginning-of-time string."""
    result = bot()
    assert isinstance(result, str)
    assert result == "2008-01-01 00:00:00"

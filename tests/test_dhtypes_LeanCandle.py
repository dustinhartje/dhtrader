"""Tests for LeanCandle creation, conversion, and storage loading."""
import datetime
import pytest
from dhtrader import (
    Candle, LeanCandle, dt_to_epoch, get_candles, get_lean_candles)
import dhtrader.dhmongo as dhm


@pytest.fixture
def candle():
    """Create and return a default ES 1m Candle fixture."""
    return Candle(c_datetime="2099-01-02 12:00:00",
                  c_timeframe="1m",
                  c_open=5000,
                  c_high=5007.75,
                  c_low=4995.5,
                  c_close=5002,
                  c_volume=1501,
                  c_symbol="ES",
                  )


def lean_values(lean_candle):
    """Return a LeanCandle's slot values as a tuple for comparisons."""
    return tuple(getattr(lean_candle, f) for f in LeanCandle.__slots__)


def test_LeanCandle_create_normalizes_values():
    """Datetime strings are parsed and prices and epoch are normalized."""
    expected_dt = datetime.datetime(2099, 1, 2, 12, 0, 0)
    from_str = LeanCandle(c_datetime="2099-01-02 12:00:00",
                          c_epoch="4070952000",
                          c_open=5000, c_high=5007.75, c_low=4995.5,
                          c_close=5002)
    from_dt = LeanCandle(c_datetime=expected_dt,
                         c_epoch=4070952000,
                         c_open=5000, c_high=5007.75, c_low=4995.5,
                         c_close=5002)
    assert from_str == from_dt
    assert from_dt.c_datetime == expected_dt
    assert isinstance(from_dt.c_datetime, datetime.datetime)
    assert from_dt.c_epoch == 4070952000
    assert isinstance(from_dt.c_epoch, int)
    assert from_dt.c_open == 5000.0
    assert isinstance(from_dt.c_open, float)
    assert from_dt.c_datetime_str == "2099-01-02 12:00:00"


def test_LeanCandle_has_no_instance_dict():
    """Slots prevent a per-instance __dict__ and stray attributes."""
    lean = LeanCandle(c_datetime="2099-01-02 12:00:00", c_epoch=1,
                      c_open=1, c_high=2, c_low=0.5, c_close=1.5)
    assert not hasattr(lean, "__dict__")
    with pytest.raises(AttributeError):
        lean.c_volume = 100


def test_LeanCandle_from_candle_matches_candle(candle):
    """from_candle copies the datetime, epoch, and prices of a Candle."""
    lean = LeanCandle.from_candle(candle)
    assert lean.c_datetime == datetime.datetime(2099, 1, 2, 12, 0, 0)
    assert lean.c_epoch == candle.c_epoch
    assert lean.c_open == candle.c_open
    assert lean.c_high == candle.c_high
    assert lean.c_low == candle.c_low
    assert lean.c_close == candle.c_close
    assert lean.c_datetime_str == candle.c_datetime


def test_LeanCandle_from_candle_rejects_other_types(candle):
    """from_candle only accepts a Candle, not a LeanCandle or look-alike."""
    with pytest.raises(TypeError):
        LeanCandle.from_candle(LeanCandle.from_candle(candle))
    with pytest.raises(TypeError):
        LeanCandle.from_candle(candle.to_clean_dict())


def test_LeanCandle_contains_price_matches_candle(candle):
    """contains_price is inclusive of the low and high, like Candle."""
    lean = LeanCandle.from_candle(candle)
    for price in (4995.25, 4995.5, 5000, 5007.75, 5008):
        assert lean.contains_price(price) == candle.contains_price(price)


def test_LeanCandle_eq_ne_and_repr(candle):
    """Equality compares every field and rejects other types."""
    lean = LeanCandle.from_candle(candle)
    same = LeanCandle.from_candle(candle)
    assert lean == same
    assert not lean != same
    for field in LeanCandle.__slots__:
        other = LeanCandle.from_candle(candle)
        if field == "c_datetime":
            setattr(other, field, datetime.datetime(2099, 1, 2, 12, 1, 0))
        else:
            setattr(other, field, getattr(other, field) + 1)
        assert lean != other, field
    assert not lean == candle
    assert lean != lean_values(lean)
    assert repr(lean) == ("LeanCandle(2099-01-02 12:00:00 | O: 5000.0 "
                          "H: 5007.75 L: 4995.5 C: 5002.0)")


@pytest.mark.storage
def test_get_lean_candles_matches_stored_candles():
    """Streamed lean candles equal the same stored range built as Candles.

    Storage Usage: get_lean_candles, get_candles.
    """
    start_epoch = dt_to_epoch("2025-01-02 09:30:00")
    end_epoch = dt_to_epoch("2025-01-02 11:30:00")
    candles = get_candles(start_epoch=start_epoch, end_epoch=end_epoch,
                          timeframe="1m", symbol="ES")
    lean_candles = get_lean_candles(start_epoch=start_epoch,
                                    end_epoch=end_epoch,
                                    timeframe="1m", symbol="ES")
    assert len(candles) == 121
    assert lean_candles == [LeanCandle.from_candle(c) for c in candles]


@pytest.mark.storage
def test_get_lean_candles_empty_range():
    """A range with no stored candles returns an empty list.

    Storage Usage: get_lean_candles.
    """
    assert get_lean_candles(start_epoch=dt_to_epoch("2099-01-02 12:00:00"),
                            end_epoch=dt_to_epoch("2099-01-02 12:05:00"),
                            timeframe="1m", symbol="ES") == []


@pytest.mark.storage
def test_stream_lean_candle_docs_returns_only_lean_fields_in_order():
    """Streamed docs hold only the lean fields, ascending by epoch.

    Storage Usage: dhmongo.stream_lean_candle_docs.
    """
    docs = list(dhm.stream_lean_candle_docs(
        start_epoch=dt_to_epoch("2025-01-02 09:30:00"),
        end_epoch=dt_to_epoch("2025-01-02 09:35:00"),
        timeframe="1m", symbol="ES"))
    assert len(docs) == 6
    for doc in docs:
        assert set(doc) == set(dhm.LEAN_CANDLE_FIELDS)
    epochs = [doc["c_epoch"] for doc in docs]
    assert epochs == sorted(epochs)

"""Tests for shared fixtures defined in conftest.py."""

import time as shared_time
from types import SimpleNamespace
from unittest.mock import MagicMock


def test_module_time_changes_only_the_named_modules_time_reference(
        module_time):
    """Other threads keep the real sleep and clock while a module is mocked."""
    module = SimpleNamespace(time=shared_time)
    sleep = MagicMock()
    module_time(module, sleep=sleep)
    module_time(module, time=lambda: 180.0)
    shared_time.sleep(0)
    sleep.assert_not_called()
    module.time.sleep(5)
    sleep.assert_called_once_with(5)
    assert module.time.time() == 180.0
    assert shared_time.time() != 180.0
    assert module.time.monotonic is shared_time.monotonic
    assert shared_time.sleep is not sleep

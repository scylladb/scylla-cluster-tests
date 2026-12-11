"""Tests for PageFetcher of sdcm.utils.common."""

import threading
import time

import pytest
from cassandra import ReadTimeout

from sdcm.utils.common import PageFetcher


class FakeResponseFuture:
    """Driver ResponseFuture that returns the first page, then fails the next page from a driver thread."""

    timeout = 5
    has_more_pages = True

    def __init__(self, error):
        self.error = error
        self.errback = None

    def add_callbacks(self, callback, errback):
        """Keep the errback and deliver the first page at once."""
        self.errback = errback
        callback([("row",)])

    def start_fetching_next_page(self):
        """Fail the next page from another thread, as the driver does."""
        threading.Timer(0.1, self._fail).start()

    def _fail(self):
        try:
            self.errback(self.error)
        except ReadTimeout:
            pass  # The driver catches and logs an exception that an errback raises.


def test_page_fetcher_wait_raises_driver_error_before_timeout():
    """The error of the driver must reach the caller at once, not as a generic timeout after the full wait."""
    driver_error = ReadTimeout("Operation timed out")
    fetcher = PageFetcher(FakeResponseFuture(error=driver_error))

    start = time.time()
    with pytest.raises(ReadTimeout) as exc_info:
        fetcher.request_one(timeout=30)

    assert exc_info.value is driver_error
    assert time.time() - start < 5

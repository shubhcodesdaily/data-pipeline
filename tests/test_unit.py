from datetime import date
from unittest.mock import patch

import requests

from pipeline.quality import delivery_status
from pipeline.transform import nearest_prior_rate, convert_to_usd
from sources.frankfurter_source import flatten_rates, fetch_rates


# Delivery status

def test_delivered_order_is_delivered():
    assert delivery_status("delivered", "2017-10-10") == "delivered"


def test_canceled_order_is_not_fulfilled():
    assert delivery_status("canceled", None) == "not_fulfilled"


def test_shipping_order_is_in_progress():
    assert delivery_status("shipped", None) == "in_progress"


# Transform: nearest rate and currency conversion

def test_nearest_prior_rate_skips_weekend():
    available = [date(2017, 3, 10), date(2017, 3, 13)]
    assert nearest_prior_rate(date(2017, 3, 11), available) == date(2017, 3, 10)


def test_nearest_prior_rate_none_when_no_earlier_date():
    available = [date(2017, 3, 10)]
    assert nearest_prior_rate(date(2017, 3, 1), available) is None


def test_convert_to_usd_goes_through_eur():
    # 100 BRL at 4 BRL per EUR = 25 EUR; at 1.25 USD per EUR = 31.25 USD
    assert convert_to_usd(100.0, 4.0, 1.25) == 31.25


# Frankfurter API

def test_flatten_rates_makes_one_row_per_date_and_currency():
    payload = {
        "base": "EUR",
        "rates": {
            "2017-03-10": {"USD": 1.07, "BRL": 3.4},
            "2017-03-13": {"USD": 1.08, "BRL": 3.45},
        },
    }
    rows = flatten_rates(payload)
    assert len(rows) == 4
    assert ("2017-03-10", "EUR", "USD", 1.07) in rows
    assert ("2017-03-13", "EUR", "BRL", 3.45) in rows


def test_fetch_rates_retries_then_succeeds():
    class FakeResponse:
        def raise_for_status(self):
            pass

        def json(self):
            return {"base": "EUR", "rates": {}}

    calls = {"count": 0}

    def flaky_get(url, timeout):
        calls["count"] += 1
        if calls["count"] == 1:
            raise requests.ConnectionError("temporary failure")
        return FakeResponse()

    with patch("sources.frankfurter_source.requests.get", side_effect=flaky_get), \
         patch("sources.frankfurter_source.time.sleep"):
        result = fetch_rates("2017-03-10", "2017-03-13", retries=3)

    assert result == {"base": "EUR", "rates": {}}
    assert calls["count"] == 2
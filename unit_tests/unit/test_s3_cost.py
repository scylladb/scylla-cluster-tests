# This program is free software; you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as published by
# the Free Software Foundation; either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
#
# See LICENSE for more details.
#
# Copyright (c) 2026 ScyllaDB

"""What SCT sends to Argus about the S3 requests of a test, and when it sends nothing."""

import json
from datetime import UTC, datetime

import pytest

from sdcm.utils import s3_cost
from sdcm.utils.s3_cost import METRICS, cost_items, report_s3_cost, request_prices

KEYSPACE = (
    "CREATE KEYSPACE IF NOT EXISTS keyspace1 WITH replication = {{'class': 'NetworkTopologyStrategy',"
    " 'replication_factor': '3'}} AND storage = {storage};"
)
S3_KEYSPACE = KEYSPACE.format(storage="{'type': 'S3', 'bucket': 'b1', 'endpoint': 'e'}")
START_TIME = 1_796_000_000.0


class _FakeArgus:
    run_id = "6c1fbb6f-0000-4000-8000-000000000001"

    def __init__(self):
        self.items: list = []

    def submit_cost_items(self, run_id, items):
        self.items.extend(items)


class _FakeCloudWatch:
    """Returns the same 1-minute datapoints for every request metric."""

    def __init__(self, values: list[float]):
        self.values = values
        self.calls: list[dict] = []

    def get_paginator(self, _name):
        return self

    def paginate(self, MetricDataQueries, StartTime, EndTime):  # noqa: N803
        bucket = MetricDataQueries[0]["MetricStat"]["Metric"]["Dimensions"][0]["Value"]
        self.calls.append({"bucket": bucket, "start": StartTime, "end": EndTime})
        return [{"MetricDataResults": [{"Id": query["Id"], "Values": self.values} for query in MetricDataQueries]}]


class _FakePricing:
    """The AWS price list of S3 requests: per region, the price of one request of each group."""

    PRICES = {
        "us-east-1": {"S3-API-Tier1": "0.0000050000", "S3-API-Tier2": "0.0000004000"},
        "sa-east-1": {"S3-API-Tier1": "0.0000070000", "S3-API-Tier2": "0.0000005600"},
    }

    def get_products(self, ServiceCode, Filters):  # noqa: N803
        filters = {item["Field"]: item["Value"] for item in Filters}
        price = self.PRICES.get(filters["regionCode"], {}).get(filters["group"])
        if not price:
            return {"PriceList": []}
        return {
            "PriceList": [
                self._product("Tier Annotation Requests", "0.0000990000"),
                self._product("PUT/COPY/POST or LIST requests", price),
            ]
        }

    @staticmethod
    def _product(description: str, price: str) -> str:
        return json.dumps(
            {
                "product": {"attributes": {"groupDescription": description}},
                "terms": {"OnDemand": {"t": {"priceDimensions": {"d": {"pricePerUnit": {"USD": price}}}}}},
            }
        )


class _Params(dict):
    region_names = ["us-east-1"]


@pytest.fixture
def cloudwatch(monkeypatch):
    """A CloudWatch with 1,500 requests of each metric, next to the AWS price list."""
    fake = _FakeCloudWatch([1000.0, 500.0])
    clients = {"cloudwatch": fake, "pricing": _FakePricing()}
    monkeypatch.setattr(s3_cost.boto3, "client", lambda service, **_kwargs: clients[service])
    return fake


def test_request_prices_are_the_prices_of_the_region(cloudwatch):
    """The prices come from the AWS price list of the region of the bucket."""
    assert request_prices("us-east-1") == {"S3-API-Tier1": 0.000005, "S3-API-Tier2": 0.0000004}
    assert request_prices("sa-east-1") == {"S3-API-Tier1": 0.000007, "S3-API-Tier2": 0.00000056}


def test_cost_items_price_each_request_family():
    """Each request family is one cost item: its requests times the price of its group, and DELETE is free."""
    sums = dict.fromkeys(METRICS, 0.0) | {"PutRequests": 2_000_000, "ListRequests": 1000, "GetRequests": 500_000}
    items = cost_items(sums, {"S3-API-Tier1": 0.000005, "S3-API-Tier2": 0.0000004})
    assert [(item.name, item.category, item.cost, item.pricing_tier) for item in items] == [
        ("PUT, POST, LIST", "s3", 10.005, "2,001,000"),
        ("GET, HEAD", "s3", 0.2, "500,000"),
        ("DELETE", "s3", 0.0, "0"),
    ]


@pytest.mark.parametrize(
    "statements",
    [
        pytest.param([S3_KEYSPACE], id="list"),
        pytest.param(S3_KEYSPACE, id="string"),
        pytest.param([KEYSPACE.format(storage="{'endpoint': 'e', 'bucket': 'b1', 'type': 'S3'}")], id="any-key-order"),
    ],
)
def test_requests_of_the_keyspace_bucket_are_reported_from_the_test_start(statements, cloudwatch):
    """The bucket comes from the keyspace statement, and the requests are counted from the test start."""
    argus = _FakeArgus()

    report_s3_cost(_Params(cluster_backend="aws", pre_create_keyspace=statements), argus, START_TIME)

    assert [(call["bucket"], call["start"]) for call in cloudwatch.calls] == [
        ("b1", datetime.fromtimestamp(START_TIME, tz=UTC))
    ]
    assert {item.name: (item.pricing_tier, item.cost) for item in argus.items} == {
        "PUT, POST, LIST": ("4,500", 0.0225),
        "GET, HEAD": ("4,500", 0.0018),
        "DELETE": ("1,500", 0.0),
    }


def test_region_without_prices_reports_nothing(cloudwatch):
    """Argus stores any number as real, so the requests are not sent with a made-up cost."""
    params = _Params(cluster_backend="aws", pre_create_keyspace=[S3_KEYSPACE])
    params.region_names = ["xx-north-1"]
    argus = _FakeArgus()

    report_s3_cost(params, argus, START_TIME)

    assert argus.items == []


@pytest.mark.parametrize(
    "params",
    [
        pytest.param(_Params(cluster_backend="aws"), id="no-statements"),
        pytest.param(
            _Params(cluster_backend="aws", pre_create_keyspace=[KEYSPACE.format(storage="{'type': 'LOCAL'}")]),
            id="local-storage",
        ),
        pytest.param(_Params(cluster_backend="oci", pre_create_keyspace=[S3_KEYSPACE]), id="bucket-outside-aws"),
    ],
)
def test_test_without_a_keyspace_on_an_aws_bucket_reports_nothing(params, cloudwatch):
    """A test with no keyspace on an AWS bucket asks CloudWatch nothing and sends nothing."""
    argus = _FakeArgus()
    report_s3_cost(params, argus, START_TIME)
    assert (argus.items, cloudwatch.calls) == ([], [])


def test_cloudwatch_failure_is_logged_never_raised(monkeypatch):
    """A failure to read the requests sends nothing and does not fail the teardown."""

    def no_access(*_args, **_kwargs):
        raise PermissionError("AccessDenied")

    monkeypatch.setattr(s3_cost.boto3, "client", no_access)
    argus = _FakeArgus()

    report_s3_cost(_Params(cluster_backend="aws", pre_create_keyspace=[S3_KEYSPACE]), argus, START_TIME)

    assert argus.items == []

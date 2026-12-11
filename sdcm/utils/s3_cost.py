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

"""S3 requests of a test and their cost, reported to the Costs tab of the Argus run.

Every test with a keyspace on an AWS S3 bucket reports them: the tab gets an `s3` section with one
item per request family. The requests come from the CloudWatch request metrics of the bucket,
summed over the test. The cost is the requests at the S3 Standard prices of the region of the
bucket, from the AWS price list. The numbers are bucket-wide, so the bucket must be used by this
test only, and it must have a request-metrics configuration with the id `REQUEST_METRICS_ID` and
no filter:

    aws s3api put-bucket-metrics-configuration --bucket BUCKET --id EntireBucket \
        --metrics-configuration '{"Id": "EntireBucket"}'
"""

from __future__ import annotations

import json
import logging
import re
from datetime import UTC, datetime

import boto3

from argus.client.types import CostItem
from sdcm.utils.cost_reporting import report_cost_items
from sdcm.utils.object_storage import backup_bucket_region

LOGGER = logging.getLogger(__name__)

REQUEST_METRICS_ID = "EntireBucket"

#: Request family, as S3 bills it -> its CloudWatch metrics and its group in the AWS price list of S3 Standard.
#: DELETE requests are free, so they have no group.
REQUEST_FAMILIES = {
    "PUT, POST, LIST": (("PutRequests", "PostRequests", "ListRequests"), "S3-API-Tier1"),  # PutRequests has UploadPart
    "GET, HEAD": (("GetRequests", "HeadRequests", "SelectRequests"), "S3-API-Tier2"),
    "DELETE": (("DeleteRequests",), None),
}
METRICS = tuple(metric for metrics, _ in REQUEST_FAMILIES.values() for metric in metrics)

#: The bucket of `storage = {'type': 'S3', 'bucket': 'NAME', ...}` in a CREATE KEYSPACE statement.
KEYSPACE_BUCKET = re.compile(r"storage\s*=\s*\{[^}]*'bucket'\s*:\s*'([^']+)'", re.IGNORECASE)


def request_prices(region: str) -> dict[str, float]:
    """Price of one request in the region, USD, for each price list group of `REQUEST_FAMILIES`.

    Example: request_prices("sa-east-1") -> {"S3-API-Tier1": 0.000007, "S3-API-Tier2": 0.00000056}
    """
    pricing = boto3.client("pricing", region_name="us-east-1")  # the price list API is not in every region
    prices = {}
    for group in (group for _, group in REQUEST_FAMILIES.values() if group):
        response = pricing.get_products(
            ServiceCode="AmazonS3",
            Filters=[
                {"Type": "TERM_MATCH", "Field": "regionCode", "Value": region},
                {"Type": "TERM_MATCH", "Field": "group", "Value": group},
            ],
        )
        for product in map(json.loads, response["PriceList"]):
            # The group also has a product for the requests of S3 annotations, which Scylla does not send
            if "Annotation" in product["product"]["attributes"]["groupDescription"]:
                continue
            for term in product["terms"]["OnDemand"].values():
                for dimension in term["priceDimensions"].values():
                    prices[group] = float(dimension["pricePerUnit"]["USD"])
    return prices


def cost_items(sums: dict[str, float], prices: dict[str, float]) -> list[CostItem]:
    """Items of the `s3` section of the Costs tab.

    `sums` is the sum of each CloudWatch request metric, `prices` is the result of `request_prices`.

    The number of requests goes to the pricing tier of the item, the only free column of the tab.

    Example of the section (item, pricing tier, cost):
        S3                                    $13.93
        DELETE             771,957             $0.00
        GET, HEAD          2,355,410           $0.94
        PUT, POST, LIST    2,597,299          $12.99
    """
    items = []
    for family, (metrics, group) in REQUEST_FAMILIES.items():
        requests = int(sum(sums[metric] for metric in metrics))
        cost = round(requests * prices[group], 4) if group else 0.0
        items.append(CostItem(name=family, category="s3", cost=cost, pricing_tier=f"{requests:,}"))
    return items


def request_sums(bucket: str, region: str, start: datetime, end: datetime) -> dict[str, float]:
    """Sum of every request metric of the bucket over the 1-minute datapoints from `start` to `end`."""
    queries = [
        {
            "Id": f"m{index}",
            "MetricStat": {
                "Metric": {
                    "Namespace": "AWS/S3",
                    "MetricName": metric,
                    "Dimensions": [
                        {"Name": "BucketName", "Value": bucket},
                        {"Name": "FilterId", "Value": REQUEST_METRICS_ID},
                    ],
                },
                "Period": 60,
                "Stat": "Sum",
            },
        }
        for index, metric in enumerate(METRICS)
    ]
    sums = dict.fromkeys(METRICS, 0.0)
    paginator = boto3.client("cloudwatch", region_name=region).get_paginator("get_metric_data")
    for page in paginator.paginate(MetricDataQueries=queries, StartTime=start, EndTime=end):
        for result in page["MetricDataResults"]:
            sums[METRICS[int(result["Id"][1:])]] += sum(result["Values"])
    return sums


def report_s3_cost(params, argus_client, start_time: float) -> None:
    """Send the S3 requests of the test, from `start_time` (epoch seconds) to now, and their cost to Argus.

    It does nothing unless `pre_create_keyspace` puts a keyspace on a bucket and the backend is AWS.
    A failure is logged and swallowed: the report must never change the outcome of a test. Then
    nothing is sent, also when only the prices are missing, because Argus stores any number as real.
    """
    statements = params.get("pre_create_keyspace") or ""
    match = KEYSPACE_BUCKET.search(statements if isinstance(statements, str) else " ".join(statements))
    if not match or params.get("cluster_backend") != "aws":
        return
    bucket = match.group(1)
    try:
        # CloudWatch gets the request metrics of a minute a few minutes after it ended, so the last
        # minutes are missing from the sums. The report does not wait for them: it runs at the end of
        # the teardown, when the load is over, and a few minutes are little in a test of hours.
        start, end = datetime.fromtimestamp(start_time, tz=UTC), datetime.now(tz=UTC)
        region = backup_bucket_region(params)
        sums = request_sums(bucket, region, start, end)
        LOGGER.info("S3 requests of bucket '%s' from %s to %s: %s", bucket, start, end, sums)
        report_cost_items(argus_client, cost_items(sums, request_prices(region)))
    except Exception:  # noqa: BLE001
        LOGGER.warning("Failed to report the S3 cost of bucket '%s' to Argus", bucket, exc_info=True)

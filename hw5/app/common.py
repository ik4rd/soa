import logging
import os
import time
from datetime import datetime, timezone

import boto3
import httpx
import psycopg
from botocore.config import Config


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("cinema")


def retry(operation, attempts=4):
    for attempt in range(attempts):
        try:
            return operation()
        except Exception:
            log.exception("operation failed attempt=%s", attempt + 1)
            if attempt + 1 == attempts:
                raise
            time.sleep(min(0.5 * 2 ** attempt, 8))


def positive_number(name, default, integer=False):
    value = int(os.getenv(name, default)) if integer else float(os.getenv(name, default))
    if value <= 0:
        raise ValueError(f"{name} must be positive")
    return value


def utcnow():
    return datetime.now(timezone.utc)


def database():
    return psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=5)


def clickhouse(query, parameters=None, data=None):
    params = {"query": query}
    params.update({f"param_{key}": value for key, value in (parameters or {}).items()})
    response = httpx.post(
        os.getenv("CLICKHOUSE_URL", "http://clickhouse:8123"),
        params=params,
        content=data,
        auth=(os.getenv("CLICKHOUSE_USER", "cinema"), os.getenv("CLICKHOUSE_PASSWORD", "cinema")),
        timeout=90,
    )
    response.raise_for_status()
    return response.text


def s3():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("S3_ACCESS_KEY", "cinema"),
        aws_secret_access_key=os.getenv("S3_SECRET_KEY", "cinema-secret"),
        region_name="us-east-1",
        config=Config(connect_timeout=5, read_timeout=15, retries={"max_attempts": 2}),
    )

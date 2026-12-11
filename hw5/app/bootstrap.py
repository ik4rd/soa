import os
from pathlib import Path

import httpx
from confluent_kafka.admin import AdminClient, NewTopic
from botocore.exceptions import ClientError

from app.common import clickhouse, database, log, retry, s3


def initialize():
    admin = AdminClient({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]})
    topics = admin.list_topics(timeout=10).topics
    if "movie-events" not in topics:
        future = admin.create_topics([NewTopic(
            "movie-events", num_partitions=3, replication_factor=3,
            config={"min.insync.replicas": "2"},
        )])["movie-events"]
        future.result(30)
    registry = os.environ["SCHEMA_REGISTRY_URL"]
    response = httpx.put(f"{registry}/config/movie-events-value", json={"compatibility": "BACKWARD"})
    response.raise_for_status()
    schema = Path("schemas/movie-event-v1.avsc").read_text()
    response = httpx.post(f"{registry}/subjects/movie-events-value/versions", json={"schema": schema})
    response.raise_for_status()
    version = httpx.post(f"{registry}/subjects/movie-events-value", json={"schema": schema})
    version.raise_for_status()
    log.info("schema registered version=%s id=%s", version.json()["version"], response.json()["id"])
    for path in sorted(Path("migrations/clickhouse").glob("*.sql")):
        for statement in path.read_text().split(";"):
            if statement.strip():
                clickhouse(statement)
    with database() as connection:
        for path in sorted(Path("migrations/postgres").glob("*.sql")):
            connection.execute(path.read_text())
    client = s3()
    try:
        client.head_bucket(Bucket="movie-analytics")
    except ClientError as error:
        if error.response["Error"]["Code"] not in ("404", "NoSuchBucket"):
            raise
        client.create_bucket(Bucket="movie-analytics")
    Path("/tmp/initialized").touch()


if __name__ == "__main__":
    retry(initialize, attempts=8)

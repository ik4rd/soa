import json
import time
from datetime import date, timedelta
from uuid import uuid4

import httpx
import pytest

from app.common import clickhouse, database, s3


MOVIE = "http://movie:8080"
AGGREGATION = "http://aggregation:8080"


def publish(event):
    response = httpx.post(f"{MOVIE}/events", json=event, timeout=90)
    assert response.status_code == 201, response.text
    assert response.json()["event_id"] == event["event_id"]


def wait_events(ids):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        query = "SELECT toString(event_id) AS event_id FROM cinema.events FINAL WHERE event_id IN (" + ",".join(f"'{value}'" for value in ids) + ") FORMAT JSONEachRow"
        found = {json.loads(line)["event_id"] for line in clickhouse(query).splitlines()}
        if found == set(ids):
            return
        time.sleep(1)
    pytest.fail("Events did not reach ClickHouse")


def make_event(day, user, movie, kind="VIEW_STARTED", progress=0, session=None):
    return {
        "event_id": str(uuid4()), "user_id": user, "movie_id": movie,
        "event_type": kind, "timestamp": f"{day}T12:00:00.123Z", "device_type": "TV",
        "session_id": session or str(uuid4()), "progress_seconds": progress,
    }


def test_pipeline_fields_and_duplicate():
    event = make_event(date(2020, 1, 1), str(uuid4()), "pipeline-film")
    publish(event)
    publish(event)
    wait_events([event["event_id"]])
    result = clickhouse(
        """SELECT event_id, user_id, movie_id, event_type,
        formatDateTime(timestamp, '%Y-%m-%dT%H:%i:%S', 'UTC') AS event_time,
        toUnixTimestamp64Milli(timestamp) AS millis, device_type, session_id, progress_seconds
        FROM cinema.events FINAL WHERE event_id = {id:UUID} FORMAT JSONEachRow""", {"id": event["event_id"]},
    )
    rows = [json.loads(line) for line in result.splitlines()]
    assert len(rows) == 1
    row = rows[0]
    for field in ("event_id", "user_id", "movie_id", "event_type", "device_type", "session_id", "progress_seconds"):
        assert row[field] == event[field]
    assert row["event_time"] == "2020-01-01T12:00:00"
    assert int(row["millis"]) % 1000 == 123
    invalid = dict(event, event_type="INVALID")
    assert httpx.post(f"{MOVIE}/events", json=invalid).status_code == 422


@pytest.fixture
def cohort_day():
    day = date(2000, 1, 1) + timedelta(days=uuid4().int % 5000)
    with database() as connection:
        connection.execute("SELECT pg_advisory_lock(%s)", (9000000,))
        clickhouse("ALTER TABLE cinema.events DELETE WHERE toDate(timestamp) BETWEEN {date:Date} AND addDays({date:Date}, 7) SETTINGS mutations_sync = 1", {"date": day.isoformat()})
        try:
            yield day
        finally:
            connection.execute("SELECT pg_advisory_xact_lock(%s)", (day.toordinal(),))
            clickhouse("ALTER TABLE cinema.events DELETE WHERE toDate(timestamp) BETWEEN {date:Date} AND addDays({date:Date}, 7) SETTINGS mutations_sync = 1", {"date": day.isoformat()})
            clickhouse("ALTER TABLE cinema.daily_metrics DELETE WHERE date = {date:Date} SETTINGS mutations_sync = 1", {"date": day.isoformat()})
            connection.execute("DELETE FROM daily_metrics WHERE date = %s", (day,))
            connection.execute("DELETE FROM export_jobs WHERE date = %s", (day,))
            s3().delete_object(Bucket="movie-analytics", Key=f"daily/{day}/aggregates.json")
            connection.execute("SELECT pg_advisory_unlock(%s)", (9000000,))


def metrics(day):
    with database() as connection:
        rows = connection.execute("SELECT metric, dimension, value FROM daily_metrics WHERE date = %s", (day,)).fetchall()
    return {(metric, dimension): value for metric, dimension, value in rows}


def test_metrics_retention_recalculation_export(cohort_day):
    day = cohort_day
    empty = httpx.post(f"{AGGREGATION}/aggregate", params={"date": day.isoformat()}, timeout=120)
    assert empty.status_code == 200, empty.text
    assert metrics(day)[("dau", "")] == 0
    assert metrics(day)[("retention_d1", "")] is None
    users = [str(uuid4()) for _ in range(4)]
    events = []
    for index, user in enumerate(users):
        start = make_event(day, user, "film-a" if index < 3 else "film-b")
        events.append(start)
        if index < 2:
            events.append(make_event(day, user, start["movie_id"], "VIEW_FINISHED", 100 * (index + 1), start["session_id"]))
        if index < 2:
            events.append(make_event(day + timedelta(days=1), user, "film-a"))
        if index == 0:
            events.append(make_event(day + timedelta(days=7), user, "film-b"))
    for event in events:
        publish(event)
    publish(events[0])
    wait_events([event["event_id"] for event in events])
    for _ in range(2):
        response = httpx.post(f"{AGGREGATION}/aggregate", params={"date": day.isoformat()}, timeout=120)
        assert response.status_code == 200, response.text
    expected = {
        ("dau", ""): 4, ("average_watch_seconds", ""): 150,
        ("conversion", ""): 0.5, ("views_started", ""): 4, ("views_finished", ""): 2,
        ("cohort_size", ""): 4, ("retention_d0", ""): 1, ("retention_d1", ""): 0.5,
        ("retention_d7", ""): 0.25, ("movie_views", "film-a"): 3,
        ("movie_views", "film-b"): 1, ("movie_rank", "film-a"): 1, ("movie_rank", "film-b"): 2,
    }
    actual = metrics(day)
    for key, value in expected.items():
        assert actual[key] == pytest.approx(value), key
    for age in range(2, 7):
        assert actual[(f"retention_d{age}", "")] == 0
    stored = [json.loads(line) for line in clickhouse("SELECT metric, dimension, value FROM cinema.daily_metrics FINAL WHERE date = {date:Date} FORMAT JSONEachRow", {"date": day.isoformat()}).splitlines()]
    assert {(row["metric"], row["dimension"]): row["value"] for row in stored} == actual
    key = f"daily/{day}/aggregates.json"
    for _ in range(2):
        response = httpx.post(f"{AGGREGATION}/export", params={"date": day.isoformat()}, timeout=60)
        assert response.status_code == 200, response.text
        assert response.json()["key"] == key
    objects = s3().list_objects_v2(Bucket="movie-analytics", Prefix=f"daily/{day}/")
    assert objects["KeyCount"] == 1
    exported = json.loads(s3().get_object(Bucket="movie-analytics", Key=key)["Body"].read())
    assert len(exported) == len(actual)
    assert all(row["date"] == day.isoformat() and row["computed_at"] for row in exported)
    assert {(row["metric"], row["dimension"]): row["value"] for row in exported} == actual
    late = make_event(day, str(uuid4()), "film-b")
    publish(late)
    wait_events([late["event_id"]])
    response = httpx.post(f"{AGGREGATION}/aggregate", params={"date": day.isoformat()}, timeout=120)
    assert response.status_code == 200, response.text
    updated = metrics(day)
    assert updated[("dau", "")] == 5
    assert updated[("retention_d1", "")] == pytest.approx(0.4)
    assert updated[("retention_d7", "")] == pytest.approx(0.2)
    response = httpx.post(f"{AGGREGATION}/export", params={"date": day.isoformat()}, timeout=60)
    assert response.status_code == 200, response.text
    exported = json.loads(s3().get_object(Bucket="movie-analytics", Key=key)["Body"].read())
    assert {(row["metric"], row["dimension"]): row["value"] for row in exported} == updated


def test_registry_and_cluster():
    from confluent_kafka.admin import AdminClient, ConfigResource, ResourceType
    import os

    schema = httpx.get("http://schema-registry:8081/subjects/movie-events-value/versions/1").json()
    assert json.loads(schema["schema"])["name"] == "MovieEvent"
    admin = AdminClient({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]})
    partitions = admin.list_topics("movie-events", timeout=15).topics["movie-events"].partitions
    assert len(partitions) >= 3
    assert all(len(partition.replicas) >= 2 for partition in partitions.values())
    resource = ConfigResource(ResourceType.TOPIC, "movie-events")
    config = admin.describe_configs([resource])[resource].result(15)
    assert int(config["min.insync.replicas"].value) >= 1


def test_grafana():
    response = httpx.get("http://grafana:3000/api/dashboards/uid/cinema", auth=("admin", "cinema-admin"))
    assert response.status_code == 200
    panels = response.json()["dashboard"]["panels"]
    assert len(panels) >= 3
    for panel in panels:
        assert "cinema.daily_metrics" in panel["targets"][0]["rawSql"]
    health = httpx.get("http://grafana:3000/api/datasources/uid/clickhouse/health", auth=("admin", "cinema-admin"))
    assert health.status_code == 200, health.text
    now = int(time.time() * 1000)
    for panel in panels:
        query = dict(panel["targets"][0], intervalMs=60000, maxDataPoints=100)
        response = httpx.post(
            "http://grafana:3000/api/ds/query", auth=("admin", "cinema-admin"),
            json={"queries": [query], "from": str(now - 14 * 86400000), "to": str(now)}, timeout=30,
        )
        assert response.status_code == 200, response.text
        assert not response.json()["results"]["A"].get("error"), response.text

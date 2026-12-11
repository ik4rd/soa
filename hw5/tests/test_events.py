import io
import struct
from datetime import datetime, timezone
from uuid import uuid4

import fastavro
import pytest
from pydantic import ValidationError

from app.events import Event, load_schema, serialize
from app.movie import session_events


def event_data():
    return {
        "event_id": str(uuid4()), "user_id": "user", "movie_id": "movie",
        "event_type": "VIEW_STARTED", "timestamp": "2026-01-01T12:00:00Z",
        "device_type": "TV", "session_id": "session", "progress_seconds": 0,
    }


def test_avro_round_trip():
    event = Event(**event_data())
    schema = load_schema()
    payload = serialize(event, schema, 7)
    assert struct.unpack(">bI", payload[:5]) == (0, 7)
    record = fastavro.schemaless_reader(io.BytesIO(payload[5:]), schema)
    assert str(record["event_id"]) == str(event.event_id)
    assert record["timestamp"] == event.timestamp
    assert record["event_type"] == "VIEW_STARTED"
    assert record["device_type"] == "TV"


@pytest.mark.parametrize("field,value", [
    ("event_id", "bad"), ("event_type", "UNKNOWN"), ("device_type", "PHONE"),
    ("progress_seconds", -1), ("progress_seconds", True), ("progress_seconds", 1.5),
    ("timestamp", "2026-01-01T12:00:00"), ("timestamp", "2026-01-01T12:00:00+03:00"),
    ("user_id", ""), ("movie_id", ""), ("session_id", ""), ("extra", 1),
])
def test_validation(field, value):
    data = event_data()
    data[field] = value
    with pytest.raises(ValidationError):
        Event(**data)


def test_generator_sequence():
    events = list(session_events("user", "movie", datetime(2026, 1, 1, tzinfo=timezone.utc)))
    kinds = [event.event_type for event in events]
    assert kinds == ["SEARCHED", "VIEW_STARTED", "VIEW_PAUSED", "VIEW_RESUMED", "VIEW_FINISHED", "LIKED"]
    assert len({event.session_id for event in events}) == 1
    assert len({event.event_id for event in events}) == len(events)
    assert [event.progress_seconds for event in events] == sorted(event.progress_seconds for event in events)
    assert [event.timestamp for event in events] == sorted(event.timestamp for event in events)

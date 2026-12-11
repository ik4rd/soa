import io
import json
import struct
from pathlib import Path
from typing import Literal
from uuid import UUID

import fastavro
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator


class Event(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: UUID
    user_id: str = Field(min_length=1, max_length=200)
    movie_id: str = Field(min_length=1, max_length=200)
    event_type: Literal["VIEW_STARTED", "VIEW_FINISHED", "VIEW_PAUSED", "VIEW_RESUMED", "LIKED", "SEARCHED"]
    timestamp: AwareDatetime
    device_type: Literal["MOBILE", "DESKTOP", "TV", "TABLET"]
    session_id: str = Field(min_length=1, max_length=200)
    progress_seconds: int = Field(ge=0, le=2147483647, strict=True)

    @field_validator("timestamp")
    @classmethod
    def utc_timestamp(cls, value):
        if value.utcoffset().total_seconds() != 0:
            raise ValueError("timestamp must be UTC")
        return value


def load_schema():
    return fastavro.parse_schema(json.loads(Path("schemas/movie-event-v1.avsc").read_text()))


def serialize(event, schema, schema_id):
    record = event.model_dump()
    record["event_id"] = str(event.event_id)
    fastavro.validation.validate(record, schema, strict=True)
    output = io.BytesIO()
    output.write(struct.pack(">bI", 0, schema_id))
    fastavro.schemaless_writer(output, schema, record)
    return output.getvalue()

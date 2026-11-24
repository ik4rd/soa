import asyncio
import os
import random
import threading
from contextlib import asynccontextmanager
from datetime import datetime, time, timedelta, timezone
from pathlib import Path
from uuid import NAMESPACE_URL, uuid4, uuid5

import httpx
from confluent_kafka import Producer
from fastapi import FastAPI, HTTPException

from app.common import log, positive_number, retry, utcnow
from app.events import Event, load_schema, serialize


class Publisher:
    def __init__(self):
        schema_text = Path("schemas/movie-event-v1.avsc").read_text()
        response = httpx.post(
            f"{os.environ['SCHEMA_REGISTRY_URL']}/subjects/movie-events-value",
            json={"schema": schema_text}, timeout=10,
        )
        response.raise_for_status()
        self.schema_id = response.json()["id"]
        self.schema = load_schema()
        self.producer = Producer({
            "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            "enable.idempotence": True,
            "acks": "all",
            "retries": 10,
            "retry.backoff.ms": 200,
            "delivery.timeout.ms": 15000,
            "request.timeout.ms": 5000,
            "max.in.flight.requests.per.connection": 1,
        })
        self.lock = threading.Lock()

    def publish(self, event):
        payload = serialize(event, self.schema, self.schema_id)
        with self.lock:
            retry(lambda: self.deliver(event.user_id, payload))
        log.info("published event_id=%s event_type=%s timestamp=%s", event.event_id, event.event_type, event.timestamp.isoformat())
        return str(event.event_id)

    def deliver(self, key, payload):
        result = []
        self.producer.produce("movie-events", key=key, value=payload, on_delivery=lambda error, message: result.append(error))
        while not result:
            self.producer.poll(0.1)
        if result[0] is not None:
            raise RuntimeError(str(result[0]))


def session_events(user_id, movie_id, start, complete=True, paused=True, device="DESKTOP"):
    session_id = str(uuid4())
    steps = [("SEARCHED", 0, 0), ("VIEW_STARTED", 0, 1)]
    if paused:
        steps.extend([("VIEW_PAUSED", 600, 601), ("VIEW_RESUMED", 600, 661)])
    if complete:
        steps.extend([("VIEW_FINISHED", 3600, 3661), ("LIKED", 3600, 3662)])
    for kind, progress, elapsed in steps:
        yield Event(
            event_id=uuid4(), user_id=user_id, movie_id=movie_id,
            event_type=kind, timestamp=start + timedelta(seconds=elapsed),
            device_type=device, session_id=session_id, progress_seconds=progress,
        )


def seed_history(publisher):
    today = utcnow().date()
    for offset in range(8, 0, -1):
        cohort = today - timedelta(days=offset)
        for user in range(8):
            for age in range(min(offset, 8)):
                if age and (user + age) % 3 == 0:
                    continue
                start = datetime.combine(cohort + timedelta(days=age), time(12), timezone.utc)
                user_id = f"demo-{cohort}-{user}"
                events = session_events(user_id, f"movie-{user % 4 + 1}", start, complete=user % 4 != 0)
                for event in events:
                    event.session_id = str(uuid5(NAMESPACE_URL, f"{user_id}/{start.date()}"))
                    event.event_id = uuid5(NAMESPACE_URL, f"{event.session_id}/{event.event_type}")
                    publisher.publish(event)


async def generate(publisher, stop, interval):
    try:
        await asyncio.to_thread(seed_history, publisher)
    except Exception:
        log.exception("history generation failed")
    rng = random.Random(42)
    while not stop.is_set():
        events = session_events(
            f"demo-user-{rng.randrange(100)}", f"movie-{rng.randrange(1, 11)}",
            utcnow() - timedelta(hours=2), complete=rng.random() < 0.8,
            paused=rng.random() < 0.5, device=rng.choice(["MOBILE", "DESKTOP", "TV", "TABLET"]),
        )
        try:
            for event in events:
                await asyncio.to_thread(publisher.publish, event)
        except Exception:
            log.exception("generator session failed")
        try:
            await asyncio.wait_for(stop.wait(), timeout=interval)
        except TimeoutError:
            pass


@asynccontextmanager
async def lifespan(app):
    interval = positive_number("GENERATOR_INTERVAL_SECONDS", "5")
    app.state.publisher = await asyncio.to_thread(retry, Publisher)
    stop = asyncio.Event()
    task = None
    if os.getenv("GENERATOR_ENABLED", "true").lower() == "true":
        task = asyncio.create_task(generate(app.state.publisher, stop, interval))
    yield
    stop.set()
    if task:
        await task
    await asyncio.to_thread(app.state.publisher.producer.flush, 10)


app = FastAPI(title="Movie Service", lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/events", status_code=201)
def publish(event: Event):
    try:
        event_id = app.state.publisher.publish(event)
    except Exception as error:
        log.exception("publication failed event_id=%s", event.event_id)
        raise HTTPException(503, "Kafka publication failed") from error
    return {"event_id": event_id}

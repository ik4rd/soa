import asyncio
import json
import time
from contextlib import asynccontextmanager
from datetime import date, timedelta

from fastapi import FastAPI, HTTPException
from psycopg.rows import dict_row

from app.common import clickhouse, database, log, positive_number, retry, s3, utcnow
from app.metrics import calculate

BUCKET = "movie-analytics"


def aggregate(day):
    started = time.monotonic()
    log.info("aggregation started date=%s", day)
    with database() as connection:
        connection.execute("SELECT pg_advisory_xact_lock(%s)", (day.toordinal(),))
        processed, metrics = calculate(day)
        payload = "\n".join(json.dumps(row) for row in metrics)
        retry(lambda: clickhouse("INSERT INTO cinema.daily_metrics FORMAT JSONEachRow", data=payload))
        connection.execute("DELETE FROM daily_metrics WHERE date = %s", (day,))
        with connection.cursor() as cursor:
            cursor.executemany(
                """INSERT INTO daily_metrics (date, metric, dimension, value, computed_at)
                   VALUES (%(date)s, %(metric)s, %(dimension)s, %(value)s,
                           %(computed_at)s) ON CONFLICT (date, metric, dimension) DO
                UPDATE
                    SET value = EXCLUDED.value, computed_at = EXCLUDED.computed_at""", metrics,
            )
        if day < utcnow().date():
            connection.execute(
                """INSERT INTO export_jobs (date)
                   VALUES (%s) ON CONFLICT (date) DO
                UPDATE SET requested_at = now(), exported_at = NULL""", (day,),
            )
    log.info("aggregation finished date=%s processed=%s seconds=%.3f", day, processed, time.monotonic() - started)
    return {"date": day.isoformat(), "processed": processed, "metrics": len(metrics)}


def export(day):
    with database() as connection:
        connection.execute("SELECT pg_advisory_xact_lock(%s)", (day.toordinal(),))
        with connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute("SELECT * FROM daily_metrics WHERE date = %s ORDER BY metric, dimension", (day,))
            metrics = cursor.fetchall()
        if not metrics:
            raise ValueError("No aggregates for this date; run aggregation first")
        key = f"daily/{day.isoformat()}/aggregates.json"
        body = json.dumps(metrics, default=lambda value: value.isoformat(), ensure_ascii=False).encode()
        s3().put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json")
        connection.execute(
            """INSERT INTO export_jobs (date, exported_at)
               VALUES (%s, now()) ON CONFLICT (date) DO
            UPDATE SET exported_at = now()""", (day,),
        )
    log.info("export finished date=%s rows=%s key=%s", day, len(metrics), key)
    return {"key": key, "rows": len(metrics)}


def cycle(days):
    today = utcnow().date()
    for offset in range(days):
        day = today - timedelta(days=offset)
        try:
            retry(lambda: aggregate(day))
        except Exception:
            log.exception("aggregation cycle failed date=%s", day)
    try:
        with database() as connection:
            pending = connection.execute(
                "SELECT date FROM export_jobs WHERE exported_at IS NULL ORDER BY date").fetchall()
        for (day,) in pending:
            try:
                export(day)
            except Exception:
                log.exception("export deferred date=%s", day)
    except Exception:
        log.exception("cannot read export queue")


async def schedule(stop, interval, days):
    while not stop.is_set():
        await asyncio.to_thread(cycle, days)
        try:
            await asyncio.wait_for(stop.wait(), timeout=interval)
        except TimeoutError:
            pass


@asynccontextmanager
async def lifespan(app):
    interval = positive_number("AGGREGATION_INTERVAL_SECONDS", "60")
    days = positive_number("RECOMPUTE_DAYS", "9", integer=True)
    stop = asyncio.Event()
    task = asyncio.create_task(schedule(stop, interval, days))
    yield
    stop.set()
    await task


app = FastAPI(title="Aggregation Service", lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/aggregate")
def recalculate(date: date):
    if date > utcnow().date():
        raise HTTPException(422, "Date is in the future")
    try:
        return retry(lambda: aggregate(date))
    except Exception as error:
        log.exception("manual aggregation failed date=%s", date)
        raise HTTPException(503, "Aggregation failed") from error


@app.post("/export")
def export_date(date: date):
    try:
        with database() as connection:
            connection.execute(
                """INSERT INTO export_jobs (date)
                   VALUES (%s) ON CONFLICT (date) DO
                UPDATE SET requested_at = now(), exported_at = NULL""", (date,),
            )
        return export(date)
    except ValueError as error:
        raise HTTPException(404, str(error)) from error
    except Exception as error:
        log.exception("manual export failed date=%s", date)
        raise HTTPException(503, "Export failed; queued for retry") from error

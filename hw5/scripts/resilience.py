import json
import subprocess
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parent.parent


def compose(*args):
    return subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True, text=True, capture_output=True).stdout


def post(path):
    try:
        with urlopen(Request(f"http://localhost:18082/{path}", method="POST"), timeout=120) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        return error.code, json.load(error)


def pending(day):
    result = compose("exec", "-T", "postgres", "psql", "-U", "cinema", "-Atc", f"SELECT exported_at IS NULL FROM export_jobs WHERE date = '{day}'")
    return result.strip()


def main():
    compose("up", "--build", "-d", "--wait")
    try:
        compose("stop", "kafka-1")
        print(compose("run", "--build", "--rm", "--no-deps", "tests", "python", "-m", "pytest", "-q", "tests/test_pipeline.py::test_pipeline_fields_and_duplicate"))
    finally:
        compose("start", "kafka-1")
    day = (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat()
    assert post(f"aggregate?date={day}")[0] == 200
    try:
        compose("stop", "minio")
        assert post(f"export?date={day}")[0] == 503
        assert pending(day) == "t"
    finally:
        compose("start", "minio")
    compose("restart", "aggregation")
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        if pending(day) == "f":
            print("Kafka failover and export recovery passed")
            return
        time.sleep(2)
    raise AssertionError("Export was not retried after recovery")


if __name__ == "__main__":
    main()

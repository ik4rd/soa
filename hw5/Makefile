.PHONY: up down test check resilience

up:
	docker compose up --build -d --wait

down:
	docker compose down

check:
	docker compose config --quiet
	docker compose build tests
	docker compose run --rm --no-deps tests python -m pytest -q tests/test_events.py

test:
	docker compose up --build -d --wait
	docker compose --profile test run --build --rm tests

resilience:
	python3 scripts/resilience.py

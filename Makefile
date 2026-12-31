.PHONY: up down build migrate test lint typecheck key-issue key-revoke load reconcile clean

up:
	docker compose up -d --build --scale gateway=3

down:
	docker compose down -v

build:
	docker compose build

migrate:
	docker compose run --rm migrate

lint:
	uv run ruff check .

typecheck:
	uv run mypy gateway mock_provider

test:
	uv run pytest -v

key-issue:
	docker compose exec gateway python -m gateway.cli issue-key $(ARGS)

key-revoke:
	docker compose exec gateway python -m gateway.cli revoke-key $(ARGS)

load:
	docker compose --profile load run --rm k6 run /scripts/k6_streams.js

reconcile:
	uv run python scripts/reconcile.py

clean:
	rm -rf .pytest_cache .mypy_cache .ruff_cache mock_logs

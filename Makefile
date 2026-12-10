.PHONY: setup fmt lint type test check up down it chaos equivalence ingest maintain dq bench demo

setup:
	uv sync --locked
	uv run pre-commit install

fmt:
	uv run ruff check --fix .
	uv run ruff format .

lint:
	uv run ruff check .
	uv run ruff format --check .

type:
	uv run mypy

test:
	uv run pytest

check: lint type test

up:
	docker compose up -d --wait

down:
	docker compose down -v

it:
	uv run pytest -m "integration and not chaos"

chaos:
	uv run pytest -m chaos

equivalence:
	uv run pytest -m equivalence

ingest:
	uv run python -m jobs.ingest_wikimedia $(ARGS)

maintain:
	uv run python -m jobs.maintain $(ARGS)

dq:
	uv run python -m jobs.dq $(ARGS)

bench:
	uv run python bench/run.py

demo:
	uv run python -m demo.table_demo $(ARGS)

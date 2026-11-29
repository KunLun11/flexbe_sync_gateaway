.PHONY: help up down reset ps logs topics test lint fmt smoke samples

help:
	@echo "make up       — собрать и запустить весь стек (создаст .env при необходимости)"
	@echo "make down     — остановить контейнеры (данные сохраняются)"
	@echo "make reset    — остановить и удалить volumes (БД, Kafka, uploads)"
	@echo "make ps       — статус контейнеров"
	@echo "make logs     — логи приложений"
	@echo "make topics   — пересоздать Kafka-топики (идемпотентно)"
	@echo "make test     — unit-тесты без Docker"
	@echo "make lint     — ruff + mypy (shared)"
	@echo "make fmt      — ruff format и автофиксы"
	@echo "make smoke    — E2E smoke против запущенного стека"
	@echo "make samples  — перегенерировать sample_data/products.{xlsx,json}"

up:
	./scripts/dev-up.sh

down:
	./scripts/dev-down.sh

reset:
	./scripts/dev-down.sh --volumes

ps:
	docker compose ps

logs:
	docker compose logs -f --tail=100 admin parser orchestrator audit

topics:
	docker compose exec kafka bash /opt/kafka/create_topics.sh

test:
	uv run pytest -q

lint:
	uv run ruff check .
	uv run mypy shared

fmt:
	uv run ruff check --fix .
	uv run ruff format .

smoke:
	./scripts/smoke.sh

samples:
	uv run python scripts/make_samples.py

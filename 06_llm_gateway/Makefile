# ==============================================================================
#  06_llm_gateway — Makefile
#  Управление стеком LLM-гейтвея одной командой.
#  По умолчанию (просто `make`) печатается справка.
# ==============================================================================

COMPOSE = docker compose

.DEFAULT_GOAL := help
.PHONY: offline check smoke test help up down logs ps restart init ingest

help:  ## Показать это сообщение
	@echo "06_llm_gateway — доступные команды:"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

init:  ## Создать .env без перезаписи существующих настроек
	@test -f .env || cp .env.example .env
	@echo "Настройки берутся из .env"

check:  ## Проверить конфигурацию без запуска Docker Engine
	$(COMPOSE) --env-file $(if $(wildcard .env),.env,.env.example) config --quiet
	bash -n config/postgres-init.sh

up: init check  ## Поднять все сервисы (со сборкой app)
	$(COMPOSE) up -d --build --wait --wait-timeout 420

down:  ## Остановить и удалить контейнеры (тома сохраняются)
	$(COMPOSE) down

logs:  ## Смотреть логи всех сервисов (Ctrl+C для выхода). Пример: make logs s=litellm
	$(COMPOSE) logs -f --tail=100 $(s)

ps:  ## Показать статус сервисов
	$(COMPOSE) ps

restart:  ## Перезапустить сервисы (например, после правки .env или конфигов)
	$(COMPOSE) up -d --wait --force-recreate $(s)

ingest:  ## Загрузить PDF из qdrant_data/ в Qdrant (коллекция docs_e5)
	$(COMPOSE) exec -T app python -m app.ingest


smoke:  ## Проверить сервисы, память, SSE и RAG с выбранной моделью
	$(COMPOSE) ps -a
	@test "$$($(COMPOSE) ps --status running --services | sort)" = "$$($(COMPOSE) config --services | sort)" || (echo "Часть сервисов не запущена"; exit 1)
	$(COMPOSE) exec -T redis redis-cli ping | grep -x PONG
	$(COMPOSE) exec -T minio-langfuse mc ready local
	$(COMPOSE) exec -T app python -m app.smoke

test: up  ## Собрать весь стенд, проиндексировать документы и запустить проверки
	$(MAKE) ingest
	$(MAKE) smoke

offline: init check  ## Проверить граф без платных вызовов и без остальных контейнеров
	$(COMPOSE) run --rm --build --no-deps -v "$(CURDIR)/tests:/code/tests:ro" app python -m tests.offline

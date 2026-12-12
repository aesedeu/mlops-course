#!/bin/bash
# ==============================================================================
#  Инициализация PostgreSQL при ПЕРВОМ старте контейнера.
#  Скрипт лежит в /docker-entrypoint-initdb.d/ и выполняется автоматически,
#  пока data-каталог пуст (том postgres_data ещё не инициализирован).
#
#  Создаём три базы в одном сервере Postgres:
#    - langfuse : транзакционная БД Langfuse
#    - app      : пользователи FastAPI + чекпоинты LangGraph (таблицы checkpoints)
#    - litellm  : virtual keys / бюджеты LiteLLM (таблицы создаёт prisma сам)
#
#  ВАЖНО: если базы уже созданы (том существует), скрипт НЕ запускается повторно.
#  make down сохраняет том. Для существующего тома SQL можно выполнить повторно.
# ==============================================================================
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "postgres" <<-'EOSQL'
    SELECT 'CREATE DATABASE langfuse'
        WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'langfuse')\gexec
    SELECT 'CREATE DATABASE app'
        WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'app')\gexec
    SELECT 'CREATE DATABASE litellm'
        WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'litellm')\gexec
EOSQL

echo "[postgres-init] Базы langfuse, app, litellm готовы."

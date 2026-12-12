# ==============================================================================
#  Dockerfile для FastAPI app.
#  ВАЖНО: контекст сборки — КОРЕНЬ 06_llm_gateway (см. docker-compose.yml:
#  build.context=. , build.dockerfile=app/Dockerfile), поэтому пути COPY даны
#  относительно корня (app/...). Это нужно, чтобы пакет `app` был импортируемым
#  как app.main / app.ingest.
# ==============================================================================
FROM python:3.12.12-slim

# не пишем .pyc, не буферизуем stdout (логи сразу видны в docker logs)
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /code

# системные зависимости: psycopg2/psycopg сборка + curl для healthcheck-ов
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential libpq-dev curl \
    && rm -rf /var/lib/apt/lists/*

# сначала зависимости (кэш слоя), потом код
COPY app/requirements.txt ./requirements.txt
RUN pip install --index-url https://download.pytorch.org/whl/cpu torch==2.12.0 && pip install -r requirements.txt && pip check

# копируем пакет приложения целиком в /code/app
COPY app ./app

EXPOSE 8000

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]

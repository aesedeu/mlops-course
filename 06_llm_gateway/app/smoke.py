"""Проверки из контейнера app. Используем те же адреса и ключи, что и агент."""

import json
from time import sleep
from uuid import uuid4

import httpx
import psycopg

from app.config import settings


def check(ok, message):
    if not ok:
        raise RuntimeError(message)


def wait_for(name, probe):
    # После запуска контейнера миграции и первый сбор метрик ещё могут идти.
    for _ in range(30):
        try:
            if probe():
                print("OK", name)
                return
        except httpx.HTTPError:
            pass
        sleep(2)
    raise RuntimeError(f"Нет готовности: {name}. Проверьте make ps и make logs")


def targets_ready():
    data = httpx.get("http://prometheus:9090/api/v1/targets").raise_for_status().json()
    up = {
        t["labels"]["job"] for t in data["data"]["activeTargets"] if t["health"] == "up"
    }
    return {"prometheus", "node-exporter", "app", "litellm"} <= up


def infrastructure():
    for url in [
        "http://clickhouse:8123/ping",
        "http://grafana:3000/api/health",
        "http://langfuse-web:3000/api/public/health",
        "http://app:8000/health",
    ]:
        wait_for(url, lambda: httpx.get(url).is_success)
    wait_for("четыре цели Prometheus", targets_ready)
    models = httpx.get(
        f"{settings.litellm_base_url}/v1/models",
        headers={"Authorization": f"Bearer {settings.litellm_master_key}"},
    )
    check(
        settings.llm_model
        in {m["id"] for m in models.raise_for_status().json()["data"]},
        "LLM_MODEL отсутствует в LiteLLM",
    )
    index = httpx.get(f"{settings.qdrant_url}/collections/{settings.qdrant_collection}")
    check(
        index.raise_for_status().json()["result"]["points_count"] > 0,
        "Выполните make ingest",
    )
    print("OK LiteLLM и Qdrant")


def conversation(client):
    check(
        client.post("/chat", json={"message": "Привет"}).status_code == 401,
        "Чат без JWT",
    )
    login = client.post(
        "/auth/token",
        data={"username": settings.admin_username, "password": settings.admin_password},
    )
    client.headers["Authorization"] = (
        "Bearer " + login.raise_for_status().json()["access_token"]
    )
    user = client.get("/admin/whoami").raise_for_status().json()
    marker = uuid4().hex[:8]
    first = (
        client.post("/chat", json={"message": f"Запомни мой код {marker}. Ответь ОК."})
        .raise_for_status()
        .json()
    )
    thread = first["thread_id"]
    second = client.post(
        "/chat", json={"thread_id": thread, "message": "Повтори мой код дословно."}
    )
    check(
        marker in second.raise_for_status().json()["answer"], "Модель не повторила код"
    )
    with psycopg.connect(settings.database_url) as conn:
        row = conn.execute(
            "SELECT count(*) FROM checkpoints WHERE thread_id = %s",
            (f"user:{user['id']}:{thread}",),
        ).fetchone()
        check(row[0] > 0, "Нет чекпоинтов в Postgres")
    print("OK JWT, память и PostgreSQL", thread)

    payload = {
        "thread_id": thread,
        "message": "Вызови search_knowledge и объясни по материалам курса, как работает RAG.",
    }
    events = []
    with client.stream("POST", "/chat/stream", json=payload) as response:
        response.raise_for_status()
        for line in response.iter_lines():
            if line.startswith("event: "):
                events.append(line[7:])
            if line.startswith("data: "):
                data = json.loads(line[6:])
                check(events[-1] != "error", "Ошибка SSE. См. make logs s=app")
    check(
        events and events[0] == "start" and events[-1] == "done" and "token" in events,
        "Неполный SSE",
    )
    check(
        "search" in events
        and data["sources"]
        and data["route"] == "rag"
        and data["answer"],
        "Нет ответа с источниками. Проверьте tool calling и индекс",
    )
    print("OK SSE и RAG", data["trace_id"])
    if settings.langfuse_secret_key and "REPLACE" not in settings.langfuse_secret_key:
        url = f"http://langfuse-web:3000/api/public/traces/{data['trace_id']}"
        keys = (settings.langfuse_public_key, settings.langfuse_secret_key)
        wait_for("трасса в Langfuse", lambda: httpx.get(url, auth=keys).is_success)
    else:
        print("Пропуск проверки записи трассы. Задайте ключи проекта Langfuse.")


if __name__ == "__main__":
    infrastructure()
    with httpx.Client(base_url="http://app:8000", timeout=180) as client:
        conversation(client)

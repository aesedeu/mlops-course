"""Интеграционный тест без провайдера. Запуск из корня занятия.

Реальные FastAPI, граф и E5. Заменяем только хранение и сетевой ответ LLM.
Переменные задаём до импорта app, чтобы исключить запись в учебную БД.
"""

# ruff: noqa: E402
import os
from tempfile import TemporaryDirectory

tmp = TemporaryDirectory()
os.environ.update(
    DATABASE_URL=f"sqlite:///{tmp.name}/test.db",
    ADMIN_USERNAME="admin",
    ADMIN_PASSWORD="admin",
    LANGFUSE_PUBLIC_KEY="",
    LANGFUSE_SECRET_KEY="",
    JWT_SECRET="x" * 40,
)
import json
from unittest.mock import patch
from pathlib import Path
import httpx
from fastapi.testclient import TestClient
from langgraph.checkpoint.memory import InMemorySaver
from langchain_openai import ChatOpenAI
from app import agent
from app.main import app
from app.ingest import sync_pdfs, QdrantClient
from app.config import settings


def respond(request):
    # Модель получает сообщения через OpenAI API. Возвращаем поток, включая
    # вызов инструмента, чтобы проверить разбор ответа в самом LangChain.
    body = json.loads(request.content)
    msgs = body["messages"]
    last = msgs[-1]
    assert body.get("stream"), body.keys()
    events = []
    if last["role"] == "tool":
        assert "02_rag_fundamentals.pdf" in last["content"]
        events = [{"content": "Поиск "}, {"content": "по PDF"}]
    elif last["content"] == "RAG":
        events = [
            {
                "tool_calls": [
                    dict(
                        index=0,
                        id="call_1",
                        type="function",
                        function=dict(
                            name="search_knowledge", arguments='{"query":"RAG"}'
                        ),
                    )
                ]
            }
        ]
    else:
        events = [
            dict(
                content="Женя"
                if any(m["content"] == "Зови меня Женя" for m in msgs)
                else "Не знаю"
            )
        ]
    events.append({})
    data = ""
    for i, delta in enumerate(events):
        reason = (
            ("tool_calls" if "tool_calls" in events[0] else "stop")
            if not delta
            else None
        )
        if not i:
            delta["role"] = "assistant"
        chunk = dict(
            id="chatcmpl-demo",
            model="test",
            created=1,
            object="chat.completion.chunk",
            choices=[dict(index=0, delta=delta, finish_reason=reason)],
        )
        data += "data: " + json.dumps(chunk) + "\n\n"
    return httpx.Response(
        200,
        text=data + "data: [DONE]\n\n",
        headers={"content-type": "text/event-stream"},
    )


model = ChatOpenAI(
    api_key="demo",
    http_client=httpx.Client(transport=httpx.MockTransport(respond)),
    max_retries=0,
)
saver = InMemorySaver()
q = QdrantClient(":memory:")
sync_pdfs(q, settings.qdrant_collection, Path("qdrant_data"))
assert q.count(settings.qdrant_collection).count == 9
sync_pdfs(q, settings.qdrant_collection, Path("qdrant_data"))
assert q.count(settings.qdrant_collection).count == 9
assert q.get_collection(settings.qdrant_collection).config.params.vectors.size == 768


def login(name):
    result = c.post("/auth/token", data={"username": name, "password": "admin"})
    return {"Authorization": "Bearer " + result.json()["access_token"]}


def chat(text, thread="same", url="/chat", user=None):
    r = c.post(url, json={"message": text, "thread_id": thread}, headers=user or admin)
    assert r.status_code == 200, r.text
    if url.endswith("stream"):
        print(r.text[:400])
        assert r.text.count("event: token") == 2
        return json.loads(r.text.split("event: done\ndata: ")[1])
    print(r.json()["answer"])
    return r.json()


with (
    TestClient(app) as c,
    patch.object(
        agent, "get_agent", return_value=agent.build_agent(model, saver)
    ) as mock,
    patch.object(agent, "get_qdrant", return_value=q),
):
    admin = login("admin")
    for who, role in [("alice", "user"), ("bob", "readonly")]:
        assert c.post(
            "/auth/register",
            json={"username": who, "role": role, "password": "admin"},
            headers=admin,
        ).status_code in (201, 409)
    assert c.post("/chat", json={"message": "hi"}).status_code == 401
    assert (
        c.post("/chat/stream", json={"message": "hi"}, headers=login("bob")).status_code
        == 403
    )
    assert c.post("/chat", json={"message": "   "}, headers=admin).status_code == 422
    assert c.get("/admin/users", headers=login("alice")).status_code == 403
    assert c.get("/admin/whoami", headers=login("bob")).status_code == 200
    chat("Зови меня Женя")
    mock.return_value = agent.build_agent(model, saver)
    assert chat("Как меня зовут?")["answer"] == "Женя"
    assert chat("Как меня зовут?", "other")["answer"] == "Не знаю"
    assert chat("Как меня зовут?", user=login("alice"))["answer"] == "Не знаю"
    rag = chat("RAG", url="/chat/stream")
    assert rag["route"] == "rag" and rag["sources"] and rag["answer"] == "Поиск по PDF"
    assert chat("Как меня зовут?")["sources"] == []
    assert c.get("/metrics").status_code == 200
    auto = chat("Привет", None)
    assert auto["thread_id"] and auto["trace_id"] != rag["trace_id"]
    for i in range(12):
        r = c.post("/chat", json={"message": "ping"}, headers=admin)
        if r.status_code == 429:
            break
        assert r.status_code == 200
    assert r.status_code == 429
    print("OK: E5, upsert, JWT, RBAC, история, изоляция, SSE, RAG, метрики, лимит")
tmp.cleanup()

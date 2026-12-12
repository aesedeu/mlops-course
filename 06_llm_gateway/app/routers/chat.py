"""JSON и поток SSE используют один граф и одну проверку роли."""

import json
import logging
from uuid import uuid4

from fastapi import APIRouter, Depends, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field, StringConstraints
from typing import Annotated

from app.agent import agent_events
from app.auth import require_role
from app.db import Role, User
from app.ratelimit import limiter

router = APIRouter(prefix="/chat", tags=["chat"])
chat_user = require_role(Role.user, Role.admin)


class ChatRequest(BaseModel):
    message: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
    thread_id: str | None = Field(None, min_length=1, max_length=128)


class ChatResponse(BaseModel):
    answer: str
    route: str
    sources: list
    thread_id: str
    trace_id: str


@router.post("", response_model=ChatResponse)
@limiter.limit("10/minute")
def chat(request: Request, body: ChatRequest, user: User = Depends(chat_user)):
    for event, data in agent_events(
        body.message, body.thread_id or uuid4().hex, user.id
    ):
        if event == "done":
            return ChatResponse(**data)


def sse(message: str, thread_id: str, user_id: int):
    try:
        for event, data in agent_events(message, thread_id, user_id):
            yield f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"
    except Exception:
        logging.exception("Ошибка генерации ответа")
        yield 'event: error\ndata: {"detail":"Ошибка генерации ответа"}\n\n'


@router.post("/stream", response_class=StreamingResponse)
@limiter.limit("10/minute")
def stream_chat(request: Request, body: ChatRequest, user: User = Depends(chat_user)):
    return StreamingResponse(
        sse(body.message, body.thread_id or uuid4().hex, user.id),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )

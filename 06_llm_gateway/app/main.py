"""Точка входа FastAPI-приложения.

Собирает всё вместе: CORS, роутеры (auth/chat/admin), метрики Prometheus (/metrics),
rate limiter (slowapi), инициализацию БД и seed администратора на старте.
"""
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from prometheus_fastapi_instrumentator import Instrumentator
from slowapi import _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from slowapi.middleware import SlowAPIMiddleware

from app.auth import hash_password
from app.config import settings
from app.db import Role, SessionLocal, User, init_db
from app.ratelimit import limiter
from app.routers import admin, auth, chat


def seed_admin() -> None:
    """Создать администратора из .env, если в БД ещё нет ни одного пользователя."""
    db = SessionLocal()
    try:
        if db.query(User).count() == 0:
            db.add(User(
                username=settings.admin_username,
                hashed_password=hash_password(settings.admin_password),
                role=Role.admin,
            ))
            db.commit()
            print(f"[startup] Создан admin-пользователь '{settings.admin_username}'.")
    finally:
        db.close()


@asynccontextmanager
async def lifespan(app: FastAPI):
    # --- startup ---
    init_db()      # создаём таблицу users, если её нет
    seed_admin()   # первый admin
    yield
    # --- shutdown --- (ничего специального)


app = FastAPI(
    title="LLM Gateway API",
    description="RBAC + rate limit + LangGraph-агент (RAG через Qdrant, LLM через LiteLLM).",
    version="1.0.0",
    lifespan=lifespan,
)

# --- CORS: для учебного стенда разрешаем всё ---
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# --- rate limiting (slowapi) ---
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)
app.add_middleware(SlowAPIMiddleware)

# --- роутеры ---
app.include_router(auth.router)
app.include_router(chat.router)
app.include_router(admin.router)

# --- метрики Prometheus на /metrics ---
Instrumentator().instrument(app).expose(app, endpoint="/metrics", include_in_schema=False)


@app.get("/health", tags=["service"], summary="Liveness-проба")
def health():
    return {"status": "ok"}

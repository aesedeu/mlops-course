"""Конфигурация приложения из переменных окружения (pydantic-settings).

Все значения приходят из окружения контейнера (см. docker-compose.yml -> app.environment),
которое, в свою очередь, наполняется из .env. Локально тоже можно положить .env рядом.
"""
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # --- БД пользователей app + чекпоинты LangGraph ---
    database_url: str = "postgresql://postgres:postgres@postgres:5432/app"

    # --- доступ к LLM только через гейтвей LiteLLM ---
    litellm_base_url: str = "http://litellm:4000"
    litellm_master_key: str = "sk-litellm-master-1234"
    llm_model: str = "gpt-4o-mini"
    langfuse_public_key: str = ""
    langfuse_secret_key: str = ""

    # --- векторная БД (RAG) ---
    qdrant_url: str = "http://qdrant:6333"
    qdrant_collection: str = "docs_e5"

    # --- JWT / RBAC ---
    jwt_secret: str = "change-me"
    jwt_algorithm: str = "HS256"
    jwt_expire_minutes: int = 60

    # --- seed-администратор (создаётся на старте, если пользователей ещё нет) ---
    admin_username: str = "admin"
    admin_password: str = "admin"

    # --- где лежат PDF для ingestion ---
    pdf_dir: str = "qdrant_data"

    # --- модель эмбеддингов E5 (локально, без внешнего API) ---
    embedding_model: str = "intfloat/multilingual-e5-base"


settings = Settings()

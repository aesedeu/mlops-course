"""Слой БД: SQLAlchemy engine/session + модель User.

Хранит пользователей приложения (для JWT/RBAC). Langfuse и LangGraph используют
СВОИ таблицы/базы — здесь только наши пользователи.
"""
import enum

from sqlalchemy import Column, DateTime, Enum, Integer, String, create_engine, func
from sqlalchemy.orm import DeclarativeBase, sessionmaker

from app.config import settings

# echo=False — не засоряем логи SQL-запросами; pool_pre_ping — переподключение,
# если соединение «протухло» (актуально для долгоживущего сервиса).
engine = create_engine(settings.database_url, pool_pre_ping=True, future=True)
SessionLocal = sessionmaker(bind=engine, autocommit=False, autoflush=False)


class Base(DeclarativeBase):
    pass


class Role(str, enum.Enum):
    """Роли RBAC. Наследуемся от str, чтобы значение сериализовалось как строка."""
    admin = "admin"        # всё: управление пользователями + чат
    user = "user"          # обычный доступ к чат-агенту
    readonly = "readonly"  # только чтение служебных эндпоинтов, без чата


class User(Base):
    __tablename__ = "users"

    id = Column(Integer, primary_key=True, index=True)
    username = Column(String(64), unique=True, index=True, nullable=False)
    hashed_password = Column(String(255), nullable=False)
    role = Column(Enum(Role), nullable=False, default=Role.user)
    created_at = Column(DateTime(timezone=True), server_default=func.now())


def get_db():
    """FastAPI-зависимость: выдаёт сессию и гарантированно закрывает её."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def init_db():
    """Создать таблицы, если их ещё нет (вызывается на старте приложения)."""
    Base.metadata.create_all(bind=engine)

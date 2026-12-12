"""Аутентификация и авторизация: JWT + bcrypt + RBAC.

Схема:
  1. Пользователь шлёт логин/пароль на POST /auth/token -> получает JWT.
  2. В каждый защищённый запрос кладёт заголовок Authorization: Bearer <JWT>.
  3. get_current_user достаёт пользователя из токена и проверяет его в БД.
  4. require_role(...) — фабрика зависимостей: пускает только нужные роли.
"""
from datetime import datetime, timedelta, timezone

import jwt
from fastapi import Depends, HTTPException, status
from fastapi.security import OAuth2PasswordBearer
import bcrypt
from sqlalchemy.orm import Session

from app.config import settings
from app.db import Role, User, get_db

# bcrypt — стандарт для хранения паролей (соль внутри хэша, медленный by design).


# tokenUrl нужен Swagger UI, чтобы показать кнопку Authorize и форму логина.
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="auth/token")


def hash_password(password: str) -> str:
    if len(password.encode()) > 72:
        raise HTTPException(422, "Пароль должен занимать до 72 байт UTF-8")
    return bcrypt.hashpw(password.encode(), bcrypt.gensalt()).decode()


def verify_password(plain: str, hashed: str) -> bool:
    return len(plain.encode()) <= 72 and bcrypt.checkpw(plain.encode(), hashed.encode())


def create_access_token(username: str, role: Role) -> str:
    """Подписываем JWT: sub=имя, role=роль, exp=срок жизни."""
    expire = datetime.now(timezone.utc) + timedelta(minutes=settings.jwt_expire_minutes)
    payload = {"sub": username, "role": role.value, "exp": expire}
    return jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)


def authenticate_user(db: Session, username: str, password: str) -> User | None:
    user = db.query(User).filter(User.username == username).first()
    if not user or not verify_password(password, user.hashed_password):
        return None
    return user


def get_current_user(
    token: str = Depends(oauth2_scheme),
    db: Session = Depends(get_db),
) -> User:
    """Разбирает JWT, проверяет подпись/срок, находит пользователя в БД."""
    credentials_exc = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Не удалось проверить учётные данные",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = jwt.decode(token, settings.jwt_secret, algorithms=[settings.jwt_algorithm])
        username = payload.get("sub")
        if username is None:
            raise credentials_exc
    except jwt.PyJWTError:
        raise credentials_exc

    user = db.query(User).filter(User.username == username).first()
    if user is None:
        raise credentials_exc
    return user


def require_role(*allowed: Role):
    """Фабрика зависимости: пропускает только пользователей с одной из ролей.

    Пример: dependencies=[Depends(require_role(Role.admin))]
    """
    def checker(user: User = Depends(get_current_user)) -> User:
        if user.role not in allowed:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Недостаточно прав. Требуется одна из ролей: "
                       f"{', '.join(r.value for r in allowed)}",
            )
        return user
    return checker

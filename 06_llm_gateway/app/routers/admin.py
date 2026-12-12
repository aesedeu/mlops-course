"""Админские и readonly эндпоинты (демонстрация RBAC)."""
from fastapi import APIRouter, Depends
from pydantic import BaseModel
from sqlalchemy.orm import Session

from app.auth import get_current_user, require_role
from app.db import Role, User, get_db

router = APIRouter(prefix="/admin", tags=["admin"])


class UserOut(BaseModel):
    id: int
    username: str
    role: Role

    model_config = {"from_attributes": True}


@router.get("/users", response_model=list[UserOut],
            summary="Список пользователей (только admin)")
def list_users(
    db: Session = Depends(get_db),
    _admin: User = Depends(require_role(Role.admin)),
):
    """Полный список пользователей. Доступно только роли admin."""
    return db.query(User).order_by(User.id).all()


@router.get("/whoami", response_model=UserOut,
            summary="Кто я (любая авторизованная роль, в т.ч. readonly)")
def whoami(user: User = Depends(get_current_user)):
    """Readonly-дружелюбный эндпоинт: возвращает текущего пользователя.

    Сюда пускаются все авторизованные роли, включая readonly, — это пример
    эндпоинта «только чтение», доступного даже пользователям без прав на чат.
    """
    return user

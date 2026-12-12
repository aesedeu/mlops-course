"""Роутер аутентификации: логин (выдача JWT) и регистрация (только admin)."""
from fastapi import APIRouter, Depends, HTTPException, status
from fastapi.security import OAuth2PasswordRequestForm
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from app.auth import (authenticate_user, create_access_token, hash_password,
                      require_role)
from app.db import Role, User, get_db

router = APIRouter(prefix="/auth", tags=["auth"])


class Token(BaseModel):
    access_token: str
    token_type: str = "bearer"
    role: str


class RegisterRequest(BaseModel):
    username: str = Field(min_length=1, max_length=64)
    password: str = Field(min_length=1)
    role: Role = Role.user


class UserOut(BaseModel):
    id: int
    username: str
    role: Role

    model_config = {"from_attributes": True}


@router.post("/token", response_model=Token, summary="Логин: получить JWT")
def login(form: OAuth2PasswordRequestForm = Depends(), db: Session = Depends(get_db)):
    """Стандартный OAuth2 password flow. Отправьте username+password как form-data.

    В Swagger UI используйте кнопку **Authorize** — она дергает именно этот эндпоинт.
    """
    user = authenticate_user(db, form.username, form.password)
    if not user:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Неверный логин или пароль",
            headers={"WWW-Authenticate": "Bearer"},
        )
    token = create_access_token(user.username, user.role)
    return Token(access_token=token, role=user.role.value)


@router.post("/register", response_model=UserOut, status_code=status.HTTP_201_CREATED,
             summary="Регистрация нового пользователя (только admin)")
def register(
    body: RegisterRequest,
    db: Session = Depends(get_db),
    _admin: User = Depends(require_role(Role.admin)),
):
    """Создать пользователя с нужной ролью. Доступно только администратору."""
    if db.query(User).filter(User.username == body.username).first():
        raise HTTPException(status_code=status.HTTP_409_CONFLICT,
                            detail="Пользователь с таким именем уже существует")
    user = User(
        username=body.username,
        hashed_password=hash_password(body.password),
        role=body.role,
    )
    db.add(user)
    db.commit()
    db.refresh(user)
    return user

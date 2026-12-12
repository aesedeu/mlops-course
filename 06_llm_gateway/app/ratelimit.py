"""Общий лимитер slowapi (выделен в отдельный модуль, чтобы не было циклических
импортов между main.py и роутерами).

Ключ лимитирования — IP клиента (get_remote_address). В проде за реверс-прокси
берите X-Forwarded-For.
"""
from slowapi import Limiter
from slowapi.util import get_remote_address

limiter = Limiter(key_func=get_remote_address)

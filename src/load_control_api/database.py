"""Acesso ao banco operacional do cadastro de cargas."""

import os
from collections.abc import Generator

import psycopg
from psycopg.rows import dict_row


def database_url() -> str:
    value = os.getenv("LOAD_CONTROL_DATABASE_URL", "").strip()
    if not value:
        raise RuntimeError("LOAD_CONTROL_DATABASE_URL nao foi definida.")
    return value


def get_connection() -> Generator[psycopg.Connection, None, None]:
    with psycopg.connect(database_url(), row_factory=dict_row) as connection:
        yield connection

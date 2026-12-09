"""
READ_STATEMENT_TIMEOUT on PostgreSQL: a GET's query is stopped (504), a write's never is. Runs only when PT_TEST_POSTGRES
is a server URI whose user may create databases (see test_write_lock.py).
"""
import os
import uuid

import pytest
import sqlalchemy
from sqlalchemy import text

from project_tracking import create_app
from project_tracking.database import session_scope

SERVER = os.getenv("PT_TEST_POSTGRES")
pytestmark = pytest.mark.skipif(not SERVER, reason="PT_TEST_POSTGRES not set: the statement timeout needs PostgreSQL")


@pytest.fixture()
def client():
    admin = sqlalchemy.create_engine(SERVER, isolation_level="AUTOCOMMIT")
    name = f"pt_timeout_{uuid.uuid4().hex[:8]}"
    with admin.connect() as connection:
        connection.execute(text(f'CREATE DATABASE "{name}"'))
    app = create_app({"TESTING": True, "SECRET_KEY": "test", "READ_STATEMENT_TIMEOUT": 1,
                      "SQLALCHEMY_DATABASE_URI": SERVER.rsplit("/", 1)[0] + f"/{name}"})

    def slow():
        with session_scope() as session:
            session.execute(text("SELECT pg_sleep(2)"))
        return {"DB_ACTION_OUTPUT": ["done"]}

    app.add_url_rule("/slow", "slow", slow, methods=["GET", "POST"])
    yield app.test_client()
    sqlalchemy.orm.close_all_sessions()
    for engine in __import__("project_tracking").database.Engine.ENGINES.values():
        engine.dispose()
    with admin.connect() as connection:
        connection.execute(text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))
    admin.dispose()


def test_a_slow_read_is_stopped_and_a_slow_write_is_not(client):
    reply = client.get("/slow")
    assert reply.status_code == 504
    assert "ran longer than 1 s" in reply.json["DB_ACTION_ERROR"][0]
    assert client.post("/slow").json == {"DB_ACTION_OUTPUT": ["done"]}

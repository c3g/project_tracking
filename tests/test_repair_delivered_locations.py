"""
utils/project_tracking-repair-delivered-locations.sh (issue #81) on PostgreSQL: which bucket keys it moves, keeps or
leaves for review. Runs when PT_TEST_POSTGRES is set and a psql command is at hand: PT_TEST_PSQL (e.g.
"podman exec -i pt-e2e psql -U pt"), else psql on the PATH with PT_TEST_POSTGRES's server.
"""
import copy
import csv
import os
import pathlib
import shutil
import subprocess
import uuid
from datetime import datetime

import pytest
import sqlalchemy
from sqlalchemy import select, text
from sqlalchemy.orm import Session

from project_tracking import db_actions, model, vocabulary as vb
from project_tracking.database import init_db

SERVER = os.getenv("PT_TEST_POSTGRES")
SCRIPT = pathlib.Path(__file__).parent.parent / "utils" / "project_tracking-repair-delivered-locations.sh"
PSQL = os.getenv("PT_TEST_PSQL") or (
    f"psql {SERVER.replace('+psycopg2', '').rsplit('/', 1)[0]}" if SERVER and shutil.which("psql") else None
)
pytestmark = pytest.mark.skipif(not (SERVER and PSQL), reason="PT_TEST_POSTGRES not set or no psql: needs PostgreSQL")

BUCKET = "c3g-data-repos"
T1, T2 = datetime(2026, 1, 1, 10), datetime(2026, 1, 2, 10)


@pytest.fixture()
def db(run_processing_json):
    """A new database with the run_processing readsets, (name, session), dropped afterwards."""
    name = f"pt_repair_{uuid.uuid4().hex[:8]}"
    admin = sqlalchemy.create_engine(SERVER, isolation_level="AUTOCOMMIT")
    with admin.connect() as connection:
        connection.execute(text(f'CREATE DATABASE "{name}"'))
    uri = SERVER.rsplit("/", 1)[0] + f"/{name}"
    init_db(uri)
    engine = sqlalchemy.create_engine(uri)
    session = Session(engine)
    db_actions.create_project(run_processing_json[vb.PROJECT_NAME], session=session)
    project_id = db_actions.name_to_id("Project", run_processing_json[vb.PROJECT_NAME], session=session)[0]
    db_actions.ingest_run_processing(project_id, copy.deepcopy(run_processing_json), session)
    session.commit()
    yield name, session
    session.close()
    engine.dispose()
    with admin.connect() as connection:
        connection.execute(text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))
    admin.dispose()


def _delivered(session, file, stop):
    operation = model.Operation(name="delivery", platform="beluga", project_id=1)
    file.jobs.append(model.Job(name="delivery", operation=operation, status=model.StatusEnum.COMPLETED, stop=stop))


def _key(session, name, owner_stop, orphan_stop, retired=False):
    """A bucket key owned by one file and a same-named DELIVERED file left without location (#81); the key's id."""
    readset = session.execute(select(model.Readset)).scalars().first()
    owner = model.File(name=name, md5sum="a" * 32, state=model.StateEnum.DELIVERED, readsets=[readset],
                       deprecated=retired)
    orphan = model.File(name=name, md5sum="b" * 32, state=model.StateEnum.DELIVERED, readsets=[readset])
    key = model.Location(uri=f"{BUCKET}:///bucket/{name}", endpoint=BUCKET, file=owner)
    # The delivery deleted the orphan's source: its only location, deleted
    orphan.locations.append(model.Location(uri=f"beluga:///p/run2/{name}", endpoint="beluga", deleted=True))
    _delivered(session, owner, owner_stop)
    _delivered(session, orphan, orphan_stop)
    session.add_all([owner, orphan])
    session.flush()
    return key.id, owner.id, orphan.id


def _run(name, tmp_path):
    csv_path = tmp_path / "review.csv"
    env = dict(os.environ, PT_PSQL=PSQL, PT_REPAIR_CSV=str(csv_path))
    result = subprocess.run(["bash", str(SCRIPT), name, "--yes"], env=env, capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stderr + result.stdout
    with open(csv_path) as handle:
        return {row["location_id"]: row["decision"] for row in csv.DictReader(handle)}


def test_only_certain_keys_are_moved(db, tmp_path):
    name, session = db
    moved = _key(session, "move.bam", T1, T2)
    kept = _key(session, "kept.bam", T2, T1)
    unknown = _key(session, "unknown.bam", T1, None)
    tied = _key(session, "tied.bam", T1, T1)
    retired = _key(session, "retired.bam", T1, T2, retired=True)
    session.commit()

    review = _run(name, tmp_path)

    session.expire_all()
    owner_of = {key: session.get(model.Location, key).file_id for key, _, _ in
                (moved, kept, unknown, tied, retired)}
    assert owner_of[moved[0]] == moved[2]
    for key, owner, _ in (kept, unknown, tied, retired):
        assert owner_of[key] == owner
    assert session.get(model.File, kept[2]).deprecated
    assert [review.get(str(key)) for key, _, _ in (unknown, tied, retired)] == [
        "review: a delivery time is unknown",
        "review: delivery times are tied",
        "review: the key or its owner is already deprecated",
    ]

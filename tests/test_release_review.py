"""
Fixes from the final review of 4.0.0: projects sharing a database never take over each other's files, numeric project
names, true/false filters, project lists with a database that can't be read, sample group duplicates, empty OncoTree
codes, names sent as lists.
"""
import copy
import json

import pytest
from sqlalchemy import select

from project_tracking import db_actions, model, vocabulary as vb
from project_tracking.database import init_db, session_scope
from project_tracking.db_actions.errors import RequestError

from test_db import _make_app, _tmp_db


def _other(payload):
    """payload for another project in the same database: every name and path renamed (MoHQ -> OthQ)."""
    return json.loads(json.dumps(payload).replace("MOH-Q", "OTH-Q").replace("MoHQ", "OthQ"))


@pytest.fixture
def two_projects(not_app_db, run_processing_json):
    """MOH-Q and OTH-Q in one database, each with its run; their ids."""
    ids = []
    for payload in (run_processing_json, _other(run_processing_json)):
        db_actions.create_project(payload[vb.PROJECT_NAME], session=not_app_db)
        project_id = db_actions.name_to_id("Project", payload[vb.PROJECT_NAME], session=not_app_db)[0]
        db_actions.ingest_run_processing(project_id, copy.deepcopy(payload), not_app_db)
        ids.append(project_id)
    not_app_db.commit()
    return ids


def _moh_uri(run_processing_json):
    return run_processing_json[vb.SPECIMEN][0][vb.SAMPLE][0][vb.READSET][0][vb.FILE][0][vb.LOCATION_URI]


def _owner(session, uri):
    return session.execute(select(model.Location).where(model.Location.uri == uri)).scalar_one().file


def test_a_transfer_never_takes_another_projects_location(not_app_db, two_projects, run_processing_json, transfer_json):
    moh_uri = _moh_uri(run_processing_json)
    owner = _owner(not_app_db, moh_uri)
    data = _other(transfer_json)
    data[vb.READSET][0][vb.FILE][0][vb.DEST_LOCATION_URI] = moh_uri
    with pytest.raises(RequestError) as refused:
        db_actions.ingest_transfer(str(two_projects[1]), data, not_app_db)
    assert "belongs to another project" in refused.value.message
    not_app_db.rollback()
    assert _owner(not_app_db, moh_uri).id == owner.id and not owner.deprecated


def test_an_analysis_never_takes_another_projects_location(not_app_db, two_projects, run_processing_json,
                                                          genpipes_json):
    moh_uri = _moh_uri(run_processing_json)
    data = _other(genpipes_json)
    job = data[vb.SAMPLE][0][vb.READSET][0][vb.JOB][0]
    job[vb.FILE] = [{vb.FILE_NAME: moh_uri.rsplit("/", 1)[-1], vb.LOCATION_URI: moh_uri, vb.FILE_MD5SUM: "a" * 32}]
    with pytest.raises(RequestError) as refused:
        db_actions.ingest_analysis(str(two_projects[1]), data, not_app_db)
    assert any("of another project" in m for m in refused.value.message)


def test_a_project_name_of_digits_only_is_refused(client):
    response = client.post("admin/create_project/2024")
    assert response.status_code == 400
    assert "only digits" in response.get_json()["DB_ACTION_ERROR"][0]


@pytest.mark.parametrize("value, expected", [("false", False), ("False", False), (False, False), ("true", True), (1, True)])
def test_true_false_filters_mean_what_they_say(client, run_processing_json, value, expected):
    """Every file of the fixture is deliverable: 'false' finds none (bool('false') used to find them all)."""
    name = run_processing_json[vb.PROJECT_NAME]
    client.post(f"admin/create_project/{name}")
    client.post(f"project/{name}/ingest_run_processing", data=json.dumps(run_processing_json))
    response = client.get(f"project/{name}/files?json=" + json.dumps({"deliverable": value}))
    assert response.status_code == 200
    rows = response.get_json().get("DB_ACTION_OUTPUT", [])
    assert bool(rows) is expected and all(row["deliverable"] for row in rows)


def test_a_true_false_filter_with_another_value_is_refused(client, run_processing_json):
    name = run_processing_json[vb.PROJECT_NAME]
    client.post(f"admin/create_project/{name}")
    response = client.get(f"project/{name}/files?json=" + json.dumps({"deliverable": "maybe"}))
    assert response.status_code == 400
    assert "'deliverable' must be true or false" in response.get_json()["DB_ACTION_ERROR"]


def test_project_lists_skip_a_database_that_cant_be_read():
    with _tmp_db() as readable, _tmp_db() as empty:
        app = _make_app(readable, [readable, empty])
        with app.app_context():
            init_db(readable)
            with session_scope(no_app=True, db_uri=readable) as session:
                session.add(model.Project(name="PROJ-A"))
        client = app.test_client()
        for path in ("project/", "admin/projects/across-databases"):
            body = client.get(path).get_json()
            assert [row["name"] for row in body["DB_ACTION_OUTPUT"]] == ["PROJ-A"], path
            assert "couldn't be read" in body["DB_ACTION_WARNING"], path
        databases = client.get("admin/databases").get_json()["DB_ACTION_OUTPUT"]
        assert [entry.get("error") is not None for entry in databases] == [
            uri == empty for uri in sorted([readable, empty])
        ]


def test_a_sample_removed_twice_is_removed_once(not_app_db, run_processing_json):
    name = run_processing_json[vb.PROJECT_NAME]
    db_actions.create_project(name, session=not_app_db)
    project_id = db_actions.name_to_id("Project", name, session=not_app_db)[0]
    db_actions.ingest_run_processing(project_id, copy.deepcopy(run_processing_json), not_app_db)
    samples = [s[vb.SAMPLE_NAME] for s in run_processing_json[vb.SPECIMEN][0][vb.SAMPLE]][:2]
    edit = db_actions.sample_group.edit_sample_group
    edit(project_id, {vb.SAMPLE_GROUP_NAME: "REVIEW", vb.SAMPLE_GROUP_ADD: samples}, not_app_db)
    result = edit(project_id, {vb.SAMPLE_GROUP_NAME: "REVIEW", vb.SAMPLE_GROUP_REMOVE: [samples[0], samples[0]]},
                  not_app_db)
    assert result["DB_ACTION_OUTPUT"][0]["sample_name"] == [samples[1]]


def test_an_empty_oncotree_code_is_no_code(not_app_db, run_processing_json):
    data = copy.deepcopy(run_processing_json)
    data[vb.SPECIMEN][0][vb.SAMPLE][0][vb.SAMPLE_ONCOTREE_CODE] = " "
    db_actions.ingest.normalize_tumour_metadata(data)
    assert vb.SAMPLE_ONCOTREE_CODE not in data[vb.SPECIMEN][0][vb.SAMPLE][0]


def test_a_name_sent_as_a_list_is_refused_with_a_400(client, run_processing_json):
    name = run_processing_json[vb.PROJECT_NAME]
    client.post(f"admin/create_project/{name}")
    data = copy.deepcopy(run_processing_json)
    data[vb.SPECIMEN][0][vb.SAMPLE][0][vb.READSET][0].setdefault(vb.METRIC, []).append(
        {vb.METRIC_NAME: ["a"], vb.METRIC_VALUE: "1"})
    response = client.post(f"project/{name}/ingest_run_processing", data=json.dumps(data))
    assert response.status_code == 400
    assert any("'metric_name' that is a JSON list" in e for e in response.get_json()["DB_ACTION_ERROR"])

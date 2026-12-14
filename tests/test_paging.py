"""
Listing routes in pages: 'limit' and 'after_id' in the json, 'next_after_id' in the reply (null after the last page);
a caller that didn't send 'limit' gets an error rather than a listing cut at PAGE_SIZE rows.
"""
import json

import pytest

from project_tracking import database, db_actions
from tests.test_analysis_files import send
from tests.test_route import reset_database

ROUTES = ["readsets", "operations", "jobs", "files", "locations", "metrics"]


@pytest.fixture
def listed(client, app, run_processing_json, genpipes_json):
    """TestProject with run processing and two analysis launches: at least 2 rows on every listing route."""
    with app.app_context():
        session = database.get_session()
        project_id = reset_database(session, run_processing_json)
        for launch, start, stop in [("run 1", "2026-12-01 10:00:00", "2026-12-01 11:00:00"),
                                    ("run 2", "2026-12-01 12:00:00", "2026-12-01 13:00:00")]:
            send(session, project_id, genpipes_json, launch,
                 [(f"job_{i}", start, stop, [0, 1, 2], [(f"{launch}/out_{i}.bam", f"{i}" * 32)]) for i in range(3)])
        session.commit()
        yield client


def get(client, path, query=None):
    return client.get(f"/project/TestProject/{path}" + (f"?json={json.dumps(query)}" if query else ""))


def all_pages(client, path, limit, query=None):
    """Every page of path with this limit: (ids in order, number of requests)."""
    ids, after_id, requests = [], None, 0
    while True:
        reply = get(client, path, {**(query or {}), "limit": limit, **({"after_id": after_id} if after_id else {})})
        assert reply.status_code == 200, reply.json
        requests += 1
        ids += [row["id"] for row in reply.json["DB_ACTION_OUTPUT"]]
        after_id = reply.json["next_after_id"]
        if after_id is None:
            return ids, requests


@pytest.mark.parametrize("route", ROUTES)
def test_pages_give_the_whole_listing_once(listed, route):
    whole = get(listed, route).json
    assert whole["next_after_id"] is None
    ids = [row["id"] for row in whole["DB_ACTION_OUTPUT"]]
    assert len(ids) >= 2 and ids == sorted(ids)
    for limit in (1, 2, len(ids), len(ids) + 1):
        paged, requests = all_pages(listed, route, limit)
        assert paged == ids
        # The extra row read tells whether a page is the last: no empty request after a full last page
        assert requests == -(-len(ids) // limit)


@pytest.mark.parametrize("route", ROUTES)
def test_relationships_are_kept_page_by_page(listed, route):
    whole = get(listed, route, {"include_relationships": True}).json["DB_ACTION_OUTPUT"]
    paged = []
    after_id = None
    while True:
        reply = get(listed, route, {"include_relationships": True, "limit": 1,
                                     **({"after_id": after_id} if after_id else {})}).json
        paged += reply["DB_ACTION_OUTPUT"]
        after_id = reply["next_after_id"]
        if after_id is None:
            break
    assert paged == whole


def test_paths_with_parent_ids_are_paged(listed):
    readset_ids = ",".join(str(r["id"]) for r in get(listed, "readsets").json["DB_ACTION_OUTPUT"])
    for path in [f"readsets/{readset_ids}/jobs", f"readsets/{readset_ids}/metrics"]:
        whole = [row["id"] for row in get(listed, path).json["DB_ACTION_OUTPUT"]]
        assert len(whole) >= 2
        assert all_pages(listed, path, 1)[0] == whole


def test_a_listing_longer_than_a_page_needs_limit(listed, monkeypatch):
    readset_id = get(listed, "readsets").json["DB_ACTION_OUTPUT"][0]["id"]
    monkeypatch.setattr(db_actions.route, "PAGE_SIZE", 2)
    reply = get(listed, "files")
    assert reply.status_code == 400
    assert "More than 2 File rows" in reply.json["DB_ACTION_ERROR"][0]
    # Short enough: no limit needed
    assert get(listed, f"readsets/{readset_id}").status_code == 200
    # Default page size with an explicit limit-less after_id is still refused once more rows remain
    assert get(listed, "files", {"after_id": 0}).status_code == 400


@pytest.mark.parametrize("query", [{"limit": 0}, {"limit": 100001}, {"limit": "10"}, {"limit": True},
                                   {"after_id": "5"}, {"after_id": 1.5}])
def test_bad_paging_keys_are_refused(listed, query):
    reply = get(listed, "files", query)
    assert reply.status_code == 400
    assert "must be an integer" in reply.json["DB_ACTION_ERROR"][0]


def test_after_the_last_id_is_an_empty_last_page(listed):
    last = get(listed, "files").json["DB_ACTION_OUTPUT"][-1]["id"]
    reply = get(listed, "files", {"limit": 5, "after_id": last}).json
    assert reply["DB_ACTION_OUTPUT"] == [] and reply["next_after_id"] is None


def test_locations_by_uri_regex_are_paged(listed):
    """A location_uri regex is applied inside each page's query: pages give the same locations as the whole listing."""
    # A "contains" pattern (LIKE), so it runs on SQLite too; a full regex uses PostgreSQL's ~
    query = {"location_uri": "r:/out_1"}
    whole = get(listed, "locations", query).json
    ids = [row["id"] for row in whole["DB_ACTION_OUTPUT"]]
    assert len(ids) == 2 and all(row["uri"].endswith("/out_1.bam") for row in whole["DB_ACTION_OUTPUT"])
    assert all_pages(listed, "locations", 1, query)[0] == ids
    # Nothing matching is still a refusal, as before
    assert get(listed, "locations", {"location_uri": "r:^nowhere/.*"}).status_code != 200

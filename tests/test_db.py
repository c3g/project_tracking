"""Test database session management in the project_tracking application."""
import os
import tempfile
import contextlib

import pytest
import sqlalchemy
from sqlalchemy.exc import OperationalError

from project_tracking import model
from project_tracking.db_actions.errors import DidNotFindError
from project_tracking.database import db_label, get_session, init_db, session_scope, set_project_db_from_name


def test_get_session(app):
    """Test that get_session returns the same session within the app context."""
    with app.app_context():
        session = get_session()
        assert session is get_session()


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

@contextlib.contextmanager
def _tmp_db():
    """Context manager that creates a temporary SQLite file and yields its URI."""
    fd, path = tempfile.mkstemp()
    uri = f"sqlite:///{path}"
    try:
        yield uri
    finally:
        os.close(fd)
        os.unlink(path)


def _make_app(default_uri, project_databases, **extra_config):
    from project_tracking import create_app
    config = {
        'TESTING': True,
        'SECRET_KEY': 'test-secret-key',
        'SQLALCHEMY_DATABASE_URI': default_uri,
        'PROJECT_DATABASES': project_databases,
    }
    config.update(extra_config)
    return create_app(config)


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

def test_exact_name_routes_to_correct_database():
    """PROJ-A is mapped by its full exact name → distinct DB from the default."""
    with _tmp_db() as default_uri, _tmp_db() as prja_uri:
        app = _make_app(default_uri, [prja_uri])

        with app.app_context():
            init_db(default_uri)
            init_db(prja_uri)

            # Seed PROJ-A DB with one project row.
            with session_scope(no_app=True, db_uri=prja_uri) as s:
                s.add(model.Project(name='PROJ-A'))

            # Simulate convcheck_project resolving "PROJ-A" before any query.
            set_project_db_from_name('PROJ-A')

            session = get_session()
            names = [p.name for p in session.query(model.Project).all()]

        assert names == ['PROJ-A']


def test_two_exact_names_can_route_to_same_database():
    """Two exact names can share one DB without relying on prefixes.

    Both project names resolve to the same DB URI so they see each other's
    rows — exactly the behaviour you want when one DB holds multiple projects.
    """
    with _tmp_db() as default_uri, _tmp_db() as shared_uri:
        app = _make_app(default_uri, [shared_uri])

        with app.app_context():
            init_db(default_uri)
            init_db(shared_uri)

            # Seed the shared DB with both projects.
            with session_scope(no_app=True, db_uri=shared_uri) as s:
                s.add(model.Project(name='PROJECT ALPHA'))
                s.add(model.Project(name='PROJECT BETA'))

            # Resolving either exact project name should land on the shared DB.
            for project_name in ('PROJECT ALPHA', 'project beta'):
                # Each request gets a fresh app context (simulate new HTTP request).
                with app.app_context():
                    set_project_db_from_name(project_name)
                    session = get_session()
                    names = sorted(p.name for p in session.query(model.Project).all())

                assert names == ['PROJECT ALPHA', 'PROJECT BETA'], (
                    f"Expected both projects visible when routing via '{project_name}'"
                )


def test_partial_name_does_not_match():
    """Only the whole name (any case) finds a project: no prefix match, no default database."""
    with _tmp_db() as default_uri, _tmp_db() as one_uri, _tmp_db() as other_uri:
        app = _make_app(default_uri, [one_uri, other_uri])

        with app.app_context():
            for uri in (default_uri, one_uri, other_uri):
                init_db(uri)
            with session_scope(no_app=True, db_uri=one_uri) as s:
                s.add(model.Project(name='PROJECT'))
            with session_scope(no_app=True, db_uri=other_uri) as s:
                s.add(model.Project(name='PROJECT ALPHA'))

        with app.app_context():
            set_project_db_from_name('project')
            assert [p.name for p in get_session().query(model.Project).all()] == ['PROJECT']

        with app.app_context():
            with pytest.raises(DidNotFindError):
                set_project_db_from_name('PROJECT-XYZ')


def test_unknown_project_is_not_found_and_never_uses_the_default_database():
    """With several databases, an unknown name is a 404, and a request that chose no database can't open a session."""
    with _tmp_db() as default_uri, _tmp_db() as other_uri:
        app = _make_app(default_uri, [other_uri])
        with app.app_context():
            init_db(default_uri)
            init_db(other_uri)
        _add_specimen(default_uri, 'DEFAULT-PROJECT', 'SPECIMEN-D')

        response = app.test_client().get('/project/UNKNOWN-XYZ/specimens')
        assert response.status_code == 404
        assert response.get_json()['DB_ACTION_ERROR'] == "'Project' 'UNKNOWN-XYZ' doesn't exist."

        with app.test_request_context('/anything'):
            with pytest.raises(RuntimeError, match="No database chosen"):
                get_session()


def test_project_in_two_databases_is_refused():
    """A name in two databases (ignoring case) gets a 409 naming both: no guess."""
    with _tmp_db() as default_uri, _tmp_db() as other_uri:
        app = _make_app(default_uri, [other_uri])
        with app.app_context():
            init_db(default_uri)
            init_db(other_uri)
        _add_specimen(default_uri, 'PROJ-A', 'SPECIMEN-1')
        _add_specimen(other_uri, 'proj-a', 'SPECIMEN-2')

        response = app.test_client().get('/project/PROJ-A/specimens')

        assert response.status_code == 409
        message = response.get_json()['DB_ACTION_ERROR']
        assert db_label(default_uri) in message and db_label(other_uri) in message


def test_unreadable_database_is_a_503_only_when_the_project_is_found_nowhere():
    pytest.importorskip("psycopg2", reason="an unreachable PostgreSQL database needs its driver (postgres extra)")
    with _tmp_db() as default_uri:
        missing = "postgresql+psycopg2://someone:s3cret@127.0.0.1:1/project_tracking_missing?connect_timeout=2"
        app = _make_app(default_uri, [missing])
        with app.app_context():
            init_db(default_uri)
        _add_specimen(default_uri, 'PROJ-A', 'SPECIMEN-1')
        client = app.test_client()

        assert client.get('/project/PROJ-A/specimens').status_code == 200
        response = client.get('/project/PROJ-B/specimens')
        assert response.status_code == 503
        assert 'project_tracking_missing' in response.get_json()['DB_ACTION_ERROR']
        assert 's3cret' not in response.get_data(as_text=True)


def test_project_databases_must_be_a_list_with_distinct_labels():
    with _tmp_db() as default_uri, _tmp_db() as other_uri:
        with pytest.raises(RuntimeError, match="list of database URIs"):
            _make_app(default_uri, {'PROJ-A': other_uri})
        with pytest.raises(RuntimeError, match="label"):
            _make_app(default_uri, [other_uri, other_uri.replace('sqlite:///', 'sqlite:////tmp/../')])


def test_project_list_without_project_covers_every_database():
    with _tmp_db() as default_uri, _tmp_db() as other_uri:
        app = _make_app(default_uri, [other_uri])
        with app.app_context():
            init_db(default_uri)
            init_db(other_uri)
        _add_specimen(default_uri, 'PROJ-A', 'SPECIMEN-1')
        _add_specimen(other_uri, 'PROJ-B', 'SPECIMEN-2')
        client = app.test_client()

        rows = client.get('/project').get_json()['DB_ACTION_OUTPUT']
        assert sorted((row['name'], row['_database']) for row in rows) == sorted(
            [('PROJ-A', db_label(default_uri)), ('PROJ-B', db_label(other_uri))])
        rows = client.get('/project?json={"project_name": "proj-b"}').get_json()['DB_ACTION_OUTPUT']
        assert [row['name'] for row in rows] == ['PROJ-B']


def test_cross_project_query_within_same_database_uses_project_name_filter():
    """One anchor project can query multiple projects that share the same DB."""
    with _tmp_db() as default_uri, _tmp_db() as shared_uri:
        app = _make_app(default_uri, [shared_uri])

        with app.app_context():
            init_db(default_uri)
            init_db(shared_uri)

            with session_scope(no_app=True, db_uri=shared_uri) as s:
                s.add(model.Project(name='PROJECT ALPHA'))
                s.add(model.Project(name='PROJECT BETA'))

        client = app.test_client()
        response = client.get(
            '/project/PROJECT ALPHA?json={"project_name":"PROJECT ALPHA,PROJECT BETA"}'
        )

        assert response.status_code == 200
        names = sorted(project['name'] for project in response.get_json()['DB_ACTION_OUTPUT'])
        assert names == ['PROJECT ALPHA', 'PROJECT BETA']


def test_cross_db_projects_route_aggregates_results():
    """Admin projects route fans out across all configured databases."""
    with _tmp_db() as default_uri, _tmp_db() as shared_uri:
        app = _make_app(default_uri, [shared_uri])

        with app.app_context():
            init_db(default_uri)
            init_db(shared_uri)

            with session_scope(no_app=True, db_uri=default_uri) as s:
                s.add(model.Project(name='DEFAULT PROJECT'))
            with session_scope(no_app=True, db_uri=shared_uri) as s:
                s.add(model.Project(name='PROJECT ALPHA'))

        client = app.test_client()

        response = client.get('/admin/projects/across-databases')
        assert response.status_code == 200
        payload = response.get_json()['DB_ACTION_OUTPUT']
        names = sorted(project['name'] for project in payload)

        assert names == ['DEFAULT PROJECT', 'PROJECT ALPHA']
        assert all('_database' in project for project in payload)


def test_public_project_route_rejects_numeric_project_identifier():
    """Public /project routes must use project names, not numeric IDs."""
    with _tmp_db() as default_uri:
        app = _make_app(default_uri, [])

        with app.app_context():
            init_db(default_uri)

        client = app.test_client()
        response = client.get('/project/1')

        assert response.status_code == 400
        payload = response.get_json()
        assert 'DB_ACTION_ERROR' in payload
        assert any('numeric' in msg.lower() and '/project' in msg.lower() for msg in payload['DB_ACTION_ERROR'])


def test_admin_project_by_id_route_requires_database_selector_and_returns_scoped_result():
    """Admin /projects/by-id requires explicit db selector and scopes lookup to that DB."""
    with _tmp_db() as default_uri, _tmp_db() as shared_uri:
        app = _make_app(default_uri, [shared_uri])

        with app.app_context():
            init_db(default_uri)
            init_db(shared_uri)

            with session_scope(no_app=True, db_uri=default_uri) as s:
                s.add(model.Project(name='DEFAULT PROJECT'))
            with session_scope(no_app=True, db_uri=shared_uri) as s:
                s.add(model.Project(name='PROJECT ALPHA'))

        client = app.test_client()

        missing_database = client.get('/admin/projects/by-id/1')
        assert missing_database.status_code == 400

        lookup_default = client.get('/admin/projects/by-id/1?database=' + default_uri)
        assert lookup_default.status_code == 200
        default_rows = lookup_default.get_json()['DB_ACTION_OUTPUT']
        assert len(default_rows) == 1
        assert default_rows[0]['name'] == 'DEFAULT PROJECT'

        lookup_shared = client.get('/admin/projects/by-id/1?database=' + shared_uri)
        assert lookup_shared.status_code == 200
        shared_rows = lookup_shared.get_json()['DB_ACTION_OUTPUT']
        assert len(shared_rows) == 1
        assert shared_rows[0]['name'] == 'PROJECT ALPHA'


def test_missing_database_operational_error_returns_user_friendly_message():
    """OperationalError for missing DB returns clear DB_ACTION_ERROR payload."""
    with _tmp_db() as default_uri:
        app = _make_app(default_uri, [])

        @app.route('/_raise_missing_db')
        def _raise_missing_db():
            from flask import g
            g.requested_project = 'CPHI-A'
            g.project_db_uri = 'postgresql+psycopg2://user:pw@localhost/cphi'
            raise OperationalError(
                statement='SELECT 1',
                params={},
                orig=Exception('FATAL:  database "cphi" does not exist')
            )

        client = app.test_client()
        response = client.get('/_raise_missing_db')

        assert response.status_code == 503
        payload = response.get_json()
        assert 'DB_ACTION_ERROR' in payload
        assert any('cphi' in msg.lower() and 'does not exist' in msg.lower() for msg in payload['DB_ACTION_ERROR'])
        assert any('project' in msg.lower() and 'cphi-a' in msg.lower() and 'database' in msg.lower() and 'cphi' in msg.lower() for msg in payload['DB_ACTION_ERROR'])


def _app_raising(orig_message):
    """App whose test route raises an OperationalError wrapping orig_message."""
    tmp = tempfile.NamedTemporaryFile(suffix='.sql', delete=False)
    app = _make_app(f"sqlite:///{tmp.name}", [])

    @app.route('/_raise_operational')
    def _raise_operational():
        from flask import g
        g.requested_project = 'PROJ-A'
        raise OperationalError(statement='SELECT 1', params={}, orig=Exception(orig_message))

    return app, tmp.name


def test_operational_error_hides_driver_message_and_role():
    """An unknown driver message, or a role's name, stays in the log: the response gives its reference."""
    app, path = _app_raising('FATAL:  password for "pt_admin" at db.internal:5432 rejected, SQL: SELECT secret')
    try:
        response = app.test_client().get('/_raise_operational')
        assert response.status_code == 500
        text = response.get_data(as_text=True)
        assert "Database error (logged, reference " in text
        assert not any(word in text for word in ("pt_admin", "db.internal", "SELECT"))
    finally:
        os.unlink(path)
    app, path = _app_raising('FATAL:  role "pt_admin" does not exist')
    try:
        response = app.test_client().get('/_raise_operational')
        assert response.status_code == 503
        assert "pt_admin" not in response.get_data(as_text=True)
        assert "role does not exist" in response.get_json()["DB_ACTION_ERROR"][0]
    finally:
        os.unlink(path)


def test_db_label_never_shows_credentials():
    assert db_label("postgresql+psycopg2://pt:s3cret@db.internal:5432/pt_moh") == "pt_moh"
    assert db_label("postgresql+psycopg2://pt:s3cret@db.internal:5432") == "db.internal"
    assert db_label("postgresql+psycopg2://pt:s3cret@/") == "unknown"


def test_connection_refused_operational_error_returns_503():
    app, path = _app_raising(
        'connection to server at "localhost" (127.0.0.1), port 5432 failed: Connection refused'
    )
    try:
        response = app.test_client().get('/_raise_operational')
        assert response.status_code == 503
        assert 'Database connection failed' in response.get_json()['DB_ACTION_ERROR'][0]
    finally:
        os.unlink(path)


def test_query_level_operational_error_is_not_reported_as_connection_failure():
    """e.g. a PostgreSQL statement timeout must surface its own message, not a connectivity hint."""
    app, path = _app_raising('canceling statement due to statement timeout')
    try:
        response = app.test_client().get('/_raise_operational')
        # A read stopped by READ_STATEMENT_TIMEOUT
        assert response.status_code == 504
        errors = response.get_json()['DB_ACTION_ERROR']
        assert errors[0].startswith("The query ran longer than 120 s and was stopped")
        assert not any('connection failed' in msg.lower() for msg in errors)
        assert any("'PROJ-A'" in msg for msg in errors)
    finally:
        os.unlink(path)


def _alembic_head():
    from alembic.config import Config as AlembicConfig
    from alembic.script import ScriptDirectory
    return ScriptDirectory.from_config(AlembicConfig('alembic.ini')).get_current_head()


def _alembic_revision(db_uri):
    from sqlalchemy import create_engine, text
    engine = create_engine(db_uri)
    try:
        with engine.connect() as connection:
            return connection.execute(text("SELECT version_num FROM alembic_version")).scalar_one_or_none()
    finally:
        engine.dispose()


def test_init_db_stamps_only_databases_it_creates():
    """A fresh (or flushed) DB is stamped at head; an existing DB keeps its revision so upgrades still run."""
    from sqlalchemy import create_engine, text
    with _tmp_db() as db_uri:
        runner = _make_app(db_uri, []).test_cli_runner()

        result = runner.invoke(args=['init-db', '--db-uri', db_uri])
        assert result.exit_code == 0, result.output
        assert _alembic_revision(db_uri) == _alembic_head()

        # Simulate a database created at release 3.1.6, before the 3c7f1a2d9e64 migration
        engine = create_engine(db_uri)
        with engine.begin() as connection:
            connection.execute(text("DROP TABLE sample_group_member"))
            connection.execute(text("DROP TABLE sample_group"))
            connection.execute(text("UPDATE alembic_version SET version_num = '64a560017524'"))
        result = runner.invoke(args=['init-db', '--db-uri', db_uri])
        assert result.exit_code == 0, result.output
        assert 'already has tables: left unchanged' in result.output
        assert _alembic_revision(db_uri) == '64a560017524'
        # The pending migration must still be able to create it
        with engine.connect() as connection:
            assert 'sample_group' not in sqlalchemy.inspect(connection).get_table_names()
        engine.dispose()

        result = runner.invoke(args=['init-db', '--db-uri', db_uri, '--flush'])
        assert result.exit_code == 0, result.output
        assert _alembic_revision(db_uri) == _alembic_head()


def test_db_revisions_reports_each_database_state():
    from sqlalchemy import create_engine, text
    with _tmp_db() as default_uri, _tmp_db() as project_uri:
        runner = _make_app(default_uri, [project_uri]).test_cli_runner()
        assert runner.invoke(args=['init-all-dbs']).exit_code == 0
        default_label = default_uri.rsplit('/', 1)[-1]
        project_label = project_uri.rsplit('/', 1)[-1]

        result = runner.invoke(args=['db-revisions'])
        assert result.exit_code == 0, result.output
        assert result.output.count('(up to date)') == 2

        engine = create_engine(project_uri)
        with engine.begin() as connection:
            connection.execute(text("UPDATE alembic_version SET version_num = '64a560017524'"))
        result = runner.invoke(args=['db-revisions'])
        assert result.exit_code == 1
        assert f'{project_label}: 64a560017524 (BEHIND' in result.output
        assert f'{default_label}: {_alembic_head()} (up to date)' in result.output

        with engine.begin() as connection:
            connection.execute(text("DELETE FROM alembic_version"))
        engine.dispose()
        result = runner.invoke(args=['db-revisions'])
        assert result.exit_code == 1
        assert f'{project_label}: - (NOT STAMPED' in result.output


def test_db_revisions_reports_unreachable_database_without_credentials():
    with _tmp_db() as default_uri:
        missing = "postgresql+psycopg2://someone:s3cret@127.0.0.1:1/project_tracking_missing?connect_timeout=2"
        runner = _make_app(default_uri, [missing]).test_cli_runner()
        runner.invoke(args=['init-db'])
        result = runner.invoke(args=['db-revisions'])
        assert result.exit_code == 1
        assert 'project_tracking_missing: UNREACHABLE' in result.output
        assert 's3cret' not in result.output


def _project_names(db_uri):
    with session_scope(no_app=True, db_uri=db_uri) as s:
        return [p.name for p in s.query(model.Project).all()]


def test_admin_databases_lists_every_database_with_its_projects():
    """Labels to give create_project, empty databases included; an unreadable one is named, without credentials."""
    pytest.importorskip("psycopg2", reason="an unreachable PostgreSQL database needs its driver (postgres extra)")
    with _tmp_db() as default_uri, _tmp_db() as empty_uri:
        missing = "postgresql+psycopg2://someone:s3cret@127.0.0.1:1/project_tracking_missing?connect_timeout=2"
        app = _make_app(default_uri, [empty_uri, missing])
        with app.app_context():
            init_db(default_uri)
            init_db(empty_uri)
        _add_specimen(default_uri, 'PROJ-B', 'SPECIMEN-1')
        _add_specimen(default_uri, 'PROJ-A', 'SPECIMEN-2')

        response = app.test_client().get('/admin/databases')

        assert response.status_code == 200
        rows = {row['database']: row for row in response.get_json()['DB_ACTION_OUTPUT']}
        assert rows[db_label(default_uri)] == {'database': db_label(default_uri), 'projects': ['PROJ-A', 'PROJ-B']}
        assert rows[db_label(empty_uri)] == {'database': db_label(empty_uri), 'projects': []}
        assert 'error' in rows['project_tracking_missing']
        assert 's3cret' not in response.get_data(as_text=True)


def test_create_project_goes_to_the_database_it_names():
    """create_project writes to the database its payload names; the routes then find the project there."""
    with _tmp_db() as default_uri, _tmp_db() as prja_uri:
        app = _make_app(default_uri, [prja_uri])
        with app.app_context():
            init_db(default_uri)
            init_db(prja_uri)
        client = app.test_client()

        response = client.post('/admin/create_project/PROJ-A', json={'database': db_label(prja_uri).upper()})

        assert response.status_code == 200, response.get_json()
        assert response.get_json()['DB_ACTION_OUTPUT'][0]['name'] == 'PROJ-A'
        assert response.get_json()['DB_ACTION_OUTPUT'][0]['_database'] == db_label(prja_uri)
        assert _project_names(prja_uri) == ['PROJ-A']
        assert _project_names(default_uri) == []
        samples = client.get('/project/PROJ-A/samples').get_json()
        assert 'DB_ACTION_ERROR' not in samples, samples
        # Ignoring case, like the routes: no second project
        assert client.post('/admin/create_project/proj-a', json={'database': db_label(prja_uri)}).status_code == 200
        assert _project_names(prja_uri) == ['PROJ-A']


def test_create_project_needs_a_known_database_and_a_free_name():
    with _tmp_db() as default_uri, _tmp_db() as prja_uri:
        app = _make_app(default_uri, [prja_uri])
        with app.app_context():
            init_db(default_uri)
            init_db(prja_uri)
        client = app.test_client()

        response = client.post('/admin/create_project/PROJ-B')
        assert response.status_code == 400
        assert "'database' is required" in response.get_json()['DB_ACTION_ERROR'][0]
        response = client.post('/admin/create_project/PROJ-B', json={'database': 'nope'})
        assert response.status_code == 400
        assert "Unknown database 'nope'" in response.get_json()['DB_ACTION_ERROR'][0]

        client.post('/admin/create_project/PROJ-B', json={'database': db_label(prja_uri)})
        response = client.post('/admin/create_project/proj-b', json={'database': db_label(default_uri)})
        assert response.status_code == 409
        assert _project_names(default_uri) == []
        assert _project_names(prja_uri) == ['PROJ-B']


def _add_specimen(db_uri, project_name, specimen_name):
    """Adds a specimen to the project of that name in db_uri, creating the project row if needed."""
    with session_scope(no_app=True, db_uri=db_uri) as s:
        project = s.query(model.Project).filter_by(name=project_name).one_or_none() or model.Project(name=project_name)
        s.add(model.Specimen(name=specimen_name, project=project))


def _specimen_names(db_uri):
    with session_scope(no_app=True, db_uri=db_uri) as s:
        return sorted(specimen.name for specimen in s.query(model.Specimen).all())


def _rename_specimen(client, project_name, specimen_id, new):
    payload = {"modification": [{"table": "specimen", "id": [specimen_id], "column": "name", "new": new}]}
    return client.post(f'/project/{project_name}/modification/edit', json=payload).get_json()


def test_modification_routes_use_the_project_database():
    """Row ids are per database: the project in the URL selects the database the rows are changed in."""
    with _tmp_db() as default_uri, _tmp_db() as prja_uri:
        app = _make_app(default_uri, [prja_uri])
        with app.app_context():
            init_db(default_uri)
            init_db(prja_uri)
        _add_specimen(prja_uri, 'PROJ-A', 'SPECIMEN-A')
        _add_specimen(default_uri, 'PROJ-B', 'SPECIMEN-B')
        client = app.test_client()

        assert 'DB_ACTION_ERROR' not in _rename_specimen(client, 'proj-a', 1, 'SPECIMEN-A2')
        assert _specimen_names(prja_uri) == ['SPECIMEN-A2']
        assert _specimen_names(default_uri) == ['SPECIMEN-B']

        assert 'DB_ACTION_ERROR' not in _rename_specimen(client, 'PROJ-B', 1, 'SPECIMEN-B2')
        assert _specimen_names(default_uri) == ['SPECIMEN-B2']
        assert _specimen_names(prja_uri) == ['SPECIMEN-A2']

        assert 'DB_ACTION_ERROR' in _rename_specimen(client, 'PROJ-UNKNOWN', 1, 'SPECIMEN-X')
        assert client.post('/modification/edit', json={"modification": []}).status_code == 404


def test_modification_reaches_every_project_of_its_database():
    """Rights are per database: through any project of a database, rows of its other projects can be changed."""
    with _tmp_db() as default_uri, _tmp_db() as shared_uri:
        app = _make_app(default_uri, [shared_uri])
        with app.app_context():
            init_db(default_uri)
            init_db(shared_uri)
        _add_specimen(shared_uri, 'PROJ-A', 'SPECIMEN-A')
        _add_specimen(shared_uri, 'PROJ-A-PHASE2', 'SPECIMEN-P2')

        assert 'DB_ACTION_ERROR' not in _rename_specimen(app.test_client(), 'PROJ-A', 2, 'SPECIMEN-P2-RENAMED')
        assert _specimen_names(shared_uri) == ['SPECIMEN-A', 'SPECIMEN-P2-RENAMED']


def test_db_revisions_reports_projects_in_several_databases():
    """A project name (ignoring case) in several databases is reported, and fails the command."""
    with _tmp_db() as default_uri, _tmp_db() as prja_uri:
        app = _make_app(default_uri, [prja_uri])
        runner = app.test_cli_runner()
        runner.invoke(args=['init-all-dbs'])
        result = runner.invoke(args=['db-revisions'])
        assert result.exit_code == 0, result.output

        _add_specimen(prja_uri, 'PROJ-A', 'SPECIMEN-A')
        _add_specimen(default_uri, 'proj-a', 'SPECIMEN-STRAY')
        _add_specimen(prja_uri, 'PROJ-B', 'SPECIMEN-B')
        result = runner.invoke(args=['db-revisions'])

        assert result.exit_code == 1
        default_label, prja_label = db_label(default_uri), db_label(prja_uri)
        assert f"'proj-a' in '{default_label}'" in result.output and f"'PROJ-A' in '{prja_label}'" in result.output
        assert "PROJ-B" not in result.output
        assert "1 project(s) in several databases" in result.output


def test_sessions_are_closed_when_an_error_ended_the_request(app):
    """Flask hands the teardown the exception that ended the context: the sessions are still removed."""
    import flask

    class Scoped:
        removed = False

        def remove(self):
            self.removed = True

    scoped = Scoped()
    context = app.app_context()
    context.push()
    flask.g.sessions = {"db": scoped}
    context.pop(RuntimeError("the request failed"))
    assert scoped.removed


def test_project_lookup_counts_a_database_without_the_table_or_grant_as_unreadable(monkeypatch):
    """A database whose project table can't be read (missing, no SELECT grant) is unreadable, not a 500 for everyone."""
    from sqlalchemy.exc import ProgrammingError
    from project_tracking import database

    class Refused:
        def connect(self):
            raise ProgrammingError("SELECT project.id", {}, Exception("permission denied for table project"))

    with _tmp_db() as readable, _tmp_db() as refused:
        init_db(readable)
        engines = {readable: database.get_engine(readable)}
        monkeypatch.setattr(database, "get_engine", lambda uri: engines.get(uri) or Refused())
        config = {"SQLALCHEMY_DATABASE_URI": readable, "PROJECT_DATABASES": [readable, refused]}
        found, unreadable = database.databases_holding_project(config, "NOPE")
    assert (found, unreadable) == ([], [refused])

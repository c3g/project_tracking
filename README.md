# Tracking the C3G projects
[![Test suite](https://github.com/c3g/project_tracking/actions/workflows/PyTest.yml/badge.svg?branch=main)](https://github.com/c3g/project_tracking/actions/workflows/PyTest.yml) on main branch
[![Test suite](https://github.com/c3g/project_tracking/actions/workflows/PyTest.yml/badge.svg?branch=dev)](https://github.com/c3g/project_tracking/actions/workflows/PyTest.yml) on dev branch

This is an API to access and modify the C3G data processing tracking database.

## Install
We recommend using PostgreSQL in production. SQLite works for local development, except for
regex filters (see [Query filtering syntax](#query-filtering-syntax)).
We also publish containers on the GitHub registry (ghcr.io) and test our system using podman.

Python 3.11 or newer is required. The default development version is 3.14 (`.python-version`);
CI tests 3.11 to 3.14 and the container image is based on Fedora 44 (Python 3.14).

### From GitHub with sqlite (best for developer):
Sqlite needs to be installed on your machine.
Here, you will deploy a development instance of the app and be able to modify the code in the repo with auto-reload 
```bash
git clone git@github.com:c3g/project_tracking.git
cd project_tracking
git checkout dev # If you are developing from the dev branch!
python3.14 -m venv .venv
source ./.venv/bin/activate
pip install --upgrade pip
pip install -e .
# Setting the db url is optional, the default will be in the app installation folder
export C3G_SQLALCHEMY_DATABASE_URI="sqlite:////tmp/my_test_db.sql"
# initialise the db (run flask commands from the repo root: they read alembic.ini)
flask --app project_tracking init-db
# run the app
flask --app project_tracking --debug run
```

By default, flask will run the server on http://127.0.0.1:5000. You can test that everything 
is fine with curl in a terminal:
```bash
$ curl http://127.0.0.1:5000/
Welcome to the TechDev tracking API!
# The help api is also available. It lists all the server urls.
$ curl http://127.0.0.1:5000/help
----------
URL:
        /
DOC:
        Welcome page

[...]
```



`init-db` only creates tables on an empty database (see [init-db](#init-db-and---flush-in-multi-database-setups)).
To wipe a database and recreate it from scratch, use `--flush`:

```bash
# WARNING this will erase all entry to you Database!
flask --app project_tracking init-db --flush --db-uri "sqlite:////tmp/my_test_db.sql"
```

### Using podman and sqlite:
We have a [ghcr.io repo for the project](https://github.com/c3g/project_tracking/pkgs/container/project_tracking)
There are version releases and `latest` tag relates to the latest release.
```bash
SQLITE_DB_FOLDER=<folder on host with WR access>
podman run -v $SQLITE_DB_FOLDER:/sqlite:Z -it --rm -p 8000:8000 -e C3G_INIT_DB=1 ghcr.io/c3g/project_tracking:latest
```
The app runs on port 8000 inside the container, the `-e C3G_INIT_DB=1` option will create the db in
`$SQLITE_DB_FOLDER/tracking_db.sql` (and leave it untouched on later starts if it already exists).



### From GitHub using PostgreSQL:
PostgreSQL needs to be installed with a database named <DB_NAME>,
accessible by user <POSTGRES_USER>, with a password <POSTGRES_PW>

```bash
git clone git@github.com:c3g/project_tracking.git
cd project_tracking
python3.14 -m venv .venv
source ./.venv/bin/activate
pip install .[postgres]
export C3G_SQLALCHEMY_DATABASE_URI="postgresql+psycopg2://<POSTGRES_USER>:<POSTGRES_PW>@<POSTGRES_HOST>/<DB_NAME>?client_encoding=utf8"
flask --app project_tracking init-db
gunicorn -w 4 'project_tracking:create_app()'
```

### Using podman and PostgreSQL:
Here we expect postgres to be listening to the localhost (127.0.0.1) interface. 
The podman option `--network slirp4netns:allow_host_loopback=true` 
options makes it so that the host `127.0.0.1` interface is
reachable with the `10.0.2.2` adress inside the container. That is why the C3G_SQLALCHEMY_DATABASE_URI
is set to that value.
```bash
podman pull ghcr.io/c3g/project_tracking:latest
export C3G_SQLALCHEMY_DATABASE_URI="postgresql+psycopg2://<POSTGRES_USER>:<POSTGRES_PW>@10.0.2.2/<POSTGRES_DB_NAME>?client_encoding=utf8"
podman secret create --env C3G_SQLALCHEMY_DATABASE_URI C3G_SQLALCHEMY_DATABASE_URI
podman run --secret C3G_SQLALCHEMY_DATABASE_URI,type=env -p 8000:8000 -e C3G_INIT_DB=1 --network slirp4netns:allow_host_loopback=true ghcr.io/c3g/project_tracking:latest
```

## Install from pypi:
```
No release yet
```

## Configuration (single DB and multi DB)

The app reads config in this order:
1. built-in defaults from `create_app()`
2. environment variables with `C3G_` prefix
3. `instance/config.py`

Because `instance/config.py` is loaded last, values in that file override `C3G_` env vars.

**Databases and projects:** `SQLALCHEMY_DATABASE_URI` is always required. Alone (e.g. local dev with SQLite), it is the only database and holds every project. `PROJECT_DATABASES` adds more databases: it is a JSON **list of URIs**, and holds no project names. A project lives in the database that holds its `project` row, and the API finds it there by its name (any case) on every request:
- a name in no database: 404, never another database;
- a name in two databases: 409 (`db-revisions` lists them);
- a name in none of the databases that could be read, while one couldn't: 503.

A database is named by its **label**, the database name from its URI (e.g. `project_tracking_cphi`): OPA's rights, `create_project`'s `database` and `/admin/projects/by-id` use it. Two databases with the same label, or a `PROJECT_DATABASES` that isn't a list (the `{name: URI}` map before 4.0.0), stop the API at startup.

### Local development

`instance/` is already ignored by git (`.gitignore` contains `instance/`), so local config can safely live there.

Create `instance/config.py`:

```python
SQLALCHEMY_DATABASE_URI = "postgresql+psycopg2://<USER>:<PW>@<HOST>/<DEFAULT_DB>?client_encoding=utf8"

# PostgreSQL identifiers are easiest to operate if you keep DB/user names in
# lowercase snake_case (avoids quoting surprises).
# Each DB has its own dedicated role, named to match: project_tracking_<name>
# (see "Adding a new database and rotating secrets" below).
# The other databases: projects are found in the one holding their row, e.g.
# PROJ-A in project_tracking_prja, PROJ-B and PROJ-C both in project_tracking_grp.
PROJECT_DATABASES = [
        "postgresql+psycopg2://project_tracking_prja:<PW>@<HOST>/project_tracking_prja?client_encoding=utf8",
        "postgresql+psycopg2://project_tracking_grp:<PW>@<HOST>/project_tracking_grp?client_encoding=utf8",
]
```

You can also use env vars only:

```bash
export C3G_SQLALCHEMY_DATABASE_URI="postgresql+psycopg2://<USER>:<PW>@<HOST>/<DEFAULT_DB>?client_encoding=utf8"
export C3G_PROJECT_DATABASES='["postgresql+psycopg2://project_tracking_prja:<PW>@<HOST>/project_tracking_prja?client_encoding=utf8","postgresql+psycopg2://project_tracking_grp:<PW>@<HOST>/project_tracking_grp?client_encoding=utf8"]'
```

### init-db and --flush in multi-database setups

`init-db` always targets one database URI at a time.

What `init-db` does to a database:
- **Empty database:** creates every table from the models and stamps it at the latest
  Alembic revision (`head`), so later `upgrade-all-dbs` runs have nothing to replay on it.
- **Database that already has tables:** left completely untouched (no new tables, no stamp) and a
  message says so. Apply pending schema changes with `upgrade-all-dbs`. This makes `init-db` /
  `init-all-dbs` safe to run on every start.
- **With `--flush`:** drops the tables, recreates them and stamps `head`. **All data is lost.**

Commands:
1. `flask --app project_tracking init-db` initializes only `SQLALCHEMY_DATABASE_URI` (base URI).
2. `flask --app project_tracking init-db --db-uri <URI>` initializes only that explicit DB.
3. Adding `--flush` drops and recreates tables only on the targeted DB URI.
4. `flask --app project_tracking init-all-dbs` initializes base URI + all DB URIs from `PROJECT_DATABASES`
   (databases that already have tables are skipped).
5. `flask --app project_tracking init-all-dbs --flush --yes-i-really-mean-flush` flushes and initializes all configured DBs.

`init-all-dbs --flush` is intentionally guarded and requires `--yes-i-really-mean-flush`.

`init-db`, `init-all-dbs` and `upgrade-all-dbs` read `alembic.ini`: run them from the repo root
(the container already does).

**Why a new database must go through `init-db` and not `upgrade-all-dbs`:** the migration history
starts from a legacy schema (its first revision renames an old `patient` table), so it cannot build
a database from scratch. Migrations are only for databases that already exist.

Example:

```bash
flask --app project_tracking init-db --db-uri "postgresql+psycopg2://USER:PW@DBHOST/default_db?client_encoding=utf8"
flask --app project_tracking init-db --db-uri "postgresql+psycopg2://project_tracking_prja:PW@DBHOST/project_tracking_prja?client_encoding=utf8"
flask --app project_tracking init-db --db-uri "postgresql+psycopg2://project_tracking_grp:PW@DBHOST/project_tracking_grp?client_encoding=utf8"
flask --app project_tracking init-all-dbs
```

Use `--flush` only with an explicit `--db-uri` to avoid wiping the wrong database.

### Creating projects through the Admin API

Admin endpoint:

```http
POST /admin/create_project/<project_name>
```

JSON body:

- `database` (string): label of the database the project goes in, e.g. `project_tracking_grp`. Required when several databases are configured; with one, it is that one.
- `ext_id` (integer), `ext_src` (string): optional metadata.

Behavior:
1. The name is stored exactly as given, and is unique across all databases ignoring case: a name already in another database gets 409, the same name in the same database returns the existing project.
2. A missing or unknown `database` gets 400 with the labels; a database that can't be read gets 503 (the name can't be checked).
3. The response gives the project with `_database`, the label it went in.

#### Adding a project

Everyone who may read a database reads all its projects: rights are per database (OPA). Choose the database with that in mind.

The label to give is the database's name. To list them, with their projects (empty databases included):

```bash
pt-cli --url-root <API> admin databases      # or GET /admin/databases
```

**In an existing database** (e.g. a new phase of a project, or a project of the same group): one call, no restart and no OPA change, as the project gets that database's rights.

```bash
pt-cli --url-root <API> admin create-project --name PROJ-C --database project_tracking_grp
# or
curl -X POST "http://localhost:8000/admin/create_project/PROJ-C" \
        -H "Content-Type: application/json" \
        -d '{"database":"project_tracking_grp","ext_id":123,"ext_src":"lims"}'
```

**In a new database:** an admin step on the server first.
1. Create its role and database, named `project_tracking_<name>` (owner: its own role, `REVOKE CONNECT ... FROM PUBLIC`), and give read-only access to any viewer (e.g. pgweb): see "Adding a new database and rotating secrets".
2. Add its URI to `PROJECT_DATABASES` (the secret or config the API reads), and restart the API.
3. Create its schema, and bring every database to the latest one (`init-all-dbs` creates and stamps a new, empty database and skips the others):

```bash
flask --app project_tracking init-all-dbs
flask --app project_tracking upgrade-all-dbs
```

4. In `oidc` mode, give the database's groups their rights in the OPA policy data.
5. Create the project in it, as above, with `--database project_tracking_<name>`.

### Project routing policy (name-based on public routes)

Public `/project/...` routes require a **project name** in the URL path.
Numeric project IDs are intentionally rejected on public routes to avoid
ambiguous cross-database routing.

Example (supported):

```http
GET /project/PROJ-A/
```

Example (rejected with 400):

```http
GET /project/123/
```

If you need numeric ID lookup, use the admin-only explicit route with a required
database selector:

```http
GET /admin/projects/by-id/<project_id>?database=<db_label_or_uri>
```

The database label is the database name from its URI (e.g. `project_tracking_prja`).

To list the projects of every configured database (each row gets a `_database` field):

```http
GET /admin/projects/across-databases
```

`GET /project/` without a project lists the same, limited to the databases the caller may read.

The project in the URL path selects the database that holds it. GET routes also accept a `project_name` filter
to query several projects **stored in that same database** at once:

```http
GET /project/PROJ-B/samples?json={"project_name": "PROJ-B,PROJ-C"}
```

The modification routes (`edit`, `delete`, `undelete`, `deprecate`, `undeprecate`, `curate`) are under the
project too, because row ids only mean something within one database. Their rows can belong to any project
of that database:

```http
POST /project/PROJ-B/modification/edit
{"modification": [{"table": "specimen", "id": [1], "column": "name", "new": "SPECIMEN-1B"}]}
```

- `edit` doesn't change ids or links between rows (primary and foreign keys), and no route changes the
  `project` rows themselves: create projects with the admin routes.
- A change the database refuses (e.g. a duplicate name) is reported in `DB_ACTION_ERROR`, and nothing is
  changed.

`delete`, `deprecate` and `curate` take one cascade mode, `cascade_down`, `cascade_up` or `cascade` (both),
to reach more rows than the ones named. Each reached row is reported with the row it was reached from.
- **Down:** a row is reached when all its parents through that link are gone (named, reached, or already
  flagged for `delete` and `deprecate`). Deleting a readset takes the files only it links to, not a job or
  files it shares with live readsets. The links followed are specimen > sample > readset, sample > sample
  group, readset > file, metric, job and operation, operation > job, job > metric and file, and file > location.
- **Up:** a sample, specimen or file is reached once all its readsets, samples or locations are gone. A warning
  names the row that stopped it.
- Runs, experiments, operation configs and references are never reached, and no route changes `project` rows.
- `curate` only removes the rows it reports. It is refused, with the rows it would also remove, when the
  database would remove more: e.g. curating a sample without a cascade, while it still has readsets, or a run
  that still has readsets.
- `undelete` and `undeprecate` with a cascade restore the flagged rows below (`cascade_down`), and the flagged
  sample, specimen or file above, not their siblings (`cascade_up`). The database keeps no history: going down
  also restores rows that were deleted on their own earlier.
- With `"dry_run": true`, the report is the same and nothing is saved.

Errors come back in the usual envelope, `DB_ACTION_ERROR` saying why, with an HTTP status telling the
request was refused. Nothing is saved then: each request commits once, at its end.

| Status | When |
|---|---|
| 200 | Done, possibly with `DB_ACTION_WARNING` (e.g. skipped readsets) |
| 400 | Invalid request or data: invalid JSON or keys, a missing key, list or malformed date in an ingest payload (e.g. `'Metric' 'reads' of 'Readset' 'R1' has no 'metric_value'.`), invalid enum value, a row the payload refers to doesn't exist, a modification or curate refused |
| 404 | The project in the URL doesn't exist in any database (the payload's rows give 400) |
| 409 | Duplicate, e.g. readsets already ingested, or the project in the URL is in several databases |
| 503 | The database can't be reached (connection refused, authentication failure, missing database or role), with a hint on which database the project resolved to; or the project wasn't found while a database couldn't be read |
| 500 | Other database errors: a known one is named (e.g. a lock or statement timeout), any other gets a reference to the API's log; any other error is a bug of the API, given as `Internal error on <method> <path> (<error type>, reference <id>)`. Responses never carry the database's or the error's own message (it can hold a host, a role, a password or SQL): look the reference up in the API's log |

pt-cli reads the envelope, and exits with an error when `DB_ACTION_ERROR` is set.

The API's log (`app.access`) has one line per request, plus a `WARNING` line with the reason when a request is
refused (`... 400 refused: <errors>`), and when a write (any method but GET) is accepted with warnings
(`... 200 accepted with <n> warning(s): <warnings>`, the first 20 in full), e.g. a metric not stored for lack of a value.
The warnings that only say a row was found again ("already exists, informations will be attached") are left out.

## Authentication and authorization

`AUTH_MODE` (`C3G_AUTH_MODE`) chooses who checks requests:
- `none` (the default): the API checks nothing, and logs a warning at startup. For local development, the tests,
  and a deployment where a proxy in front (oauth2-proxy) does the check.
- `oidc`: every request carries a COmanage (CILogon) token, `Authorization: Bearer <token>`, that the API checks,
  then an OPA sidecar decides with the `project_tracking` policy of
  [c3g-opa-policies](https://github.com/c3g/c3g-opa-policies). Install the `auth` extra
  (`pip install .[postgres,auth]`). The API doesn't start when a setting below is missing.

| Setting (`C3G_` prefix, `_FILE` for secrets) | Default | Meaning |
|---|---|---|
| `OIDC_ISSUER` | required | e.g. `https://cilogon.org` |
| `OIDC_CLIENT_ID`, `OIDC_CLIENT_SECRET` | required | The confidential client pt-cli logs in through |
| `OIDC_SCOPE` | `openid profile email org.cilogon.userinfo` | Requested at login |
| `OIDC_AUDIENCES` | none | Other accepted token audiences: each robot's client id |
| `OIDC_GROUPS_CLAIM` | `groups` | The token claim with the COmanage groups |
| `OIDC_USERINFO_GROUPS` | `true` | Read the groups from COmanage's userinfo when the access token has none (CILogon's don't) |
| `OPA_URL` | `http://127.0.0.1:8181` | The OPA sidecar, in the API's podman pod |
| `OPA_POLICY` | `project_tracking/authz` | The policy package |

- **Logging in:** pt-cli logs in with a device code through `POST /auth/device_authorization` and `POST /auth/token`.
  These routes add the client's secret and forward to COmanage, so the secret never leaves the API. They only accept
  the device-code and refresh-token grants. Robots log in as their own confidential client (client credentials).
- **Until robots can log in:** CILogon doesn't allow client credentials yet. Meanwhile, a person runs `pt-cli login` on
  the automation's account, and pt-cli refreshes the token on its own, without a terminal, until the refresh token
  expires (30 days on the test registry). Then pt-cli exits with code 3 ("Not logged in"): the automation should
  alert on it, and the person logs in again. The automation has that person's rights, and the access log shows their
  name.
- **Groups:** CILogon puts the client's `groups` claim in the ID token and in userinfo, not in its access tokens. So
  the API asks COmanage's userinfo endpoint with the caller's token, once per token (cached until the token expires,
  5 minutes at most). If userinfo refuses the token, the answer is 401 (log in again); if COmanage can't be
  reached, 503. Robots (client ids in `OIDC_AUDIENCES`) skip it: OPA knows them by client id. Group names with a
  comma are ignored, as OPA gets the groups joined with commas.
- **Group changes need a new login:** CILogon fixes the groups at login, and a refreshed token keeps them. Someone
  added to a group gets the new rights at their next `pt-cli login`. Someone removed keeps the old rights until then,
  up to the client's refresh token lifetime: keep it short (a few days). How to cut someone off at once (token
  revocation, COmanage suspension with "Require active status") is still to be confirmed with CILogon.
- **Group owners get the group's rights:** CILogon lists a group in `groups` for its owners too, not only its members
  (seen on the test registry). Only make people owners of a `pt-*` group if they may also have its role.
- **Without a token:** only the login routes, `/docs`, `/openapi.json`, `/version` and `/health` answer. Anything
  else gets 401.
- **Rights are per database:** the projects of one database share them. The policy gives each COmanage group a role
  per database, read < ingest < modify, each including the ones below. Global admins can do everything, including
  the `/admin` routes. OPA gets the Flask endpoint, the database that holds the project (looked up on every request,
  never cached; for `create_project`, the database its payload names), the project, the groups and the token's
  client. A refusal is a 403 naming the route, the project and its database. If OPA can't be reached,
  every request but the public ones is refused.
- **`GET /project/`** lists the projects of the databases the caller may read.
- **A logged-in caller can tell whether a project name exists** (404 or 403), never its data.
- **`/health`** answers 200, or 503 when the default database or, with `oidc`, OPA can't be reached. It gives no
  detail, so it is public.

## Listing large tables

The listings `readsets`, `operations`, `jobs`, `files`, `locations` and `metrics`, with all their paths (by id,
by parent ids, by name or URI), come in pages of rows ordered by id:
- `limit` in the `json` query: the page size, 1 to 100000.
- `after_id`: the rows with an id above it. Start without it.
- `next_after_id` in the reply: the id to send as `after_id` for the next page, or `null` after the last page.

```
GET /project/MOH-Q/files?json={"limit": 50000}
→ {"DB_ACTION_OUTPUT": [...50000 rows...], "next_after_id": 731245}
GET /project/MOH-Q/files?json={"limit": 50000, "after_id": 731245}
→ ... until "next_after_id": null
```

- **Without `limit`, a listing of more than 50000 rows is refused** (400): a script that doesn't page would
  otherwise take the first page for the whole listing. Shorter listings answer as before, with
  `"next_after_id": null`. `pt-cli route` follows the pages by itself.
- **Why:** the API builds each reply in memory. A whole `locations` listing of 2.5M rows took about 5 GB in one
  request, which crashed a VM shared with production. A page of 50000 rows takes a few hundred MB.
- **Not a snapshot:** rows added during a listing appear in a later page when their id is higher, nothing is sent
  twice or skipped, and a row deprecated during the listing may already have been sent.
- A name, URI or id filter (e.g. a `location_uri` regex) is resolved again for each page.
- **A GET's query stops after `READ_STATEMENT_TIMEOUT` seconds** (default 120, `0` for no limit): 504 with a
  message. Its caller may have given up (Ctrl-C) while the API kept working. A write (POST) is never stopped: one
  stopped near its commit would leave its client unsure whether it was saved.

## Concurrent writes

Writes (every `POST`: ingest, modification, sample groups, `admin/create_project`) run one at a time per database:
each takes a PostgreSQL advisory lock on the database that holds its project, and releases it when it ends (PostgreSQL
releases it too if the worker dies). Reads never take it, and writes to other databases don't wait. So the API can
run several workers, and an ingest doesn't hold up the queries of others.

A write that waits more than `WRITE_LOCK_TIMEOUT` seconds (default 60) for another write to its database is refused
with **503** and `Retry-After: WRITE_LOCK_RETRY_AFTER` (default 30): nothing was done, send it again. SQLite needs no
lock (it locks the whole file for a write).

To change a database by hand in `psql` without an API write running alongside, hold the same lock in your session;
the API's writes to that database wait, then get 503:
```sql
SELECT pg_advisory_lock(8103206596171625573);    -- waits for a running write to end
-- your changes
SELECT pg_advisory_unlock(8103206596171625573);  -- or end the psql session
```

Run gunicorn with threads, e.g. `-w 2 --threads 8` (the image's default): a write waiting for the lock holds a thread,
not a whole worker.

Each gunicorn worker keeps one connection pool per PostgreSQL database: `DB_POOL_SIZE` connections stay open (default
2), up to `DB_MAX_OVERFLOW` more under load (default 4), renewed after `DB_POOL_RECYCLE` seconds (default 1800). The API
can so hold up to workers × databases × (size + overflow) connections, e.g. 2 × 2 × 6 = 24, against the server's
`max_connections` (100 by default) shared with every other app: keep the pools small as databases are added, and give
each database's role a `CONNECTION LIMIT`. A write holds one more connection, outside the pools, while it waits for or
holds the lock.

## Production deployment with Podman secrets

Use environment/secret injection from your orchestrator (podman secrets, Kubernetes secrets, etc.) and keep DB credentials out of the repository.

Recommended pattern:
1. Set `C3G_SQLALCHEMY_DATABASE_URI` to one database (e.g. the first project's).
2. Set `C3G_PROJECT_DATABASES` (a JSON list) with the URIs of the other databases. Projects are created in them with `create_project` (see "Adding a project").
3. Run schema upgrades on all configured DBs during deployment:

```bash
flask --app project_tracking upgrade-all-dbs
```

This keeps one migration history while ensuring every database is upgraded to the same revision.

For secret-file based deployments, the app also supports `C3G_*_FILE` variables.
When `C3G_SQLALCHEMY_DATABASE_URI_FILE` is set, the app reads the secret file and uses its value,
**even if `C3G_SQLALCHEMY_DATABASE_URI` is also set** (the image sets a SQLite default for it).
Same behavior for `C3G_PROJECT_DATABASES_FILE`. The app, the container entrypoint, `podman exec`
commands and one-off containers therefore all use the same databases.

Example with podman secrets:

```bash
podman secret create C3G_SQLALCHEMY_DATABASE_URI /path/to/C3G_SQLALCHEMY_DATABASE_URI.txt
podman secret create C3G_PROJECT_DATABASES /path/to/C3G_PROJECT_DATABASES.json

podman run \
        --secret C3G_SQLALCHEMY_DATABASE_URI,type=mount \
        --secret C3G_PROJECT_DATABASES,type=mount \
        -e C3G_SQLALCHEMY_DATABASE_URI_FILE=/run/secrets/C3G_SQLALCHEMY_DATABASE_URI \
        -e C3G_PROJECT_DATABASES_FILE=/run/secrets/C3G_PROJECT_DATABASES \
        -e C3G_ALEMBIC_UPGRADE=1 \
        -p 8000:8000 ghcr.io/c3g/project_tracking:latest
```

### One-time VM setup

Create a secure directory on the VM to hold the secret source files.
These never enter the container directly; Podman reads them when creating secrets.

```bash
sudo mkdir -p /etc/project_tracking/secrets
sudo chmod 700 /etc/project_tracking/secrets
```

Create the secret files (replace placeholders with real values):

```bash
# Single-line plain text
sudo tee /etc/project_tracking/secrets/C3G_SQLALCHEMY_DATABASE_URI > /dev/null <<'EOF'
postgresql+psycopg2://USER:PW@DBHOST/default_db?client_encoding=utf8
EOF

# Compact single-line JSON
sudo tee /etc/project_tracking/secrets/C3G_PROJECT_DATABASES > /dev/null <<'EOF'
{"PROJ-A":"postgresql+psycopg2://project_tracking_prja:PW@DBHOST/project_tracking_prja?client_encoding=utf8","PROJ-B":"postgresql+psycopg2://project_tracking_grp:PW@DBHOST/project_tracking_grp?client_encoding=utf8","PROJ-C":"postgresql+psycopg2://project_tracking_grp:PW@DBHOST/project_tracking_grp?client_encoding=utf8"}
EOF

sudo chmod 600 /etc/project_tracking/secrets/C3G_*
```

Load the files into Podman's secret store (**run as the same user that owns the systemd unit**):

```bash
podman secret create C3G_SQLALCHEMY_DATABASE_URI /etc/project_tracking/secrets/C3G_SQLALCHEMY_DATABASE_URI
podman secret create C3G_PROJECT_DATABASES /etc/project_tracking/secrets/C3G_PROJECT_DATABASES
```

Update the `ExecStart` block of your systemd unit file to mount secrets and point the app at them via `*_FILE` env vars:

```ini
ExecStart=/usr/bin/podman run \
        --cidfile=%t/%n.ctr-id \
        --cgroups=no-conmon \
        --rm \
        --sdnotify=conmon \
        -d \
        --replace \
        --name project_tracking-api \
        --label io.containers.autoupdate=registry \
        --secret C3G_SQLALCHEMY_DATABASE_URI,type=mount \
        --secret C3G_PROJECT_DATABASES,type=mount \
        -e C3G_SQLALCHEMY_DATABASE_URI_FILE=/run/secrets/C3G_SQLALCHEMY_DATABASE_URI \
        -e C3G_PROJECT_DATABASES_FILE=/run/secrets/C3G_PROJECT_DATABASES \
        --network slirp4netns:allow_host_loopback=true \
        -e C3G_ALEMBIC_UPGRADE=1 \
        -p 8000:8000 ghcr.io/c3g/project_tracking:latest -w 2 --threads 8 -t 180
```

With `AUTH_MODE` `oidc`, production runs the API in a podman pod with its OPA sidecar, as the dev instance does: units
`podman-project_tracking-pod.service` (it publishes `-p 8000:8000`), `podman-project_tracking-api.service` (the
`ExecStart` above, with `--pod-id-file` in place of `-p`) and `podman-project_tracking-opa.service`. The 3.1.6 database
`oauth2-db` was copied into `project_tracking_moh`, owned by its own role, with `utils/project_tracking-prod-copy-db.sh`.

Reload and start:

```bash
systemctl --user daemon-reload
systemctl --user restart podman-project_tracking-api.service
systemctl --user status podman-project_tracking-api.service
```

---

### Adding a new database and rotating secrets

#### 1 — Create the PostgreSQL database and user

Generate a strong random password first (pick one method):

```bash
# Option A: OpenSSL
openssl rand -base64 36

# Option B: Python
python -c 'import secrets; print(secrets.token_urlsafe(36))'
```

Store this value in your secret manager/file and use it when creating the DB user.

Connect to PostgreSQL as a superuser and run:

```sql
-- Create a dedicated user PER DATABASE, not one shared user for all DBs.
-- Each project's DB gets its own role/credential so a leaked or compromised
-- credential is scoped to that one project, not every project's data.
--
-- Use the SAME name, prefixed project_tracking_<name>, for both the role
-- and the database it owns. This makes every project_tracking DB/role
-- instantly identifiable and greppable on a shared Postgres instance
-- (`\l`, `\du`, pg_stat_activity, or `pg_database.datname LIKE
-- 'project_tracking_%'` for backup/monitoring/cross-DB tooling), without
-- needing to look anything up.
CREATE USER project_tracking_newdb WITH PASSWORD 'strong_random_password';

-- Create the new database, owned by that dedicated role
CREATE DATABASE project_tracking_newdb OWNER project_tracking_newdb ENCODING 'UTF8';

-- Connect to the new database and grant minimum required permissions
\c project_tracking_newdb
GRANT CONNECT ON DATABASE project_tracking_newdb TO project_tracking_newdb;
GRANT USAGE ON SCHEMA public TO project_tracking_newdb;
-- After first migration these broader grants are needed:
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO project_tracking_newdb;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE, SELECT ON SEQUENCES TO project_tracking_newdb;
```

#### 2 — Create the schema on the new database

Run this before restarting the API so the new DB has the correct schema. Migrations cannot build an
empty database, so use `init-db`: it creates the tables and stamps the database at the latest revision.

```bash
# From the project repo root with virtualenv active
flask --app project_tracking init-db --db-uri "postgresql+psycopg2://project_tracking_newdb:PW@DBHOST/project_tracking_newdb?client_encoding=utf8"
```

Equivalent once the new URI is in `PROJECT_DATABASES` (existing databases are skipped):

```bash
flask --app project_tracking init-all-dbs
```

#### 3 — Update secret files on the VM

Edit the JSON secret file to add the new database's URI to the list:

```bash
sudo vi /etc/project_tracking/secrets/C3G_PROJECT_DATABASES
# Add the new URI, e.g.:
# ["...prja...","...grp...","postgresql+psycopg2://project_tracking_newdb:PW@DBHOST/project_tracking_newdb?client_encoding=utf8"]
```

#### 4 — Rotate Podman secrets

Podman secrets are immutable; to update one you delete and recreate it:

```bash
podman secret rm C3G_PROJECT_DATABASES
podman secret create C3G_PROJECT_DATABASES /etc/project_tracking/secrets/C3G_PROJECT_DATABASES
```

#### 5 — Restart the service

```bash
systemctl --user restart podman-project_tracking-api.service
systemctl --user status podman-project_tracking-api.service
```

The new routing entry is now live. 
Any request for project name `NEWPROJECT` will be routed to `project_tracking_newdb`.

---

### Production maintenance operations (runbook)

Use this table to decide which operation to run in production.

1. Normal deploy or restart: use migrations only.
2. Brand new empty DB (tables do not exist): initialize once with `init-db`/`init-all-dbs` (creates
   and stamps it), then migrate.
3. Existing DB that already has tables/data: never run `--flush`.

Recommended defaults in the systemd unit:
1. Keep `C3G_ALEMBIC_UPGRADE=1` enabled.
2. Keep `C3G_INIT_DB` unset. Leaving it set is harmless (an existing DB is left untouched), but it
   only covers the default URI, not the databases in `PROJECT_DATABASES`.

**The container refuses to start on a failed migration.** If reading a secret, `init-db` or
`upgrade-all-dbs` fails at startup, the container exits with an error instead of serving the API on a
database with the wrong schema. `systemctl --user status` shows the failure; the cause is in
`journalctl --user -u podman-project_tracking-api.service`. Database URIs are logged by label only
(e.g. `project_tracking_prja`), never with credentials.

#### Running maintenance commands in production

The image contains everything needed (Flask commands, Alembic, `alembic.ini`, migrations), and the
`*_FILE` secrets take precedence over the image's SQLite default, so commands see the same databases
as the service. Two ways to run them:

```bash
# In the running container (read-only checks, quick operations)
podman exec project_tracking-api flask --app project_tracking db-revisions

# In a one-off container with the same secrets: does not depend on the live container, works even
# when it is stopped or fails to start. Use it for anything that changes a schema or a revision.
PT_SECRETS=(--network slirp4netns:allow_host_loopback=true
  --secret C3G_SQLALCHEMY_DATABASE_URI,type=mount --secret C3G_PROJECT_DATABASES,type=mount
  -e C3G_SQLALCHEMY_DATABASE_URI_FILE=/run/secrets/C3G_SQLALCHEMY_DATABASE_URI
  -e C3G_PROJECT_DATABASES_FILE=/run/secrets/C3G_PROJECT_DATABASES)
podman run --rm "${PT_SECRETS[@]}" --entrypoint flask ghcr.io/c3g/project_tracking:latest \
  --app project_tracking db-revisions
```

Use the same image tag as the running service, so the migrations match the deployed code.

`flask db-revisions` lists every configured database with its Alembic revision and state
(`up to date`, `BEHIND`, `NOT STAMPED` or `UNREACHABLE`), and exits with an error if any database is not
at the latest revision. It also lists the project names (any case) found in several databases, and exits with
an error then too: the routes refuse such a project (409) until an admin removes all but one. The container runs `db-revisions` at every start, after the migrations, and
only logs a warning when it finds problems.

#### Use case A — Regular restart/deploy

No special action. Just restart:

```bash
systemctl --user restart podman-project_tracking-api.service
```

At startup the container runs `upgrade-all-dbs` and migrates all configured DBs. If the service does
not come back, run `db-revisions` in a one-off container to see which database is the problem
(often a database that was never stamped, see use case F).

#### Use case B — You added a new database URI to PROJECT_DATABASES

A new database is empty, and migrations cannot create a schema from scratch: initialize it first
(see [step 2 above](#2--create-the-schema-on-the-new-database)). `C3G_INIT_DB` does not help here,
it only targets the default URI.

Preferred sequence:

```bash
# 1) Update C3G_PROJECT_DATABASES secret and recreate the podman secret
podman secret rm C3G_PROJECT_DATABASES
podman secret create C3G_PROJECT_DATABASES /etc/project_tracking/secrets/C3G_PROJECT_DATABASES

# 2) Create the schema on the new database (existing databases are skipped)
podman run --rm "${PT_SECRETS[@]}" --entrypoint flask ghcr.io/c3g/project_tracking:latest \
  --app project_tracking init-all-dbs

# 3) Restart service (startup runs upgrade-all-dbs, a no-op on the freshly stamped DB)
systemctl --user restart podman-project_tracking-api.service
```

#### Use case C — Brand new empty default DB and you want explicit init first

Run `C3G_INIT_DB` as a one-off, then remove it:

```bash
systemctl --user set-environment C3G_INIT_DB=1
systemctl --user restart podman-project_tracking-api.service
systemctl --user unset-environment C3G_INIT_DB
```

This initializes only the default DB URI used by `init-db`, and only if it is empty.

#### Use case D — Initialize all configured DBs explicitly

Use a one-off container (or `flask --app project_tracking init-all-dbs` from the repo root):

```bash
podman run --rm "${PT_SECRETS[@]}" --entrypoint flask ghcr.io/c3g/project_tracking:latest \
  --app project_tracking init-all-dbs
```

Destructive reset of all configured DBs is possible but guarded:

```bash
flask --app project_tracking init-all-dbs --flush --yes-i-really-mean-flush
```

Only use the flush form in disposable/test environments.

#### Use case E — Create a new project

Name the database it goes in (its label); no restart is needed when the database is already configured:

```bash
curl -X POST "http://localhost:8000/admin/create_project/NEWPROJECT" \
        -H "Content-Type: application/json" -d '{"database":"project_tracking_newdb"}'
```

See "Adding a project".

#### Use case F — Check that every database is tracked by Alembic

`upgrade-all-dbs` needs each database to record its current revision. Databases created by older
versions of `init-db`, which did not stamp them, have no revision recorded, and an upgrade would
then replay the whole history and fail, and the container would not start. Check all databases:

```bash
podman run --rm "${PT_SECRETS[@]}" --entrypoint flask ghcr.io/c3g/project_tracking:latest \
  --app project_tracking db-revisions
```

For each database reported `NOT STAMPED`, record once the revision matching its schema. Stamping is
deliberately manual: it tells Alembic which migrations the database already has, so a wrong revision
makes migrations be skipped or replayed. The URI is read from the mounted secret, so no password is
typed or kept in the shell history:

```bash
# Database of project PROJ-A (key in C3G_PROJECT_DATABASES)
podman run --rm "${PT_SECRETS[@]}" --entrypoint sh ghcr.io/c3g/project_tracking:latest -c \
  'URI=$(python3 -c "import json,sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])" /run/secrets/C3G_PROJECT_DATABASES PROJ-A) && alembic -x db_url="$URI" stamp <revision>'

# Default database
podman run --rm "${PT_SECRETS[@]}" --entrypoint sh ghcr.io/c3g/project_tracking:latest -c \
  'alembic -x db_url="$(cat /run/secrets/C3G_SQLALCHEMY_DATABASE_URI)" stamp <revision>'
```

For a database created from the models at revision `64a560017524` (release 3.1.6, before the
`3c7f1a2d9e64` migration adding sample metadata, analysis operations and sample groups), stamp
`64a560017524`; the next restart then applies the pending migrations. Run `db-revisions` again to
confirm.

---

## Sample metadata at ingestion

Four optional keys can be set on each sample of a `run_processing` JSON.

### `sample_group_name`: samples analysed together

The groups this sample belongs to, e.g. a tumour/normal duo, or a trio with the tumour RNA. One analysis
runs per group. Give a name or a list of names:

```json
{"sample_name": "SAMPLE-1-1DT", "sample_tumour": true, "sample_group_name": "SPECIMEN-1_G1", "readset": [...]}
{"sample_name": "SAMPLE-1-1DN", "sample_tumour": false, "sample_group_name": ["SPECIMEN-1_G1", "SPECIMEN-1_G2"], "readset": [...]}
```

- The first sample naming a group creates it, for the sample's specimen. Later samples, in the same
  payload or in a later run, join it: when the RNA arrives with `"sample_group_name": "SPECIMEN-1_G1"`,
  the duo becomes a trio under the same name. Each group created is reported in `DB_ACTION_WARNING`, so a
  misspelled name doesn't go unnoticed.
- A sample can be in several groups, e.g. a normal shared by two tumours.
- A group holds samples of one specimen only. Names use letters, digits, `_`, `.` and `-` (128 characters
  max): the name becomes oncoanalyser's `group_id`. Otherwise the whole payload is rejected before
  anything is written.
- Ingestion only adds: re-ingesting a sample without the key, or with other names, keeps its groups.
  Use [`/sample_group`](#editing-sample-groups) to remove or move a sample, and `edit` to rename a group.
  Curating a sample removes it from its groups.

`digest_pair_file` uses the groups: one `Specimen,Sample_N,Sample_T` row per tumour/normal pair of a
group, with physical sample names. A tumour grouped with two normals gives two rows. Tumours in no group
fall back to the previous behaviour: they're paired with the normals of the same specimen that are in no
group either. `digest_readset_file` is unchanged.

### Editing sample groups

- `GET /project/<project>/sample_groups` (`pt-cli sample_group list`) lists the groups with their id,
  specimen and sample names. Filter with `specimen_name`, `sample_group_name` and `sample_name` lists:
  `sample_name` gives the groups holding any of these samples.
- `POST /project/<project>/sample_group` (`pt-cli sample_group edit`) changes the samples of one group:

```json
{"sample_group_name": "SPECIMEN-1_G1", "add": ["SAMPLE-1-1RT"], "remove": ["SAMPLE-1-1DN"]}
```

- `add` on a group that doesn't exist creates it. The samples must exist in the project and belong to the
  group's specimen. A group left without samples is deleted.
- Problems are all listed in `DB_ACTION_ERROR`, and nothing changes then.
- A group is renamed, deprecated, deleted or curated like any other entry, with the modification routes
  on the `sample_group` table. `edit` keeps the name format and uniqueness, and refuses to change a
  group's `specimen_id`:

```json
{"modification": [{"table": "sample_group", "id": [1], "column": "name", "new": "SPECIMEN-1_G3"}]}
```

- A deprecated or deleted group can't be joined at ingestion, and is left out of the samplesheets.

### `sample_oncotree_code`: tumour type

The [OncoTree](https://oncotree.mskcc.org/) code of the tumour, e.g. `LUAD`, left empty for normals.

- It is trimmed and uppercased; it must be letters and digits only, otherwise the whole payload is
  rejected before anything is written. Checking the code against the OncoTree list is up to the sender.
- Re-ingesting a sample that already has a **different** code keeps the stored code and returns a
  warning. Use `force` to replace it, or `pt-cli edit` on the `sample.oncotree_code` column.

### `sample_cancer_type`: cancer type as text

The cancer type in words, e.g. `Lung_Adenocarcinoma`, alongside the OncoTree code. GenPipes has the
same pair in its cancer ini files (`oncotree_code`, `cancer_type`).

```json
{"sample_name": "SAMPLE-2-1DT", "sample_tumour": true,
 "sample_oncotree_code": "LUAD", "sample_cancer_type": "Lung Adenocarcinoma", "readset": [...]}
```

is stored as `Lung_Adenocarcinoma`.

- It is free text with its case kept. Spaces become underscores, runs of spaces become one, and leading
  and trailing ones are dropped, so tools such as oncoanalyser take it as one word on their command lines.
  An empty string is ignored. A value that isn't a string rejects the whole payload before anything is
  written.
- Re-ingesting a sample that already has a **different** type keeps the stored type and returns a
  warning. Use `force` to replace it, or `pt-cli edit` on the `sample.cancer_type` column.

### `readset_project_year` and `readset_project_phase`

The project year (e.g. `Y1`, `Y2` for MoH) and phase a readset was sequenced for, as optional readset keys of
`run_processing`:

```json
{"readset_name": "SAMPLE-1-1DN.A00000_0001_1", "readset_project_year": "Y1", "readset_project_phase": "Phase 2", ...}
```

- Both are free text, stored in `readset.project_year` and `readset.project_phase`. Leading and trailing
  spaces are dropped, an empty string is ignored and a number such as `1` is stored as text (`"1"`). Any other
  type rejects the whole payload before anything is written.
- They are set when the readset is created: a readset is never ingested twice. Change them with
  `pt-cli edit` on the `readset.project_year` or `readset.project_phase` column.

### `readset_preservation`

How the biological material of a readset was preserved, as an optional readset key of `run_processing`:

```json
{"readset_name": "SAMPLE-1-1DT.A00000_0001_1", "readset_preservation": "FFPE", ...}
```

- One of `FFPE` (Formalin-Fixed Paraffin-Embedded) or `FRESH_FROZEN`, stored in `readset.preservation`
  (enum `PreservationEnum`, see [Enum values](#enum-values)): any other value, `ffpe` included, rejects the
  whole payload before anything is written. A new value needs a migration and a release.
- Missing or `null` means unknown, as for every readset ingested before this key existed.
- It is kept per readset, not per sample: a top-up of the same sample can come from material preserved
  another way, e.g. a fresh frozen first run and an FFPE top-up.
- It is set when the readset is created. Change it with `pt-cli edit` on the `readset.preservation` column.

### `run_metric`

Metrics of the whole run, as an optional top-level list of `run_processing`, entries shaped like a readset's
`metric`:

```json
{"run_name": "250101_A00000_0001_BH0000AAXX", "run_metric": [{"metric_name": "run_mean_coverage", "metric_value": "34.5", "metric_deliverable": true}], ...}
```

- Each one must be a `RUN` metric of `run_processing` in the [metric vocabulary](#metric-vocabulary); any other
  name rejects the payload.
- It is stored on every readset of the payload, as if each readset listed it in its `metric`. A readset that
  also lists the same metric rejects the payload. A run sent in several payloads needs it in each.
- A `RUN` metric in a readset's `metric` is still accepted.

### `metric_extra_metadata`

A `metric_value` is one number or text: a JSON object or list as value rejects the payload. When a tool gives a
structure, send a number as the value and the structure in `metric_extra_metadata` (any metric, any ingest route),
kept as is in `metric.extra_metadata`:

```json
{"metric_name": "other_sample_match", "metric_value": 1, "metric_flag": "FAILED",
 "metric_extra_metadata": {"<plate_barcode>_<sample_name>_<biosample_id>": {"sample_name": "...", "percent_match": 92.5, "n_sites": 74}}}
```

- `other_sample_match` (`run_processing`, somalier): the value is the number of SNP-array entries of other samples
  matching the readset, the same person on two plates counting twice (0 expected); the details hold every match.
- `other_sample_match` (`mhedal`, somalier, `SAMPLE` level, any sample kind): the same, for the sample.
- It isn't compared: the same value sent again keeps the stored details.

## File md5sums

Every file of a `run_processing` or `analysis` payload needs a `file_md5sum`: 32 hexadecimal characters,
stored in lowercase (surrounding spaces are dropped).

- A missing, empty or malformed md5sum rejects the whole payload before anything is written, with one
  message per file. `force` doesn't bypass it.
- Files no longer on disk (e.g. JSON rebuilt for past runs) can't get one: send `"allow_missing_md5sum": true`
  (`pt-cli ingest run_processing|analysis --allow-missing-md5sum`). Their md5sum is stored empty and the
  warning lists them. A malformed md5sum is still refused.
- In an analysis payload sent again for the same job, a file whose md5sum was empty gets the new one. A
  different md5sum is a new content at that path (see [Analysis files sent again](#analysis-files-sent-again)).

## Transfer and delivery destinations

A location belongs to one file, and its URI is unique. When a transfer or delivery copies a file to a URI another
file owns (typically a rerun delivered to the bucket key of an earlier run), the location **moves** to the file just
copied: its bytes are now there, the last copy wins. The warning names both files and compares their md5sums.

- The previous file is deprecated, with `extra_metadata` `duplicate_of` (same md5sum) or `superseded_by` (different
  or unknown md5sum) set to the new file's id. It stays live if it keeps another live location (e.g. a delivery
  with `"delete": false`). `pt-cli undeprecate` reverses it.
- When the file copied is older than the previous one, the warning says so: check an older run wasn't copied
  over a newer one.
- Sending a transfer or delivery again changes nothing: the location already belongs to the file.
- A delivery marks its source location deleted (unless `"delete": false`) after the destination is set.

Before 4.0.0 the location stayed on the previous file, leaving the delivered file without live location (issue #81).
`utils/project_tracking-repair-delivered-locations.sh <database> [--yes]` repairs those bucket keys the same way: the
key goes to the file delivered last (or stays on the owner when it was delivered last), and the other files of the
same name are deprecated. Dry run by default, one transaction under the write lock, and a CSV of the keys left for
review (an older file delivered over a newer one, or the same name in several keys). It can be run again.

## Controlled vocabularies

There are two kinds of controlled vocabularies. Pick the kind by what the code does with the values:

| Kind | Use it when | Defined in | Changing it |
|---|---|---|---|
| Enum | The code acts on specific values, e.g. skips `ON_HOLD` readsets or filters on `VALID` | `*Enum` classes in `project_tracking/model.py`, PostgreSQL enum types | Code change, Alembic migration and release |
| Analysis vocabulary | The code only checks that an external name is known, e.g. GenPipes pipelines and protocols | `project_tracking/analysis_operations.json`, overridable in the config | Edit the JSON file, or the config override without a release |

Both kinds are checked before anything is written, accept exact values only, and list the allowed values
in their errors. `GET /vocabulary` (`pt-cli vocabulary`) returns the values in use: every enum, the
active analysis vocabulary (the config override when set), the reserved operation names and the metric
vocabulary.

### Enum values

Enum fields only accept their exact values: no trimming, no case change, and a lane is the string
`"1"`, not the number `1`.

| Payload | Key | Values | Missing or `null` |
|---|---|---|---|
| `run_processing` | `readset_lane` | `"1"` to `"8"` | error |
| `run_processing` | `readset_sequencing_type` | `SINGLE_END`, `PAIRED_END` | error |
| `run_processing` | `readset_state` | `VALID`, `ON_HOLD`, `INVALID`, `DELIVERED` | `VALID` |
| `run_processing` | `readset_preservation` | `FFPE`, `FRESH_FROZEN` | unknown |
| `transfer` | `readset_state` | same as `run_processing` | state unchanged |
| `run_processing`, `analysis` | `metric_flag` | `PASS`, `WARNING`, `FAILED`, `MISSING`, `NOT_APPLICABLE` | no flag |
| `analysis` | `job_status` | `PENDING`, `RUNNING`, `COMPLETED`, `FAILED`, `OUT_OF_MEMORY`, `CANCELLED` | job skipped |
| `analysis` | `operation_status` | same as `job_status` | deduced from the jobs |

- An ingest payload with invalid values is rejected before anything is written. The error lists every
  invalid value with its readset, job or metric and the valid values.
- `edit` on an enum column takes the exact value or the member name (lane `"1"` or `ONE`). Anything
  else is an error and nothing changes.

### Readset state

`digest_readset_file` and `digest_oncoanalyser_samplesheet` leave out `ON_HOLD` and `INVALID` readsets,
with a warning for each one. To
include a readset again, change its state with `pt-cli edit` on the `readset.state` column.

A transfer can also change the state of its readsets: give `readset_state` on a readset of the
`transfer` JSON.

```json
{"readset": [{"readset_name": "SAMPLE-1-1DT.A00000_0001_1", "readset_state": "ON_HOLD", "file": [...]}]}
```

- Each change is reported in `DB_ACTION_WARNING`. Readsets without the key keep their state.
- An invalid value rejects the whole payload before anything is written.
- Sending the same transfer again with another state changes it again.

## Analysis ingestion

`POST /project/<project>/ingest_analysis` (`pt-cli ingest analysis`) ingests an analysis operation,
e.g. a GenPipes run. It replaces `ingest_genpipes`. The payload names the tool, the pipeline and the
protocol:

```json
{"operation_name": "genpipes", "operation_pipeline": "RnaSeq", "operation_protocol": "cancer", ...}
{"operation_name": "oncoanalyser", "operation_pipeline": "wgts", ...}
{"operation_name": "dragen", "operation_pipeline": "somatic", "operation_protocol": "tumor_normal", ...}
```

- The three values must come from the analysis operations vocabulary, with exact case. Otherwise the
  whole payload is rejected before anything is written, with the allowed values in the error.
  `run_processing`, `transfer` and `delivery` are reserved for the other ingest routes.
- The stored operation has `analysis = true`. `digest_unanalyzed` uses this flag, not operation names.
- The operation status is `operation_status` when given. Otherwise it comes from the payload's jobs that
  have a status (GenPipes' jobs that didn't run have none), in this order: `RUNNING` when a job is
  `RUNNING`; `FAILED` when a job is `FAILED`, `OUT_OF_MEMORY` or `CANCELLED` (the jobs after a failure stay
  `PENDING` for good); `RUNNING` when a job is `PENDING` or no job has a status; else `COMPLETED`. Each
  ingest sets it from its own payload, so the last payload sent decides.
- Re-ingesting reuses the existing operation, matched on its name, command line, platform, config and
  project, and updates its status with a warning. A run ingested while `RUNNING`, then once
  `COMPLETED`, stays one operation. An empty pipeline or protocol is filled in. A **different** stored value
  is kept, with a warning: use `force` to replace it, or `pt-cli edit` on the `operation` columns.
- Analyses ingested before this change are named `genpipes` with an empty pipeline and protocol: the
  migration sets their `analysis` flag. Re-ingesting one with a payload in the new format fills its
  pipeline and protocol in. Payloads still sending `"operation_name": "GenPipes_<Pipeline>.<protocol>"`
  are rejected.

### Analysis operations vocabulary

The default vocabulary is `project_tracking/analysis_operations.json`. It lists:

- `genpipes`: the GenPipes 6.2.0 pipelines (their class names) and protocols, with `default` for
  pipelines that have a single protocol. Update it with each GenPipes release that adds a pipeline or
  a protocol.
- `oncoanalyser` (nf-core/oncoanalyser): its `--mode` as pipeline, `wgts` or `targeted`, and no
  protocol.
- `dragen` (Illumina DRAGEN run outside GenPipes): its secondary analysis pipelines as pipeline, with
  `tumor_only` or `tumor_normal` as protocol for `somatic` and no protocol for the others. DRAGEN run
  by GenPipes stays `genpipes` / `MethylSeq` / `dragen`. Demultiplexing, ORA compression and the
  reference builder are left out: they aren't analyses of a readset. Put the DRAGEN version in the
  operation config, not in the protocol.
- `djerba` (OICR's clinical report generator): no pipeline and no protocol.
- `mhedal` (the MoH validation pipeline: NGSCheckMate, Conpair): no pipeline and no protocol.

To change it without a release, copy the file, edit it and set it as `ANALYSIS_OPERATIONS` in the
config, or as `C3G_ANALYSIS_OPERATIONS` / `C3G_ANALYSIS_OPERATIONS_FILE`. It replaces the whole
default, so later changes to the default don't reach a deployment that overrides it: compare with
`GET /vocabulary`. For example:

```json
{
  "genpipes": {"RnaSeq": ["stringtie", "variants", "cancer"], "RnaSeqLight": ["default"]},
  "dragen": {"germline": [], "somatic": ["tumor_normal"]}
}
```

- `operation_name` → `operation_pipeline` → allowed `operation_protocol` values.
- `{}`: the tool takes no `operation_pipeline`. `[]`: the pipeline takes no `operation_protocol`.
- Names use letters, digits, `_`, `.` and `-`, 64 characters max. An invalid vocabulary stops the app
  at startup with the list of problems.

### Metric vocabulary

`project_tracking/metric_vocabulary.json` says, per operation and metric name, what a metric describes:

```json
"oncoanalyser": {"purity": {"level": "SAMPLE", "unit": "fraction", "applies_to": ["DNA_TUMOUR"]}},
"mhedal": {"sample_identity": {"level": "SAMPLE_GROUP", "applies_to": ["DNA_TUMOUR", "DNA_NORMAL", "RNA"]}},
"run_processing": {"raw_reads_count": {"level": "READSET", "unit": "count", "aggregate": "SUM"}}
```

- `level`: `READSET` (one readset), `RUN` (the whole sequencing run, e.g. `run_mean_coverage`; `run_processing`
  only), `SAMPLE` (one sample, whatever readsets it was computed from) or
  `SAMPLE_GROUP` (several samples together, e.g. a tumour/normal pair: the samples of the job's readsets).
  It isn't stored on the metric: it's read from the vocabulary, by operation and metric name, so a
  vocabulary change applies to the metrics already stored.
- `applies_to`: the kinds of sample the metric means, among `DNA_TUMOUR`, `DNA_NORMAL` (`sample_tumour`)
  and `RNA` (not split: tumour and normal RNA aren't told apart); all of them when missing. A
  `SAMPLE_GROUP` metric needs one of its samples of these kinds.
- `unit`: free text for readers (`fraction`, `%`, `count`, `x`, `bp`); the API converts nothing.
- `aggregate`: how readset metrics add up for the sample, `SUM`, `AVERAGE` or `N` (not added up).

At `ingest_analysis`, for an operation in the vocabulary:

- A metric it doesn't list, a metric sent for a sample of another kind, or two values of the same metric
  for one readset, sample or set of samples in the payload (in one job or several) are refused with a 400: nothing is saved.
  `metric_level` in a metric is optional and must match the vocabulary.
- A metric without value (missing, empty or `nan`) is stored only with the flag `MISSING`, `FAILED` or
  `NOT_APPLICABLE`, which says why; with another flag or none it isn't stored, with a warning (also at
  `run_processing`). Such a metric replacing a live value is refused with a 400 unless `force`
  is set. Spaces and line breaks around every value are dropped.
- Two values are the same when they are the same number (`55000472` and `55000472.0`, `0.6` and
  `0.60`), else the same text. The value is stored as first sent.
- Each readset, sample or set of samples keeps one live value per metric. A value from another job
  replaces it when that job stopped later (or has no stop time): the old value is deprecated, with a
  warning. This includes values stored before the operation was in the vocabulary. A value from a job
  that stopped earlier is stored deprecated, with a warning: sending an old
  payload again doesn't bring back an old value.

For every analysis operation, only a `COMPLETED` job with a `job_stop` can carry metrics: any other job
with metrics is refused with a 400.

### Analysis jobs sent several times

At `ingest_analysis`, a job's times must fit its status, else the payload is refused with a 400:
`PENDING` has no `job_start` nor `job_stop`, `RUNNING` has a `job_start` and no `job_stop`, a finished job
(`COMPLETED`, `FAILED`, `OUT_OF_MEMORY`, `CANCELLED`) has a `job_stop`. A job without `job_status` (GenPipes'
jobs that didn't run) is skipped. A tool can send its payload while it runs and again when it ends; the
newest job of the operation with that name is then:

- updated in place when it's the same attempt progressing: it was `PENDING`, or `RUNNING` with the same
  `job_start`;
- left as it is when the payload is older: `PENDING`, or `RUNNING` with a `job_start` no later than the
  job's last time;
- kept, with a new job beside it, for a new attempt (another `job_start`, or both finished with other
  times).

An update in place or an older payload returns a warning.

A job of another operation with the same name, status, `job_start` and `job_stop` (both known), already
linked to the readset, is the same task reported again: Nextflow's `-resume` relists the tasks it took from
its cache, with their first times. That job is reused and stays under the operation that ran it; the new
operation only gets the jobs it ran. One warning counts them.

Don't deprecate or delete with a cascade an operation that a later launch resumed from: its cached jobs, and
the files and metrics only they hold, are still the later launch's results, but they hang under the earlier
operation and the cascade reaches them (the dry run lists them like any other row). Nothing records the reuse
for now. Deprecating a whole earlier run is safe when the later launch didn't use its cache, e.g. a new pipeline
version, or a relaunch after its results folder was removed (a blacklisted readset).

An operation not in the vocabulary (e.g. `dragen` for now) stores its metrics as before, without
a level, with one warning. `run_processing` metrics are always stored per readset, `RUN` ones
too (each readset of the run carries the run's value): the vocabulary only gives their unit and aggregate, and an unlisted one is only warned about. `digest_delivery` lists sample and
sample group metrics once on the sample (`metric`, with the `sample` names for a group), readset metrics
on the readset. Override the vocabulary like the analysis one, with `METRIC_VOCABULARY`
(`C3G_METRIC_VOCABULARY` / `C3G_METRIC_VOCABULARY_FILE`).

### Analysis files sent again

At `ingest_analysis`, a file is identified by its path (`location_uri`), as on disk: a path holds one content
at a time, and two paths are two files, even with the same name (GenPipes reuses names such as
`Aligned.sortedByCoord.out.bam` in each readset's folder). A file listed under several readsets is one file
linked to all of them. For each path of the payload:

| The file at that path | Result |
|---|---|
| none | a new file |
| live, same content: same md5sum, or no md5sum on one side and this job already linked | that file: the new readsets and jobs are linked, a missing md5sum is filled in |
| live, another or unknown content (e.g. stored without md5sum before they were required) | the path was written again: a new file takes the location, the old one is deprecated with `extra_metadata.superseded_by`, unless it keeps another live location (e.g. delivered) |
| live, but this payload's job ended before the file's (both known) | an older payload: the file is left as it is, with a warning |
| deprecated or deleted, same content and same readsets | restored (undeprecated, undeleted), with a warning |
| deprecated or deleted, anything else | a new file |

A file's name is metadata, not part of its identity: deliveries and GenPipes often name a file apart from its
path. The same content sent under another name renames the file (and its type), with a warning, unless the
payload is older. This is how a wrong name sent earlier is fixed: send the payload again with the right name.

The payload is refused with a 400, nothing written, when it gives one path two md5sums or two names.

Before 4.0.0 the file was looked up among the files of the same job only: every rerun (a new operation, so a new
job) added a file for the same path and moved the location to it, leaving the earlier file live without location
(issue #82). `run_processing` is unchanged: its files belong to one readset, and a run is ingested once (readset
names are unique).

---

## oncoanalyser samplesheet

`GET /project/<project>/digest_oncoanalyser_samplesheet` (`pt-cli digest oncoanalyser_samplesheet`) gives
the [nf-core/oncoanalyser samplesheet](https://nf-co.re/oncoanalyser/latest/docs/usage/#samplesheet) of
[sample groups](#sample_group_name-samples-analysed-together): every group of the given specimens
(`specimen_name` or `specimen_id`) and the groups named in `sample_group_name`, with the readsets at
`location_endpoint`. `experiment_nucleic_acid_type` is optional: DNA and RNA readsets go together when
it's missing. pt-cli writes one `<group>.samplesheet.csv` per group.

```bash
pt-cli --project MY-PROJECT digest oncoanalyser_samplesheet --specimen_name SPECIMEN-1 --endpoint abacus --output-dir samplesheets/
```

```csv
group_id,subject_id,sample_id,sample_type,sequence_type,filetype,info,filepath
SPECIMEN-1_G1,SPECIMEN-1,SAMPLE-1-1DT,tumor,dna,fastq,library_id:SAMPLE-1-1DT.A00000_0001_1;lane:001;flowcell:H0000AAXX;cancer_type:Lung,/path/R1.fastq.gz;/path/R2.fastq.gz
```

| Column | Value |
|---|---|
| `group_id` | Sample group name |
| `subject_id` | Specimen name |
| `sample_id` | Sample name |
| `sample_type` | `tumor` or `normal`, from `sample.tumour` |
| `sequence_type` | `dna` or `rna`, from the experiment |
| `filetype` | `fastq` |
| `info` | `library_id:<readset name>;lane:<lane on 3 digits>;flowcell:<flowcell>`, plus `;cancer_type:<sample.cancer_type>` on tumour rows |
| `filepath` | `<R1>;<R2>`: the readset's `run_processing` fastq files at `location_endpoint` |

- One row per readset, by group, then DNA before RNA, tumour before normal, sample and lane.
- Samples in no group, and specimens without groups, are left out with a warning.
- The readset name is the library id, so every readset is its own read group. Lanes of one library are
  therefore deduplicated separately.
- The flowcell comes from the run name, an Illumina run folder: `250101_A00000_0001_BH0000AAXX_…` gives
  `H0000AAXX`, MiSeq `…_000000000-ABCDE` gives `000000000-ABCDE`. Another run name is used as is.
- oncoanalyser passes `cancer_type` unquoted on command lines and splits `info` on `;` and `:`. Ingestion
  already turns spaces into underscores; a cancer type with `;`, `:` or `,` is left out with a warning.
- Readsets without both fastq files at the endpoint (e.g. BAM-only readsets), `ON_HOLD` and `INVALID`
  readsets are left out with a warning.
- oncoanalyser takes one sample per `sample_type` and `sequence_type` in a group. A group with, e.g., two
  DNA tumours is rejected with the group and sample names: remove the extra sample from the group, or set
  its readsets to `ON_HOLD`.

## API documentation (OpenAPI)

The API describes itself in the [OpenAPI 3](https://spec.openapis.org/oas/v3.0.3) format:

- `GET /openapi.json`: the specification. A copy is committed in [docs/openapi.json](docs/openapi.json).
- `GET /docs`: [Swagger UI](https://swagger.io/tools/swagger-ui/), to browse the routes and send requests
  with "Try it out". The requests run with your login session, so they read and change real data.

Both are behind the same login as the rest of the API. Swagger UI is vendored in
`project_tracking/static/swagger-ui` (version and checksums in its `VERSION` file): `/docs` loads no third
party script, and its `Content-Security-Policy` header only allows these files.

The specification is generated from the code, in `project_tracking/openapi.py`:

- Paths and methods come from the routes. The summary and description come from the view's docstring:
  a GET is summarized by its `return:` line, a POST by its first line.
- The `json` query keys of a GET and the body keys of a POST come from `parse_json_get` and
  `parse_json_input`.
- The entities returned come from the marshmallow schemas in `project_tracking/schema.py`.
- Anything else goes in `@openapi_doc(...)` under the route, e.g. the payload of the modification routes.
- The ingest routes show an example payload from `project_tracking/ingest_examples.json`, with generic
  names (`MY-PROJECT`, `SPECIMEN-1`, `SAMPLE-1-1DT`, ...). `tests/test_openapi.py` ingests the four in
  order, so an example that stops being a valid payload fails the tests. Don't send them with "Try it
  out" on a real project: they would be ingested.

## Query filtering syntax

Most GET routes accept a `json=` query parameter to filter results by name (or URI for locations).

### Exact match

Pass one or more comma-separated values:
```
/project/<project>/files?json={"file_name": "my_file.tsv,other_file.bam"}
```

### Regex match (`r:` prefix)

Prefix any value with `r:` to treat it as a PostgreSQL POSIX regular expression (`~` operator):
```
/project/<project>/files?json={"file_name": "r:^SAMPLE.*\.tsv$"}
```

Simple patterns made only of a literal (letters, digits, `-`, `_`, `/`, `:`…) with optional `^`, `$`
and leading/trailing `.*` are run as a faster `LIKE` (exact, prefix, suffix or contains), which gives
the same result on PostgreSQL (on SQLite, `LIKE` ignores case). Any other pattern needs PostgreSQL:
SQLite has no `~` operator and the request fails.

Locations are filtered by URI with the same syntax, e.g. all BAM locations of a sample:
```
/project/<project>/locations?json={"location_uri": "r:.*SAMPLE-1-1DT.*\.bam$"}
```

#### Important regex caveats

- **`.` matches any character**, not a literal dot. Use `\.` for a literal dot.
  - `r:.*output.tsv` also matches `outputXtsv`, `output_tsv`, etc.
  - `r:.*output\.tsv` matches only strings containing `output.tsv`

- **No end anchor by default.** Without `$`, the pattern matches anywhere inside the string.
  - `r:.*output\.tsv` matches both `output.tsv` **and** `output.tsv.gz`
  - `r:.*output\.tsv$` matches only strings ending exactly with `output.tsv`

- **Combine both** for an unambiguous suffix match on a filename:
  ```
  r:.*sample_name\.tsv$
  ```

Common patterns:

| Intent | Pattern |
|---|---|
| Starts with `foo` | `r:^foo.*` |
| Ends with `.tsv` (literal dot) | `r:.*\.tsv$` |
| Contains `sample_01` | `r:.*sample_01.*` |
| Exact match | `r:^exact_name$` |

## Development

### Run tests
Once you have modified the code, you can run the test to make sure you have not broken anything. In the git repo:
```bash
pip install -e .[tests]
pytest -v
```

Each test runs on its own temporary SQLite database, so PostgreSQL-only behaviour (regex filters,
JSONB) is not covered by the suite: check it against a PostgreSQL database. The write lock tests (`tests/test_write_lock.py`) run
only when `PT_TEST_POSTGRES` is a PostgreSQL server URI whose user may create databases, e.g.
`PT_TEST_POSTGRES=postgresql+psycopg2://pt:pw@127.0.0.1:5432/postgres pytest tests/test_write_lock.py`.

### Schema changes

Change the models in `project_tracking/model.py`, then add an Alembic revision in
`migration/alembic/versions/` so existing databases get the change with `upgrade-all-dbs`
(new databases get it directly from `init-db`). On a database at the latest revision,
`alembic -x db_url=<URI> check` reports any difference left between the models and the migrations.

Then regenerate the database diagram (`docs/database.dbml` and `docs/data/database.svg`, see
[docs/README.md](docs/README.md)), and add any new table to a stage of `STAGES` in
`project_tracking/dbml.py`:

```bash
utils/update_database_diagram.sh
```

`tests/test_dbml.py` and the Database Diagram workflow fail while the diagram is out of date.

### Route changes

After adding or changing a route, regenerate the committed specification:

```bash
flask --app project_tracking openapi -o docs/openapi.json
```

`tests/test_openapi.py` fails while it's out of date, when a route has no docstring, or when a POST
doesn't describe its payload (with `parse_json_input` or `@openapi_doc(requestBody=...)`).

"""
Utility functions for db_actions package.
"""

# Third-party
from sqlalchemy import func, select, or_

# Local modules
from .errors import DidNotFindError, EnumValueError, RequestError, enum_values
from .. import database
from .. import model
from ..model import Project

def to_enum(enum_class, value):
    """Convert an exact enum value (e.g. '1' for a lane), raising EnumValueError otherwise."""
    try:
        return enum_class(value)
    except ValueError as error:
        raise EnumValueError(enum=enum_class, value=value) from error


def check_enum(errors, enum_class, value, key, entity, name, optional=False):
    """
    Append a message to errors when value is not an exact value of enum_class.
    With optional, None (null or missing key) is accepted.
    """
    if optional and value is None:
        return
    # A list or object can't be an enum value (and isn't hashable): refused like any other wrong value
    if not isinstance(value, (str, int, float, bool, type(None))) or value not in {member.value for member in enum_class}:
        errors.append(
            f"'{entity}' '{name}' has an invalid '{key}' {value!r}: expected one of {enum_values(enum_class)}."
        )


def sample_nucleic_acid_types(session, sample_filter, readsets_by_type=None):
    """
    Add to readsets_by_type, {sample name: {nucleic acid type: [readsets]}}, the readsets of the samples sample_filter
    selects, e.g. model.Sample.id.in_(ids), as they stand in the session. Deprecated and deleted readsets count: they
    can be brought back, so only curate (hard delete) takes a readset out of the rule.
    """
    readsets_by_type = {} if readsets_by_type is None else readsets_by_type
    stmt = (
        select(model.Sample.name, model.Readset.name, model.Experiment.id, model.Experiment.nucleic_acid_type)
        .join(model.Readset.sample)
        .join(model.Readset.experiment)
        .where(sample_filter)
        .order_by(model.Sample.name, model.Readset.name)
    )
    for sample_name, readset_name, experiment_id, nucleic_acid_type in session.execute(stmt):
        readsets_by_type.setdefault(sample_name, {}).setdefault(nucleic_acid_type.value, []).append(
            f"{readset_name} (experiment {experiment_id})"
        )
    return readsets_by_type


def check_one_nucleic_acid_type(readsets_by_type, hint):
    """
    A sample has one nucleic acid type, whichever values NucleicAcidTypeEnum holds: raise RequestError listing every
    sample of readsets_by_type (see sample_nucleic_acid_types) with readsets of several, each message ending with hint.
    """
    invalid = [
        f"'Sample' '{sample_name}' can't mix nucleic acid types: "
        + "; ".join(f"'{nucleic_acid_type}' for {', '.join(readsets)}" for nucleic_acid_type, readsets in types.items())
        + f". A sample has one nucleic acid type: {hint}"
        for sample_name, types in readsets_by_type.items() if len(types) > 1
    ]
    if invalid:
        raise RequestError(message=invalid)


def is_explicit_regex(s):
    """
    Checks if a string is marked as an explicit regex.
    An explicit regex starts with 'r:'.
    """
    return s.startswith("r:")

_REGEX_META_CHARS = set(".^$*+?{}[]|()\\")


def _escape_like(value):
    """Escape SQL LIKE special chars for literal matching."""
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _classify_explicit_regex(pattern):
    """Return a fast-match class for simple explicit regex patterns.

    Supported optimizations (regex `~` is unanchored, so only anchors restrict the match):
    - ^literal$                  -> exact
    - ^literal / ^literal.*      -> prefix
    - literal$ / .*literal$      -> suffix
    - literal / .*literal.*      -> contains

    Any other regex remains a true regex predicate.
    """
    body = pattern
    anchored_start = body.startswith("^")
    anchored_end = body.endswith("$") and not body.endswith("\\$")

    if anchored_start:
        body = body[1:]
    if anchored_end:
        body = body[:-1]

    # A leading/trailing ".*" is equivalent to no anchor on that side
    if body.startswith(".*"):
        body = body[2:]
        anchored_start = False
    if body.endswith(".*"):
        body = body[:-2]
        anchored_end = False

    literal = body
    if anchored_start and anchored_end:
        kind = "exact"
    elif anchored_start:
        kind = "prefix"
    elif anchored_end:
        kind = "suffix"
    else:
        kind = "contains"

    if not literal:
        return None

    if any(ch in _REGEX_META_CHARS for ch in literal):
        return None

    return kind, literal


def _resolve_ids(the_class, column, values, session, model_class, attribute_label):
    """Resolve IDs from mixed exact values and optional explicit regex values."""
    stmt = select(the_class.id).where(_match_predicate(column, values, model_class, attribute_label))
    ids = session.execute(stmt).scalars().all()

    if not ids:
        raise DidNotFindError(table=model_class, attribute=attribute_label, query=", ".join(values if isinstance(values, list) else [values]))

    return ids


def _match_predicate(column, values, model_class, attribute_label):
    """The condition on column for mixed exact values and optional explicit regex values ('r:...')."""
    if isinstance(values, str):
        values = [values]

    exact_values = []
    regex_patterns = []
    prefix_values = []
    suffix_values = []
    contains_values = []

    for value in values:
        if not is_explicit_regex(value):
            exact_values.append(value)
            continue

        pattern = value[2:]
        classified = _classify_explicit_regex(pattern)
        if classified is None:
            regex_patterns.append(pattern)
            continue

        kind, literal = classified
        if kind == "exact":
            exact_values.append(literal)
        elif kind == "prefix":
            prefix_values.append(literal)
        elif kind == "suffix":
            suffix_values.append(literal)
        elif kind == "contains":
            contains_values.append(literal)

    predicates = []
    if exact_values:
        predicates.append(column.in_(exact_values))

    predicates.extend([column.like(f"{_escape_like(v)}%", escape="\\") for v in prefix_values])
    predicates.extend([column.like(f"%{_escape_like(v)}", escape="\\") for v in suffix_values])
    predicates.extend([column.like(f"%{_escape_like(v)}%", escape="\\") for v in contains_values])
    predicates.extend([column.op("~")(pattern) for pattern in regex_patterns])

    if not predicates:
        raise DidNotFindError(table=model_class, attribute=attribute_label, query=", ".join(values))
    return or_(*predicates)

def name_to_id(model_class, name, session=None):
    """
    Converts a given name or list of names into their id(s) for a given model_class.
    Supports exact match and optional regex-based search.
    
    Parameters:
    - model_class: str, name of the model class
    - name: str or list of str, name(s) to search
    - session: SQLAlchemy session (optional)
    - use_regex: bool, whether to use regex search
    """
    if session is None:
        session = database.get_session()

    the_class = getattr(model, model_class)
    return _resolve_ids(the_class, the_class.name, name, session, model_class, "name")

def project_name_to_id(name, session=None):
    """
    Id of the project named name, ignoring case like the database routing (project_database): 'moh-q' finds 'MOH-Q'.
    An exact match wins over projects whose names only differ by case; several of those are ambiguous.
    """
    if session is None:
        session = database.get_session()

    projects = session.execute(select(Project.id, Project.name).where(func.lower(Project.name) == name.lower())).all()
    exact = [project.id for project in projects if project.name == name]
    if exact:
        return exact
    if not projects:
        raise DidNotFindError(table="Project", attribute="name", query=name, status_code=404)
    if len(projects) > 1:
        names = ", ".join(repr(project.name) for project in projects)
        raise RequestError(message=f"'Project' '{name}' is ambiguous: it matches {names}. Use the exact name.")
    return [projects[0].id]

def find_project_by_name(session, name):
    """
    The project named name ignoring case, the exact match first, or None.
    """
    projects = session.scalars(select(Project).where(func.lower(Project.name) == name.lower())).all()
    return next((p for p in projects if p.name == name), projects[0] if projects else None)

def uri_to_id(model_class, uri, session=None):
    """
    Converts a given URI into its id for a given model_class.
    Supports exact match and optional regex-based search.
    
    Parameters:
    - model_class: str, name of the model class
    - uri: str, URI to search
    - session: SQLAlchemy session (optional)
    """
    if session is None:
        session = database.get_session()

    the_class = getattr(model, model_class)
    return _resolve_ids(the_class, the_class.uri, uri, session, model_class, "uri")

def uri_filter(model_class, uri, session=None):
    """
    The condition selecting the rows of model_class whose uri matches uri (as uri_to_id), for a paged query to apply
    itself instead of an IN list of every matching id; DidNotFindError when no row matches.
    """
    if session is None:
        session = database.get_session()
    the_class = getattr(model, model_class)
    condition = _match_predicate(the_class.uri, uri, model_class, "uri")
    if session.execute(select(the_class.id).where(condition).limit(1)).first() is None:
        raise DidNotFindError(table=model_class, attribute="uri", query=", ".join(uri if isinstance(uri, list) else [uri]))
    return condition


def select_all_projects():
    """
    Returns a SQLAlchemy Select statement for all projects.
    """
    return select(Project)


def project_exists(session, project_id):
    """
    Checks if a project with the given ID exists.
    Returns a tuple: (exists: bool, available_projects: list)
    """
    stmt = select(Project).where(Project.id == project_id)
    result = session.execute(stmt).scalar_one_or_none()

    if result:
        return True, []

    # If not found, return all available projects for context
    all_projects = session.scalars(select_all_projects()).all()
    return False, [{"id": p.id, "name": p.name} for p in all_projects]

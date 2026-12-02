"""Cleaning sample alias: a flat list of names

Revision ID: e1a5c0f3b7d2
Revises: 5d8a3f6c2b17
Create Date: 2026-12-02 12:00:00.000000

Until commit 5a7df48 a new sample stored its sample_alias list inside another list ([["X"]], then [["X"], "X"] when
the sample came up again) and [null] without alias; samples older than 2025-10 have a SQL NULL. Every sample alias
becomes what the code now writes: a flat list of names, without null, empty name nor repeat (first one kept), [] for
no alias. Only null, "" and one level of nesting are dropped: any other value (a number, an object, deeper nesting,
a non-list alias) stops the upgrade with the samples' ids, nothing changed. One-way: downgrade leaves the cleaned
values.
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

# revision identifiers, used by Alembic.
revision: str = 'e1a5c0f3b7d2'
down_revision: Union[str, None] = '5d8a3f6c2b17'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

# One row per element of each sample's alias, a nested list opened one level: the sample id, the element (name) and
# its position (outer index, inner index) to keep the first occurrence and the order. Every jsonb_array_elements gets
# a list or NULL (no rows), whatever order PostgreSQL evaluates the conditions in.
ALIAS_ELEMENTS = """
    SELECT s.id, coalesce(inner_elem.value, outer_elem.value) AS name,
           ARRAY[outer_elem.position, coalesce(inner_elem.position, 0)] AS position
    FROM sample s
    CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(s.alias) = 'array' THEN s.alias END)
        WITH ORDINALITY AS outer_elem(value, position)
    LEFT JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(outer_elem.value) = 'array' THEN outer_elem.value END)
        WITH ORDINALITY AS inner_elem(value, position) ON true
"""

UNEXPECTED = f"""
    SELECT id FROM sample WHERE alias IS NOT NULL AND jsonb_typeof(alias) <> 'array'
    UNION
    SELECT id FROM ({ALIAS_ELEMENTS}) e WHERE jsonb_typeof(name) NOT IN ('string', 'null', 'array')
    UNION
    -- a list left after opening one level was nested twice (an empty nested list [] is only dropped)
    SELECT id FROM ({ALIAS_ELEMENTS}) e WHERE jsonb_typeof(name) = 'array' AND name <> '[]'::jsonb
    ORDER BY id
"""

CLEAN = f"""
    WITH elements AS ({ALIAS_ELEMENTS}),
    names AS (  -- names only, each once at its first position
        SELECT id, name, min(position) AS position FROM elements
        WHERE jsonb_typeof(name) = 'string' AND name <> '""'::jsonb
        GROUP BY id, name
    ),
    cleaned AS (
        SELECT s.id, coalesce(
            (SELECT jsonb_agg(n.name ORDER BY n.position) FROM names n WHERE n.id = s.id), '[]'::jsonb) AS alias
        FROM sample s
    )
    UPDATE sample s SET alias = cleaned.alias FROM cleaned
    WHERE cleaned.id = s.id AND s.alias IS DISTINCT FROM cleaned.alias
"""


def upgrade() -> None:
    bind = op.get_bind()
    if bind.dialect.name != "postgresql":
        return  # databases are PostgreSQL; a new database is created from the models and stamped at head
    unexpected = bind.execute(sa.text(UNEXPECTED)).scalars().all()
    if unexpected:
        raise RuntimeError(
            f"sample.alias holds values the cleanup would drop (not a name, null nor a list of names) for "
            f"{len(unexpected)} sample(s), ids {unexpected[:20]}: fix them by hand, then upgrade again."
        )
    op.execute(CLEAN)


def downgrade() -> None:
    pass  # one-way: the malformed values aren't restored

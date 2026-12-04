"""budget_line.note: VARCHAR(300) -> TEXT (2026-12-04).

A line note over 300 characters made Postgres raise and the line save
return HTTP 500 (Cliburn 2025 wrap, project 313). Notes are free text;
the header-row formatting JSON that shares the column stays well under.

Idempotent and mirrored in app.py _web_worker_essential_columns()
(VARCHAR -> TEXT is binary-coercible in Postgres: no table rewrite, and
re-running it on a TEXT column is a no-op) because production has never
run Alembic (CLAUDE.md).

Revision ID: 0032_line_note_text
Revises: 0031_funding_account
Create Date: 2026-12-04
"""
from alembic import op
import sqlalchemy as sa

revision = "0032_line_note_text"
down_revision = "0031_funding_account"
branch_labels = None
depends_on = None


def upgrade():
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        op.execute("ALTER TABLE budget_line ALTER COLUMN note TYPE TEXT")
    # sqlite ignores VARCHAR length; nothing to do there.


def downgrade():
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        op.execute("ALTER TABLE budget_line ALTER COLUMN note TYPE VARCHAR(300) "
                   "USING left(note, 300)")

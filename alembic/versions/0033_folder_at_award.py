"""project_sheet.folder_at_award (2026-12-04).

True on a project created from now on: at Award its Dropbox folder is
renamed to project code + shorthand ("GH-2609_CLIBURN 26"). NULL / False
= an existing project, whose folder is never renamed (Steven, Cliburn
2025 wrap). Cleared once the rename is done.

Mirrored in app.py _web_worker_essential_columns() because production has
never run Alembic (CLAUDE.md).

Revision ID: 0033_folder_at_award
Revises: 0032_line_note_text
Create Date: 2026-12-04
"""
from alembic import op
import sqlalchemy as sa

revision = "0033_folder_at_award"
down_revision = "0032_line_note_text"
branch_labels = None
depends_on = None


def upgrade():
    bind = op.get_bind()
    cols = {c["name"] for c in sa.inspect(bind).get_columns("project_sheet")}
    if "folder_at_award" not in cols:
        op.add_column("project_sheet", sa.Column("folder_at_award", sa.Boolean(), nullable=True))


def downgrade():
    op.drop_column("project_sheet", "folder_at_award")

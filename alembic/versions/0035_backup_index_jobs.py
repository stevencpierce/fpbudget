"""Backup indexes on evidence + the background job table (2026-12-04).

Receipts Build Handoff, phases 5-7.

  expense_evidence.backup_index   1, 2, 3 … per charge, shown as a letter
                                  after the charge number (CL-313-0147-A).
                                  Never reused: transaction.backup_seq_last
                                  remembers the last one handed out.
  transaction.match_strong        the suggestion on this charge is strong
                                  (written by the matching engine only).
  background_job                  one row per long job (bulk receipt
                                  import, the receipt binder, the wrap-time
                                  rename). Progress lives in the row because
                                  the web workers do not share memory.

Mirrored in app.py _web_worker_essential_columns() (production has never
run Alembic — CLAUDE.md).

Revision ID: 0035_backup_index_jobs
Revises: 0034_doc_readings
Create Date: 2026-12-04
"""
from alembic import op
import sqlalchemy as sa

revision = "0035_backup_index_jobs"
down_revision = "0034_doc_readings"
branch_labels = None
depends_on = None


def _cols(table):
    return {c["name"] for c in sa.inspect(op.get_bind()).get_columns(table)}


def upgrade():
    if "backup_index" not in _cols("expense_evidence"):
        op.add_column("expense_evidence", sa.Column("backup_index", sa.Integer(), nullable=True))
    if "backup_seq_last" not in _cols("transaction"):
        op.add_column("transaction", sa.Column("backup_seq_last", sa.Integer(), nullable=True))
    if "match_strong" not in _cols("transaction"):
        op.add_column("transaction", sa.Column("match_strong", sa.Boolean(), nullable=True))
    if "background_job" not in sa.inspect(op.get_bind()).get_table_names():
        op.create_table(
            "background_job",
            sa.Column("id", sa.Integer(), primary_key=True),
            sa.Column("kind", sa.String(40), nullable=False),
            sa.Column("project_id", sa.Integer(), nullable=True),
            sa.Column("status", sa.String(20), nullable=False, server_default="queued"),
            sa.Column("params_json", sa.Text(), nullable=True),
            sa.Column("progress_json", sa.Text(), nullable=True),
            sa.Column("result_json", sa.Text(), nullable=True),
            sa.Column("error", sa.Text(), nullable=True),
            sa.Column("created_by", sa.Integer(), nullable=True),
            sa.Column("created_at", sa.DateTime(), nullable=True),
            sa.Column("heartbeat_at", sa.DateTime(), nullable=True),
            sa.Column("finished_at", sa.DateTime(), nullable=True),
        )
        op.create_index("ix_background_job_project", "background_job", ["project_id", "kind"])


def downgrade():
    op.drop_table("background_job")
    op.drop_column("transaction", "backup_seq_last")
    op.drop_column("transaction", "match_strong")
    op.drop_column("expense_evidence", "backup_index")

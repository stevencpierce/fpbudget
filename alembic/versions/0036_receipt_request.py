"""Receipt requests: ask a person for a missing receipt (2026-12-25).

One row per charge asked about; the charges asked in one message share a
token (the link in the text or email). Mirrored in app.py
_web_worker_essential_columns() (production has never run Alembic).

Revision ID: 0036_receipt_request
Revises: 0035_backup_index_jobs
Create Date: 2026-12-25
"""
from alembic import op
import sqlalchemy as sa

revision = "0036_receipt_request"
down_revision = "0035_backup_index_jobs"
branch_labels = None
depends_on = None


def upgrade():
    if "receipt_request" in sa.inspect(op.get_bind()).get_table_names():
        return
    op.create_table(
        "receipt_request",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("token", sa.String(64), nullable=False),
        sa.Column("project_id", sa.Integer(), nullable=False),
        sa.Column("transaction_id", sa.Integer(), nullable=False),
        sa.Column("payee_id", sa.Integer(), nullable=True),
        sa.Column("name", sa.String(200), nullable=False),
        sa.Column("phone", sa.String(50), nullable=True),
        sa.Column("email", sa.String(200), nullable=True),
        sa.Column("account_key", sa.String(80), nullable=True),
        sa.Column("status", sa.String(20), nullable=False, server_default="open"),
        sa.Column("reason", sa.String(300), nullable=True),
        sa.Column("doc_upload_id", sa.Integer(), nullable=True),
        sa.Column("sent_at", sa.DateTime(), nullable=True),
        sa.Column("times_sent", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("viewed_at", sa.DateTime(), nullable=True),
        sa.Column("answered_at", sa.DateTime(), nullable=True),
        sa.Column("created_by", sa.Integer(), nullable=True),
        sa.Column("created_at", sa.DateTime(), nullable=True),
    )
    op.create_index("ix_receipt_request_token", "receipt_request", ["token"])
    op.create_index("ix_receipt_request_project", "receipt_request", ["project_id", "status"])


def downgrade():
    op.drop_table("receipt_request")

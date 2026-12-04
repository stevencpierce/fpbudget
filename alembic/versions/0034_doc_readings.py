"""doc_upload: both readings of a receipt, time and reference (2026-12-04).

Receipts Build Handoff, phase 2. A receipt's amount and date can be read
twice: by the OCR and from what a person typed into the file name. Both
are kept; when they disagree a person is asked (no automatic winner) and
`reading_settled_at` records the answer. `receipt_time` / `receipt_ref`
(time of day, check / reference number) are what tell one receipt
photographed twice from two visits to the same place.

Mirrored in app.py _web_worker_essential_columns() (production has never
run Alembic — CLAUDE.md).

Revision ID: 0034_doc_readings
Revises: 0033_folder_at_award
Create Date: 2026-12-04
"""
from alembic import op
import sqlalchemy as sa

revision = "0034_doc_readings"
down_revision = "0033_folder_at_award"
branch_labels = None
depends_on = None

COLS = [
    ("name_amount", sa.Numeric(12, 2)), ("name_date", sa.Date()),
    ("ocr_amount", sa.Numeric(12, 2)), ("ocr_date", sa.Date()),
    ("reading_settled_at", sa.DateTime()),
    ("receipt_time", sa.String(8)), ("receipt_ref", sa.String(60)),
]


def upgrade():
    have = {c["name"] for c in sa.inspect(op.get_bind()).get_columns("doc_upload")}
    for name, typ in COLS:
        if name not in have:
            op.add_column("doc_upload", sa.Column(name, typ, nullable=True))


def downgrade():
    for name, _ in reversed(COLS):
        op.drop_column("doc_upload", name)

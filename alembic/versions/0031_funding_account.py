"""Funding account: the QuickBooks account mirror and the payment facts on a
charge (2026-12-03).

  qbo_account                    mirror of every bank / credit-card / AP
                                 account on the QuickBooks company
    qbo_account_id   VARCHAR(40) PK
    name             VARCHAR(200)
    account_type     VARCHAR(60)      Bank | Credit Card | Accounts Payable
    account_sub_type VARCHAR(60)
    acct_num_mask    VARCHAR(8)       last four of AcctNum (else of the name)
    active           BOOLEAN
    currency         VARCHAR(8)
    nickname         VARCHAR(80)      a person's name for it ("Steven's Amex")
    synced_at        TIMESTAMP
    updated_at       TIMESTAMP
  transaction.qbo_account_name   VARCHAR(200)  the AccountRef name the sync saw
  transaction.payment_type       VARCHAR(20)   CreditCard | Check | Cash
  transaction.check_number       VARCHAR(20)   CheckPayment.CheckNum

Owner (Dec 3 2026): "our transactions are coming in, but there's no card
data or account data on most of them". Read through
actuals.funding_account — the ONE rule. No data step here: card_last4 on
existing QuickBooks rows is backfilled from Admin → Maintenance →
"Backfill card / account on charges".

Idempotent: production may run the per-worker essential pass in app.py
before — or instead of — this revision (CLAUDE.md).

Revision ID: 0031_funding_account
Revises: 0030_project_stage_code_refs
Create Date: 2026-12-03
"""
from alembic import op
import sqlalchemy as sa

revision = "0031_funding_account"
down_revision = "0030_project_stage_code_refs"
branch_labels = None
depends_on = None

_TXN_COLS = [
    ("qbo_account_name", sa.String(200)),
    ("payment_type", sa.String(20)),
    ("check_number", sa.String(20)),
]


def _cols(bind, table):
    try:
        return {c["name"] for c in sa.inspect(bind).get_columns(table)}
    except Exception:
        return None   # offline --sql preview


def _tables(bind):
    try:
        return set(sa.inspect(bind).get_table_names())
    except Exception:
        return None


def upgrade():
    bind = op.get_bind()
    have_tables = _tables(bind)
    if have_tables is None or "qbo_account" not in have_tables:
        op.create_table(
            "qbo_account",
            sa.Column("qbo_account_id", sa.String(40), primary_key=True),
            sa.Column("name", sa.String(200), nullable=True),
            sa.Column("account_type", sa.String(60), nullable=True),
            sa.Column("account_sub_type", sa.String(60), nullable=True),
            sa.Column("acct_num_mask", sa.String(8), nullable=True),
            sa.Column("active", sa.Boolean(), nullable=True),
            sa.Column("currency", sa.String(8), nullable=True),
            sa.Column("nickname", sa.String(80), nullable=True),
            sa.Column("synced_at", sa.DateTime(), nullable=True),
            sa.Column("updated_at", sa.DateTime(), nullable=True),
        )
    have = _cols(bind, "transaction")
    for name, typ in _TXN_COLS:
        if have is None or name not in have:
            op.add_column("transaction", sa.Column(name, typ, nullable=True))


def downgrade():
    for name, _ in _TXN_COLS:
        op.drop_column("transaction", name)
    op.drop_table("qbo_account")

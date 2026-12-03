"""Funding account end to end on sqlite through the real app (2026-12-03).

  1. sync_company refreshes the qbo_account mirror (upsert, never delete,
     nickname kept) and writes card_last4 / payment_type / check_number /
     qbo_account_name on new rows — and never "CC: …" into account_code_name
  2. the Maintenance backfill: preview counts per account, Run sets
     card_last4 where NULL and clears the legacy strings, a second run
     finds nothing
  3. workspace.json rows carry `funding` and the payload carries
     `funding_options` (label + count); a section-coded row keeps it
  4. the detail window, the company ledger (JSON, page filter, CSV) and
     the budget drill-down show the label
  5. Admin → QuickBooks accounts lists the mirror with charge counts;
     a nickname names the account in every label from then on

Run: python -m pytest tests/unit/test_funding_account_app.py -q --confcutdir=tests/unit -o addopts=""
"""
import csv
import io
import os
import sys
import tempfile
from datetime import datetime

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, ROOT)

_DB_DIR = tempfile.mkdtemp(prefix="fpb-funding-")
_PRESET = os.environ.get("DATABASE_URL", "")
if _PRESET and not _PRESET.startswith("sqlite:"):
    pytest.skip("DATABASE_URL is not sqlite; refusing to boot", allow_module_level=True)
os.environ.setdefault("DATABASE_URL", "sqlite:///" + os.path.join(_DB_DIR, "t.db"))
os.environ.setdefault("SECRET_KEY", "test")

try:
    _cwd = os.getcwd()
    os.chdir(ROOT)
    import app as fpapp                       # noqa: E402
    from models import (db, User, ProjectSheet, ProjectAccess, Budget, BudgetLine,  # noqa: E402
                        Transaction, QBOConnection, QBOAccount)
    import qbo_sync                           # noqa: E402
    import actuals                            # noqa: E402
    _IMPORT_ERR = None
except Exception as _e:                       # pragma: no cover
    _IMPORT_ERR = _e
finally:
    try:
        os.chdir(_cwd)
    except Exception:
        pass

pytestmark = pytest.mark.skipif(_IMPORT_ERR is not None,
                                reason=f"app.py not importable here: {_IMPORT_ERR}")

S = {}

ACCOUNTS = [
    {"id": "941", "name": "Chase Ink", "mask": "4417", "type": "Credit Card", "sub_type": "CreditCard",
     "active": True, "currency": "USD"},
    {"id": "942", "name": "Ops Checking", "mask": "1101", "type": "Bank", "sub_type": "Checking",
     "active": True, "currency": "USD"},
    {"id": "944", "name": "Accounts Payable (A/P)", "mask": "", "type": "Accounts Payable",
     "sub_type": "AccountsPayable", "active": True, "currency": "USD"},
]


@pytest.fixture(scope="module")
def ctx():
    app = fpapp.app
    app.config["TESTING"] = True
    with app.app_context():
        db.create_all()
        u = User.query.filter_by(email="funding-admin@thefp.tv").first()
        if not u:
            u = User(email="funding-admin@thefp.tv", name="Funding Admin", role="super_admin")
            db.session.add(u)
        u.role = "super_admin"
        u.set_password("pw")
        db.session.commit()
        S["uid"] = u.id
        p = ProjectSheet(name="Funding Test", client_name="GrubHub", status="active")
        db.session.add(p)
        db.session.flush()
        db.session.add(ProjectAccess(project_id=p.id, user_id=u.id, role='owner'))
        b = Budget(project_id=p.id, name="v1", budget_mode="working", version_status="current", is_actual=False)
        db.session.add(b)
        db.session.flush()
        ln = BudgetLine(budget_id=b.id, account_code=2601, account_name="Camera Equipment",
                        description="Camera package")
        db.session.add(ln)
        conn = QBOConnection.query.first()
        if conn is None:
            conn = QBOConnection(realm_id="local")
            db.session.add(conn)
        conn.refresh_token = "rt"
        conn.enabled_account_ids = '["941", "942"]'
        db.session.commit()
        S["pid"], S["lid"], S["bid"] = p.id, ln.id, b.id
    c = app.test_client()
    with c.session_transaction() as sess:
        sess["_user_id"] = str(S["uid"])
        sess["_fresh"] = True
        sess["_csrf"] = "t"
    c.environ_base["HTTP_X_CSRFTOKEN"] = "t"
    return {"app": app, "client": c}


@pytest.fixture()
def mp():
    from _pytest.monkeypatch import MonkeyPatch
    m = MonkeyPatch()
    yield m
    m.undo()


def _row(qid, vendor, amount, d, qtype="Purchase", acct="941", **kw):
    base = {"qbo_txn_id": qid, "qbo_txn_type": qtype, "qbo_account_id": acct, "qbo_category": None,
            "txn_date": d, "vendor": vendor, "amount": amount, "is_expense": True,
            "qbo_account_name": None, "card_last4": None, "payment_type": "CreditCard",
            "check_number": None, "note": "", "qbo_entity_ref": None}
    base.update(kw)
    return base


def _stub(mp, rows, accounts=ACCOUNTS):
    mp.setattr(qbo_sync, "fetch_transactions", lambda *a, **k: list(rows))
    mp.setattr(qbo_sync, "fetch_transactions_cdc", lambda *a, **k: ([], None))
    mp.setattr(qbo_sync, "list_qbo_accounts", lambda *a, **k: [dict(x) for x in accounts])


# ── 1. the sync ──────────────────────────────────────────────────────────

def test_01_sync_refreshes_mirror_and_writes_funding_facts(ctx, mp):
    with ctx["app"].app_context():
        conn = QBOConnection.query.first()
        _stub(mp, [
            _row("5001", "Lensrentals", 912, "2026-11-20", qbo_account_name="Chase Ink", card_last4="4417"),
            _row("5002", "Wrapbook", 3080, "2026-11-21", qtype="BillPayment", acct="942",
                 qbo_account_name="Ops Checking", card_last4="1101", payment_type="Check"),
            _row("5003", "Gotham Sound", 450, "2026-11-22", qtype="BillPayment", acct="942",
                 qbo_account_name="Ops Checking", card_last4="1101", payment_type="Check", check_number="1041"),
        ])
        r = qbo_sync.sync_company(conn, db)
        assert r["imported"] == 3
        m = {a.qbo_account_id: a for a in QBOAccount.query.all()}
        assert set(m) >= {"941", "942", "944"}
        assert m["941"].name == "Chase Ink" and m["941"].acct_num_mask == "4417" and m["941"].account_type == "Credit Card"
        assert m["944"].account_type == "Accounts Payable"
        t1 = Transaction.query.filter_by(qbo_txn_id="5001").one()
        assert t1.card_last4 == "4417" and t1.payment_type == "CreditCard" and t1.qbo_account_name == "Chase Ink"
        assert t1.account_code_name is None, "the sync never writes an account string into the COA name"
        t3 = Transaction.query.filter_by(qbo_txn_id="5003").one()
        assert t3.check_number == "1041" and t3.card_last4 == "1101"
        S["t_card"], S["t_ach"], S["t_chk"] = t1.id, Transaction.query.filter_by(qbo_txn_id="5002").one().id, t3.id
        # labels through the ONE rule
        actuals.invalidate_account_index()
        assert actuals.funding_account(t1)["label"] == "Chase Ink ••4417"
        assert actuals.funding_account(Transaction.query.get(S["t_ach"]))["label"] == "Ops Checking ••1101 · ACH"
        assert actuals.funding_account(t3)["label"] == "Ops Checking ••1101 · Check #1041"
        assert actuals.is_card_payment(t3) is False and actuals.is_card_payment(t1) is True


def test_02_mirror_upserts_keeps_nickname_never_deletes(ctx, mp):
    with ctx["app"].app_context():
        conn = QBOConnection.query.first()
        a = db.session.get(QBOAccount, "941")
        a.nickname = "Ink card"
        db.session.commit()
        renamed = [{**ACCOUNTS[0], "name": "Chase Ink Business", "active": False}]   # 42 / 44 absent this pull
        meta = qbo_sync.refresh_account_mirror(conn, db, fetch=lambda: renamed)
        db.session.commit()
        assert db.session.get(QBOAccount, "941").name == "Chase Ink Business"
        assert db.session.get(QBOAccount, "941").nickname == "Ink card", "a person's nickname is never overwritten"
        assert db.session.get(QBOAccount, "941").active is False
        assert db.session.get(QBOAccount, "942") is not None, "an account missing from a pull is kept"
        assert meta["941"]["nickname"] == "Ink card"
        # a failed pull keeps the mirror and still returns it
        def boom():
            raise RuntimeError("QuickBooks down")
        meta2 = qbo_sync.refresh_account_mirror(conn, db, fetch=boom)
        assert meta2["942"]["name"] == "Ops Checking"
        actuals.invalidate_account_index()
        assert actuals.funding_account(Transaction.query.get(S["t_card"]))["label"] == "Ink card ••4417"
        a.nickname = None
        db.session.commit()
        actuals.invalidate_account_index()


# ── 2. the backfill ──────────────────────────────────────────────────────

def test_03_backfill_preview_and_run_idempotent(ctx):
    with ctx["app"].app_context():
        pid = S["pid"]
        now = datetime.utcnow()
        legacy = Transaction(project_id=None, vendor="Lyft", amount=26.31, is_expense=True, txn_date="2026-10-24",
                             source="qbo_sync", qbo_txn_id="6001", qbo_txn_type="Purchase", qbo_account_id="941",
                             account_code_name="CC: 4417", created_at=now, updated_at=now)
        legacy_bank = Transaction(project_id=None, vendor="Wrapbook US", amount=3080, is_expense=True,
                                  txn_date="2026-10-23", source="qbo_sync", qbo_txn_id="6002",
                                  qbo_txn_type="BillPayment", qbo_account_id="942",
                                  account_code_name="Acct: 1101", created_at=now, updated_at=now)
        coded = Transaction(project_id=pid, vendor="Adorama", amount=455, is_expense=True, txn_date="2026-10-05",
                            source="qbo_sync", qbo_txn_id="6003", qbo_txn_type="Purchase", qbo_account_id="941",
                            account_code=2601, account_code_name="Camera package", budget_line_id=S["lid"],
                            created_at=now, updated_at=now)
        orphan = Transaction(project_id=None, vendor="Mystery", amount=5, is_expense=True, txn_date="2026-10-01",
                             source="qbo_sync", qbo_txn_id="6004", qbo_txn_type="Purchase",
                             created_at=now, updated_at=now)
        db.session.add_all([legacy, legacy_bank, coded, orphan])
        db.session.commit()
        S["t_legacy"], S["t_coded"], S["t_orphan"] = legacy.id, coded.id, orphan.id
        c = ctx["client"]
        r = c.get("/admin/actuals/funding-backfill")
        j = r.get_json()
        assert r.status_code == 200 and j["ok"] and j["dry_run"]
        by = {a["key"]: a for a in j["accounts"]}
        assert by["acct:941"]["last4_set"] == 2 and by["acct:941"]["legacy_cleared"] == 1   # legacy + coded
        assert by["acct:942"]["legacy_cleared"] == 1 and by["acct:942"]["last4_set"] == 1
        assert j["unresolved"] >= 1, "a row with no account and nothing to read is counted, not invented"
        assert Transaction.query.get(S["t_legacy"]).card_last4 is None, "preview writes nothing"
        r = c.post("/admin/actuals/funding-backfill?apply=1")
        j = r.get_json()
        assert r.status_code == 200 and j["ok"] and not j["dry_run"], j
        by = {a["key"]: a for a in j["accounts"]}
        assert by["acct:941"]["last4_set"] == 2 and by["acct:942"]["last4_set"] == 1
        assert by["acct:941"]["legacy_cleared"] == 1 and by["acct:942"]["legacy_cleared"] == 1
        t = Transaction.query.get(S["t_legacy"])
        assert t.card_last4 == "4417" and t.account_code_name is None and t.qbo_account_name == "Chase Ink Business"
        cd = Transaction.query.get(S["t_coded"])
        assert cd.card_last4 == "4417" and cd.account_code_name == "Camera package", "a coded row's COA name stays"
        assert Transaction.query.get(S["t_orphan"]).card_last4 is None
        r2 = c.post("/admin/actuals/funding-backfill?apply=1").get_json()
        assert r2["last4_set"] == 0 and r2["legacy_cleared"] == 0 and r2["named"] == 0, "idempotent"
        assert any(t["id"] == "funding-backfill" for t in c.get("/admin/maintenance.json").get_json()["tools"])


# ── 3. the workspace ─────────────────────────────────────────────────────

def test_04_workspace_rows_carry_funding_and_the_filter_list(ctx):
    with ctx["app"].app_context():
        pid = S["pid"]
        sec = Transaction.query.get(S["t_chk"])
        actuals.claim_for(sec, pid)
        sec.account_code = 4700
        sec.account_code_name = "Post-Production Services"
        db.session.commit()
        c = ctx["client"]
        j = c.get(f"/projects/{pid}/actuals/workspace.json").get_json()
        rows = {r["id"]: r for r in j["transactions"]}
        assert rows[S["t_card"]]["funding"]["label"] == "Chase Ink Business ••4417"
        assert rows[S["t_card"]]["funding"]["short"] == "Business ••4417"
        assert rows[S["t_card"]]["funding"]["key"] == "acct:941"
        assert rows[S["t_chk"]]["funding"]["label"] == "Ops Checking ••1101 · Check #1041", "a section-coded row keeps it"
        assert rows[S["t_chk"]]["section_only"]["code"] == 4700
        opts = {o["key"]: o for o in j["funding_options"]}
        assert opts["acct:941"]["label"] == "Chase Ink Business ••4417" and opts["acct:941"]["count"] >= 3
        assert opts["acct:942"]["label"] == "Ops Checking ••1101" and opts["acct:942"]["count"] >= 3
        kinds = [o["kind"] for o in j["funding_options"]]
        assert kinds.index("card") < kinds.index("bank"), "cards first, then banks"


# ── 4. detail, ledger, drill-down ────────────────────────────────────────

def test_05_detail_ledger_csv_and_drilldown_show_the_label(ctx):
    with ctx["app"].app_context():
        pid, c = S["pid"], ctx["client"]
        d = c.get(f"/projects/{pid}/actuals/transaction/{S['t_chk']}/detail.json").get_json()
        assert d["txn"]["funding"]["label"] == "Ops Checking ••1101 · Check #1041"
        # company ledger JSON + the filter key
        j = c.get("/admin/transactions.json?status=qbo").get_json()
        acc = {r["id"]: r for r in j["rows"]}
        assert acc[S["t_card"]]["account"] == "Chase Ink Business ••4417"
        assert acc[S["t_card"]]["funding"]["kind"] == "card"
        j2 = c.get("/admin/transactions.json?account=acct:942").get_json()
        assert j2["total"] >= 3 and all(r["funding"]["account_id"] == "942" for r in j2["rows"])
        j3 = c.get("/admin/transactions.json?card=4417").get_json()
        assert all(r["card_last4"] == "4417" for r in j3["rows"]) and j3["total"] >= 3   # t_card, legacy, coded
        # the page: filter options with counts
        page = c.get("/admin/transactions?account=acct:942")
        assert page.status_code == 200
        html = page.get_data(as_text=True)
        assert "Ops Checking ••1101 (" in html and "Chase Ink Business ••4417 (" in html
        # CSV
        text = c.get("/admin/transactions.csv?account=acct:941").get_data(as_text=True)
        rows = list(csv.reader(io.StringIO(text)))
        hdr = rows[0]
        assert "account_kind" in hdr
        ai, ki = hdr.index("account"), hdr.index("account_kind")
        assert rows[1][ai] == "Chase Ink Business ••4417" and rows[1][ki] == "card"
        # budget drill-downs
        cd = Transaction.query.get(S["t_coded"])
        assert cd.budget_line_id == S["lid"]
        lt = c.get(f"/projects/{pid}/actuals/line/{S['lid']}/transactions.json").get_json()
        assert any(r["id"] == cd.id and r["funding"]["label"] == "Chase Ink Business ••4417" for r in lt["transactions"])
        lg = c.get(f"/projects/{pid}/actuals/line/{S['lid']}/ledger.json").get_json()
        assert any(r["id"] == cd.id and r["funding"]["short"] == "Business ••4417" for r in lg["txns"])
        st = c.get(f"/projects/{pid}/actuals/section/4700/transactions.json").get_json()
        assert any(r["id"] == S["t_chk"] and r["funding"]["suffix"] == "Check #1041" for r in st["transactions"])


# ── 5. the accounts page ─────────────────────────────────────────────────

def test_06_accounts_page_lists_the_mirror_and_nicknames(ctx):
    with ctx["app"].app_context():
        c = ctx["client"]
        j = c.get("/admin/qbo-accounts.json").get_json()
        assert j["ok"] and j["connected"]
        by = {a["id"]: a for a in j["accounts"]}
        assert by["941"]["charges"] >= 3 and by["941"]["enabled"] and by["941"]["pullable"]
        assert by["944"]["type"] == "Accounts Payable" and not by["944"]["pullable"]
        assert by["942"]["mask"] == "1101"
        page = c.get("/admin/qbo-accounts")
        assert page.status_code == 200 and "Ops Checking" in page.get_data(as_text=True)
        r = c.post("/admin/qbo-accounts/941/nickname", json={"nickname": "Steven's Ink"})
        assert r.status_code == 200 and r.get_json()["nickname"] == "Steven's Ink"
        assert db.session.get(QBOAccount, "941").nickname == "Steven's Ink"
        d = c.get(f"/projects/{S['pid']}/actuals/transaction/{S['t_card']}/detail.json").get_json()
        assert d["txn"]["funding"]["label"] == "Steven's Ink ••4417", "the nickname names the account everywhere"
        r = c.post("/admin/qbo-accounts/941/nickname", json={"nickname": ""})
        assert r.get_json()["nickname"] == ""
        assert c.post("/admin/qbo-accounts/999/nickname", json={"nickname": "x"}).status_code == 404

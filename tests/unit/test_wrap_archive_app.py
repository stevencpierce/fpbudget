"""Archive releases uncoded QuickBooks charges (Cliburn 2025 wrap,
2026-12-04), end to end on sqlite with the Flask test client.

Archiving the old Cliburn projects (20, 297) left their pooled QuickBooks
rows claimed by dead projects. Now archive (single and bulk) runs
actuals.release_for_archive:

  1. an uncoded QuickBooks row goes back to the pool (project_id NULL)
  2. a coded row (line) and a split row stay with the archived project
  3. a per-project copy (same qbo id on another row) is left alone
  4. non-QuickBooks rows are never touched
  5. the setup page shows Archive, then Reactivate once archived

Run: python -m pytest tests/unit/test_wrap_archive_app.py -q --confcutdir=tests/unit -o addopts=""
"""
import os
import sys
import tempfile

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, ROOT)

_DB_DIR = tempfile.mkdtemp(prefix="fpb-wraparch-")
_PRESET = os.environ.get("DATABASE_URL", "")
if _PRESET and not _PRESET.startswith("sqlite:"):
    pytest.skip("DATABASE_URL is not sqlite; refusing to boot", allow_module_level=True)
os.environ.setdefault("DATABASE_URL", "sqlite:///" + os.path.join(_DB_DIR, "t.db"))
os.environ.setdefault("SECRET_KEY", "test")

try:
    _cwd = os.getcwd()
    os.chdir(ROOT)
    import app as fpapp                       # noqa: E402
    from models import (db, User, ProjectSheet, ProjectAccess, Budget, BudgetLine,   # noqa: E402
                        Transaction, TransactionSplit)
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


def _q(pid, qid, **kw):
    t = Transaction(project_id=pid, qbo_txn_id="WA-" + qid, qbo_txn_type="Purchase",
                    source="qbo_sync", amount=100, vendor="Vendor " + qid,
                    txn_date="2025-06-01", **kw)
    db.session.add(t)
    db.session.flush()
    return t


def _project(name, owner_id):
    p = ProjectSheet(name=name, status="active")
    db.session.add(p)
    db.session.flush()
    db.session.add(ProjectAccess(project_id=p.id, user_id=owner_id, role="owner"))
    return p


@pytest.fixture(scope="module")
def ctx():
    app = fpapp.app
    app.config["TESTING"] = True
    with app.app_context():
        db.create_all()
        u = User.query.filter_by(email="wraparch-owner@thefp.tv").first()
        if not u:
            u = User(email="wraparch-owner@thefp.tv", name="owner", role="line_producer")
            db.session.add(u)
        u.set_password("pw")
        db.session.flush()
        old = _project("Old Cliburn", u.id)
        live = _project("Live Cliburn", u.id)
        bulk = _project("Old Cliburn Working", u.id)
        b = Budget(project_id=old.id, name="Old W", budget_mode="working",
                   version_status="current", version_number=1)
        db.session.add(b)
        db.session.flush()
        ln = BudgetLine(budget_id=b.id, account_code=2001, account_name="Staff",
                        description="Producer", quantity=1, days=1, rate=0,
                        rate_type="flat_day", sort_order=0)
        db.session.add(ln)
        db.session.flush()
        uncoded = _q(old.id, "A1")
        coded = _q(old.id, "A2", budget_line_id=ln.id)
        split = _q(old.id, "A3")
        db.session.add(TransactionSplit(transaction_id=split.id, budget_line_id=ln.id,
                                        project_id=old.id, amount=100))
        copy_old = _q(old.id, "A4")
        # The live project's copy; flagged as a conflict, as the ledger
        # would (the company unique index skips claim_conflict rows).
        _q(live.id, "A4", claim_conflict=True)
        manual = Transaction(project_id=old.id, source="manual_entry", amount=5,
                             vendor="Cash", txn_date="2025-06-02")
        db.session.add(manual)
        bulk_row = _q(bulk.id, "B1")
        db.session.commit()
        S.update(uid=u.id, old=old.id, live=live.id, bulk=bulk.id, uncoded=uncoded.id,
                 coded=coded.id, split=split.id, copy_old=copy_old.id,
                 manual=manual.id, bulk_row=bulk_row.id)
    c = app.test_client()
    with c.session_transaction() as s:
        s["_user_id"] = str(S["uid"])
        s["_fresh"] = True
        s["_csrf"] = "t"
    return {"app": app, "client": c}


def _pid_of(tid):
    return db.session.get(Transaction, tid).project_id


def test_setup_page_offers_archive(ctx):
    r = ctx["client"].get(f"/projects/{S['old']}/setup")
    assert r.status_code == 200
    assert b'id="ps-archive"' in r.data and b"Archive project" in r.data


def test_archive_releases_only_uncoded(ctx):
    r = ctx["client"].post(f"/projects/{S['old']}/archive",
                           data={"csrf_token": "t"}, headers={"X-CSRFToken": "t"})
    assert r.status_code in (302, 303), r.data
    with ctx["app"].app_context():
        assert db.session.get(ProjectSheet, S["old"]).status == "archived"
        assert _pid_of(S["uncoded"]) is None                 # back in the pool
        assert _pid_of(S["coded"]) == S["old"]               # history stays
        assert _pid_of(S["split"]) == S["old"]
        assert _pid_of(S["copy_old"]) == S["old"]            # copy left for the ledger step
        assert _pid_of(S["manual"]) == S["old"]              # not QuickBooks


def test_setup_page_offers_reactivate_once_archived(ctx):
    r = ctx["client"].get(f"/projects/{S['old']}/setup")
    assert r.status_code == 200
    assert b"Reactivate" in r.data and b"Archive project" not in r.data


def test_release_for_archive_counts(ctx):
    from actuals import release_for_archive
    with ctx["app"].app_context():
        # A second run on the same project finds nothing left to release.
        out = release_for_archive(S["old"])
        db.session.rollback()
        assert out == {"released": 0, "kept_claimed": 2, "copies": 1}


def test_bulk_archive_releases_too(ctx):
    r = ctx["client"].post("/projects/bulk-archive",
                           data={"csrf_token": "t", "project_ids": [str(S["bulk"])]},
                           headers={"X-CSRFToken": "t"})
    assert r.status_code in (302, 303), r.data
    with ctx["app"].app_context():
        assert db.session.get(ProjectSheet, S["bulk"]).status == "archived"
        assert _pid_of(S["bulk_row"]) is None
        assert db.session.get(ProjectSheet, S["live"]).status == "active"

"""Receipts Build Handoff (2026-12-04), back end — on sqlite, end to end.

  1. the file name / scan disagreement rule: no automatic winner, never a
     strong match, Confirm and bulk approve refuse until a person answers
  2. the backup rule board: red needs backup, yellow refund, green
  3. backup numbers: charge number + letter, never reused
  4. receipts.json statuses + counts; review.json; duplicate answers;
     the upload outcome buckets; the page image endpoint

Run: python -m pytest tests/unit/test_wrap_readings_app.py -q --confcutdir=tests/unit -o addopts=""
"""
import os
import re
import sys
import tempfile
from datetime import date, datetime

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, ROOT)

_DB_DIR = tempfile.mkdtemp(prefix="fpb-wrapread-")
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
                        DocUpload, ExpenseEvidence, Transaction)
    import actuals                            # noqa: E402
    import project_codes as pc                # noqa: E402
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


def _doc(pid, name, vendor, amount, d, **kw):
    x = DocUpload(project_id=pid, original_filename=name, filed_filename=name, vendor=vendor,
                  amount=amount, doc_date=d, category="receipt", status="done", **kw)
    db.session.add(x)
    db.session.flush()
    return x


def _charge(pid, vendor, amount, d, **kw):
    kw.setdefault("match_status", "unmatched")
    t = Transaction(project_id=pid, vendor=vendor, amount=amount, txn_date=d.isoformat(),
                    is_expense=True, source="manual_entry", **kw)
    db.session.add(t)
    db.session.flush()
    return t


@pytest.fixture(scope="module")
def ctx():
    app = fpapp.app
    app.config["TESTING"] = True
    with app.app_context():
        db.create_all()
        u = User.query.filter_by(email="wrapread-editor@thefp.tv").first()
        if not u:
            u = User(email="wrapread-editor@thefp.tv", name="editor", role="line_producer")
            db.session.add(u)
        u.set_password("pw")
        db.session.flush()
        p = ProjectSheet(name="Readings (wrap)", status="active", stage="awarded",
                         project_code=f"RD-{90000}", start_date=date(2026, 9, 1))
        db.session.add(p)
        db.session.flush()
        p.project_code = f"RD-{p.id}"
        db.session.add(ProjectAccess(project_id=p.id, user_id=u.id, role="owner"))
        b = Budget(project_id=p.id, name="W", budget_mode="working", version_status="current",
                   version_number=1)
        db.session.add(b)
        db.session.flush()
        ln = BudgetLine(budget_id=b.id, account_code=3100, account_name="Meals",
                        description="Meals", sort_order=1)
        db.session.add(ln)
        db.session.flush()
        day = date(2026, 10, 5)
        # 1. file name and scan disagree, a charge suggested for it
        d1 = _doc(p.id, "261005_Uber_23.10.pdf", "Uber", 32.10, day,
                  name_amount=23.10, ocr_amount=32.10, name_date=day, ocr_date=day)
        c1 = _charge(p.id, "Uber", 32.10, day, doc_upload_id=d1.id, match_status="suggested",
                     match_confidence=0.95, match_source="heuristic", match_strong=True)
        # 2. clean, strong suggestion
        d2 = _doc(p.id, "lyft.pdf", "Lyft", 18.00, day)
        c2 = _charge(p.id, "Lyft", 18.00, day, doc_upload_id=d2.id, match_status="suggested",
                     match_confidence=0.97, match_source="heuristic", match_strong=True)
        # 3. nothing suggested
        d3 = _doc(p.id, "mystery.pdf", "Mystery Co", 77.00, day)
        # 4. linked through evidence to a coded charge
        d4 = _doc(p.id, "deli.pdf", "Deli", 40.00, day)
        d4b = _doc(p.id, "deli-tip.pdf", "Deli", 5.00, day)
        c4 = _charge(p.id, "Deli", 45.00, day, budget_line_id=ln.id)
        db.session.add(ExpenseEvidence(transaction_id=c4.id, doc_upload_id=d4.id, kind="primary"))
        db.session.add(ExpenseEvidence(transaction_id=c4.id, doc_upload_id=d4b.id, kind="backup"))
        # 5. flagged duplicate of d3
        d5 = _doc(p.id, "mystery copy.pdf", "Mystery Co", 77.00, day,
                  is_duplicate=True, duplicate_of_id=d3.id)
        # coded charge with no backup (red) and a coded refund with none (yellow)
        c6 = _charge(p.id, "Gas", 60.00, day, budget_line_id=ln.id)
        c7 = _charge(p.id, "Gas refund", 12.00, day, budget_line_id=ln.id)
        c7.is_expense = False
        db.session.commit()
        S.update(uid=u.id, pid=p.id, line=ln.id, d1=d1.id, c1=c1.id, d2=d2.id, c2=c2.id, d3=d3.id,
                 d4=d4.id, d4b=d4b.id, c4=c4.id, d5=d5.id, c6=c6.id, c7=c7.id)
    c = app.test_client()
    with c.session_transaction() as s:
        s["_user_id"] = str(S["uid"])
        s["_fresh"] = True
        s["_csrf"] = "t"
    return {"app": app, "client": c}


H = {"X-CSRFToken": "t"}


def test_reading_conflict_rule():
    f = actuals.reading_conflict
    assert f({"name_amount": 23.10, "ocr_amount": 32.10}) == {"amount": {"name": 23.1, "ocr": 32.1}}
    assert f({"name_amount": 23.10, "ocr_amount": 23.10}) == {}
    assert f({"name_amount": 23.10, "ocr_amount": None}) == {}
    assert f({"name_date": "2026-10-05", "ocr_date": "2026-10-06"})["date"]["ocr"] == "2026-10-06"
    assert f({"name_amount": 1, "ocr_amount": 2, "reading_settled_at": datetime(2026, 12, 4)}) == {}
    assert f(None) == {}


def test_conflict_is_never_strong():
    ch = {"id": 1, "vendor": "Uber", "amount": 32.10, "txn_date": "2026-10-05", "is_expense": True}
    clean = {"doc_id": 9, "id": 9, "vendor": "Uber", "amount": 32.10, "doc_date": date(2026, 10, 5)}
    r = actuals.rank_candidates(ch, [clean], key=lambda d: d["id"])
    assert r and r[0]["strong"]
    torn = dict(clean, name_amount=23.10, ocr_amount=32.10)
    r = actuals.rank_candidates(ch, [torn], key=lambda d: d["id"])
    assert r and not r[0]["strong"] and actuals.READING_CONFLICT_REASON in r[0]["reasons"]


def test_backup_rule_board():
    lvl = actuals.backup_level
    assert lvl({"amount": 10, "is_expense": True}, assigned=True, has_backup=False) == "red"
    assert lvl({"amount": 10, "is_expense": False}, assigned=True, has_backup=False) == "yellow"
    assert lvl({"amount": 10, "qbo_txn_type": "VendorCredit"}, assigned=True, has_backup=False) == "yellow"
    assert lvl({"amount": 10, "is_expense": True}, assigned=True, has_backup=True) == "green"
    assert lvl({"amount": 10}, assigned=False, has_backup=False) is None
    fl = actuals.compute_row_flags({"budget_line_id": 1, "amount": 10, "is_expense": False})
    assert "needs_backup" not in fl["red"] and "no_backup_credit" in fl["yellow"]
    fl = actuals.compute_row_flags({"budget_line_id": 1, "amount": 10, "is_expense": True})
    assert "needs_backup" in fl["red"]


def test_backup_letters_and_numbers(ctx):
    assert [pc.backup_letter(n) for n in (1, 2, 26, 27, 52, 53)] == ["A", "B", "Z", "AA", "AZ", "BA"]
    assert pc.backup_label("CL-313-0147", 1) == "CL-313-0147-A"
    assert pc.backup_label(None, 1) is None and pc.backup_label("CL-313-0147", None) is None
    with ctx["app"].app_context():
        evs = (ExpenseEvidence.query.filter_by(transaction_id=S["c4"])
               .order_by(ExpenseEvidence.id).all())
        assert [e.backup_index for e in evs] == [1, 2]          # given by the flush hook
        t = db.session.get(Transaction, S["c4"])
        assert t.backup_seq_last == 2 and t.ref_seq                # the charge has its number
        # A removed backup's letter is never handed to another document.
        db.session.delete(evs[1])
        db.session.commit()
        x = _doc(S["pid"], "deli-extra.pdf", "Deli", 1.00, date(2026, 10, 5))
        db.session.add(ExpenseEvidence(transaction_id=S["c4"], doc_upload_id=x.id, kind="backup"))
        db.session.commit()
        e = ExpenseEvidence.query.filter_by(doc_upload_id=x.id).one()
        assert e.backup_index == 3


def test_receipts_list_statuses_and_counts(ctx):
    r = ctx["client"].get(f"/projects/{S['pid']}/actuals/receipts.json")
    assert r.status_code == 200
    j = r.get_json()
    by = {x["doc_id"]: x for x in j["receipts"]}
    assert by[S["d1"]]["status"] == "to_review" and by[S["d1"]]["conflict"]["amount"]["name"] == 23.1
    assert by[S["d1"]]["best"]["strong"] is False              # torn reading: never strong
    assert by[S["d2"]]["status"] == "to_review" and by[S["d2"]]["best"]["strong"] is True
    assert by[S["d3"]]["status"] == "no_charge"
    assert by[S["d5"]]["status"] == "duplicate" and by[S["d5"]]["dup_of"] == S["d3"]
    code = f"RD-{S['pid']}"
    assert by[S["d4"]]["status"] == "linked"
    assert by[S["d4"]]["number"].startswith(code + "-") and by[S["d4"]]["number"].endswith("-A")
    assert j["counts"]["to_review"] == 2 and j["counts"]["strong"] == 1
    assert j["counts"]["duplicate"] == 1
    assert j["counts"]["no_charge"] == 2                        # d3 + the detached deli-tip
    assert j["needs_backup"] == {"red": 1, "yellow": 1}


def test_confirm_refused_until_the_reading_is_settled(ctx):
    c = ctx["client"]
    r = c.post(f"/projects/{S['pid']}/actuals/transaction/{S['c1']}/confirm-match", json={}, headers=H)
    assert r.status_code == 409 and r.get_json()["reading_conflict"]["amount"]
    r = c.post(f"/projects/{S['pid']}/actuals/matches/confirm-bulk", json={"tids": [S["c1"]]}, headers=H)
    j = r.get_json()
    assert j["confirmed"] == 0 and j["held"] == 1
    with ctx["app"].app_context():
        assert db.session.get(Transaction, S["c1"]).match_status == "suggested"


def test_review_payload_and_which_is_right(ctx):
    c = ctx["client"]
    j = c.get(f"/projects/{S['pid']}/actuals/receipt/{S['d1']}/review.json").get_json()
    assert j["doc"]["conflict"]["amount"] == {"name": 23.1, "ocr": 32.1}
    assert j["doc"]["boxes"] == {} and j["doc"]["image"].endswith("/page.jpg")
    assert j["best"] and j["best"]["id"] == S["c1"] and j["best"]["suggested"]
    # An incomplete answer is refused; nothing changes.
    r = c.post(f"/projects/{S['pid']}/actuals/doc/{S['d1']}/reading", json={}, headers=H)
    assert r.status_code == 400
    r = c.post(f"/projects/{S['pid']}/actuals/doc/{S['d1']}/reading", json={"amount": "name"}, headers=H)
    assert r.status_code == 200 and r.get_json()["doc"]["conflict"] is None
    with ctx["app"].app_context():
        d = db.session.get(DocUpload, S["d1"])
        assert float(d.amount) == 23.10 and d.reading_settled_at is not None
        from models import ActivityLog
        a = (ActivityLog.query.filter_by(entity_type="doc_upload", entity_id=S["d1"])
             .order_by(ActivityLog.id.desc()).first())
        assert a is not None and "file name" in (a.note or "")


def test_duplicate_payload_and_they_are_different(ctx):
    c = ctx["client"]
    j = c.get(f"/projects/{S['pid']}/actuals/receipt/{S['d5']}/review.json").get_json()
    assert j["duplicate"]["other"]["doc_id"] == S["d3"] and j["duplicate"]["keeper"] == S["d3"]
    r = c.post(f"/projects/{S['pid']}/actuals/receipt/{S['d5']}/duplicate",
               json={"answer": "different"}, headers=H)
    assert r.status_code == 200
    with ctx["app"].app_context():
        d = db.session.get(DocUpload, S["d5"])
        assert not d.is_duplicate and d.duplicate_of_id is None


def test_outcome_buckets(ctx):
    r = ctx["client"].post(f"/projects/{S['pid']}/actuals/receipts/outcome.json",
                           json={"upload_ids": [S["d2"], S["d3"], S["d4"]]}, headers=H)
    j = r.get_json()
    assert r.status_code == 200 and sum(j["counts"].values()) == 3
    assert j["counts"]["linked"] == 1


def test_page_image_missing_file_is_a_clean_404(ctx):
    r = ctx["client"].get(f"/docs/upload/{S['d3']}/page.jpg")
    assert r.status_code == 404 and r.get_json()["missing"] is True

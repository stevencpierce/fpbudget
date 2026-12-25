"""The Dec 17 / Dec 24 2026 receipts audit, each fault pinned by a test.

  1. bulk approve logs one undoable row per charge, never one keyed on the project
  2. Undo refuses an old project-keyed bulk row (it would unlink a stranger)
  3. bulk approve skips a charge whose receipt changed since it was shown
  4. link-doc refuses a receipt whose file name and scan disagree
  5. different invoice numbers are different invoices; camera names say nothing
  6. a wrap whose backup check cannot run is refused (fails closed)
  7. burying a duplicate leaves no charge backed by it
  8. a viewer's look at the register numbers nothing
  9. the importer: same name + other size is a new file; same bytes is not read twice
 10. receipts still waiting on "Which is right?" are counted, linked ones too

Run: python -m pytest tests/unit/test_audit_dec24_app.py -q --confcutdir=tests/unit -o addopts=""
"""
import hashlib
import json
import os
import sys
import tempfile
from datetime import date
from types import SimpleNamespace as NS

import pytest
from flask import g

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, ROOT)
_DB_DIR = tempfile.mkdtemp(prefix="fpb-audit24-")
_PRESET = os.environ.get("DATABASE_URL", "")
if _PRESET and not _PRESET.startswith("sqlite:"):
    pytest.skip("DATABASE_URL is not sqlite; refusing to boot", allow_module_level=True)
os.environ.setdefault("DATABASE_URL", "sqlite:///" + os.path.join(_DB_DIR, "t.db"))
os.environ.setdefault("SECRET_KEY", "test")

_cwd = os.getcwd()
os.chdir(ROOT)
import app as fpapp                                        # noqa: E402
from models import (db, ActivityLog, Budget, BudgetLine, DocUpload, ExpenseEvidence,   # noqa: E402
                    ProjectAccess, ProjectSheet, Transaction, User)
from routes import receipt_import as ri                    # noqa: E402
os.chdir(_cwd)

DAY = date(2026, 10, 5)
H = {"X-CSRFToken": "t"}


def _user(email, role):
    u = User.query.filter_by(email=email).first() or User(email=email, name=email.split("@")[0])
    u.role = role
    u.set_password("pw")
    db.session.add(u)
    db.session.flush()
    return u


@pytest.fixture()
def world():
    app = fpapp.app
    app.config["TESTING"] = True
    with app.app_context():
        db.create_all()
        ed, vw = _user("audit24-ed@thefp.tv", "line_producer"), _user("audit24-vw@thefp.tv", "line_producer")
        p = ProjectSheet(name="Audit 24", status="active", stage="awarded", start_date=date(2026, 9, 1))
        db.session.add(p)
        db.session.flush()
        db.session.add_all([ProjectAccess(project_id=p.id, user_id=ed.id, role="owner"),
                            ProjectAccess(project_id=p.id, user_id=vw.id, role="viewer")])
        b = Budget(project_id=p.id, name="W", budget_mode="working", version_status="current", version_number=1)
        db.session.add(b)
        db.session.flush()
        ln = BudgetLine(budget_id=b.id, account_code=3100, account_name="Meals", description="Meals", sort_order=1)
        db.session.add(ln)
        db.session.commit()
        c = app.test_client()

        def login(u):
            g.pop("_login_user", None)          # this app context outlives a request
            with c.session_transaction() as s:
                s["_user_id"], s["_fresh"], s["_csrf"] = str(u.id), True, "t"

        def doc(name, amount=10, **kw):
            kw.setdefault("status", "done")
            kw.setdefault("category", "receipt")
            d = DocUpload(project_id=p.id, uploader_id=ed.id, r2_key=f"k-{p.id}-{name}-{os.urandom(3).hex()}",
                          original_filename=name, vendor="Uber", amount=amount, doc_date=DAY, **kw)
            db.session.add(d)
            db.session.flush()
            return d

        def charge(amount=10, **kw):
            t = Transaction(project_id=p.id, vendor="Uber", amount=amount, txn_date=DAY.isoformat(),
                            is_expense=True, source=kw.pop("source", "csv_import"),
                            match_status=kw.pop("match_status", "unmatched"), **kw)
            db.session.add(t)
            db.session.flush()
            return t

        login(ed)
        yield NS(c=c, p=p, b=b, ln=ln, ed=ed, vw=vw, login=login, doc=doc, charge=charge)
        db.session.rollback()


def _suggest(w, d, **kw):
    return w.charge(doc_upload_id=d.id, match_status="suggested", match_confidence=0.97, match_strong=True, **kw)


def test_bulk_approve_is_logged_and_undone_per_charge(world):
    w = world
    bystander_doc = w.doc("bystander.pdf")
    # A linked charge whose id equals the project's: the row the old Undo hit.
    if db.session.get(Transaction, w.p.id) is None:
        by = Transaction(id=w.p.id, project_id=w.p.id, vendor="Bystander", amount=5, txn_date=DAY.isoformat(),
                         is_expense=True, source="csv_import", doc_upload_id=bystander_doc.id, match_status="confirmed")
        db.session.add(by)
    d1, d2 = w.doc("a.pdf"), w.doc("b.pdf", 11)
    t1, t2 = _suggest(w, d1), _suggest(w, d2, amount=11)
    db.session.commit()
    r = w.c.post(f"/projects/{w.p.id}/actuals/matches/confirm-bulk", headers=H,
                 json={"pairs": [{"tid": t1.id, "doc_id": d1.id}, {"tid": t2.id, "doc_id": d2.id}]}).get_json()
    assert r["confirmed"] == 2 and len(r["activity_ids"]) == 2, r
    logs = ActivityLog.query.filter(ActivityLog.id.in_(r["activity_ids"])).all()
    assert {x.entity_id for x in logs} == {t1.id, t2.id}
    u = w.c.post(f"/projects/{w.p.id}/budget/{w.b.id}/activity/{r['activity_ids'][0]}/undo", headers=H, json={})
    assert u.status_code == 200, u.get_data(as_text=True)[:300]
    db.session.expire_all()
    assert db.session.get(Transaction, t1.id).match_status != "confirmed"
    assert db.session.get(Transaction, t2.id).match_status == "confirmed"


def test_old_project_keyed_bulk_row_cannot_be_undone(world):
    w = world
    row = ActivityLog(project_id=w.p.id, user_id=w.ed.id, action="update", entity_type="transaction_match",
                      entity_id=w.p.id, after_json=json.dumps({"confirmed": 9}))
    db.session.add(row)
    db.session.commit()
    r = w.c.post(f"/projects/{w.p.id}/budget/{w.b.id}/activity/{row.id}/undo", headers=H, json={})
    assert r.status_code == 400 and "bulk approval" in r.get_json()["error"]


def test_bulk_approve_skips_a_receipt_nobody_saw(world):
    w = world
    seen, now = w.doc("seen.pdf"), w.doc("now.pdf")
    t = _suggest(w, now)
    db.session.commit()
    r = w.c.post(f"/projects/{w.p.id}/actuals/matches/confirm-bulk", headers=H,
                 json={"pairs": [{"tid": t.id, "doc_id": seen.id}]}).get_json()
    assert (r["confirmed"], r["changed"]) == (0, 1)
    db.session.expire_all()
    assert db.session.get(Transaction, t.id).match_status == "suggested"


def test_link_doc_asks_which_reading_is_right(world):
    w = world
    d = w.doc("x_23.10.pdf", 32.10, name_amount=23.10, ocr_amount=32.10)
    t = w.charge(32.10)
    db.session.commit()
    r = w.c.post(f"/projects/{w.p.id}/actuals/transaction/{t.id}/link-doc", headers=H, json={"doc_upload_id": d.id})
    assert r.status_code == 409 and r.get_json()["reading_conflict"]["amount"]["name"] == 23.10
    got = w.c.get(f"/projects/{w.p.id}/actuals/receipts.json").get_json()
    assert got["counts"]["needs_answer"] == 1


@pytest.mark.parametrize("a,na,b,nb,differ", [
    (None, "2026266 - ESR Mix Ep103.pdf", None, "2026267 - ESR Mix Ep104.pdf", True),
    ("INV-104", "x.pdf", "inv 105", "y.pdf", True),
    ("INV-104", "x.pdf", "inv104", "y.pdf", False),
    (None, "IMG_100001.jpg", None, "IMG_100002.jpg", False),
    (None, "20261211 Gramercy 9945.00.pdf", None, "20261212 Gramercy 9945.00.pdf", False),
    ("104", "x.pdf", None, "scan.pdf", False),
])
def test_invoice_numbers(a, na, b, nb, differ):
    assert fpapp._different_invoice_numbers(a, na, b, nb) is differ


def test_wrap_refused_when_the_check_cannot_run(world, monkeypatch):
    w = world
    from routes import receipt_register as rr, receipts as rc
    started = []
    monkeypatch.setattr(rc, "needs_backup_counts", lambda pid: (_ for _ in ()).throw(RuntimeError("db down")))
    monkeypatch.setattr(rr, "start_wrap", lambda *a, **k: started.append(1))
    r = w.c.post(f"/projects/{w.p.id}/wrap", headers=H, data={"_csrf_token": "t"})
    assert r.status_code == 302 and "wrap" in r.headers["Location"] and not started


def test_buried_duplicate_backs_nothing(world):
    w = world
    keep, dup = w.doc("keep.pdf"), w.doc("dup.pdf")
    dup.duplicate_of_id, dup.is_duplicate = keep.id, True
    t = w.charge(budget_line_id=w.ln.id)
    db.session.add(ExpenseEvidence(transaction_id=t.id, doc_upload_id=dup.id, kind="backup"))
    db.session.commit()
    ok, info, _ = fpapp._apply_dup_resolution(dup, "confirm")
    assert not ok and info["needs_force"] and info["linked_charges"][0]["tid"] == t.id
    with fpapp.app.test_request_context():
        ok, info, err = fpapp._apply_dup_resolution(dup, "confirm", force=True, link_mode="transfer")
        assert ok, err
        db.session.commit()
    assert [e.doc_upload_id for e in ExpenseEvidence.query.filter_by(transaction_id=t.id)] == [keep.id]


def test_viewer_look_numbers_nothing(world):
    w = world
    w.p.project_code = f"AU-{w.p.id}"
    t = w.charge(budget_line_id=w.ln.id)
    db.session.commit()
    db.session.execute(db.text('UPDATE "transaction" SET ref_seq=NULL, ref_project_id=NULL WHERE id=:i'), {"i": t.id})
    db.session.commit()
    tid = t.id

    def seq():
        db.session.rollback()                                    # a fresh read
        return db.session.execute(db.text('SELECT ref_seq FROM "transaction" WHERE id=:i'), {"i": tid}).scalar()
    w.login(w.vw)
    assert w.c.get(f"/projects/{w.p.id}/receipt-register.json").status_code == 200
    assert seq() is None
    w.login(w.ed)
    assert w.c.get(f"/projects/{w.p.id}/receipt-register.json").status_code == 200
    assert seq() is not None


def test_importer_on_file_rule(world):
    w = world
    w.doc("IMG_0001.jpg", file_size=100, file_hash=hashlib.sha256(b"one").hexdigest())
    w.doc("gone.jpg", file_size=5, status="deleted")
    db.session.commit()
    of = ri._OnFile(w.p.id)
    assert of.named(NS(name="img_0001.JPG", size=100))
    assert not of.named(NS(name="IMG_0001.jpg", size=101))       # another folder's photo
    assert not of.named(NS(name="gone.jpg", size=5))             # deleted never counts
    assert of.same_bytes(b"one") and not of.same_bytes(b"two")   # renamed copy


def test_every_tab_a_viewer_sees_opens(world):
    w = world
    assert w.c.get(f"/projects/{w.p.id}").status_code == 302           # the short address opens the project
    w.login(w.vw)
    html = w.c.get(f"/projects/{w.p.id}/budget/{w.b.id}/gantt").get_data(as_text=True)
    assert f'href="/projects/{w.p.id}/actuals"' not in html
    r = w.c.get(f"/projects/{w.p.id}/actuals", headers={"Accept": "text/html"})
    assert r.status_code == 403 and "have access to this page" in r.get_data(as_text=True)
    r = w.c.get(f"/projects/{w.p.id}/actuals", headers={"Accept": "*/*", "Sec-Fetch-Mode": "cors"})
    assert r.status_code == 403 and "Back to Projects" not in r.get_data(as_text=True)


def test_only_an_owner_wraps(world, monkeypatch):
    w = world
    from routes import receipt_register as rr
    started = []
    monkeypatch.setattr(rr, "start_wrap", lambda *a, **k: started.append(1))
    ProjectAccess.query.filter_by(project_id=w.p.id, user_id=w.vw.id).first().role = "editor"
    db.session.commit()
    w.login(w.vw)
    for body in ({}, {"force": "1"}):
        r = w.c.post(f"/projects/{w.p.id}/wrap", headers=H, data=body)
        assert r.status_code == 302 and not started
    page = w.c.get(f"/projects/{w.p.id}/wrap-review").get_data(as_text=True)
    assert "Only the project" in page and "Wrap project</button>" not in page
    w.login(w.ed)
    assert "Wrap project</button>" in w.c.get(f"/projects/{w.p.id}/wrap-review").get_data(as_text=True)

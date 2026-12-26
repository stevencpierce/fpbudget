"""Receipts pass, 2026-12-25: one receipt behind several charges, receipts
filed as purchase orders, merchants learned from confirmed links, and the
matching engine's speed on a big project."""
import os
import tempfile
import time
from datetime import date, timedelta
from types import SimpleNamespace as NS

import pytest

_db = os.environ.get("DATABASE_URL", "")
if _db and not _db.startswith("sqlite:"):
    pytest.skip("only runs on a throw-away sqlite file", allow_module_level=True)
if not _db:
    os.environ["DATABASE_URL"] = "sqlite:///" + os.path.join(tempfile.mkdtemp(prefix="rcp-"), "r.db")
    os.environ.setdefault("RUN_BOOT_TASKS", "1")
    os.environ.setdefault("SECRET_KEY", "test")

try:
    import app as A
    import actuals
    from models import db, DocUpload, ProjectSheet, Transaction, User
    from fp_analyzer import paid_document_type, _infer_type
except Exception as e:                                  # pragma: no cover
    pytest.skip(f"app.py not importable here: {e}", allow_module_level=True)

H = {"X-CSRFToken": "t"}


def c_(id, amount, d, vendor='Sixt'):
    return NS(id=id, amount=amount, txn_date=d, vendor=vendor, card_last4=None)


def r_(id, amount, d, vendor='Sixt'):
    return NS(id=id, amount=amount, doc_date=d, vendor=vendor, card_last4=None)


def test_two_charges_add_up_to_one_receipt():
    pool = [c_(1, 1274.69, '2025-06-10'), c_(2, 59.95, '2025-06-12', 'SIXTXXXXXX8792'),
            c_(3, 59.95, '2025-06-12', 'Uber'), c_(4, 300, '2025-06-10')]
    assert [x.id for x in actuals.find_combination(r_(9, 1334.64, date(2025, 6, 9)), pool)] == [1, 2]
    assert actuals.find_combination(r_(9, 1334.65, date(2025, 6, 9)), pool) == []          # to the cent


def test_no_combination_when_two_sets_fit_equally():
    pool = [c_(1, 10, '2025-06-10'), c_(2, 20, '2025-06-10'), c_(3, 10, '2025-06-10')]
    assert actuals.find_combination(r_(9, 30, date(2025, 6, 10)), pool) == []


def test_a_receipt_with_a_po_number_is_still_a_receipt():
    assert paid_document_type('250601_RECEIPT_Lensrentals.pdf') == 'receipt'
    assert paid_document_type('PO 1042.pdf', 'Purchase Order 1042 deliver to') is None
    assert _infer_type({"purchase_order_number": "77", "ocr_text": "Order PO # 77 Visa ending 4417 total"})[0] == 'receipt'
    assert _infer_type({"purchase_order_number": "77", "ocr_text": "Please supply the following"})[0] == 'purchase_order'


@pytest.fixture()
def ctx():
    A.app.config["TESTING"] = True
    with A.app.app_context():
        db.create_all()
        u = User.query.filter_by(email="rcp@x.tv").first()
        if u is None:
            u = User(email="rcp@x.tv", name="R", role="super_admin", is_active=True, password_hash="x")
            db.session.add(u); db.session.commit()
        p = ProjectSheet(name=f"R{time.time()}", status="active", dropbox_folder=f"r-{time.time()}")
        db.session.add(p); db.session.commit()
        c = A.app.test_client()
        with c.session_transaction() as s:
            s["_user_id"] = str(u.id); s["_fresh"] = True; s["_csrf"] = "t"
        yield NS(c=c, u=u, p=p)
        db.session.rollback()


def _t(p, vendor, amount, d, **kw):
    t = Transaction(project_id=p.id, source='manual_entry', vendor=vendor, amount=amount, txn_date=d,
                    is_expense=True, match_status='unmatched', **kw)
    db.session.add(t); db.session.flush()
    return t


def _d(ctx, vendor, amount, d, **kw):
    kw.setdefault('category', 'receipt'); kw.setdefault('original_filename', f'{vendor}.pdf')
    x = DocUpload(project_id=ctx.p.id, uploader_id=ctx.u.id, status='done', vendor=vendor,
                  amount=amount, doc_date=d, filed_dropbox_path=f'/x/{vendor}-{amount}', **kw)
    db.session.add(x); db.session.flush()
    return x


def test_review_offers_the_combination_and_linking_all_clears_the_mismatch(ctx):
    today = date.today()
    a = _t(ctx.p, 'Sixt', 1274.69, today.isoformat())
    b = _t(ctx.p, 'SIXTXXXXXX8792', 59.95, today.isoformat())
    d = _d(ctx, 'Sixt', 1334.64, today - timedelta(days=1)); db.session.commit()
    pid, did, ids = ctx.p.id, d.id, sorted([a.id, b.id])
    j = ctx.c.get(f"/projects/{pid}/actuals/receipt/{did}/review.json").get_json()
    assert sorted(x["id"] for x in j["combo"]) == ids
    lst = ctx.c.get(f"/projects/{pid}/actuals/receipts.json").get_json()["receipts"]
    assert [(r["status"], r["combo"]) for r in lst if r["doc_id"] == did] == [('to_review', 2)]
    for i in ids:
        r = ctx.c.post(f"/projects/{pid}/actuals/transaction/{i}/link-doc", json={"doc_upload_id": did}, headers=H)
        assert r.status_code == 200, r.get_data(as_text=True)
    ws = ctx.c.get(f"/projects/{pid}/actuals/workspace.json?matchers=0").get_json()
    rows = [t for t in ws["transactions"] if t["id"] in ids]
    assert len(rows) == 2 and all(t["has_backup"] and 'amount_mismatch' not in t["flags"]["yellow"] for t in rows)


def test_a_confirmed_pairing_teaches_the_next_one(ctx):
    today = date.today()
    d1, d2 = _d(ctx, 'Fort Worth', 6.25, today - timedelta(days=40)), _d(ctx, 'Fort Worth', 20, today)
    t1 = _t(ctx.p, 'Cfw Parking Meter', 6.25, (today - timedelta(days=39)).isoformat())
    t2 = _t(ctx.p, 'Cfw Parking Meter', 20, today.isoformat())
    db.session.commit()
    assert not actuals.is_strong_pair(actuals.score_match(t2, d2))       # $20 and another name
    t1.doc_upload_id, t1.match_status = d1.id, 'confirmed'; db.session.commit()
    from flask import g
    g.pop('_learned_merchants', None)
    s = actuals.score_match(t2, d2)
    assert 'matched before' in s["reasons"] and actuals.is_strong_pair(s)


def test_receipt_filed_as_a_purchase_order_is_listed(ctx):
    _d(ctx, 'Lensrentals', 812.40, date.today(), category='purchase_order', original_filename='250601_RECEIPT_Lensrentals.pdf')
    _d(ctx, 'Supplier', 500, date.today(), category='purchase_order', original_filename='PO 1042.pdf')
    db.session.commit()
    j = ctx.c.get(f"/projects/{ctx.p.id}/actuals/receipts.json").get_json()
    assert [m["vendor"] for m in j["misfiled"]] == ['Lensrentals'] and j["counts"]["misfiled"] == 1


def test_matching_a_big_project_stays_quick():
    day = date(2026, 1, 1)
    charges = [c_(i, 3 + (i * 7919 % 90000) / 100, (day + timedelta(days=i % 300)).isoformat(), f'Shop {i % 90}') for i in range(2400)]
    docs = [r_(i, charges[i].amount, day + timedelta(days=i % 300), f'Shop {i % 90}') for i in range(0, 600)]
    t = time.time()
    pairs = actuals.suggest_pairs(charges, docs)
    assert len(pairs) == 600 and time.time() - t < 8      # 18 s before the amount index

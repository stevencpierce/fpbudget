"""Receipt requests (2026-12-25): ask, answer from the link, "I don't have
it", reply by text, quiet hours, and what a stranger can and cannot do."""
import io
import os
import tempfile
import time
from datetime import date, datetime, timedelta
from types import SimpleNamespace as NS

import pytest

_db = os.environ.get("DATABASE_URL", "")
if _db and not _db.startswith("sqlite:"):
    pytest.skip("only runs on a throw-away sqlite file", allow_module_level=True)
if not _db:
    os.environ["DATABASE_URL"] = "sqlite:///" + os.path.join(tempfile.mkdtemp(prefix="rrq-"), "r.db")
    os.environ.setdefault("RUN_BOOT_TASKS", "1")
    os.environ.setdefault("SECRET_KEY", "test")

try:
    import app as A
    import actuals
    import routes.receipt_requests as RR
    from models import db, CrewMember, DocUpload, ProjectSheet, ReceiptRequest, Transaction, User
except Exception as e:                                  # pragma: no cover
    pytest.skip(f"app.py not importable here: {e}", allow_module_level=True)

H = {"X-CSRFToken": "t"}
PHONE = "617-555-0142"


@pytest.fixture()
def ctx(monkeypatch):
    A.app.config["TESTING"] = True
    A.app.config["JOBS_SYNC"] = True
    sent = []
    monkeypatch.setattr(A, "_send_sms", lambda to, body: sent.append(("text", to, body)) or True)
    monkeypatch.setattr(A, "_send_email", lambda to, subj, body, **k: sent.append(("email", to, body)) or True)
    monkeypatch.setattr(RR, "_quiet", lambda: False)
    read = {"amount": None, "vendor": None}

    def ingest(pid, project, filename, ctype, data, uploader=None, owner_payee=None):
        d = DocUpload(project_id=pid, uploader_id=uploader.id, original_filename=filename, status='done', category='receipt',
                      vendor=read["vendor"], amount=read["amount"], doc_date=date.today(), filed_dropbox_path=f'/x/{time.time()}')
        db.session.add(d); db.session.commit()
        return {"upload_id": d.id}, 200
    monkeypatch.setattr(A, "_ingest_document_bytes", ingest)
    with A.app.app_context():
        db.create_all()
        u = User.query.filter_by(email="rrq@x.tv").first()
        if u is None:
            u = User(email="rrq@x.tv", name="Steve", role="super_admin", is_active=True, password_hash="x")
            db.session.add(u); db.session.commit()
        p = ProjectSheet(name=f"Q{time.time()}", status="active", dropbox_folder=f"q-{time.time()}")
        db.session.add(p); db.session.commit()
        c = A.app.test_client()
        with c.session_transaction() as s:
            s["_user_id"] = str(u.id); s["_fresh"] = True; s["_csrf"] = "t"
        yield NS(c=c, u=u, p=p, pid=p.id, sent=sent, read=read, anon=A.app.test_client())
        db.session.rollback()
        ReceiptRequest.query.delete(); db.session.commit()


def charge(ctx, vendor, amount, **kw):
    t = Transaction(project_id=ctx.pid, source='manual_entry', vendor=vendor, amount=amount, txn_date=date.today().isoformat(),
                    is_expense=True, match_status='unmatched', account_code=2600, **kw)
    db.session.add(t); db.session.commit()
    return t.id


def ask(ctx, ids, **kw):
    body = {"transaction_ids": ids, "name": "Dana Reed", "phone": PHONE, "by": "text", **kw}
    return ctx.c.post(f"/projects/{ctx.pid}/actuals/receipt-requests", json=body, headers=H)


def token(ctx):
    return ctx.sent[-1][2].split('/r/')[1].split()[0]


def test_ask_then_answer_from_the_link_is_a_suggestion_a_person_approves(ctx):
    tid = charge(ctx, 'Uber', 23.10)
    r = ask(ctx, [tid]); assert r.status_code == 200, r.get_json()
    body = ctx.sent[0][2]
    assert 'Uber $23.10' in body and 'STOP' in body and len(body) <= 306        # two text segments at most
    tok = token(ctx)
    page = ctx.anon.get(f"/r/{tok}").get_data(as_text=True)
    assert 'Uber' in page and '$23.10' in page and 'csrf' not in page.lower() and ctx.p.name not in page
    rid = ReceiptRequest.query.filter_by(token=tok).one().id
    ctx.read.update(amount=23.10, vendor='Uber')
    r = ctx.anon.post(f"/r/{tok}/{rid}/photo", data={"file": (io.BytesIO(b"jpg"), "IMG_1.jpg")})
    assert r.status_code == 200, r.get_json()
    t = db.session.get(Transaction, tid)
    assert (t.match_status, t.match_source, t.match_strong) == ('suggested', 'request', True)
    did = t.doc_upload_id
    actuals.refresh_match_suggestions(ctx.pid)                                   # the matcher leaves it alone
    t = db.session.get(Transaction, tid)
    assert t.doc_upload_id == did and t.match_source == 'request'
    ws = ctx.c.get(f"/projects/{ctx.pid}/actuals/workspace.json?matchers=0").get_json()
    row = next(x for x in ws["transactions"] if x["id"] == tid)
    assert row["asked"]["status"] == 'answered' and 'needs_backup' in row["flags"]["red"]     # until approved
    assert 'Received' in ctx.anon.get(f"/r/{tok}").get_data(as_text=True)


def test_i_dont_have_it_reaches_the_asker_and_changes_nothing(ctx):
    tid = charge(ctx, 'Kroger', 8)
    ask(ctx, [tid]); tok = token(ctx); rid = ReceiptRequest.query.filter_by(token=tok).one().id
    assert ctx.anon.post(f"/r/{tok}/{rid}/none", json={"reason": " "}).status_code == 400
    assert ctx.anon.post(f"/r/{tok}/{rid}/none", json={"reason": "Lost it"}).status_code == 200
    assert db.session.get(Transaction, tid).no_charge_reason is None
    ws = ctx.c.get(f"/projects/{ctx.pid}/actuals/workspace.json?matchers=0").get_json()
    assert next(x for x in ws["transactions"] if x["id"] == tid)["asked"]["reason"] == 'Lost it'


def test_asking_again_replaces_the_old_link_and_remembers_the_card(ctx):
    tid = charge(ctx, 'Shell', 40, card_last4='4417')
    ask(ctx, [tid]); old = token(ctx)
    ask(ctx, [tid]); new = token(ctx)
    assert ctx.anon.get(f"/r/{old}").status_code == 404 and ctx.anon.get(f"/r/{new}").status_code == 200
    j = ctx.c.get(f"/projects/{ctx.pid}/actuals/receipt-requests.json").get_json()
    assert j["requests"][str(tid)]["times"] == 2
    assert any(v["name"] == 'Dana Reed' and v["phone"] == PHONE for v in j["last_by_account"].values())


def test_refusals(ctx, monkeypatch):
    done = charge(ctx, 'Uber', 5, no_charge_reason='tip'); tid = charge(ctx, 'Uber', 6)
    assert ask(ctx, [done]).status_code == 409
    assert ask(ctx, [tid], phone='12').status_code == 400
    assert ask(ctx, [tid], by='email', email='nope').status_code == 400
    monkeypatch.setattr(RR, "_quiet", lambda: True)
    r = ask(ctx, [tid]); assert r.status_code == 409 and r.get_json()["quiet"]
    assert ask(ctx, [tid], by='email', email='dana@example.com').status_code == 200          # email has no quiet hours
    assert [s[0] for s in ctx.sent] == ['email']
    monkeypatch.setattr(A, "_send_email", lambda *a, **k: False)
    assert ask(ctx, [tid], by='email', email='dana@example.com').status_code == 502
    assert ctx.anon.post(f"/projects/{ctx.pid}/actuals/receipt-requests", json={"transaction_ids": [tid]}).status_code in (302, 401, 403)


def test_a_stranger_gets_nothing(ctx):
    a, b = charge(ctx, 'Uber', 5), charge(ctx, 'Hotel', 900)
    ask(ctx, [a]); t1 = token(ctx)
    ask(ctx, [b], name='Lee', phone='617-555-0100'); t2 = token(ctx)
    other = ReceiptRequest.query.filter_by(token=t2).one().id
    assert ctx.anon.get("/r/nope").status_code == 404
    assert ctx.anon.post(f"/r/{t1}/{other}/photo", data={"file": (io.BytesIO(b"x"), "a.jpg")}).status_code == 404
    mine = ReceiptRequest.query.filter_by(token=t1).one()
    assert ctx.anon.post(f"/r/{t1}/{mine.id}/photo", data={"file": (io.BytesIO(b"x"), "a.exe")}).status_code == 400
    mine.sent_at = datetime.utcnow() - timedelta(days=61); db.session.commit()
    assert ctx.anon.get(f"/r/{t1}").status_code == 404
    assert ctx.anon.post("/webhook/receipt-text", data={"From": PHONE, "NumMedia": "1"}).status_code == 403


def test_photo_by_text_lands_on_the_charge_it_fits(ctx, monkeypatch):
    import requests
    a, b = charge(ctx, 'Uber', 23.10), charge(ctx, 'Home Depot', 88.40)
    ask(ctx, [a, b])
    monkeypatch.setattr(RR, "_signature_ok", lambda: True)
    monkeypatch.setattr(requests, "get", lambda *x, **k: NS(content=b"jpg", raise_for_status=lambda: None))
    ctx.read.update(amount=88.40, vendor='The Home Depot')
    form = {"From": "+16175550142", "NumMedia": "1", "MediaUrl0": "https://api.twilio.com/m/1", "MediaContentType0": "image/jpeg"}
    assert ctx.anon.post("/webhook/receipt-text", data=form).status_code == 200
    assert db.session.get(Transaction, b).match_source == 'request' and db.session.get(Transaction, a).doc_upload_id is None
    assert 'Home Depot' in ctx.sent[-1][2] and '1 still to go' in ctx.sent[-1][2]
    n = len(ctx.sent)
    r = ctx.anon.post("/webhook/receipt-text", data={"From": "+12125550000", "Body": "hi"})
    assert b'<Message>' not in r.data and len(ctx.sent) == n                    # strangers get no answer
    assert b'Send a photo' in ctx.anon.post("/webhook/receipt-text", data={"From": "+16175550142", "Body": "which?"}).data
    assert b'<Message>' not in ctx.anon.post("/webhook/receipt-text", data={"From": "+16175550142", "Body": "STOP"}).data

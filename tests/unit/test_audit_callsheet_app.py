"""Sending a call sheet, end to end with the carrier and the mail server
stood in for (audit 2026-12-24).

  1. the attached PDF is the REAL sheet, one per audience, not the fallback
  2. nobody is left "pending": no email and no phone is a visible failure
  3. a recipient's page source holds no contact its audience may not see
  4. opening the link counts as viewed even when the email had failed
  5. US numbers with and without the 1; other countries only with their +

  6. call sheets have their own address: links use it, it serves nothing else

Run: python -m pytest tests/unit/test_audit_callsheet_app.py -q --confcutdir=tests/unit -o addopts=""
"""
import os
import sys
import tempfile
from datetime import date

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, ROOT)
_DB_DIR = tempfile.mkdtemp(prefix="fpb-cs24-")
_PRESET = os.environ.get("DATABASE_URL", "")
if _PRESET and not _PRESET.startswith("sqlite:"):
    pytest.skip("DATABASE_URL is not sqlite; refusing to boot", allow_module_level=True)
os.environ.setdefault("DATABASE_URL", "sqlite:///" + os.path.join(_DB_DIR, "t.db"))
os.environ.setdefault("SECRET_KEY", "test")
_cwd = os.getcwd()
os.chdir(ROOT)
import app as fpapp                                                     # noqa: E402
from models import (db, Budget, BudgetLine, CallSheetRecipient, CallSheetSend,   # noqa: E402
                    CrewAssignment, CrewMember, ProjectSheet, User)
os.chdir(_cwd)

H = {"X-CSRFToken": "t"}
DAY = date(2026, 11, 3)


def test_phone_numbers():
    f = fpapp._sms_number
    assert f("(617) 555-0199") == f("1-617-555-0199") == f("+1 617 555 0199") == "+16175550199"
    assert f("+44 20 7946 0958") == "+442079460958"
    assert f("555-0199") is None and f("") is None and f("ask Sam") is None


def test_send_view_confirm(monkeypatch):
    app = fpapp.app
    app.config["TESTING"] = True
    mail, sms, real, stub = [], [], [], []
    monkeypatch.setattr(fpapp, "_send_email", lambda to, s, b, attachment_bytes=None, attachment_filename=None, **k:
                        (mail.append((to, attachment_bytes)), "bounce" not in to)[1])
    monkeypatch.setattr(fpapp, "_send_sms", lambda to, b: (sms.append((to, b)), True)[1])
    monkeypatch.setattr(fpapp, "_archive_callsheet_to_dropbox", lambda *a, **k: None)
    keep = fpapp._render_callsheet_real_pdf

    def real_pdf(*a, **k):
        out = keep(*a, **k)
        real.append((k.get("view"), out))
        return out
    monkeypatch.setattr(fpapp, "_render_callsheet_real_pdf", real_pdf)
    monkeypatch.setattr(fpapp, "_generate_callsheet_pdf", lambda *a, **k: stub.append(1) or b"stub")
    with app.app_context():
        db.create_all()
        u = User.query.filter_by(email="cs24@thefp.tv").first() or User(email="cs24@thefp.tv", name="cs")
        u.role = "super_admin"
        u.set_password("pw")
        p = ProjectSheet(name="CS 24", status="active", stage="awarded")
        db.session.add_all([u, p])
        db.session.flush()
        b = Budget(project_id=p.id, name="W", budget_mode="working", version_status="current", version_number=1)
        db.session.add(b)
        db.session.flush()
        cm = CrewMember(name="Secret Sam", phone="617-555-7777", email="sam-private@x.test", active=True)
        ln = BudgetLine(budget_id=b.id, account_code=2000, account_name="Production Staff",
                        description="DP", is_labor=True, sort_order=1)
        db.session.add_all([cm, ln])
        db.session.flush()
        db.session.add(CrewAssignment(budget_line_id=ln.id, crew_member_id=cm.id, instance=1))
        db.session.commit()
        uid, pid, bid = u.id, p.id, b.id
    c = app.test_client()
    with c.session_transaction() as s:
        s["_user_id"], s["_fresh"], s["_csrf"] = str(uid), True, "t"
    base = f"/projects/{pid}/budget/{bid}/callsheet/{DAY.isoformat()}"
    r = c.post(base + "/save", headers=H, json={
        "general_crew_call": "7:00 AM",
        "key_personnel": [{"role": "Director", "name": "Kay Pee", "phone": "555-0101", "email": "kp@x.test"}]})
    assert r.status_code == 200
    # The delivery runs after the answer, as its thread would.
    import threading
    jobs = []
    monkeypatch.setattr(threading.Thread, "start", lambda self: jobs.append(self))
    r = c.post(base + "/prepare-send", headers=H, json={"version_label": "v1", "recipients": [
        {"type": "crew", "name": "Cass Crew", "email": "cass@x.test", "phone": "617-555-0199"},
        {"type": "talent", "name": "Tia Talent", "email": "tia@x.test"},
        {"type": "client", "name": "Cal Client", "email": "bounce@x.test"},
        {"type": "crew", "name": "Nobody Reached"}]})
    assert r.status_code == 200 and len(jobs) == 1
    jobs[0].run()
    assert not stub and {v for v, _ in real} >= {"crew", "talent", "client"}
    assert all(x and x[:4] == b"%PDF" and len(x) > 5120 for _, x in real)
    with app.app_context():
        send = db.session.get(CallSheetSend, r.get_json()["send_id"])
        assert send.sent_by == "cs24@thefp.tv" and len(send.pdf_data) > 5120
        got = {x.name: (x.status, x.confirm_token) for x in CallSheetRecipient.query.filter_by(send_id=send.id)}
    assert {k: v[0] for k, v in got.items()} == {"Cass Crew": "sent", "Tia Talent": "sent",
                                                 "Cal Client": "failed", "Nobody Reached": "failed"}
    assert len(sms) == 1 and "—" not in sms[0][1]
    pub = app.test_client()
    talent = pub.get(f"/callsheet/view/{got['Tia Talent'][1]}").get_data(as_text=True)
    crew = pub.get(f"/callsheet/view/{got['Cass Crew'][1]}").get_data(as_text=True)
    assert "Kay Pee" in talent and "Kay Pee" in crew
    for secret in ("555-0101", "kp@x.test", "sam-private@x.test", "555-7777"):
        assert secret not in talent, secret
    assert "555-0101" in crew                                  # crew may see key personnel's numbers
    pub.get(f"/callsheet/view/{got['Cal Client'][1]}")
    assert pub.post(f"/callsheet/confirm/{got['Cass Crew'][1]}").status_code == 200
    with app.app_context():
        st = {x.name: x.status for x in CallSheetRecipient.query.filter_by(send_id=r.get_json()["send_id"])}
    assert st["Cal Client"] == "viewed" and st["Cass Crew"] == "confirmed"


def test_own_address(monkeypatch):
    app = fpapp.app
    app.config["TESTING"] = True
    with app.app_context():
        db.create_all()
        p = ProjectSheet(name="CS address", status="active", stage="awarded")
        db.session.add(p)
        db.session.flush()
        b = Budget(project_id=p.id, name="W", budget_mode="working", version_status="current", version_number=1)
        db.session.add(b)
        db.session.flush()
        s = CallSheetSend(budget_id=b.id, date=DAY, schedule_mode="working", version_label="v1")
        db.session.add(s)
        db.session.flush()
        tok = f"addr-{s.id}"
        db.session.add(CallSheetRecipient(send_id=s.id, recipient_type="crew", name="Cass", confirm_token=tok,
                                          status="sent"))
        db.session.commit()
    c = app.test_client()
    fin, cs = "https://finance.x.test", "https://sheets.x.test"
    path = f"/callsheet/view/{tok}"
    # Not set: exactly as before.
    monkeypatch.delenv("CALLSHEET_BASE_URL", raising=False)
    assert fpapp._callsheet_link(tok, fin + "/") == fin + path
    assert c.get(path, base_url=fin).status_code == 200
    # Set, with or without https.
    monkeypatch.setenv("CALLSHEET_BASE_URL", "sheets.x.test/")
    assert fpapp._callsheet_link(tok, fin + "/") == cs + path
    r = c.get(path, base_url=fin)                               # an old link moves over
    assert r.status_code == 302 and r.headers["Location"] == cs + path
    page = c.get(path, base_url=cs)
    assert page.status_code == 200 and "finance." not in page.get_data(as_text=True)
    assert c.get("/static/style.css", base_url=cs).status_code == 200
    assert c.post(f"/callsheet/confirm/{tok}", base_url=cs).status_code == 200
    for closed in ("/", "/login", "/admin", "/projects/1/budget", "/payees", "/api/v1/projects", "/nope"):
        r = c.get(closed, base_url=cs)
        assert r.status_code == 404 and "not a call sheet" in r.get_data(as_text=True), closed
    assert c.get("/login", base_url=fin).status_code == 200     # finance is unchanged

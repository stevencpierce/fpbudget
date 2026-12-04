"""Receipt register, its exports and the wrap gate (Receipts handoff,
2026-12-04), end to end on sqlite.

  1. register rows: number order, backup numbers (-A, -B), wrap file name,
     red / yellow / green by the ONE backup rule, by-line totals with splits
  2. the page (by number, by line, red only) and the Excel export
  3. the PDF binder job: register index + every backup stamped, in parts
  4. wrap is refused while a charge needs backup; a written reason or a
     receipt clears it; a refund with no backup never blocks

Run: python -m pytest tests/unit/test_wrap_register_app.py -q --confcutdir=tests/unit -o addopts=""
"""
import io
import os
import sys
import tempfile
from datetime import date, datetime

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, ROOT)

_DB_DIR = tempfile.mkdtemp(prefix="fpb-register-")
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
                        DocUpload, ExpenseEvidence, Transaction, TransactionSplit)
    from routes import receipt_register as rr  # noqa: E402
    from routes import receipts as rc          # noqa: E402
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


def _png():
    from PIL import Image
    buf = io.BytesIO()
    Image.new("RGB", (600, 800), "white").save(buf, format="PNG")
    return buf.getvalue()


def _txn(pid, vendor, amount, day, **kw):
    kw.setdefault("source", "qbo")
    kw.setdefault("is_expense", True)
    kw.setdefault("match_status", "unmatched")
    t = Transaction(project_id=pid, vendor=vendor, amount=amount, txn_date=f"2025-06-{day:02d}", **kw)
    db.session.add(t)
    db.session.flush()
    return t


def _doc(pid, uid, name):
    d = DocUpload(project_id=pid, uploader_id=uid, r2_key="k-reg-" + name, original_filename=name,
                  status="done", category="receipt")
    db.session.add(d)
    db.session.flush()
    return d


@pytest.fixture(scope="module")
def ctx():
    app = fpapp.app
    app.config["TESTING"] = True
    saved = (fpapp._docs_fetch_bytes, fpapp._dbx_client)
    fpapp._docs_fetch_bytes = lambda up: ((None, up.original_filename) if "Gone" in up.original_filename
                                          else (_png(), up.original_filename))

    def _no_dbx():
        raise RuntimeError("no dropbox in tests")
    fpapp._dbx_client = _no_dbx
    with app.app_context():
        db.create_all()
        u = User.query.filter_by(email="register-owner@thefp.tv").first()
        if not u:
            u = User(email="register-owner@thefp.tv", name="owner", role="line_producer")
            db.session.add(u)
        u.set_password("pw")
        db.session.flush()
        p = ProjectSheet(name="Register Show", status="active", stage="awarded",
                         client_name="Register Co", client_initials="RG", start_date=date(2025, 5, 1))
        db.session.add(p)
        db.session.flush()
        p.project_code = f"RG-{p.id}"
        db.session.add(ProjectAccess(project_id=p.id, user_id=u.id, role="owner"))
        b = Budget(project_id=p.id, name="W", budget_mode="working", version_status="current", version_number=1)
        db.session.add(b)
        db.session.flush()
        meals = BudgetLine(budget_id=b.id, account_code=3100, account_name="Meals", description="Crew meals")
        cars = BudgetLine(budget_id=b.id, account_code=4200, account_name="Cars", description="Car rental")
        db.session.add_all([meals, cars])
        db.session.flush()
        a = _txn(p.id, "Uber", 23.10, 1, budget_line_id=cars.id)            # two backups
        bb = _txn(p.id, "Hotel / Grand: Inn", 410, 2)                        # split across both lines
        c = _txn(p.id, "Deli", 50, 3, budget_line_id=meals.id)              # needs backup (red)
        r = _txn(p.id, "Deli refund", 12, 4, budget_line_id=meals.id, is_expense=False)   # yellow
        w = _txn(p.id, "Tolls", 8, 5, budget_line_id=cars.id, no_charge_reason="Toll booth, no receipt given")
        _txn(p.id, "Uncoded", 99, 6)                                         # not coded: not in the register
        db.session.add_all([TransactionSplit(transaction_id=bb.id, budget_line_id=meals.id, amount=110),
                            TransactionSplit(transaction_id=bb.id, budget_line_id=cars.id, amount=300)])
        d1, d2, d3 = _doc(p.id, u.id, "250601_Uber_23.10.png"), _doc(p.id, u.id, "Uber tip.png"), _doc(p.id, u.id, "Hotel Gone.pdf")
        db.session.add_all([ExpenseEvidence(transaction_id=a.id, doc_upload_id=d1.id),
                            ExpenseEvidence(transaction_id=a.id, doc_upload_id=d2.id),
                            ExpenseEvidence(transaction_id=bb.id, doc_upload_id=d3.id)])
        db.session.commit()
        S.update(uid=u.id, pid=p.id, code=p.project_code, a=a.id, b=bb.id, c=c.id, r=r.id, w=w.id,
                 meals=meals.id, cars=cars.id)
    c_ = app.test_client()
    with c_.session_transaction() as s:
        s["_user_id"] = str(S["uid"])
        s["_fresh"] = True
        s["_csrf"] = "t"
    yield {"app": app, "client": c_}
    fpapp._docs_fetch_bytes, fpapp._dbx_client = saved


def test_rows_numbers_levels_and_lines(ctx):
    with ctx["app"].app_context():
        rows = rr.register_rows(S["pid"])
        db.session.commit()
        by = {r["id"]: r for r in rows}
        assert set(by) == {S["a"], S["b"], S["c"], S["r"], S["w"]}
        assert all(r["number"] and r["number"].startswith(S["code"] + "-") for r in rows)
        assert [r["seq"] for r in rows] == sorted(r["seq"] for r in rows)
        a = by[S["a"]]
        assert [x["label"] for x in a["backups"]] == [a["number"] + "-A", a["number"] + "-B"]
        assert a["backups"][0]["wrap_name"] == f"RG{S['pid']}_{a['seq']:04d}A_250601_Uber_23.10.png"
        assert "-" not in a["backups"][0]["wrap_name"]
        assert by[S["b"]]["backups"][0]["wrap_name"].endswith("_250602_Hotel Grand Inn_410.00.pdf")
        assert (a["level"], by[S["c"]]["level"], by[S["r"]]["level"], by[S["w"]]["level"]) == \
            ("green", "red", "yellow", "green")
        assert by[S["w"]]["reason"].startswith("Toll booth") and by[S["r"]]["amount"] == -12.0
        groups = {g["key"]: g for g in rr.by_line(rows)}
        assert groups[f"line:{S['meals']}"]["actual"] == 110 + 50 - 12
        assert groups[f"line:{S['cars']}"]["actual"] == round(23.10 + 300 + 8, 2)
        assert groups[f"line:{S['meals']}"]["count"] == 3
        assert rc.needs_backup_counts(S["pid"]) == {"red": 1, "yellow": 1}
        # Numbers never move: a second read gives the same ones.
        again = {r["id"]: r["number"] for r in rr.register_rows(S["pid"])}
        assert again == {r["id"]: r["number"] for r in rows}


def test_page_and_excel(ctx):
    c = ctx["client"]
    base = f"/projects/{S['pid']}/receipt-register"
    for q in ("", "?by=line", "?show=red"):
        r = c.get(base + q)
        assert r.status_code == 200, q
    assert b"Needs backup" in c.get(base + "?show=red").data
    assert b"Uber" not in c.get(base + "?show=red").data
    r = c.get(base + ".xlsx")
    assert r.status_code == 200
    from openpyxl import load_workbook
    wb = load_workbook(io.BytesIO(r.data))
    assert wb.sheetnames == ["Register", "By line"]
    reg = list(wb["Register"].values)
    assert reg[0][:5] == ("No.", "Date", "Vendor", "Amount", "Paid with") and len(reg) == 6
    lines = list(wb["By line"].values)
    assert lines[-1][0] == "Total" and lines[-1][1] == 5
    j = c.get(base + ".json").get_json()
    assert j["counts"] == {"red": 1, "yellow": 1, "green": 3}


def test_binder_job(ctx):
    c = ctx["client"]
    ctx["app"].config["JOBS_SYNC"] = True
    saved = rr.BINDER_PART_PAGES
    rr.BINDER_PART_PAGES = 3
    try:
        r = c.post(f"/projects/{S['pid']}/receipt-register/binder", json={}, headers={"X-CSRFToken": "t"})
        assert r.status_code == 200, r.data
    finally:
        rr.BINDER_PART_PAGES = saved
        ctx["app"].config["JOBS_SYNC"] = False
    j = c.get(f"/projects/{S['pid']}/receipt-register/binder.json").get_json()
    assert j["status"] == "done", j
    assert j["progress"]["total"] == 3 and len(j["parts"]) >= 2
    assert [m["name"] for m in j["missing"]] == ["Hotel Gone.pdf"]
    from pypdf import PdfReader
    pages = 0
    for part in j["parts"]:
        r = c.get(part["url"])
        assert r.status_code == 200 and r.data[:4] == b"%PDF"
        pages += len(PdfReader(io.BytesIO(r.data)).pages)
    assert pages >= 4                                   # index page(s) + 3 backups


def test_manual_expense_is_numbered_at_creation(ctx):
    with ctx["app"].app_context():
        t = _txn(S["pid"], "Cash tip", 20, 9, source="manual_entry", activated_at=datetime.utcnow())
        db.session.commit()
        db.session.refresh(t)
        assert t.ref_seq and t.ref_project_id == S["pid"]          # no line yet, numbered anyway
        q = _txn(S["pid"], "Pool charge", 30, 9)                    # QuickBooks, uncoded: no number
        db.session.commit()
        db.session.refresh(q)
        assert q.ref_seq is None
        db.session.delete(t)
        db.session.delete(q)
        db.session.commit()


def test_file_numbers_carry_no_dash():
    import project_codes as pc
    assert pc.file_number("CL-313-0147-A") == "CL313_0147A"
    assert pc.file_number("CL-313-0147") == "CL313_0147"
    assert pc.file_number("GH-2609-0012-AA") == "GH2609_0012AA"
    assert pc.award_folder_name("CL-313", "Cliburn 26") == "CL313_CLIBURN 26"


def test_scanner_boxes_are_kept_aside():
    import fp_analyzer as fa
    plain = {"total": 12.5, "vendor": {"name": "Uber"}}
    assert fa.flatten_boxes(dict(plain)) == plain
    vr = fa.flatten_boxes({"total": {"value": 12.5, "bounding_box": [0, 0.1, 0.2, 0.3, 0.25]},
                           "date": {"value": "2025-06-01", "bounding_region": [0.1, 0.1, 0.4, 0.1, 0.4, 0.15, 0.1, 0.15]},
                           "vendor": {"name": {"value": "Uber", "bounding_box": [0, 0.2, 0.05, 0.6, 0.1]}},
                           "line_items": [{"total": {"value": 5, "bounding_box": [0, 0, 0, 1, 1]}}]})
    assert vr["total"] == 12.5 and vr["date"] == "2025-06-01" and vr["vendor"]["name"] == "Uber"
    assert vr["line_items"][0]["total"] == 5
    import json
    from types import SimpleNamespace as NS
    b = rc._boxes(NS(veryfi_data=json.dumps(vr)))
    assert set(b) == {"vendor", "amount", "date"} and b["amount"]["page"] == 1
    assert abs(b["amount"]["w"] - 0.2) < 1e-6


class _Dbx:
    """Dropbox stand-in: moves, metadata lookups and uploads."""
    def __init__(self):
        self.moves, self.uploads, self.gone = [], [], set()

    def files_move_v2(self, src, dest, autorename=False):
        from types import SimpleNamespace as NS
        self.moves.append((src, dest))
        return NS(metadata=NS(path_display=dest))

    def files_get_metadata(self, path):
        if path in self.gone:
            raise RuntimeError("path/not_found/")
        return object()

    def files_upload(self, data, path, autorename=False):
        from types import SimpleNamespace as NS
        self.uploads.append(path)
        return NS(path_display=path)


def test_wrap_blocked_until_backup_or_reason(ctx):
    c = ctx["client"]
    r = c.post(f"/projects/{S['pid']}/wrap", data={"csrf_token": "t"}, headers={"X-CSRFToken": "t"})
    assert r.status_code in (302, 303) and "wrap-review" in r.headers["Location"]
    page = c.get(f"/projects/{S['pid']}/wrap-review")
    assert page.status_code == 200 and b"still need" in page.data and b"disabled" in page.data
    with ctx["app"].app_context():
        assert db.session.get(ProjectSheet, S["pid"]).status == "active"
        db.session.get(Transaction, S["c"]).no_charge_reason = "Vendor closed; no copy available"
        db.session.commit()
        assert rc.needs_backup_counts(S["pid"]) == {"red": 0, "yellow": 1}    # the refund stays yellow


def test_wrap_renames_checks_and_logs_every_backup(ctx):
    """Wrap is ONE step: rename every backup, check each is named and in
    place, write the file log; a file that cannot be confirmed stops it."""
    c = ctx["client"]
    dbx = _Dbx()
    with ctx["app"].app_context():
        d = DocUpload.query.filter_by(original_filename="250601_Uber_23.10.png").first()
        d.filed_dropbox_path, d.filed_filename = "/Show/RECEIPTS/250601_Uber_23.10.png", "250601_Uber_23.10.png"
        t = DocUpload.query.filter_by(original_filename="Uber tip.png").first()
        t.filed_dropbox_path, t.filed_filename = "/Show/RECEIPTS/Uber tip.png", "Uber tip.png"
        db.session.commit()                       # "Hotel Gone.pdf" stays unfiled
        did, tid = d.id, t.id
    saved = fpapp._dbx_client
    fpapp._dbx_client = lambda: dbx
    base = f"/projects/{S['pid']}"
    try:
        # renaming alone is refused: it happens with wrap
        assert c.post(base + "/receipt-register/rename", json={}, headers={"X-CSRFToken": "t"}).status_code == 409
        r = c.post(base + "/wrap", data={"csrf_token": "t"}, headers={"X-CSRFToken": "t"})
        assert r.status_code in (302, 303) and "wrap-review" in r.headers["Location"]
        with ctx["app"].app_context():
            assert db.session.get(ProjectSheet, S["pid"]).status == "active"      # stopped: one file unfiled
            d = db.session.get(DocUpload, did)
            assert "-" not in d.filed_filename and d.filed_filename.endswith("A_250601_Uber_23.10.png")
            assert db.session.get(DocUpload, tid).filed_filename.endswith("B_250601_Uber_23.10.png")
            st = rr.wrap_status(S["pid"])
            assert st["stopped"] and st["checked"] == 3 and st["renamed"] == 2 and st["problems"] == 1
            assert st["bad"][0]["status"] == "Not filed in Dropbox"
        assert len(dbx.moves) == 2
        page = c.get(base + "/wrap-review")
        assert b"Wrap anyway" in page.data and b"Not filed in Dropbox" in page.data
        r = c.get(base + "/wrap/file-log.xlsx")
        from openpyxl import load_workbook
        wb = load_workbook(io.BytesIO(r.data))
        files = list(wb["Files"].values)
        assert len(files) == 4 and files[1][7] == "Yes" and files[1][8] == "OK"
        assert files[1][4] == "250601_Uber_23.10.png"                        # the name before wrap is kept
        # a person wraps anyway; nothing is renamed twice
        r = c.post(base + "/wrap", data={"csrf_token": "t", "force": "1"}, headers={"X-CSRFToken": "t"})
        assert r.status_code in (302, 303) and "wrap-review" not in r.headers["Location"]
        assert len(dbx.moves) == 2
        with ctx["app"].app_context():
            assert db.session.get(ProjectSheet, S["pid"]).status == "wrapped"
            from models import ActivityLog
            notes = [a.note for a in ActivityLog.query.filter_by(project_id=S["pid"]).all() if a.note]
            assert any(n.startswith("Wrap stopped") for n in notes)
            assert any("wrapped anyway" in n for n in notes) and any(n.startswith("Backup files renamed") for n in notes)
            # the old names can be put back
            rj = rr.last_rename(S["pid"])
        ctx["app"].config["JOBS_SYNC"] = True
        j = c.post(base + "/receipt-register/rename", json={"undo": rj.id}, headers={"X-CSRFToken": "t"}).get_json()
        assert j["job"]["status"] == "done" and j["job"]["undo_of"]
        with ctx["app"].app_context():
            assert db.session.get(DocUpload, did).filed_filename == "250601_Uber_23.10.png"
    finally:
        fpapp._dbx_client = saved
        ctx["app"].config["JOBS_SYNC"] = False

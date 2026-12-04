"""Import receipts from a Dropbox folder (Cliburn 2025 wrap, 2026-12-04),
on sqlite with a fake Dropbox and a stand-in for the OCR pipeline.

  1. Preview lists receipt files, skips other types and the ones the project
     already holds by name, and writes nothing
  2. Run imports in batches through app._ingest_document_bytes, walking
     the folder in path order with an `after` cursor (a duplicate is never
     retried), and finishes
  3. Match runs the ONE engine with a look-back that reaches the project's
     start (suggestions only)
  4. an Estimate is refused; a non-admin is refused

Run: python -m pytest tests/unit/test_wrap_receipt_import_app.py -q --confcutdir=tests/unit -o addopts=""
"""
import os
import sys
import tempfile
from datetime import date
from types import SimpleNamespace as NS

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, ROOT)

_DB_DIR = tempfile.mkdtemp(prefix="fpb-wrapimport-")
_PRESET = os.environ.get("DATABASE_URL", "")
if _PRESET and not _PRESET.startswith("sqlite:"):
    pytest.skip("DATABASE_URL is not sqlite; refusing to boot", allow_module_level=True)
os.environ.setdefault("DATABASE_URL", "sqlite:///" + os.path.join(_DB_DIR, "t.db"))
os.environ.setdefault("SECRET_KEY", "test")

try:
    _cwd = os.getcwd()
    os.chdir(ROOT)
    import app as fpapp                       # noqa: E402
    import actuals                            # noqa: E402
    from models import db, User, ProjectSheet, DocUpload   # noqa: E402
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

SRC = "/250519_FPCL_CLIBURN 25/01_ADMIN/PROCESSED DOCUMENTS/RECEIPTS"
NAMES = ["250601_Uber_23.10.pdf", "250602_Lyft_11.00.jpg", "250603_Hotel_410.00.pdf",
         "250604_Gas_45.67.png", "250605_Parking_20.00.pdf", "already here.pdf",
         "notes.txt", ".DS_Store"]
S = {}
INGESTED = []
MATCH = {}


def _entry(nm):
    path = f"{SRC}/{nm}"
    return NS(name=nm, size=100, content_hash="h-" + nm, path_display=path, path_lower=path.lower())


class _FakeDbx:
    def files_list_folder(self, root, recursive=False):
        assert root.endswith("RECEIPTS")
        return NS(entries=[_entry(n) for n in NAMES], has_more=False, cursor=None)

    def files_download(self, path):
        return NS(), NS(content=b"bytes of " + path.encode())


def _fake_ingest(pid, project, filename, content_type, data, uploader=None, owner_payee=None):
    INGESTED.append(filename)
    if "Lyft" in filename:
        return {"status": "duplicate", "upload_id": None}, 200
    return {"status": "ok", "upload_id": len(INGESTED)}, 201


def _fake_match(pid, days=actuals.MATCH_LOOKBACK_DAYS):
    MATCH.update(pid=pid, days=days)
    return {"suggestions": 3, "cleared": 0, "inspected": 0, "qbo_unmatched": 5,
            "doc_open": 4, "suggested": 3, "scanned": 5}


@pytest.fixture(scope="module")
def ctx(request):
    app = fpapp.app
    app.config["TESTING"] = True
    saved = (fpapp._dbx_client, fpapp._ingest_document_bytes, actuals.refresh_match_suggestions)
    fpapp._dbx_client = lambda: _FakeDbx()
    fpapp._ingest_document_bytes = _fake_ingest
    actuals.refresh_match_suggestions = _fake_match
    with app.app_context():
        db.create_all()
        def _u(email, role):
            u = User.query.filter_by(email=email).first()
            if not u:
                u = User(email=email, name=email.split("@")[0], role=role)
                db.session.add(u)
            u.role = role
            u.set_password("pw")
            db.session.flush()
            return u
        admin = _u("wrapimport-admin@thefp.tv", "super_admin")
        plain = _u("wrapimport-lp@thefp.tv", "line_producer")
        live = ProjectSheet(name="Cliburn live (import)", status="active", stage="awarded",
                            dropbox_folder="CB-2603_CLIBURN 26", start_date=date(2025, 5, 1))
        est = ProjectSheet(name="Estimate (import)", status="active", stage="estimate")
        db.session.add_all([live, est])
        db.session.flush()
        db.session.add(DocUpload(project_id=live.id, uploader_id=admin.id, r2_key="k-import-1",
                                 original_filename="Already Here.pdf", status="done"))
        db.session.commit()
        S.update(admin=admin.id, plain=plain.id, live=live.id, est=est.id)
    c = app.test_client()
    yield {"app": app, "client": c}
    fpapp._dbx_client, fpapp._ingest_document_bytes, actuals.refresh_match_suggestions = saved


def _login(c, uid):
    with c.session_transaction() as s:
        s["_user_id"] = str(uid)
        s["_fresh"] = True
        s["_csrf"] = "t"


def _post(c, path, body):
    return c.post(path, json=body, headers={"X-CSRFToken": "t"})


def test_page_and_preview(ctx):
    c = ctx["client"]
    _login(c, S["admin"])
    assert c.get(f"/admin/actuals/receipt-import?project={S['live']}").status_code == 200
    r = _post(c, "/admin/actuals/receipt-import/preview.json",
              {"pid": S["live"], "source_path": SRC})
    j = r.get_json()
    assert r.status_code == 200, j
    assert j["files"] == 6 and j["already_here"] == 1 and j["to_import"] == 5
    assert j["skipped"] == {"not a receipt type": 1}
    assert INGESTED == []                                   # preview writes nothing


def test_run_in_batches_until_done(ctx):
    c = ctx["client"]
    _login(c, S["admin"])
    after, rounds, statuses = "", 0, []
    while True:
        r = _post(c, "/admin/actuals/receipt-import/run.json",
                  {"pid": S["live"], "source_path": SRC, "limit": 2, "after": after})
        j = r.get_json()
        assert r.status_code == 200, j
        statuses += [d["status"] for d in j["done"]]
        after, rounds = j["after"], rounds + 1
        if j["finished"]:
            break
        assert rounds < 5
    assert rounds == 3
    # Path order, each file once — the duplicate (Lyft) is not retried.
    assert INGESTED == ["250601_Uber_23.10.pdf", "250602_Lyft_11.00.jpg", "250603_Hotel_410.00.pdf",
                        "250604_Gas_45.67.png", "250605_Parking_20.00.pdf"]
    assert statuses.count("duplicate") == 1 and statuses.count("ok") == 4


def test_match_reaches_project_start(ctx):
    c = ctx["client"]
    _login(c, S["admin"])
    r = _post(c, "/admin/actuals/receipt-import/match.json", {"pid": S["live"]})
    j = r.get_json()
    assert r.status_code == 200, j
    assert MATCH["pid"] == S["live"]
    assert MATCH["days"] >= (date.today() - date(2025, 5, 1)).days
    assert j["suggestions"] == 3 and "Suggested only" in j["note"]


def test_estimate_and_non_admin_refused(ctx):
    c = ctx["client"]
    _login(c, S["admin"])
    r = _post(c, "/admin/actuals/receipt-import/preview.json", {"pid": S["est"], "source_path": SRC})
    assert r.status_code == 409
    _login(c, S["plain"])
    r = _post(c, "/admin/actuals/receipt-import/run.json", {"pid": S["live"], "source_path": SRC})
    assert r.status_code == 403

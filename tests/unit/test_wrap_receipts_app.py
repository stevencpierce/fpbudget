"""Receipt upload fixes (Cliburn 2025 wrap, 2026-12-04), on sqlite with the
Flask test client.

  1. the filename is a prior for the date (_date_in_name) — ISO dates and
     the office's leading YYMMDD / YYYYMMDD; phone photo names give nothing
  2. /upload?pid= opens on that project (it used to open on the last-used
     one, General Operations) and ignores a project the person can't see
  3. the offline banner is hidden unless the browser says it is offline
     (it had no CSS rule and always showed)
  4. the queue uploads several at a time, warns before leaving, and says
     when it is done

Run: python -m pytest tests/unit/test_wrap_receipts_app.py -q --confcutdir=tests/unit -o addopts=""
"""
import os
import re
import sys
import tempfile
from datetime import date

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, ROOT)

_DB_DIR = tempfile.mkdtemp(prefix="fpb-wraprcpt-")
_PRESET = os.environ.get("DATABASE_URL", "")
if _PRESET and not _PRESET.startswith("sqlite:"):
    pytest.skip("DATABASE_URL is not sqlite; refusing to boot", allow_module_level=True)
os.environ.setdefault("DATABASE_URL", "sqlite:///" + os.path.join(_DB_DIR, "t.db"))
os.environ.setdefault("SECRET_KEY", "test")

try:
    _cwd = os.getcwd()
    os.chdir(ROOT)
    import app as fpapp                       # noqa: E402
    from models import db, User, ProjectSheet, ProjectAccess   # noqa: E402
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


@pytest.fixture(scope="module")
def ctx():
    app = fpapp.app
    app.config["TESTING"] = True
    with app.app_context():
        db.create_all()
        u = User.query.filter_by(email="wraprcpt-editor@thefp.tv").first()
        if not u:
            u = User(email="wraprcpt-editor@thefp.tv", name="editor", role="line_producer")
            db.session.add(u)
        u.set_password("pw")
        db.session.flush()
        ps = []
        for name in ("AAA General Ops (rcpt)", "Cliburn 25 (rcpt)"):
            p = ProjectSheet(name=name, status="active", stage="awarded")
            db.session.add(p)
            db.session.flush()
            db.session.add(ProjectAccess(project_id=p.id, user_id=u.id, role="editor"))
            ps.append(p)
        hidden = ProjectSheet(name="Not mine (rcpt)", status="active", stage="awarded")
        db.session.add(hidden)
        db.session.commit()
        S.update(uid=u.id, ops=ps[0].id, cliburn=ps[1].id, hidden=hidden.id)
    c = app.test_client()
    with c.session_transaction() as s:
        s["_user_id"] = str(S["uid"])
        s["_fresh"] = True
    return {"app": app, "client": c}


def test_date_in_name():
    f = fpapp._date_in_name
    assert f("250612_Uber_23.10.pdf") == date(2025, 6, 12)
    assert f("2025-06-12_RECEIPT_HomeDepot_45.67.jpg") == date(2025, 6, 12)
    assert f("20250612 Lyft.pdf") == date(2025, 6, 12)
    assert f("Receipt 2026.05.14.pdf") == date(2026, 5, 14)
    assert f("/RECEIPTS/250612_Uber.pdf") == date(2025, 6, 12)
    for nm in ("IMG_1234.jpg", "991399_x.pdf", "123456789.pdf", "", None):
        assert f(nm) is None, nm
    # The amount half of the prior is the existing _amounts_in_name rule.
    assert max(fpapp._amounts_in_name("250612_Uber_23.10.pdf")) == 2310


def _selected(html):
    m = re.search(r'<option value="(\d+)" selected>', html)
    return int(m.group(1)) if m else None


def test_upload_opens_on_the_linked_project(ctx):
    r = ctx["client"].get(f"/upload?pid={S['cliburn']}")
    assert r.status_code == 200
    html = r.get_data(as_text=True)
    assert _selected(html) == S["cliburn"]
    # A link wins over the last-used project remembered in the browser.
    assert "if (!true && last" in html


def test_upload_ignores_a_project_not_in_the_list(ctx):
    html = ctx["client"].get(f"/upload?pid={S['hidden']}").get_data(as_text=True)
    assert _selected(html) is None
    assert "if (!false && last" in html


def test_offline_banner_hidden_by_default(ctx):
    html = ctx["client"].get("/upload").get_data(as_text=True)
    assert re.search(r"\.offline-banner \{ display: none;", html)
    assert ".offline-banner.visible { display: flex; }" in html


def test_queue_runs_in_parallel_and_reports(ctx):
    html = ctx["client"].get("/upload").get_data(as_text=True)
    assert "const UPLOAD_CONCURRENCY = 3;" in html
    assert "addEventListener('beforeunload'" in html
    assert 'id="uploadSummary"' in html and "Upload finished: " in html
    # Each queued file keeps the project it was added under.
    assert "pid = item.pid || pid;" in html and "pid: rec.projectId || null," in html

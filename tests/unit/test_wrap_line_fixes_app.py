"""Budget line fixes from the Cliburn 2025 wrap (2026-12-04), end to end on
sqlite with the Flask test client.

  1. a line note longer than 300 characters saves and reads back whole
     (Postgres returned 500 on VARCHAR(300); the column is TEXT since
     alembic 0032 — sqlite ignores lengths, so the type is pinned too)
  2. /line/insert copies the reference line by default (a row added in a
     labor block is labor, with its fringe) …
  3. … but honors is_labor / fringe_type / description sent with the insert,
     so a non-labor row needs no second save

Run: python -m pytest tests/unit/test_wrap_line_fixes_app.py -q --confcutdir=tests/unit -o addopts=""
"""
import json
import os
import sys
import tempfile

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, ROOT)

_DB_DIR = tempfile.mkdtemp(prefix="fpb-wrapline-")
_PRESET = os.environ.get("DATABASE_URL", "")
if _PRESET and not _PRESET.startswith("sqlite:"):
    pytest.skip("DATABASE_URL is not sqlite; refusing to boot", allow_module_level=True)
os.environ.setdefault("DATABASE_URL", "sqlite:///" + os.path.join(_DB_DIR, "t.db"))
os.environ.setdefault("SECRET_KEY", "test")

try:
    _cwd = os.getcwd()
    os.chdir(ROOT)
    import app as fpapp                       # noqa: E402
    from models import db, User, ProjectSheet, ProjectAccess, Budget, BudgetLine   # noqa: E402
    import sqlalchemy as sa                   # noqa: E402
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
        u = User.query.filter_by(email="wrapline-owner@thefp.tv").first()
        if not u:
            u = User(email="wrapline-owner@thefp.tv", name="owner", role="line_producer")
            db.session.add(u)
        u.set_password("pw")
        db.session.flush()
        p = ProjectSheet(name="Wrap line fixes", status="active")
        db.session.add(p)
        db.session.flush()
        db.session.add(ProjectAccess(project_id=p.id, user_id=u.id, role="owner"))
        b = Budget(project_id=p.id, name="WL Working", budget_mode="working",
                   version_status="current", version_number=1)
        db.session.add(b)
        db.session.flush()
        labor = BudgetLine(budget_id=b.id, account_code=2001, account_name="Production Staff",
                           description="Producer", is_labor=True, fringe_type="E",
                           quantity=1, days=1, rate=500, rate_type="flat_day", sort_order=0)
        db.session.add(labor)
        db.session.commit()
        S.update(uid=u.id, pid=p.id, bid=b.id, labor=labor.id)
    c = app.test_client()
    with c.session_transaction() as s:
        s["_user_id"] = str(S["uid"])
        s["_fresh"] = True
        s["_csrf"] = "t"
    return {"app": app, "client": c}


def _post(c, path, body):
    return c.post(f"/projects/{S['pid']}/budget/{S['bid']}{path}",
                  data=json.dumps(body), content_type="application/json",
                  headers={"X-CSRFToken": "t"})


def test_note_column_is_text():
    assert isinstance(BudgetLine.__table__.c.note.type, sa.Text)


def test_long_note_saves_whole(ctx):
    note = "Wrap note: " + "x" * 700
    r = _post(ctx["client"], "/line", {"id": S["labor"], "note": note})
    assert r.status_code == 200, r.data
    with ctx["app"].app_context():
        assert db.session.get(BudgetLine, S["labor"]).note == note


def test_insert_copies_reference_by_default(ctx):
    r = _post(ctx["client"], "/line/insert", {"reference_id": S["labor"]})
    assert r.status_code == 200, r.data
    with ctx["app"].app_context():
        ln = db.session.get(BudgetLine, r.get_json()["id"])
        assert ln.is_labor is True and ln.fringe_type == "E" and ln.description == ""


def test_insert_honors_sent_fields(ctx):
    r = _post(ctx["client"], "/line/insert",
              {"reference_id": S["labor"], "is_labor": False, "fringe_type": "E",
               "description": "Parking"})
    assert r.status_code == 200, r.data
    with ctx["app"].app_context():
        ln = db.session.get(BudgetLine, r.get_json()["id"])
        # Non-labor never carries a fringe, whatever was sent.
        assert ln.is_labor is False and ln.fringe_type == "N"
        assert ln.description == "Parking"


def test_create_without_account_name(ctx):
    """POST /line with only account_code used to 500 on the NOT NULL
    account_name (2026-12-17, ERR-97BB30D9). It now takes the COA name."""
    r = _post(ctx["client"], "/line", {"account_code": 1100,
              "description": "Development Producer B", "is_labor": True,
              "fringe_type": "L", "quantity": 1, "days": 8, "rate": 900,
              "rate_type": "flat_day"})
    assert r.status_code == 200, r.data
    with ctx["app"].app_context():
        ln = db.session.get(BudgetLine, r.get_json()["id"])
        assert ln.account_name == "Development Labor"


def test_create_takes_sibling_account_name(ctx):
    r = _post(ctx["client"], "/line", {"account_code": 2001, "description": "PM"})
    assert r.status_code == 200, r.data
    with ctx["app"].app_context():
        assert db.session.get(BudgetLine, r.get_json()["id"]).account_name == "Production Staff"

"""Folder renamed to code + shorthand at Award — NEW projects only
(Cliburn 2025 wrap, 2026-12-04), end to end on sqlite with a fake Dropbox.

  1. project_codes.award_folder_name / folder_shorthand: "CL-313_CLIBURN 26"
  2. Award on Project setup renames a flagged project's folder (the
     person's shorthand), clears the flag, and stored paths follow
  3. an older project (no flag) is Awarded without touching its folder
  4. the automatic Award (first Working budget) renames after the request
  5. a failed move leaves the flag set so Project setup offers it again

Run: python -m pytest tests/unit/test_wrap_folder_award_app.py -q --confcutdir=tests/unit -o addopts=""
"""
import os
import sys
import tempfile
from datetime import date
from types import SimpleNamespace as NS

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, ROOT)

_DB_DIR = tempfile.mkdtemp(prefix="fpb-wrapfolder-")
_PRESET = os.environ.get("DATABASE_URL", "")
if _PRESET and not _PRESET.startswith("sqlite:"):
    pytest.skip("DATABASE_URL is not sqlite; refusing to boot", allow_module_level=True)
os.environ.setdefault("DATABASE_URL", "sqlite:///" + os.path.join(_DB_DIR, "t.db"))
os.environ.setdefault("SECRET_KEY", "test")

try:
    _cwd = os.getcwd()
    os.chdir(ROOT)
    import app as fpapp                       # noqa: E402
    import project_codes as pc                # noqa: E402
    from models import db, User, ProjectSheet, ProjectAccess, Budget   # noqa: E402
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
MOVES = []


class _FakeDbx:
    fail = False

    def files_move_v2(self, src, dest, autorename=False):
        if _FakeDbx.fail:
            raise RuntimeError("dropbox down")
        MOVES.append((src, dest))
        return NS(metadata=NS(path_display=dest))


def _project(name, uid, initials, flag, slug):
    p = ProjectSheet(name=name, status="active", stage="estimate", client_name="Wrap Folder Co",
                     client_initials=initials, start_date=date(2026, 9, 1),
                     dropbox_folder=slug, folder_at_award=flag)
    db.session.add(p)
    db.session.flush()
    db.session.add(ProjectAccess(project_id=p.id, user_id=uid, role="owner"))
    return p


@pytest.fixture(scope="module")
def ctx():
    app = fpapp.app
    app.config["TESTING"] = True
    real = fpapp._dbx_client
    fpapp._dbx_client = lambda: _FakeDbx()
    with app.app_context():
        db.create_all()
        u = User.query.filter_by(email="wrapfolder-owner@thefp.tv").first()
        if not u:
            u = User(email="wrapfolder-owner@thefp.tv", name="owner", role="line_producer")
            db.session.add(u)
        u.set_password("pw")
        db.session.flush()
        new = _project("Cliburn 26", u.id, "QF", True, "2026-12_WrapFolderCo_Cliburn26")
        old = _project("Old Show", u.id, "QG", None, "2025-05_WrapFolderCo_OldShow")
        auto = _project("Auto Show", u.id, "QH", True, "2026-12_WrapFolderCo_AutoShow")
        flaky = _project("Flaky Show", u.id, "QJ", True, "2026-12_WrapFolderCo_FlakyShow")
        db.session.commit()
        S.update(uid=u.id, new=new.id, old=old.id, auto=auto.id, flaky=flaky.id)
    c = app.test_client()
    with c.session_transaction() as s:
        s["_user_id"] = str(S["uid"])
        s["_fresh"] = True
        s["_csrf"] = "t"
    yield {"app": app, "client": c}
    fpapp._dbx_client = real


def _award(c, pid, initials, **extra):
    data = {"csrf_token": "t", "initials": initials, "start_date": "2026-09-01"}
    data.update(extra)
    return c.post(f"/projects/{pid}/setup/award", data=data, headers={"X-CSRFToken": "t"})


def test_name_rule():
    assert pc.folder_shorthand("Cliburn 26") == "CLIBURN 26"
    assert pc.award_folder_name("CL-313", "Van Cliburn: 26 / W?") == "CL-313_VAN CLIBURN 26 W"
    assert pc.award_folder_name("CL-313", "") == "CL-313"
    assert pc.award_folder_name(None, "x") is None


def test_award_renames_new_project_folder(ctx):
    MOVES.clear()
    r = _award(ctx["client"], S["new"], "QF", folder_name="cliburn 26")
    assert r.status_code in (302, 303)
    with ctx["app"].app_context():
        p = db.session.get(ProjectSheet, S["new"])
        assert p.project_code == f"QF-{S['new']}"
        assert p.dropbox_folder == f"QF-{S['new']}_CLIBURN 26"
        assert not p.folder_at_award and p.dropbox_root is None
    assert len(MOVES) == 1 and MOVES[0][1].endswith(f"/QF-{S['new']}_CLIBURN 26")


def test_award_leaves_older_project_folder(ctx):
    MOVES.clear()
    r = _award(ctx["client"], S["old"], "QG")
    assert r.status_code in (302, 303)
    with ctx["app"].app_context():
        p = db.session.get(ProjectSheet, S["old"])
        assert p.project_code == f"QG-{S['old']}"
        assert p.dropbox_folder == "2025-05_WrapFolderCo_OldShow"
    assert MOVES == []


def test_automatic_award_renames_after_request(ctx):
    MOVES.clear()
    with ctx["app"].app_context():
        db.session.add(Budget(project_id=S["auto"], name="Auto W", budget_mode="working",
                              version_status="current", version_number=1))
        db.session.commit()                     # flush hook awards + notes the project
        assert S["auto"] in db.session.info.get("fp_awarded_pids", set())
        fpapp._award_folder_after_request("resp")
        p = db.session.get(ProjectSheet, S["auto"])
        assert p.project_code == f"QH-{S['auto']}"
        assert p.dropbox_folder == f"QH-{S['auto']}_AUTO SHOW" and not p.folder_at_award
    assert len(MOVES) == 1


def test_failed_move_keeps_flag_and_setup_offers_retry(ctx):
    _FakeDbx.fail = True
    try:
        r = _award(ctx["client"], S["flaky"], "QJ")
        assert r.status_code in (302, 303)
    finally:
        _FakeDbx.fail = False
    with ctx["app"].app_context():
        p = db.session.get(ProjectSheet, S["flaky"])
        assert p.project_code == f"QJ-{S['flaky']}"             # the Award stands
        assert p.folder_at_award and p.dropbox_folder == "2026-12_WrapFolderCo_FlakyShow"
    page = ctx["client"].get(f"/projects/{S['flaky']}/setup")
    assert b'id="ps-folder"' in page.data
    r = ctx["client"].post(f"/projects/{S['flaky']}/setup/folder",
                           data={"csrf_token": "t", "folder_name": "Flaky"},
                           headers={"X-CSRFToken": "t"})
    assert r.status_code in (302, 303)
    with ctx["app"].app_context():
        p = db.session.get(ProjectSheet, S["flaky"])
        assert p.dropbox_folder == f"QJ-{S['flaky']}_FLAKY" and not p.folder_at_award

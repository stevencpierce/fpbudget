"""UI pass 2026-12-25: the shared rules in static/ui-kit.js / ui-kit.css and
the page fixes that go with them, checked at the source."""
import json
import pathlib
import re
import shutil
import subprocess

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[2]


def _t(p):
    return (ROOT / p).read_text()


def test_every_shell_loads_the_kit_after_csrf():
    for name in ("base", "docs_upload", "mobile_upload", "docs_dashboard"):
        s = _t(f"templates/{name}.html")
        assert s.index("csrf.js") < s.index("ui-kit.js"), name      # fetch wrappers stack in this order
        assert "ui-kit.css" in s, name


def test_a_greyed_out_button_says_why():
    for page in ("docs_upload", "mobile_upload", "admin_receipt_import"):
        s = _t(f"templates/{page}.html")
        for m in re.finditer(r"<button[^>]*\sdisabled[^>]*>[^<]*</button>", s):
            assert 'class="why"' in s[m.end():m.end() + 60], (page, m.group(0)[:80])


@pytest.mark.skipif(not shutil.which("node"), reason="node is needed to run the page script")
def test_errors_say_what_to_do_next():
    js = ("const L={};global.window={addEventListener(){},};"
          "global.document={addEventListener(){}};" + _t("static/ui-kit.js") +
          ";const e=window.FP.explain;console.log(JSON.stringify(["
          "'Save failed','Save failed: Failed to fetch','Error: HTTP 500','Save failed (HTTP 403)',"
          "'Settings save failed: undefined','This version is locked. Ask an admin to unlock it.',"
          "'Invoice total 500.00 must match'].map(e)))")
    out = json.loads(subprocess.run(["node", "-e", js], capture_output=True, text=True, check=True).stdout)
    assert out[0] == "Save failed. Try again. If it keeps happening, refresh the page."
    assert "connection" in out[1] and out[1].startswith("Save failed. ")
    assert "Wait a minute" in out[2]
    assert "editor access" in out[3]
    assert "undefined" not in out[4]
    assert out[5] == "This version is locked. Ask an admin to unlock it."    # already helpful: untouched
    assert out[6] == "Invoice total 500.00 must match"                        # an amount is not a status code

"""Engine audit, 2026-12-25: every screen, export and copy of a budget shows
the same line totals as the calc engine, on randomly built messy budgets
(schedules with half / hold / custom / kill days, typed overtime, weekly and
flat rates, loan-outs, legacy untagged days, discounts, per-line fee shares).
"""
import csv
import io
import os
import random
import tempfile
from datetime import date, timedelta
from types import SimpleNamespace as NS

import pytest

_db = os.environ.get("DATABASE_URL", "")
if _db and not _db.startswith("sqlite:"):
    pytest.skip("only runs on a throw-away sqlite file", allow_module_level=True)
if not _db:
    os.environ["DATABASE_URL"] = "sqlite:///" + os.path.join(tempfile.mkdtemp(prefix="eng-"), "e.db")
    os.environ.setdefault("RUN_BOOT_TASKS", "1")
    os.environ.setdefault("SECRET_KEY", "test")

try:
    import app as A
    from models import (db, Budget, BudgetLine, PayrollProfile, ProjectAccess, ProjectSheet,
                        ScheduleDay, User)
    import budget_calc as BC
    import external_export as X
except Exception as e:                                  # pragma: no cover
    pytest.skip(f"app.py not importable here: {e}", allow_module_level=True)

MON = date(2026, 3, 2)
H = {"X-CSRFToken": "t"}


@pytest.fixture()
def ctx():
    A.app.config["TESTING"] = True
    with A.app.app_context():
        db.create_all()
        u = User.query.filter_by(email="engine@x.tv").first()
        if u is None:
            u = User(email="engine@x.tv", name="Engine", role="super_admin", is_active=True, password_hash="x")
            db.session.add(u); db.session.commit()
        c = A.app.test_client()
        with c.session_transaction() as s:
            s["_user_id"] = str(u.id); s["_fresh"] = True; s["_csrf"] = "t"
        yield NS(c=c, u=u)
        db.session.rollback()


def _build(rng, mode="estimated", profile=True):
    p = ProjectSheet(name=f"Engine {rng.random()}", status="active", dropbox_folder=f"eng-{rng.random()}")
    db.session.add(p); db.session.flush()
    prof = PayrollProfile(name=f"P{rng.random()}", daily_st_hours=rng.choice([None, 8, 10]), daily_dt_hours=rng.choice([None, 12]),
                          weekly_st_hours=rng.choice([None, 40]), ot_multiplier=1.5, dt_multiplier=2.0,
                          seventh_day_rule=rng.choice([None, "ot_all"]), payroll_week_start=6)
    db.session.add(prof); db.session.flush()
    b = Budget(project_id=p.id, name="Engine", budget_mode=mode, version_number=1, version_status="current",
               payroll_profile_id=prof.id if profile else None, payroll_week_start=6,
               company_fee_pct=0.18, company_fee_dispersed=rng.random() < .5,
               workers_comp_pct=0.03, payroll_fee_pct=0.0175)
    db.session.add(b); db.session.flush()
    for i in range(12):
        sched = rng.random() < .7
        ln = BudgetLine(budget_id=b.id, account_code=rng.choice([2000, 2100]), account_name="Labor", is_labor=True,
                        description=f"Crew {i}", sort_order=i, quantity=1, days=rng.choice([1, 3, 5]), rate=rng.choice([550, 1000, 2400]),
                        rate_type=rng.choice(["day_8", "day_10", "day_12", "flat_day", "week"]), days_per_week=5,
                        est_ot=rng.choice([0, 0, 120]), fringe_type=rng.choice(["N", "E", "L", "S"]),
                        agent_pct=rng.choice([0, 0, .1]), use_schedule=sched,
                        fee_disperse_amount=rng.choice([None, None, 77]), discussion_note=rng.choice([None, "Ask client"]))
        db.session.add(ln); db.session.flush()
        if sched:
            for n in range(rng.randint(1, 10)):
                tag = mode if rng.random() < .7 else None        # some legacy days carry no mode
                db.session.add(ScheduleDay(
                    budget_id=b.id, budget_line_id=ln.id, crew_instance=1, date=MON + timedelta(days=n), schedule_mode=tag,
                    day_type=rng.choice(["work"] * 6 + ["travel", "half", "hold", "kill_fee", "off", "custom", "travel_unpaid"]),
                    rate_multiplier=rng.choice([1, .75]), est_ot_hours=rng.choice([0, 0, 0, 2])))
    for i in range(5):
        db.session.add(BudgetLine(budget_id=b.id, account_code=rng.choice([2600, 3400]), account_name="Gear", is_labor=False,
                                  description=f"Gear {i}", sort_order=50 + i, quantity=rng.choice([1, 3]), days=rng.choice([1, 2]),
                                  rate=rng.choice([99.99, 640]), agent_pct=rng.choice([0, .15]), use_schedule=False))
    db.session.commit()
    return p, b


def _engine(b):
    lines = BudgetLine.query.filter_by(budget_id=b.id).all()
    prof, pw = A._budget_payroll(b)
    db.session.refresh(b); db.session.expire(b, ["schedule_days"])
    ts = BC.calc_top_sheet(b, lines, BC.get_fringe_configs(db.session, b.project_id), {}, prof, pw)
    return lines, ts, {ln.id: ts["line_totals"][ln.id]["est_total"] for ln in lines}


@pytest.mark.parametrize("seed", range(12))
@pytest.mark.parametrize("mode", ["estimated", "working"])
def test_every_screen_and_export_agrees_with_the_engine(ctx, seed, mode):
    rng = random.Random(seed)
    p, b = _build(rng, mode, profile=seed % 4 != 3)
    base = f"/projects/{p.id}/budget/{b.id}"
    lines, ts, want = _engine(b)
    total = round(sum(want.values()), 2)

    live = ctx.c.get(f"{base}/live").get_json()
    got = live.get("lines") or live.get("line_results")
    assert {int(k): round(v["est_total"], 2) for k, v in got.items()} == pytest.approx(want)

    rows = list(csv.DictReader(io.StringIO(ctx.c.get(f"{base}/export.csv?type=working").get_data(as_text=True))))
    assert round(sum(float(r["total"]) for r in rows), 2) == pytest.approx(total, abs=.01)
    top = ctx.c.get(f"{base}/export.csv?type=topsheet").get_data(as_text=True).strip().splitlines()[-1].split(",")
    assert top[1] == "GRAND TOTAL" and float(top[2]) == pytest.approx(ts["grand_total_estimated"])

    assert round(sum(r["amount"] for r in X._build_rows(b, "mmb")), 2) == pytest.approx(total, abs=.01)

    for ln in [x for x in lines if x.is_labor]:
        d = ctx.c.get(f"{base}/line/{ln.id}/calc").get_json()
        res = ts["line_totals"][ln.id]
        assert d["total_cost"] == pytest.approx(want[ln.id])
        if d["rule"].startswith("P") and d["hours_per_day"] and "st_amount" in res:
            assert sum(w["st_cost"] for w in d["weeks"]) == pytest.approx(res["st_amount"], abs=.05)
            assert sum(w["ot_cost"] for w in d["weeks"]) == pytest.approx(res["ot_amount"], abs=.05)
            assert sum(w["dt_cost"] for w in d["weeks"]) == pytest.approx(res["dt_amount"], abs=.05)
        # Saving a field answers with the figure a reload will show.
        r = ctx.c.post(f"{base}/line", json={"id": ln.id, "note": "x"}, headers=H).get_json()
        assert r["est_total"] == pytest.approx(want[ln.id]), ln.rate_type

    panel = ctx.c.get(f"{base}/gantt/totals").get_json()["sections"]
    has_days = A._schedule_days_by_line(b)
    sched_sum = sum(ts["line_totals"][ln.id]["subtotal"] for ln in lines if ln.is_labor and ln.id in has_days and ln.use_schedule)
    assert sum(s["total"] for s in panel) == pytest.approx(sched_sum, abs=.05)

    aud = ctx.c.get(f"{base}/audit.json").get_json()["summary"]
    assert aud["status"] == "PASS", (aud["error_counts"], aud["section_errors"], aud["grand"], [(l["description"], l["rate_type"], [c for c in l["checks"] if not c["pass"]]) for l in ctx.c.get(f"{base}/audit.json").get_json()["lines"] if not l["ok"]])


@pytest.mark.parametrize("seed", range(6))
def test_a_new_working_starts_at_the_same_total(ctx, seed):
    p, b = _build(random.Random(100 + seed), "estimated")
    _, ts, want = _engine(b)
    nb = A._create_budget_from_source(p.id, b, "Working", "working", version_number=1)
    db.session.commit()
    lines2, ts2, got = _engine(nb)
    # Compare what a person built; the copy may add its own computed lines.
    assert sorted(round(v, 2) for v in got.values() if v) == sorted(round(v, 2) for v in want.values() if v)
    assert ts2["grand_total_estimated"] == pytest.approx(ts["grand_total_estimated"])
    src = {ln.id: ln for ln in BudgetLine.query.filter_by(budget_id=b.id)}
    for ln in lines2:
        if ln.source_line_id:
            assert ln.discussion_note == src[ln.source_line_id].discussion_note
            assert ln.fee_disperse_amount == src[ln.source_line_id].fee_disperse_amount


def test_pulled_lines_keep_their_amount_and_never_bring_computed_ones(ctx):
    p, b = _build(random.Random(7), "estimated")
    db.session.add(BudgetLine(budget_id=b.id, account_code=6500, account_name="Administrative", is_labor=False,
                              description="Payroll Fringes", line_tag="fringe_rollup", fringe_for_section=2000,
                              estimated_total=5000, quantity=None, days=None, rate=0, sort_order=1, use_schedule=False))
    dest = Budget(project_id=p.id, name="Dest", budget_mode="estimated", version_number=2, version_status="current",
                  payroll_profile_id=b.payroll_profile_id, payroll_week_start=6)
    db.session.add(dest); db.session.commit()
    lines, _, want = _engine(b)
    r = ctx.c.post(f"/projects/{p.id}/budget/{dest.id}/pull-lines", headers=H,
                   json={"src": b.id, "src_bid": b.id, "ids": [x.id for x in lines], "line_ids": [x.id for x in lines]})
    assert r.status_code == 200, r.get_data(as_text=True)[:200]
    new, _, got = _engine(dest)
    assert not [x for x in new if x.source_line_id and x.line_tag in BC.COMPUTED_LINE_TAGS]
    assert len([x for x in new if x.source_line_id]) == len(lines) - 1
    for x in new:
        if x.source_line_id:
            assert got[x.id] == pytest.approx(want[x.source_line_id], abs=.02), (x.description, x.rate_type)


def test_a_cleared_quantity_stores_zero(ctx):
    p, b = _build(random.Random(3))
    ln = BudgetLine.query.filter_by(budget_id=b.id, is_labor=False).first()
    r = ctx.c.post(f"/projects/{p.id}/budget/{b.id}/line", json={"id": ln.id, "quantity": 0}, headers=H).get_json()
    db.session.refresh(ln)
    assert r["est_total"] == 0 and float(ln.estimated_total) == 0

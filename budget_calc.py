"""
FPBudget Calculation Engine
Handles labor rate / OT / fringe / company fee calculations.
"""

from decimal import Decimal

# ── COA sections (used for Top Sheet grouping) ────────────────────────────────

# FP_COA_SECTIONS — Movie Magic / ShowBiz-aligned chart of accounts.
# Account numbers are IMMUTABLE once set. Future additions may only assign new
# codes; existing codes cannot be renumbered again without a full migration.
# The 2026-04-renumber migration (see app.py) replaced an older 100-20500
# scheme with this structure. Legacy → new mapping is in COA_LEGACY_MAPPING.
FP_COA_SECTIONS = [
    (1000,  "Development Rights & Story"),
    (1100,  "Development Labor"),
    (2000,  "Production Staff"),
    (2100,  "Talent"),
    (2200,  "Casting"),
    (2300,  "Rehearsal"),
    (2600,  "Camera Equipment"),
    (2700,  "Grip & Electric Equipment"),
    (2800,  "Sound Equipment"),
    (2900,  "Control Room Equipment"),
    (3000,  "Art & Sets Costs"),
    (3100,  "Hair & Makeup Costs"),
    (3200,  "Wardrobe Costs"),
    (3300,  "Locations"),
    (3400,  "Transportation"),
    (3500,  "Travel"),
    (3600,  "Shipping"),
    (3700,  "Production Meals & Craft Services"),
    (3800,  "Sanitation"),
    (4000,  "Post-Production Staff"),
    (4500,  "Post-Production Equipment"),
    (4600,  "Post-Production Facilities"),
    (4700,  "Post-Production Services"),
    (4800,  "Music & Composition"),
    (4900,  "Title Sequence"),
    (5000,  "Processing & Lab"),
    (6000,  "Insurance"),
    (6100,  "Licensing"),
    (6200,  "Distribution"),
    (6300,  "Marketing & EPK"),
    (6400,  "Software & Digital Tools"),
    (6500,  "Administrative"),
    (6600,  "Residuals"),
    (6700,  "Miscellaneous"),
    (6800,  "Production Company Fee"),
]

# Convenience dict: new_code → new_name.
FP_COA_NAMES = dict(FP_COA_SECTIONS)

# ── Budget-mode labels — the ONE table (Cleanup D, 2026-11-02) ───────────────
# budget.html, callsheet.html and gantt.html used to each `{% set MODE_META %}`
# their own copy (gantt's lacked a key, callsheet's kept 'actual') and
# routes/api_v1.py had a fourth label dict. app.inject_globals serves this one
# to every template; mode_label() is what the API returns.
MODE_META = {
    'estimated': {'label': 'ESTIMATED', 'short': 'Est',  'title': 'Estimated',
                  'desc': 'Baseline — revise only when scope changes',
                  'cls': 'mode-estimated'},
    'working':   {'label': 'WORKING',   'short': 'Work', 'title': 'Working',
                  'desc': 'Current forecast — your live evolving projection',
                  'cls': 'mode-working'},
}
# Legacy budget_mode values still found on old rows, for the API's label only.
MODE_LEGACY_TITLES = {'schedule': 'Working', 'hybrid': 'Hybrid', 'actual': 'Actual'}


def mode_meta(mode):
    """The MODE_META row for a budget_mode; unknown / NULL modes read as
    Estimated (the templates' `MODE_META.get(mode, MODE_META['estimated'])`)."""
    return MODE_META.get(mode, MODE_META['estimated'])


def mode_label(mode, is_actual=False):
    """Title-case label for the API: 'Estimated' / 'Working'; an is_actual
    budget is 'Actual'; a legacy value falls back to its own spelling."""
    if is_actual:
        return 'Actual'
    row = MODE_META.get(mode)
    if row:
        return row['title']
    return MODE_LEGACY_TITLES.get(mode, mode)

# ── COA legacy mapping (2026-04 renumber) ─────────────────────────────────────
# old_code → new_code. Used by the boot-time migration to rewrite every
# budget_line / budget_template_line / catalog_item / users.dept_code row.
# Two merges land two old codes into one new code:
#   100+9000 → 3300 (Locations)
#   16000+17000 → 6300 (Marketing & EPK)
# (Old 4500 Hair & Makeup and old 5000 Wardrobe stay separate: 4500→3100,
#  5000→3200. This was revised from the original merge-into-3100 plan.)
COA_LEGACY_MAPPING = {
    100:   3300,   # Pre-Production Locations → Locations (merge)
    600:   2000,   # Above the Line → Production Staff (ATL rolls into prod staff per spec)
    700:   2100,   # Talent
    800:   2300,   # Rehearsal
    900:   2200,   # Casting
    1000:  2000,   # Production Staff (kept bucket, new code) — merges with old 600
    1200:  4000,   # Post-Production Staff
    2000:  2600,   # Camera Equipment
    3000:  2700,   # Grip & Electric → Grip & Electric Equipment
    3100:  5000,   # Processing → Processing & Lab
    3200:  2900,   # Control Room → Control Room Equipment
    3300:  2800,   # Sound → Sound Equipment
    4000:  3000,   # Art → Art & Sets Costs
    4500:  3100,   # Hair & Makeup → Hair & Makeup Costs
    5000:  3200,   # Wardrobe → Wardrobe Costs
    6000:  3400,   # Transportation
    7000:  3500,   # Travel
    7500:  3600,   # Shipping
    8000:  3700,   # Production Meals / Craft Services → Production Meals & Craft Services
    8500:  3800,   # Sanitation
    9000:  3300,   # Location → Locations (merge with old 100)
    11000: 4500,   # Post-Production Equipment
    11500: 4600,   # Post-Production Locations → Post-Production Facilities
    11600: 4700,   # Post-Production Services
    12000: 6100,   # Licensing
    12500: 4800,   # Composition & Mastering → Music & Composition
    13000: 6200,   # Distribution
    13200: 6400,   # Software & Office Supplies → Software & Digital Tools
    14000: 6000,   # Insurance
    15000: 6500,   # Administrative
    16000: 6300,   # Marketing → Marketing & EPK (merge with old 17000)
    17000: 6300,   # EPK / Behind the Scenes → Marketing & EPK (merge with old 16000)
    18000: 4900,   # Title Sequence
    19000: 6600,   # Residuals
    20000: 6700,   # Misc → Miscellaneous
    20500: 6800,   # Production Company Fee
}

# ── Default fringe rates (seeded on startup) ─────────────────────────────────

FP_FRINGE_DEFAULTS = [
    # (fringe_type, label,          rate,   is_flat, flat_amount, ot_applies)
    ("E", "Exempt",         0.0000, False, None,  False),  # Exempt: no OT calculated
    ("N", "Non Union",      0.1937, False, None,  True),
    ("L", "Loan Out",       0.0000, True,  18.00, True),   # $18 flat per person per day
    ("U", "Union Generic",  0.3800, False, None,  True),
    ("S", "SAG",            0.4420, False, None,  True),
    ("I", "IATSE",          0.3800, False, None,  True),
    ("D", "DGA",            0.1595, False, None,  True),
]

# ── Payroll profiles (seeded on startup) ──────────────────────────────────────
# (name, description, daily_st, daily_dt, ot_mult, dt_mult, weekly_st, weekly_ot_mult, seventh_day, week_start, sort)
SYSTEM_PAYROLL_PROFILES = [
    ("Flat Rate / No OT",                "Flat day rate — no overtime calculation",
     None,  None, 1.5, 2.0, None, 1.5, None,      0, 0),
    ("Federal 40-Hour (FLSA)",           "OT after 40 hrs/week only (Federal)",
     None,  None, 1.5, 2.0, 40.0, 1.5, None,      0, 1),
    ("Commercial 8hr Day",               "OT after 8 hrs/day, DT after 12 hrs/day",
     8.0,  12.0,  1.5, 2.0, None, 1.5, None,      0, 2),
    ("Commercial 10hr Day",              "OT after 10 hrs/day, DT after 12 hrs/day",
     10.0, 12.0,  1.5, 2.0, None, 1.5, None,      0, 3),
    ("New York 40-Hour",                 "OT after 40 hrs/week (New York State)",
     None,  None, 1.5, 2.0, 40.0, 1.5, None,      0, 4),
    ("California 8/40",                  "OT after 8 hrs/day AND 40 hrs/week, DT after 12 hrs/day, 7th day all OT",
     8.0,  12.0,  1.5, 2.0, 40.0, 1.5, "ot_all",  0, 5),
    ("California 10/40 (Entertainment)", "OT after 10 hrs/day AND 40 hrs/week, DT after 14 hrs/day, 7th day all OT",
     10.0, 14.0,  1.5, 2.0, 40.0, 1.5, "ot_all",  0, 6),
]

# Hours per standard day by rate_type (None = flat rate, no hourly breakdown)
RATE_TYPE_HOURS = {
    'day_8':        8.0,
    'day_10':      10.0,
    'day_12':      12.0,
    'flat_day':    None,
    'flat_project': None,
    'hourly':       1.0,
    'custom':       None,
    'week':         None,   # weekly flat rate — no hourly OT; schedule drives week count
}

# ── Day type multipliers ──────────────────────────────────────────────────────

DAY_TYPE_MULTIPLIERS = {
    "work":           1.0,
    "travel":         1.0,
    # Travel variants per user 2026-04-28:
    #   travel_half   = ½ pay (contractual half-day travel, common on
    #                   long-distance shoots)
    #   travel_unpaid = 0 pay but still on payroll for travel logistics
    #                   (e.g. crew flying themselves; appears on call
    #                   sheet, gets per-diem / hotel / flight flags
    #                   like any other travel day, just no wage).
    "travel_half":    0.5,
    "travel_unpaid":  0.0,
    "hold":           0.5,
    "half":           0.5,
    "off":            0.0,
    "kill_fee":       0.2,
    "custom":         1.0,   # uses rate_multiplier column directly
}


# ── Role group classification (for travel budget linking) ─────────────────────

# New COA: Talent = 2100; ATL roles now live inside Production Staff (2000).
# Travel role-group classifier now relies on free-text description / role tags
# for the ATL signal (see app.py helpers), since 2000 holds all crew + ATL.
_ROLE_GROUP_CODES = {2100: "talent"}

def get_role_group(account_code):
    """Map a COA code to a travel role group: 'talent' | 'atl' | 'crew'."""
    return _ROLE_GROUP_CODES.get(int(account_code or 0), "crew")


# ── Per-labor-line travel/per-diem mirror (added 2026-05-05 per user) ────
# For each labor line, walk its schedule days and compute the per-person
# share of every travel-flag-driven cost. Returns a dict keyed by
# labor_line_id with a list of mirror entries (kind, label, days, rate,
# amount, source_line_id). The Budget tab renders these as muted italic
# child rows under each labor person — read-only references that show
# "this is your share of the aggregate Travel section line." Source of
# truth stays in the aggregate Travel BudgetLine; these are display-only.
def compute_travel_mirror_per_line(budget, labor_lines, schedule_days, all_lines=None):
    """
    Return: {line_id: [{
       kind:        flag tag (e.g. 'per_diem_full', 'hotel_crew')
       label:       human-readable label
       days:        count of flagged days for this person
       rate:        per-day per-person rate (from aggregate line's unit_rate, fallback to SCHEDULE_LINE_DEFS)
       amount:      days * rate
       source_line_id: id of the aggregate Travel BudgetLine (link target for the user)
    }, ...]}

    Talent is routed to hotel_talent / per_diem_full / etc.; ATL → _atl;
    everyone else → _crew. Mirrors the role-group logic in
    sync_schedule_driven_lines so the per-person numbers reconcile with
    the aggregates.
    """
    import json as _json
    if not labor_lines or not schedule_days:
        return {}
    # Build a quick map: tag → {rate, source_line_id} from the aggregate
    # Travel/Meals lines that already exist on this budget (so per-line
    # mirrors use the user's edited rate, not just the default).
    rate_by_tag = {}
    src_id_by_tag = {}
    if all_lines:
        for ln in all_lines:
            if ln.line_tag and ln.line_tag in SCHEDULE_LINE_DEFS:
                # rate per unit: prefer the line's EDITED rate — that's what
                # the Travel section actually charges (sync's effective_rate
                # uses the same preference) — then unit_rate (creation
                # default), then the SCHEDULE_LINE_DEFS default. Was
                # unit_rate-first, which kept showing the stale creation
                # default after the user edited the aggregate's rate (GINTS
                # 2026 export: crew flights edited $400→$500, every mirror
                # row still said $400). 2026-07-22.
                _r = float(ln.rate or 0)
                if not _r and ln.unit_rate is not None:
                    _r = float(ln.unit_rate)
                if not _r:
                    _r = SCHEDULE_LINE_DEFS[ln.line_tag][3]
                rate_by_tag[ln.line_tag] = _r
                src_id_by_tag[ln.line_tag] = ln.id
    for tag, defs in SCHEDULE_LINE_DEFS.items():
        if tag not in rate_by_tag:
            rate_by_tag[tag] = defs[3]  # default unit_rate

    # Build labor_id → role_group lookup. Use the line's own role_group
    # override (Production Staff sub-grouping) if set; otherwise fall
    # back to COA-code mapping.
    role_for_line = {}
    for ln in labor_lines:
        rg = (ln.role_group or '').strip().lower()
        if rg in ('talent', 'atl', 'crew'):
            role_for_line[ln.id] = rg
        else:
            role_for_line[ln.id] = get_role_group(ln.account_code)

    # Day-flag aggregation per labor line. We walk each ScheduleDay,
    # parse cell_flags, and bump counters for each flag found.
    counts = {}  # {line_id: {tag: days_count}}
    flag_keys = ('working_meal', 'per_diem_full', 'per_diem_breakfast',
                 'per_diem_lunch', 'per_diem_dinner', 'hotel', 'flight',
                 'mileage')
    for sd in schedule_days:
        if sd.day_type == 'off':
            continue
        if sd.budget_line_id not in role_for_line:
            continue
        if not sd.cell_flags:
            continue
        try:
            flags = _json.loads(sd.cell_flags)
        except (ValueError, TypeError):
            continue
        # Apply legacy alias for old per_diem flag.
        if flags.get('per_diem') and not flags.get('per_diem_full'):
            flags['per_diem_full'] = True
        rg = role_for_line[sd.budget_line_id]
        line_bucket = counts.setdefault(sd.budget_line_id, {})
        for flag in flag_keys:
            if not flags.get(flag):
                continue
            # Map flag → SCHEDULE_LINE_DEFS tag based on role group.
            if flag == 'working_meal':
                tag = 'working_meal'
            elif flag.startswith('per_diem'):
                tag = flag  # per_diem_full / breakfast / lunch / dinner — same tag
            elif flag == 'hotel':
                tag = f'hotel_{rg}'
            elif flag == 'flight':
                tag = f'flight_{rg}'
            elif flag == 'mileage':
                tag = f'mileage_{rg}'
            else:
                continue
            line_bucket[tag] = line_bucket.get(tag, 0) + 1

    # Build the mirror entries.
    out = {}
    for line_id, bucket in counts.items():
        rows = []
        for tag, days in bucket.items():
            if days <= 0:
                continue
            rate = rate_by_tag.get(tag, 0)
            label = SCHEDULE_LINE_DEFS.get(tag, (None, None, tag, 0, 0))[2]
            rows.append({
                'kind':           tag,
                'label':          label,
                'days':           days,
                'rate':           rate,
                'amount':         round(days * rate, 2),
                'source_line_id': src_id_by_tag.get(tag),
            })
        # Sort by section sort order so mirror rows match the Travel section's order.
        rows.sort(key=lambda r: SCHEDULE_LINE_DEFS.get(r['kind'], (0, 0, 0, 0, 99))[4])
        if rows:
            out[line_id] = rows
    return out


# ── Schedule-driven auto-created line definitions ─────────────────────────────
# Maps line_tag → (account_code, account_name, description, default_unit_rate, section_sort_order)
# section_sort_order controls ordering within account section (lower = first)
# Schedule-driven auto-created lines now pin to the new Meals (3700) and
# Travel (3500) section codes. Names also updated to match FP_COA_NAMES.
SCHEDULE_LINE_DEFS = {
    # Production Meals & Craft Services (3700) — must stay in this order
    # quantity = headcount (auto from schedule), days = shoot days with flag, rate = per-person cost
    "craft_services":          (3700, "Production Meals & Craft Services", "Craft Services",            20.00, 0),
    "meal_courtesy_breakfast": (3700, "Production Meals & Craft Services", "Courtesy Breakfast",        12.00, 1),
    "meal_first":              (3700, "Production Meals & Craft Services", "First Meal",                25.00, 2),
    "meal_second":             (3700, "Production Meals & Craft Services", "Second Meal",               25.00, 3),
    "working_meal":            (3700, "Production Meals & Craft Services", "Working Meals",             25.00, 4),
    # Travel (3500)
    "hotel_talent":            (3500, "Travel", "Hotel — Talent",                                      200.00, 10),
    "hotel_atl":               (3500, "Travel", "Hotel — Above the Line",                              250.00, 11),
    "hotel_crew":              (3500, "Travel", "Hotel — Crew",                                        150.00, 12),
    "flight_talent":           (3500, "Travel", "Flights — Talent",                                    500.00, 20),
    "flight_atl":              (3500, "Travel", "Flights — Above the Line",                            600.00, 21),
    "flight_crew":             (3500, "Travel", "Flights — Crew",                                      400.00, 22),
    "mileage_talent":          (3500, "Travel", "Mileage — Talent",                                     50.00, 30),
    "mileage_atl":             (3500, "Travel", "Mileage — Above the Line",                             50.00, 31),
    "mileage_crew":            (3500, "Travel", "Mileage — Crew",                                       50.00, 32),
    # Per Diem — four variants so users can pay partial-day per diems when
    # only one meal is on per diem (e.g. late arrival: dinner only). Rates
    # follow the rough GSA ratio 20 / 30 / 50 for B/L/D, with $75 = full day.
    # Each variant is its own BudgetLine so the top sheet shows them
    # separately and the user can edit rates per variant.
    "per_diem_full":           (3500, "Travel", "Per Diem — Full Day",                                   75.00, 40),
    "per_diem_breakfast":      (3500, "Travel", "Per Diem — Breakfast",                                  15.00, 41),
    "per_diem_lunch":          (3500, "Travel", "Per Diem — Lunch",                                      25.00, 42),
    "per_diem_dinner":         (3500, "Travel", "Per Diem — Dinner",                                     35.00, 43),
}

# Legacy cell_flag keys → canonical SCHEDULE_LINE_DEFS tag. The old schedule
# UI shipped a single `per_diem` boolean flag; existing data in ScheduleDay
# .cell_flags still uses that key. Map it to the new "full day" variant so
# no migration is needed and old rows still roll into the budget.
LEGACY_FLAG_ALIASES = {
    "per_diem": "per_diem_full",
}

# Canonical order for meals within the 8000 section
_MEAL_TAG_ORDER = ["craft_services", "meal_courtesy_breakfast", "meal_first", "meal_second", "working_meal"]


def sync_schedule_driven_lines(budget_id, db_session):
    """
    Scan schedule data for this budget and keep auto-created budget lines
    (meals, hotel, flights, mileage, per diem) up-to-date.

    Called after every gantt day save or production day (meal) toggle.

    For each SCHEDULE_LINE_DEFS tag:
      - Count instances from schedule cell_flags / ProductionDay flags
      - Find or create the corresponding BudgetLine (matched by line_tag)
      - Set quantity = count, estimated_total = count × unit_rate

    Per-diem meal-offset logic (breakfast/lunch/dinner components) is
    intentionally deferred. When implemented it will adjust the quantity
    based on which meal components are NOT provided on that day by ProductionDay.
    """
    import json as _json
    from models import Budget, BudgetLine, ScheduleDay, ProductionDay

    budget = db_session.query(Budget).filter_by(id=budget_id).first()
    if not budget:
        return

    sched_mode = 'working' if budget.budget_mode in ('working', 'actual') else 'estimated'
    all_lines     = db_session.query(BudgetLine).filter_by(budget_id=budget_id).all()
    labor_by_id   = {ln.id: ln for ln in all_lines if ln.is_labor}

    # Track both days (number of flagged columns) and headcount (rows on those
    # days) separately for each tag. The BudgetLine stores days × qty × rate
    # which matches the user's mental model:
    #   "If First Meal is checked in 2 columns and there are 10 people
    #    scheduled those days, that's 2 days × 10 qty × rate"
    #
    # day_dates[tag] = set of dates flagged for this tag
    # day_hcs[tag]   = list of per-day headcounts (same length as day_dates)
    day_dates = {tag: set() for tag in SCHEDULE_LINE_DEFS}
    day_hcs   = {tag: [] for tag in SCHEDULE_LINE_DEFS}

    # Count flags from ScheduleDay rows (current schedule mode only).
    # ALSO accept NULL schedule_mode rows (legacy data pre-schedule_mode column)
    # so older budgets still sync meal/travel totals.
    from sqlalchemy import or_ as _or
    sched_days_raw = db_session.query(ScheduleDay).filter(
        ScheduleDay.budget_id == budget_id,
        _or(ScheduleDay.schedule_mode == sched_mode,
            ScheduleDay.schedule_mode == None),
    ).all()

    # ── Orphan cleanup ───────────────────────────────────────────────────
    # Per user 2026-04-28: ScheduleDay rows whose parent BudgetLine has been
    # deleted should not linger. They were inflating per-diem / meal / hotel
    # / flight counts after a line delete because the schedule still
    # remembered the flag even though no living line owned it. Hard-delete
    # them on read so the budget always mirrors what's actually there.
    _all_line_ids = {ln.id for ln in db_session.query(BudgetLine.id)
                     .filter(BudgetLine.budget_id == budget_id).all()}
    _orphan_ids = [sd.id for sd in sched_days_raw
                   if sd.budget_line_id is not None
                   and sd.budget_line_id not in _all_line_ids]
    if _orphan_ids:
        # Travel details FK ScheduleDay; drop them first so the FK constraint
        # is satisfied and their content doesn't outlive the parent cell.
        from models import TravelDetail as _TD
        db_session.query(_TD).filter(_TD.schedule_day_id.in_(_orphan_ids))\
            .delete(synchronize_session=False)
        db_session.query(ScheduleDay).filter(ScheduleDay.id.in_(_orphan_ids))\
            .delete(synchronize_session=False)
        # Drop the now-deleted rows from our in-memory list so the rest of
        # this function doesn't count them.
        sched_days_raw = [sd for sd in sched_days_raw if sd.id not in set(_orphan_ids)]

    # ── Deduplicate (line, instance, date) ────────────────────────────────
    # User report 2026-04-27: flight count came back as 8 when only 4
    # cells were flagged. Cause: when a budget was started before the
    # schedule_mode column existed, its ScheduleDay rows have
    # schedule_mode=NULL. Subsequent edits saved rows with the modern
    # mode tag. The fetcher then returned BOTH for the same cell —
    # every flag got counted twice. Same issue inflated meal headcount,
    # hotel/per-diem totals, etc. across the board.
    #
    # Fix: keep one row per (line, instance, date), preferring the mode-
    # tagged row over the legacy NULL when both exist (the mode-tagged
    # one represents the user's most recent intent).
    _dedup = {}
    for _sd in sched_days_raw:
        _key = (_sd.budget_line_id, _sd.crew_instance or 1, _sd.date)
        _existing = _dedup.get(_key)
        if _existing is None:
            _dedup[_key] = _sd
        elif _existing.schedule_mode is None and _sd.schedule_mode == sched_mode:
            _dedup[_key] = _sd  # mode-tagged wins over legacy NULL
    sched_days = list(_dedup.values())

    # Build date → crew headcount map (non-off days only). Used for craft
    # services, per-diem, hotel, flight, mileage — things that apply to
    # everyone present that day including travel / hold / half.
    #
    # LABOR ROWS ONLY (2026-09-23): equipment / rental lines can be
    # schedule-driven too, and their ScheduleDay cells were being counted
    # as PEOPLE here — inflating meal / craft headcounts with camera
    # bodies. The Catering tab's grid always filtered to labor lines;
    # the sync now matches it.
    date_headcount = {}
    # SEPARATE map: date → WORKING headcount only. Used for meal
    # calculations (courtesy breakfast / first meal / second meal). Per
    # user 2026-04-17: meals should only count people actually working
    # that day — travel / hold / off / half / kill_fee crew aren't on
    # set to eat the meal, so they shouldn't inflate the meal line qty.
    # 'custom' counts as working (2026-09-23, owner: "many more people
    # on today and no first meals for them") — a custom-multiplier day
    # is a paid work day (late-night bonus, event-day rate, etc.), its
    # crew are on set.
    date_working_headcount = {}
    for sd in sched_days:
        if sd.budget_line_id not in labor_by_id:
            continue
        if sd.day_type != 'off':
            date_headcount[sd.date] = date_headcount.get(sd.date, 0) + 1
        if sd.day_type in ('work', 'custom'):
            date_working_headcount[sd.date] = date_working_headcount.get(sd.date, 0) + 1

    # Craft Services — user-toggled per-day flag on ProductionDay. Was
    # previously auto-counted as "every non-off day" but that made the
    # qty fluid (re-derived from schedule on every sync) and not
    # reproducible across Estimated→Working clones. Now mirrors the
    # courtesy_breakfast / first_meal / second_meal pattern: only days
    # the user explicitly ticks count toward Craft Services.
    # 2026-05-06 — see ProductionDay.craft_services column.

    # Per-crew-cell flags (working_meal, hotel, flight, mileage, per_diem)
    # Aggregate by (tag, date): count distinct dates as days; headcount is the
    # number of crew with that flag checked on each date.
    per_tag_date_crew = {}  # {tag: {date: crew_count}}
    for sd in sched_days:
        if sd.day_type == 'off':
            continue
        flags = {}
        if sd.cell_flags:
            try:
                flags = _json.loads(sd.cell_flags)
            except (ValueError, TypeError):
                flags = {}

        parent = labor_by_id.get(sd.budget_line_id)
        # Travel role_group is a classifier: 'talent' | 'atl' | 'crew'.
        # Must be derived from account_code, NOT from parent.role_group which
        # stores the sub-department name ('Direction / AD', 'Camera', 'Sound')
        # — those produce invalid tag keys like 'flight_Direction / AD'.
        rg = get_role_group(parent.account_code) if parent else 'crew'

        # Guard: rg must be one of 'talent' | 'atl' | 'crew' to yield a valid tag.
        # If anything else (shouldn't happen, but defensive), default to 'crew'.
        if rg not in ('talent', 'atl', 'crew'):
            rg = 'crew'

        flag_tag_map = {
            'working_meal':       'working_meal',
            'hotel':              f'hotel_{rg}',
            'flight':             f'flight_{rg}',
            'mileage':            f'mileage_{rg}',
            # Per Diem — four variants. Each has its own cell_flag and its
            # own budget line so partial-day per diems (e.g. dinner only
            # on a travel-in day) don't overcount.
            'per_diem_full':      'per_diem_full',
            'per_diem_breakfast': 'per_diem_breakfast',
            'per_diem_lunch':     'per_diem_lunch',
            'per_diem_dinner':    'per_diem_dinner',
        }
        # Normalize legacy per_diem flag (before variants existed) to full-day
        # so older schedules continue to populate the budget.
        if flags.get('per_diem') and not any(flags.get(k) for k in
            ('per_diem_full', 'per_diem_breakfast', 'per_diem_lunch', 'per_diem_dinner')):
            flags['per_diem_full'] = True
        for flag_key, tag in flag_tag_map.items():
            if flags.get(flag_key) and tag in SCHEDULE_LINE_DEFS:
                per_tag_date_crew.setdefault(tag, {})
                per_tag_date_crew[tag][sd.date] = per_tag_date_crew[tag].get(sd.date, 0) + 1

    # Collapse per-tag per-date crew counts into day_dates + day_hcs
    for tag, date_map in per_tag_date_crew.items():
        for d, crew_on_day in date_map.items():
            day_dates[tag].add(d)
            day_hcs[tag].append(crew_on_day)

    # Diagnostic logging so we can see whether mileage / hotel / flight flags
    # are being picked up from the schedule. Appears in Render logs as
    # "[SYNC] budget=<id> mileage_crew=(N days, M crew-days) ..." whenever
    # sync_schedule_driven_lines runs (i.e. every schedule edit).
    try:
        import logging as _logsync
        _tags_of_interest = [t for t in SCHEDULE_LINE_DEFS
                             if t.startswith('mileage_') or t.startswith('hotel_')
                             or t.startswith('flight_') or t.startswith('per_diem')
                             or t == 'working_meal']
        _sync_summary = []
        for t in _tags_of_interest:
            ndays = len(day_dates.get(t, set()))
            crew_days = sum(day_hcs.get(t, []) or [])
            if ndays or crew_days:
                _sync_summary.append(f"{t}=({ndays}d, {crew_days}cd)")
        if _sync_summary:
            _logsync.warning("[SYNC] budget=%s %s", budget_id, " ".join(_sync_summary))
        else:
            _logsync.warning("[SYNC] budget=%s no flags detected in schedule", budget_id)
    except Exception:
        pass

    # Meal flags on ProductionDay: one flag per date (not per crew member).
    # Use the scheduled headcount for that date as qty.
    prod_days_raw = db_session.query(ProductionDay).filter(
        ProductionDay.budget_id == budget_id,
        _or(ProductionDay.schedule_mode == sched_mode,
            ProductionDay.schedule_mode == None),
    ).all()
    # Same dedupe as ScheduleDay above — prefer mode-tagged over legacy NULL
    # for any (date) collision so meals don't count twice on legacy budgets.
    _pd_dedup = {}
    for _pd in prod_days_raw:
        _existing = _pd_dedup.get(_pd.date)
        if _existing is None:
            _pd_dedup[_pd.date] = _pd
        elif _existing.schedule_mode is None and _pd.schedule_mode == sched_mode:
            _pd_dedup[_pd.date] = _pd
    prod_days = list(_pd_dedup.values())
    for pd in prod_days:
        # Craft Services — user-toggled flag. Uses the broader (non-off)
        # headcount because cs is set out for everyone present (work +
        # travel + hold + half), unlike meals which are working-only.
        cs_hc = date_headcount.get(pd.date, 0) or 0
        if getattr(pd, 'craft_services', False) and cs_hc > 0:
            day_dates['craft_services'].add(pd.date)
            day_hcs['craft_services'].append(cs_hc)
        # Meals use the STRICT working headcount (day_type == 'work' only)
        # — travel / hold / half / kill_fee crew aren't on set eating.
        hc = date_working_headcount.get(pd.date, 0) or 0
        # Skip days with no one actually working — meal columns on those days
        # don't correspond to real meals served.
        if hc == 0:
            continue
        if pd.courtesy_breakfast:
            day_dates['meal_courtesy_breakfast'].add(pd.date)
            day_hcs['meal_courtesy_breakfast'].append(hc)
        if pd.first_meal:
            day_dates['meal_first'].add(pd.date)
            day_hcs['meal_first'].append(hc)
        if pd.second_meal:
            day_dates['meal_second'].add(pd.date)
            day_hcs['meal_second'].append(hc)

    # Derive: days = number of flagged columns; headcount = average rows per day
    counts      = {tag: len(day_dates[tag]) for tag in SCHEDULE_LINE_DEFS}
    headcounts  = {}
    for tag in SCHEDULE_LINE_DEFS:
        hcs = day_hcs[tag]
        # int(x + .5), not round(): banker's rounding rounds 12.5 → 12,
        # silently shaving a head off qty on .5 averages.
        headcounts[tag] = int(sum(hcs) / len(hcs) + 0.5) if hcs else 0

    # Existing auto lines by tag
    existing_auto = {ln.line_tag: ln for ln in all_lines
                     if getattr(ln, 'line_tag', None) in SCHEDULE_LINE_DEFS}

    # Adopt any untagged meal/travel lines that match description+account_code.
    # This prevents duplicates when a template-seeded line already exists.
    # ONLY adopt when the schedule actually flags this tag (count > 0):
    # adopting at count == 0 turned a user-created line (e.g. a CSV-imported
    # "Working Meals" row) into an auto line and then DELETED it two loops
    # later as "schedule-derived with nothing left to derive" — silent data
    # loss on the next page view. Found 2026-07-22 (Van Cliburn import).
    for tag, defn in SCHEDULE_LINE_DEFS.items():
        if counts.get(tag, 0) > 0 and tag not in existing_auto:
            ac, an, desc = defn[0], defn[1], defn[2]
            orphan = next(
                (ln for ln in all_lines
                 if int(ln.account_code) == ac
                 and (ln.description or '').strip().lower() == desc.lower()
                 and not ln.line_tag),
                None
            )
            if orphan:
                orphan.line_tag = tag
                existing_auto[tag] = orphan

    deleted_line_ids = set()
    for tag, count in counts.items():
        if count == 0 and tag not in existing_auto:
            continue  # Don't create zero-count lines that were never used

        ac, an, desc, default_rate, section_sort = SCHEDULE_LINE_DEFS[tag]
        hc = headcounts.get(tag, 0) or 1  # default to 1 if no headcount derived

        if tag in existing_auto:
            ln = existing_auto[tag]
            # User opted out of auto-calc for this line — leave it alone
            if getattr(ln, 'sync_omit', False):
                continue
            # Schedule no longer flags this line on ANY day → it's a purely
            # schedule-derived auto line with nothing left to derive. Delete
            # it so the budget mirrors the schedule. Without this, the code
            # below forced days=1 / quantity=1 (see the `else 1` fallback and
            # the hc default of 1) and set estimated_total=0 — but calc_line
            # recomputes the displayed amount as qty×days×rate, so the line
            # came back as a phantom 1×1×rate charge. User report 2026-06-15:
            # cleared every flight from the schedule but the flight line
            # lingered at its full unit rate, and schedule detail showed no
            # items. sync_omit lines are exempt above (user-managed by hand).
            if count == 0:
                # Delete inside a SAVEPOINT: if ANYTHING still references the
                # line (coded transactions, schedule rows, locations, …) the
                # FK failure rolls back only the savepoint — not the caller's
                # whole transaction. Without this, one undeletable auto line
                # aborted the entire session: budget_view's sync silently
                # no-opped forever, and project DUPLICATION rolled back the
                # half-built clone mid-flight (Dropbox folder created, no
                # project visible, worker died on the expired objects).
                # Fallback: keep the line but zero the phantom 1×1×rate
                # charge the original delete existed to kill. (2026-07-22.)
                try:
                    with db_session.begin_nested():
                        db_session.delete(ln)
                        db_session.flush()
                    deleted_line_ids.add(ln.id)
                    existing_auto.pop(tag, None)
                except Exception:
                    ln.days = 0
                    ln.estimated_total = 0
                continue
        else:
            ln = BudgetLine(
                budget_id=budget_id,
                account_code=ac,
                account_name=an,
                description=desc,
                is_labor=False,
                line_tag=tag,
                unit_rate=default_rate,
                rate=default_rate,
                quantity=hc,
                days=max(count, 1),
                sort_order=section_sort,
            )
            db_session.add(ln)
            db_session.flush()

        # Always update days = number of flagged columns (shoot days).
        # Update quantity = headcount of rows on those days — but if the user
        # manually tweaked quantity (unit_rate marker remembers auto-computed hc),
        # only update when the auto-detected hc has CHANGED.
        ln.days = count if count > 0 else 1
        unit_r = _float(getattr(ln, 'unit_rate', None), default_rate) or default_rate
        # Ensure rate is set (may be 0 on older rows created before this fix)
        if not _float(getattr(ln, 'rate', None)):
            ln.rate = unit_r
        # Auto-update quantity to the rows-on-those-days average. User can still
        # override by editing the line (it will get overwritten on next sync —
        # for locked values users should use the sync_omit context menu).
        if hc > 0:
            ln.quantity = hc
        qty_val = _float(getattr(ln, 'quantity', None), 1.0) or 1.0
        effective_rate = _float(getattr(ln, 'rate', None)) or unit_r
        # estimated_total = qty × days × rate (matches user's mental model)
        ln.estimated_total = round(qty_val * count * effective_rate, 2)

    # Drop any lines we deleted above from the in-memory list so the meal
    # re-sort below doesn't touch rows that are pending deletion.
    if deleted_line_ids:
        all_lines = [ln for ln in all_lines if ln.id not in deleted_line_ids]

    # Re-sort the meals section: Courtesy Breakfast → First Meal → Second Meal →
    # Working Meals → Craft Services → everything else (by current sort_order).
    meal_lines = {ln.line_tag: ln for ln in all_lines
                  if int(getattr(ln, 'account_code', None) or 0) == 3700}
    ordered_meal_lines = []
    for t in _MEAL_TAG_ORDER:
        if t in meal_lines:
            ordered_meal_lines.append(meal_lines[t])
    # Append any non-tagged 3700 lines (e.g. Craft Services) in their existing order
    non_tagged_3700 = sorted(
        [ln for ln in all_lines
         if int(getattr(ln, 'account_code', None) or 0) == 3700
         and ln.line_tag not in _MEAL_TAG_ORDER],
        key=lambda x: (x.sort_order or 0, x.id)
    )
    ordered_meal_lines.extend(non_tagged_3700)
    for i, ln in enumerate(ordered_meal_lines):
        ln.sort_order = i

    try:
        db_session.commit()
    except Exception:
        db_session.rollback()

    # Log summary so Render logs show what this sync actually did
    try:
        import logging as _log
        nz = {k: (counts[k], headcounts.get(k, 0))
              for k in counts if counts[k] > 0}
        if nz:
            _log.info("[sync] budget=%s mode=%s sched_days=%d prod_days=%d days×qty=%s",
                      budget_id, sched_mode, len(sched_days), len(prod_days), nz)
    except Exception:
        pass


def _float(val, default=0.0):
    """Safe float conversion from Decimal or None."""
    if val is None:
        return default
    return float(val)


def get_fringe_configs(db_session, project_id=None):
    """
    Return dict keyed by fringe_type.
    Project-level rows override global rows (project_id=None).
    """
    from models import FringeConfig
    rows = db_session.query(FringeConfig).filter(
        (FringeConfig.project_id == None) | (FringeConfig.project_id == project_id)
    ).all()
    # global defaults first, then project overrides on top
    result = {}
    for r in sorted(rows, key=lambda x: (x.project_id is not None)):
        result[r.fringe_type] = r
    # Phase 4 (Steven, Oct 30 2026): fringes always live apart from the
    # labor line — one Payroll Fringes line per department in 6500
    # Administrative. The old '__fringe_rollup__' sentinel and the
    # ProjectSheet.fringe_rollup toggle are gone from the calc; the column
    # stays in the model and is ignored.
    return result


# Lines whose number is COMPUTED, not entered: the per-department Payroll
# Fringes lines in 6500 and the hidden Workers' Comp / Production Insurance /
# Payroll Service Fee / Production Company Fee lines. calc_line returns ZERO
# for them — their estimate is injected by calc_top_sheet from the pots and
# written through to BudgetLine.estimated_total for the register — so no
# section / working / tax-credit accumulator can count a pot twice.
COMPUTED_LINE_TAGS = ('fringe_rollup', 'auto_calc')

# Where the pots land (2026-04 renumber: Insurance 6000, Administrative 6500).
FRINGE_HOME_SECTION = 6500
AUTO_KIND_SECTION = {'wc': 6000, 'ins': 6000, 'fee': 6500, 'pcf': 6500}
AUTO_KIND_LABEL = {'wc': "Workers' Comp", 'ins': "Production Insurance",
                   'fee': "Payroll Service Fee", 'pcf': "Production Company Fee"}


def is_computed_line(line):
    return (getattr(line, 'line_tag', None) or '') in COMPUTED_LINE_TAGS


def _zero_result(line):
    """calc result for a computed line: nothing on the line itself."""
    return {"subtotal": 0.0, "fringe_amount": 0.0, "agent_amount": 0.0,
            "total": 0.0, "est_total": 0.0}


def calc_day_labor_hours(total_hours, daily_st, daily_dt):
    """
    Split total_hours for one day into (straight, ot, dt).
    daily_st: daily straight-time threshold (None = no daily OT rule)
    daily_dt: daily DT threshold (None = no DT, all overflow is OT)
    """
    if daily_st is None:
        return (total_hours, 0.0, 0.0)
    st_f = float(daily_st)
    straight = min(total_hours, st_f)
    remaining = max(0.0, total_hours - straight)
    if daily_dt is None:
        return (straight, remaining, 0.0)
    dt_f = float(daily_dt)
    ot_cap = max(0.0, dt_f - st_f)
    ot = min(remaining, ot_cap)
    dt = max(0.0, total_hours - dt_f)
    return (straight, ot, dt)


def _effective_days(line):
    """
    Return the effective number of billing units for a non-schedule labor line.
    For rate_type='week', the 'days' column stores weeks directly (days_unit should be 'weeks').
    For day-based rate types with days_unit='weeks', convert weeks → days using days_per_week.
    """
    raw    = _float(line.days, 1.0)
    unit   = getattr(line, 'days_unit', 'days') or 'days'
    rt     = (getattr(line, 'rate_type', None) or 'flat_day')
    dpw    = max(_float(getattr(line, 'days_per_week', 5), 5.0), 1.0)

    if rt == 'week':
        # weekly rate: raw is already the number of weeks (regardless of days_unit)
        return raw
    if unit == 'weeks':
        # row is week-based but has a daily rate type → convert to days for daily billing
        return raw * dpw
    return raw


import json as _json

# ── Phase slot auto-mapping by COA code ───────────────────────────────────────


def calc_line(line, fringe_configs):
    """
    Calculate one BudgetLine.
    Returns dict: subtotal, fringe_amount, agent_amount, total, est_total
    For rate_type='week': rate is per-week, days column = number of weeks.
    fringe_amount is ALWAYS reported separately and never inside total —
    the fringe lands on the department's Payroll Fringes line in 6500
    (Phase 4). Computed lines (fringe / auto-calc) return zero.
    """
    if is_computed_line(line):
        return _zero_result(line)
    if not line.is_labor:
        # Treat None / missing as ZERO, not 1.0. The old default-to-1
        # behavior masked user-cleared fields: a user who cleared
        # quantity to "blank out" a line saw the line silently fall
        # back to 1.0 × days × rate (= half the original on a qty-2
        # line), making it look like the edit got "halved". User
        # report 2026-05-07. Explicit override: pass 1.0 only when
        # we genuinely want a default for a never-touched field.
        qty      = _float(line.quantity, 0.0)
        days     = _float(line.days, 0.0)
        rate     = _float(line.rate, 0.0)
        discount = _float(line.agent_pct, 0.0)   # stored as fraction (0.15 = 15%)
        # If the user has zeroed any of qty/days/rate, the line is
        # zero — never fall back to estimated_total in that case
        # (estimated_total is the OLD pre-edit value and would un-do
        # the user's intent). Only fall back when all three are
        # meaningfully unset and there's a stored total to honor.
        if qty > 0 and days > 0 and rate > 0:
            pre = round(qty * days * rate, 2)
        elif (line.quantity is None and line.days is None
              and line.rate in (None, 0)):
            # Genuinely uninitialized — honor stored estimated_total.
            pre = _float(line.estimated_total)
        else:
            # User explicitly zeroed at least one field → line is zero.
            pre = 0.0
        disc_amt = round(pre * discount, 2)
        est      = round(pre - disc_amt, 2)
        return {"subtotal": pre, "fringe_amount": 0.0, "agent_amount": disc_amt,
                "total": est, "est_total": est}

    eff_days = _effective_days(line)
    # Labor-line invariant: qty is always 1 per line. Multi-person hires
    # use Duplicate Row / Quick Entry splitter (each gets its own row).
    # Defensive — even if the DB row has stale qty>1, calc treats it as
    # 1 so subtotals never silently inflate. Per user 2026-05-04.
    _qty     = 1.0 if line.is_labor else _float(line.quantity)
    base     = _qty * eff_days * _float(line.rate)
    ot       = _float(line.est_ot)
    subtotal = base + ot

    cfg = fringe_configs.get(line.fringe_type)
    if cfg and cfg.is_flat:
        # Flat fringe per person (per row), NOT per day. A loan-out admin
        # fee is charged once per person regardless of day count. Labor
        # is always 1 person per line — defensive fallback for stale
        # DB rows with qty>1.
        _persons = 1.0 if line.is_labor else _float(line.quantity, 1.0)
        fringe_amount = _persons * _float(cfg.flat_amount)
    elif cfg:
        fringe_amount = subtotal * _float(cfg.rate)
    else:
        fringe_amount = 0.0

    agent_amount = subtotal * _float(line.agent_pct)
    # Fringe stays OUT of the line total (Phase 4, the only mode now): the
    # line reconciles 1:1 against what the person is paid; fringe_amount
    # is reported per line and pooled per department into 6500.
    total = subtotal + agent_amount

    return {
        "subtotal":      round(subtotal, 2),
        "fringe_amount": round(fringe_amount, 2),
        "agent_amount":  round(agent_amount, 2),
        "total":         round(total, 2),
        "est_total":     round(total, 2),
    }


def calc_days_ot_status(rate_type, schedule_days, payroll_profile=None, payroll_week_start=0, ot_applies=True):
    """
    Compute per-day OT/DT status for Gantt cell highlighting.
    Returns dict: {date_iso: 'dt' | 'ot' | None}
    ot_applies: if False (e.g. Exempt fringe), returns empty dict — no OT for this line.
    """
    from datetime import timedelta
    from collections import defaultdict

    result = {}

    st_hours_per_day = RATE_TYPE_HOURS.get(rate_type)

    # Always highlight cells that have manually-set est_ot_hours, regardless of
    # payroll profile or fringe type.  This covers flat-rate Talent lines, Exempt
    # fringe, and any line whose budget has no payroll profile assigned.
    if not st_hours_per_day or not payroll_profile or not ot_applies:
        for d in schedule_days:
            if d.day_type in ('off', 'kill_fee', 'travel_unpaid'):
                continue
            if _float(getattr(d, 'est_ot_hours', None), 0.0) > 0:
                result[d.date.isoformat()] = 'ot'
        return result

    week_start   = int(payroll_week_start or 0)
    daily_st     = payroll_profile.daily_st_hours
    daily_dt     = payroll_profile.daily_dt_hours
    weekly_st    = payroll_profile.weekly_st_hours
    seventh_rule = payroll_profile.seventh_day_rule

    def get_week_key(date_val):
        dow = date_val.weekday()
        days_back = (dow - week_start) % 7
        return date_val - timedelta(days=int(days_back))

    weekly_st_accum  = defaultdict(float)
    weekly_days_work = defaultdict(list)

    for d in sorted(schedule_days, key=lambda x: x.date):
        ot_added = _float(getattr(d, 'est_ot_hours', None), 0.0)

        if d.day_type not in ('work', 'travel'):
            # Manual OT on half / hold / custom / travel_half days still
            # pays (see _run_payroll_calc) — highlight it.
            if ot_added > 0 and d.day_type not in ('off', 'kill_fee', 'travel_unpaid'):
                result[d.date.isoformat()] = 'ot'
            continue

        wk = get_week_key(d.date)
        weekly_days_work[wk].append(d.date)
        is_seventh = (seventh_rule == 'ot_all' and len(weekly_days_work[wk]) == 7)

        if is_seventh:
            total_hrs = st_hours_per_day + ot_added
            st_hrs = 0.0
            ot_hrs = min(total_hrs, 8.0)
            dt_hrs = max(0.0, total_hrs - 8.0)
        else:
            # Mirror _run_payroll_calc: thresholds see base hours only;
            # manually-entered OT is forced into the OT bucket.
            st_hrs, ot_hrs, dt_hrs = calc_day_labor_hours(st_hours_per_day, daily_st, daily_dt)
            if weekly_st is not None:
                weekly_st_f  = float(weekly_st)
                accum        = weekly_st_accum[wk]
                remaining_st = max(0.0, weekly_st_f - accum)
                if st_hrs > remaining_st:
                    overflow = st_hrs - remaining_st
                    st_hrs   = remaining_st
                    ot_hrs  += overflow
                weekly_st_accum[wk] += st_hrs
            ot_hrs += ot_added

        if dt_hrs > 0:
            result[d.date.isoformat()] = 'dt'
        elif ot_hrs > 0:
            result[d.date.isoformat()] = 'ot'
        else:
            result[d.date.isoformat()] = None

    return result


def _run_payroll_calc(rate, rate_type, qty, schedule_days, payroll_profile, payroll_week_start, ot_applies=True):
    """
    Shared payroll calculation core. Returns (st_base, ot_base, dt_base, day_count).
    All three amounts are BEFORE multiplying by qty.
    ot_applies: if False (e.g. Exempt fringe), treat as flat rate — no OT/DT regardless of profile.
    """
    from datetime import timedelta
    from collections import defaultdict

    # If OT is disabled for this fringe type, force flat-rate mode
    effective_profile = payroll_profile if ot_applies else None
    st_hours_per_day = RATE_TYPE_HOURS.get(rate_type) if effective_profile else None
    use_hourly       = (st_hours_per_day is not None and st_hours_per_day > 0)
    week_start       = int(payroll_week_start or 0)

    def get_week_key(date_val):
        dow = date_val.weekday()
        days_back = (dow - week_start) % 7
        return date_val - timedelta(days=int(days_back))

    sorted_days = sorted(schedule_days, key=lambda d: d.date)
    day_count   = len(sorted_days)
    st_base = ot_base = dt_base = 0.0

    if use_hourly:
        hourly_rate  = rate / st_hours_per_day
        ot_mult      = _float(effective_profile.ot_multiplier, 1.5)
        dt_mult      = _float(effective_profile.dt_multiplier, 2.0)
        daily_st     = effective_profile.daily_st_hours
        daily_dt     = effective_profile.daily_dt_hours
        weekly_st    = effective_profile.weekly_st_hours
        seventh_rule = effective_profile.seventh_day_rule

        weekly_st_accum  = defaultdict(float)
        weekly_days_work = defaultdict(list)

        for d in sorted_days:
            mult = DAY_TYPE_MULTIPLIERS.get(d.day_type, 0.0)
            if d.day_type == 'off' or mult == 0.0:
                continue

            ot_added = _float(getattr(d, 'est_ot_hours', None), 0.0)

            if d.day_type not in ('work', 'travel'):
                m = _float(d.rate_multiplier, 1.0) if d.day_type == 'custom' else mult
                st_base += rate * m
                # Manually-entered OT is still owed on half / hold / custom /
                # travel_half days (crew worked past the shortened day). A
                # kill-fee day has no work, so no OT there.
                if ot_added > 0 and d.day_type != 'kill_fee':
                    ot_base += hourly_rate * ot_mult * ot_added
                continue

            wk = get_week_key(d.date)
            weekly_days_work[wk].append(d.date)
            is_seventh = (seventh_rule == 'ot_all' and len(weekly_days_work[wk]) == 7)

            if is_seventh:
                total_hrs = st_hours_per_day + ot_added
                st_hrs = 0.0
                ot_hrs = min(total_hrs, 8.0)
                dt_hrs = max(0.0, total_hrs - 8.0)
            else:
                # Threshold-split the day's BASE hours only. Manually-entered
                # est_ot_hours means "pay these hours as OT" — feeding them
                # through calc_day_labor_hours let a profile with a daily ST
                # threshold above the rate-type day (e.g. 8hr Day under an
                # OT-after-10 profile) silently reclassify them as straight
                # time, so the entered OT never reached the budget.
                st_hrs, ot_hrs, dt_hrs = calc_day_labor_hours(st_hours_per_day, daily_st, daily_dt)
                if weekly_st is not None:
                    weekly_st_f  = float(weekly_st)
                    accum        = weekly_st_accum[wk]
                    remaining_st = max(0.0, weekly_st_f - accum)
                    if st_hrs > remaining_st:
                        overflow = st_hrs - remaining_st
                        st_hrs   = remaining_st
                        ot_hrs  += overflow
                    weekly_st_accum[wk] += st_hrs
                ot_hrs += ot_added

            st_base += hourly_rate * st_hrs
            ot_base += hourly_rate * ot_mult * ot_hrs
            dt_base += hourly_rate * dt_mult * dt_hrs

    else:
        # Flat-rate branch: flat_day / flat_project / week / no-profile / etc.
        #
        # Historical bug: this branch ignored ScheduleDay.est_ot_hours
        # entirely, so any manually-entered "+2h OT" bubble on the schedule
        # never reached the budget. Fix: honor est_ot_hours even without a
        # payroll profile. We derive an implied hourly rate from the
        # rate_type so the OT dollars are defensible:
        #   flat_day / day_*      → rate / 8
        #   week                  → rate / 40
        #   flat_project / hourly → rate / 8  (fallback; user can override)
        # Multiplier defaults to payroll_profile.ot_multiplier if present,
        # otherwise the industry-standard 1.5× for ST→OT.
        _rt = (rate_type or '').lower()
        if _rt == 'week':
            _implied_hourly = (rate / 40.0) if rate else 0.0
        else:
            _implied_hourly = (rate / 8.0) if rate else 0.0
        _ot_mult_flat = _float(getattr(payroll_profile, 'ot_multiplier', None), 1.5) or 1.5

        for d in sorted_days:
            mult = DAY_TYPE_MULTIPLIERS.get(d.day_type, 0.0)
            if d.day_type == 'custom':
                mult = _float(d.rate_multiplier, 1.0)
            st_base += rate * mult
            # Add manual OT hours for any paid day (incl. half / hold /
            # custom) — but not off / travel_unpaid (no pay) or kill_fee
            # (no work performed).
            if mult > 0 and d.day_type != 'kill_fee':
                _ot_hrs = _float(getattr(d, 'est_ot_hours', None), 0.0)
                if _ot_hrs > 0:
                    ot_base += _implied_hourly * _ot_mult_flat * _ot_hrs

    return st_base * qty, ot_base * qty, dt_base * qty, day_count


def calc_line_from_schedule(line, schedule_days, fringe_configs,
                             payroll_profile=None, payroll_week_start=0):
    """
    Derive line total from ScheduleDay rows.

    Key fix: when a line has qty > 1, each crew_instance gets its own set of
    ScheduleDay rows. We compute OT/DT PER INSTANCE to avoid inflating the
    weekly hours accumulator (e.g. 2 people × 5 days was incorrectly treated
    as 10 hours of one person, triggering OT on day 3 of the week under Fed40).

    For rate_type='week': counts scheduled days → billing weeks per instance.
    """
    import math as _math
    from collections import defaultdict

    if is_computed_line(line):
        return _zero_result(line)
    rate = _float(line.rate)
    # Labor invariant: qty is always 1 per line (multi-person hires
    # split into separate rows). Defensive fallback against stale DB
    # rows with qty>1 — without this, the "if num_instances==1 and qty>1"
    # branches below silently inflated subtotals. Per user 2026-05-04.
    qty  = 1.0 if line.is_labor else _float(line.quantity, 1.0)

    cfg        = fringe_configs.get(line.fringe_type) if fringe_configs else None
    ot_applies = getattr(cfg, 'ot_applies', True) if cfg is not None else True

    if not schedule_days:
        # No schedule: fall back to manual qty × days × rate via calc_line
        return calc_line(line, fringe_configs)

    # Group days by crew_instance so each person's OT/weekly accumulation is independent
    inst_map = defaultdict(list)
    for d in schedule_days:
        inst_map[d.crew_instance or 1].append(d)

    num_instances = len(inst_map)
    # BILLABLE day count — weight each day by its day-type multiplier so a
    # half day shows as 0.5, a hold as 0.5, kill fee as 0.2, off as 0
    # (user 2026-08-19: "my half days are not calculating correctly on the
    # schedule to the budget" — the money was right but the days column
    # counted a half day as a full day, so days × rate ≠ total on screen).
    def _day_weight(d):
        if d.day_type == 'custom':
            return _float(d.rate_multiplier, 1.0)
        return DAY_TYPE_MULTIPLIERS.get(d.day_type, 0.0)
    total_day_count = round(sum(_day_weight(d) for v in inst_map.values()
                                for d in v), 2)
    if total_day_count == int(total_day_count):
        total_day_count = int(total_day_count)

    # ── Weekly flat rate: convert scheduled days → weeks per instance ─────────
    if (getattr(line, 'rate_type', None) or '') == 'week':
        dpw = max(_float(getattr(line, 'days_per_week', 5), 5.0), 1.0)
        total_week_count  = 0
        active_day_count  = 0
        for i_days in inst_map.values():
            active = [d for d in i_days
                      if d.day_type != 'off' and DAY_TYPE_MULTIPLIERS.get(d.day_type, 0.0) > 0]
            active_day_count  += len(active)
            total_week_count  += _math.ceil(len(active) / dpw) if active else 0
        # If only 1 instance scheduled but qty > 1, scale by qty (backward compat)
        if num_instances == 1 and qty > 1:
            total_week_count = round(total_week_count * qty)
            active_day_count = round(active_day_count * qty)
        base      = total_week_count * rate
        # Weekly flat rate was ignoring manual est_ot_hours. Per user report
        # 2026-04-24: OT typed into a scheduled day ("+2h") must land in
        # the budget even for weekly-rate lines. Derive hourly rate from
        # weekly rate / 40 (standard work week) and apply default 1.5× OT.
        _weekly_ot_hrs = 0.0
        for i_days in inst_map.values():
            for d in i_days:
                if d.day_type in ('work', 'travel'):
                    _weekly_ot_hrs += _float(getattr(d, 'est_ot_hours', None), 0.0)
        _weekly_hourly = (rate / 40.0) if rate else 0.0
        legacy_ot = _weekly_hourly * 1.5 * _weekly_ot_hrs
        # Scale to match the qty-scaling done above for the base.
        if num_instances == 1 and qty > 1:
            legacy_ot *= qty
        subtotal  = base + legacy_ot
        if cfg and cfg.is_flat:
            # Flat fringe: once per person, not per day
            _persons = max(num_instances, int(qty or 1))
            fringe_amount = _persons * _float(cfg.flat_amount)
        elif cfg:
            fringe_amount = subtotal * _float(cfg.rate)
        else:
            fringe_amount = 0.0
        agent_amount = subtotal * _float(line.agent_pct)
        total = subtotal + agent_amount   # fringe stays out of the line (see calc_line)
        return {
            "subtotal":      round(subtotal, 2),
            "st_amount":     round(base, 2),
            "ot_amount":     round(legacy_ot, 2),
            "dt_amount":     0.0,
            "fringe_amount": round(fringe_amount, 2),
            "agent_amount":  round(agent_amount, 2),
            "total":         round(total, 2),
            "est_total":     round(total, 2),
            "day_count":     active_day_count,
            "week_count":    total_week_count,
        }
    # ─────────────────────────────────────────────────────────────────────────

    # Compute per-instance payroll (each instance = 1 person)
    st_base = ot_base = dt_base = 0.0
    for i_days in inst_map.values():
        i_st, i_ot, i_dt, _ = _run_payroll_calc(
            rate, line.rate_type, 1, i_days, payroll_profile, payroll_week_start,
            ot_applies=ot_applies
        )
        st_base += i_st
        ot_base += i_ot
        dt_base += i_dt

    # If only 1 instance scheduled but qty > 1, scale by qty (backward compat)
    if num_instances == 1 and qty > 1:
        st_base  *= qty
        ot_base  *= qty
        dt_base  *= qty
        total_day_count = round(total_day_count * qty, 2)

    legacy_ot = 0.0  # est_ot is a manual-mode override; ignored in schedule-driven calc
    base      = st_base + ot_base + dt_base
    subtotal  = base

    if cfg and cfg.is_flat:
        # Flat fringe: once per person, not per day (e.g. Loan-Out $18/person)
        _persons = max(num_instances, int(qty or 1))
        fringe_amount = _persons * _float(cfg.flat_amount)
    elif cfg:
        fringe_amount = subtotal * _float(cfg.rate)
    else:
        fringe_amount = 0.0

    agent_amount = subtotal * _float(line.agent_pct)
    total = subtotal + agent_amount           # fringe stays out of the line (see calc_line)

    return {
        "subtotal":      round(subtotal, 2),
        "st_amount":     round(st_base, 2),
        "ot_amount":     round(ot_base + legacy_ot, 2),
        "dt_amount":     round(dt_base, 2),
        "fringe_amount": round(fringe_amount, 2),
        "agent_amount":  round(agent_amount, 2),
        "total":         round(total, 2),
        "est_total":     round(total, 2),
        "day_count":     total_day_count,
    }


def section_for_code(code, default=None):
    """Return the COA section start for an account code — the greatest
    section code ≤ the account code (sections are NOT thousands buckets:
    2900 Control Room Equipment, 3400 Transportation, 3500 Travel are
    their own sections). THE one rule (Cleanup D): app._section_for_code,
    the top sheet, the PDF builders and the mobile API all call this.

    A code below the first section (legacy / malformed) returns `default`
    (None). A caller that must always have a bucket to file the line under
    (the budget grid) passes default=FP_COA_SECTIONS[0][0] explicitly —
    app.py's old copy did that silently, so the two disagreed."""
    best = default
    for start, _ in FP_COA_SECTIONS:
        if code >= start:
            best = start
        else:
            break
    return best


def default_account_name(code, sibling_name=None):
    """The account name a budget line gets when the caller sent none.

    `budget_line.account_name` is NOT NULL, and the line-save route used to
    leave it NULL whenever a client (API, agent, Quick Entry variants) sent
    only `account_code` — every such create was an HTTP 500 (2026-12-17,
    ERR-97BB30D9 et al.). Order: the name an existing line in the same
    (budget, account_code) already carries, so a section never shows two
    names; else the COA name for the code (exact, then its section); else
    the code itself as text."""
    if sibling_name and str(sibling_name).strip():
        return str(sibling_name).strip()[:100]
    try:
        c = int(code)
    except (TypeError, ValueError):
        return "Uncategorized"
    if c in FP_COA_NAMES:
        return FP_COA_NAMES[c]
    sec = section_for_code(c)
    if sec is not None and sec in FP_COA_NAMES:
        return FP_COA_NAMES[sec]
    return str(c)


def calc_top_sheet(budget, lines, fringe_configs, actuals_by_code, payroll_profile=None, payroll_week_start=0):
    """
    Build Top Sheet rows grouped by COA section.

    Returns:
        rows: list of dicts per COA section
        grand_total_estimated, grand_total_actual, company_fee
        workers_comp_amount, payroll_fee_amount, gross_labor_wages
    """
    # Compute per-line totals — filter schedule days by the correct
    # schedule_mode. Apply the same legacy-NULL-then-dedupe pattern used
    # by sync_schedule_driven_lines so labor calc, schedule sync, and
    # the audit endpoint all see the SAME per-cell row set. Without
    # this consistency, a budget mid-migration (some rows tagged, some
    # NULL) computes labor totals against one row population and
    # per-diem totals against another → top sheet and budget diverge.
    sched_mode = 'working' if budget.budget_mode in ('working', 'actual') else 'estimated'

    # Pre-bucket every ScheduleDay on this budget by line_id, deduping
    # (line_id, instance, date) keys with mode-tagged rows beating
    # legacy NULL rows. One pass over budget.schedule_days; per-line
    # filter is then a dict lookup.
    _line_bucket = {}  # line_id → { (instance, date) : sd }
    for d in budget.schedule_days:
        if d.schedule_mode != sched_mode and d.schedule_mode is not None:
            continue
        bucket = _line_bucket.setdefault(d.budget_line_id, {})
        key = (d.crew_instance or 1, d.date)
        existing = bucket.get(key)
        if existing is None:
            bucket[key] = d
        elif existing.schedule_mode is None and d.schedule_mode == sched_mode:
            bucket[key] = d  # mode-tagged wins over legacy NULL

    line_totals = {}
    for ln in lines:
        if ln.use_schedule:
            sched = list(_line_bucket.get(ln.id, {}).values())
            result = calc_line_from_schedule(ln, sched, fringe_configs, payroll_profile, payroll_week_start)
        else:
            result = calc_line(ln, fringe_configs)
        line_totals[ln.id] = result

    # Gross labor wages = subtotals of all labor lines (base + OT, before fringe/agent)
    gross_labor_wages = sum(line_totals[ln.id]["subtotal"] for ln in lines if ln.is_labor)

    # Fringes (Phase 4, Steven Oct 30 2026): per-line totals exclude
    # fringe (see calc_line); each labor DEPARTMENT's fringe pot lands on
    # its own "Payroll Fringes — <Department>" line in 6500 Administrative.
    # fringe_rollup_amount is the whole pot; fringe_by_section the pot per
    # labor section (the per-department lines' estimates).
    fringe_rollup_amount = round(sum(
        float(line_totals[ln.id].get("fringe_amount", 0) or 0)
        for ln in lines if ln.is_labor), 2)

    # Auto-calculated % line items
    workers_comp_pct = _float(getattr(budget, 'workers_comp_pct', 0) or 0)
    payroll_fee_pct  = _float(getattr(budget, 'payroll_fee_pct',  0) or 0)
    workers_comp_amount = round(gross_labor_wages * workers_comp_pct, 2)
    payroll_fee_amount  = round(gross_labor_wages * payroll_fee_pct,  2)

    # Production Insurance — same auto-line shape as WC, but with a
    # mode picker so the user can choose between % of labor, flat $, or
    # turning it off entirely. Lands in section 6000 (Insurance) like WC.
    pi_mode = (getattr(budget, 'production_insurance_mode', 'off') or 'off').lower()
    pi_pct  = _float(getattr(budget, 'production_insurance_pct',  0) or 0)
    pi_flat = _float(getattr(budget, 'production_insurance_flat', 0) or 0)
    if pi_mode == 'pct':
        production_insurance_amount = round(gross_labor_wages * pi_pct, 2)
    elif pi_mode == 'flat':
        production_insurance_amount = round(pi_flat, 2)
    else:
        production_insurance_amount = 0.0

    # Group by COA section (by account_code range)
    # Build a lookup: section_start → {estimated, actual, account_name}
    section_map = {}
    for start, name in FP_COA_SECTIONS:
        section_map[start] = {"code": start, "account": name, "estimated": 0.0, "actual": 0.0}

    # section_for_code is module-level (shared with the mobile /api/v1
    # summary so app grouping can never drift from top-sheet grouping).

    # Per-department fringe pots: keyed by the LABOR section the fringe
    # came from (that is the department the 6500 line is named for).
    # Computed lines (the fringe / auto-calc lines themselves) calc as
    # zero, so summing every line here cannot double count the pots.
    section_fringe = {start: 0.0 for start, _ in FP_COA_SECTIONS}
    for ln in lines:
        sec = section_for_code(ln.account_code)
        if sec is not None and sec in section_map:
            section_map[sec]["estimated"] += line_totals[ln.id]["est_total"]
            if ln.is_labor:
                section_fringe[sec] += float(line_totals[ln.id].get("fringe_amount", 0) or 0)

    # Inject the computed amounts into their home sections.
    # 2026-04 renumber: Insurance moved 14000 → 6000; Administrative 15000 → 6500.
    if workers_comp_amount and 6000 in section_map:
        section_map[6000]["estimated"] += workers_comp_amount
    if production_insurance_amount and 6000 in section_map:
        section_map[6000]["estimated"] += production_insurance_amount
    if payroll_fee_amount and 6500 in section_map:
        section_map[6500]["estimated"] += payroll_fee_amount
    # Every department's fringe pot lands in 6500 Administrative (Phase 4);
    # the labor section itself carries wages only, so its variance does
    # not move when fringes post.
    if fringe_rollup_amount and FRINGE_HOME_SECTION in section_map:
        section_map[FRINGE_HOME_SECTION]["estimated"] += fringe_rollup_amount

    for code, actual_sum in actuals_by_code.items():
        if code is None:
            continue
        sec = section_for_code(int(code))
        if sec is not None and sec in section_map:
            section_map[sec]["actual"] += float(actual_sum)

    # Build ordered rows, skip empty sections
    rows = []
    subtotal_est = 0.0
    subtotal_act = 0.0
    for start, _ in FP_COA_SECTIONS:
        sec = section_map[start]
        if sec["estimated"] == 0.0 and sec["actual"] == 0.0:
            continue
        variance = sec["estimated"] - sec["actual"]
        rows.append({
            "code":      sec["code"],
            "account":   sec["account"],
            "estimated": round(sec["estimated"], 2),
            "actual":    round(sec["actual"], 2),
            "variance":  round(variance, 2),
        })
        subtotal_est += sec["estimated"]
        subtotal_act += sec["actual"]

    fee_pct     = float(budget.company_fee_pct)
    dispersed   = bool(getattr(budget, 'company_fee_dispersed', False))
    # Fee mode: 'pct' (default — fee = pct × eligible base) or 'flat'
    # (fee = fixed dollar amount, ignores pct entirely). 2026-05-06.
    fee_mode    = (getattr(budget, 'company_fee_mode', None) or 'pct').lower()
    fee_flat    = float(getattr(budget, 'company_fee_flat', 0) or 0)

    # Sections the user has excluded from the Prod Company Fee base.
    # Default = empty (every section contributes). MMB/ShowBiz convention
    # is "A through K" — fee on labor + equipment, NOT on insurance /
    # administrative / distribution etc. Rather than hard-code which
    # sections are "pass-through", we default-include all sections but
    # let super-admins and project editors tick boxes in budget Settings
    # to exempt specific sections per project.
    import json as _json_fee
    _raw_excl = getattr(budget, 'fee_excluded_sections', None)
    try:
        _excluded_codes = set(int(c) for c in (_json_fee.loads(_raw_excl) if _raw_excl else []))
    except Exception:
        _excluded_codes = set()
    # The Prod Company Fee line itself (6800) is ALWAYS excluded — you
    # can't charge a production fee on the production fee line.
    _excluded_codes.add(6800)

    # Mark each row with its fee-eligibility so the template can render
    # a plain-English "(fee-exempt)" tag inline. `fee_applies` is the
    # authoritative flag; templates should read this rather than reach
    # back into budget.fee_excluded_sections.
    # `fringe_in_section` carries the labor-fringe portion of that
    # section's total so the fee-base math can subtract it without the
    # template needing to know how it was computed.
    # The fringe sits in 6500 now, so that is the only row carrying a
    # fringe portion to subtract from the fee base.
    for row in rows:
        row["fee_applies"] = row["code"] not in _excluded_codes
        row["fringe_in_section"] = (round(fringe_rollup_amount, 2)
                                    if row["code"] == FRINGE_HOME_SECTION else 0.0)

    # Industry-standard default: fringes (P&W, P/H/W, etc.) on labor
    # lines pass through without the Prod Co Fee marked up on them. The
    # fee_exclude_fringes Budget flag — TRUE by default — subtracts
    # each section's labor-fringe total from the base before the fee
    # multiplier is applied, in both flat and dispersed modes.
    exclude_fringes = bool(getattr(budget, 'fee_exclude_fringes', True))

    def _row_fee_base(row):
        """Eligible portion of a row that the fee SHOULD apply to."""
        if not row["fee_applies"]:
            return 0.0
        base = row["estimated"]
        if exclude_fringes:
            # 6500's total contains every department's fringe pot; take
            # it out of the fee base when fringes are fee-exempt.
            base -= row["fringe_in_section"]
        return max(base, 0.0)

    # Fee base = sum of (eligible portion - fringes) across rows.
    fee_base = sum(_row_fee_base(r) for r in rows)

    # Compute the company fee total. Mode 'flat' uses a fixed dollar
    # amount regardless of the eligible base (still respects exempt
    # sections + fringes for the dispersed allocation, just not for the
    # total itself). Mode 'pct' multiplies fee_base × fee_pct.
    if fee_mode == 'flat':
        company_fee_est = round(fee_flat, 2)
        # Effective rate used to disperse the flat fee proportionally
        # across eligible (non-exempt, post-fringe) rows. Falls back to
        # 0 when the eligible base is 0 to avoid div-by-zero (in that
        # case the flat fee shows as a single line item even if the
        # user picked 'dispersed' — there's nothing to disperse into).
        effective_rate = (fee_flat / fee_base) if fee_base > 0 else 0.0
    else:
        company_fee_est = round(fee_base * fee_pct, 2)
        effective_rate = fee_pct

    # ── Per-LINE dispersal (owner 2026-09-04: "disperse across lines") ──
    # Each budget line gets an explicit whole-dollar fee share: the user's
    # stored override (BudgetLine.fee_disperse_amount) when set, else an
    # auto first pass = round(line fee base × effective rate) to the
    # nearest dollar. Section rows sum their lines' shares (plus a rounded
    # share for the auto-injected WC / PI / Payroll Fee amounts, which
    # have no BudgetLine to edit), and the fee TOTAL becomes the sum of
    # the shares — so hand-tuned line amounts flow all the way up.
    # Overrides survive toggling dispersal off/on (the column is never
    # cleared by the toggle) and are respected even on fee-exempt lines
    # (an explicit override is explicit user intent).
    fee_by_line = {}      # line_id → dollars (override or auto)
    fee_line_auto = {}    # line_id → True when auto (no stored override)
    fee_pseudo_by_sec = {}  # section code → rounded share for WC/PI/PF injects
    if dispersed:
        sec_fee_sums = {}
        for ln in lines:
            sec = section_for_code(ln.account_code)
            res = line_totals.get(ln.id) or {}
            base = float(res.get("est_total", 0) or 0)   # excludes fringe (calc_line)
            # Section exemption beats everything — a section ticked exempt
            # in Settings gets NO fee, even on lines carrying a stored
            # per-line override (user 2026-09-09: "I select sections to not
            # apply the fee to and it doesn't take"). The override value
            # stays stored, dormant, and comes back if the section is
            # un-exempted.
            if sec is not None and sec in _excluded_codes:
                continue
            eligible = (sec is not None and base > 0)
            ov = getattr(ln, 'fee_disperse_amount', None)
            if ov is not None:
                amt = round(float(ov), 2)
                fee_line_auto[ln.id] = False
            elif eligible:
                # int(x + .5) not round(): matches JS Math.round (Python
                # round() is banker's rounding — round(2.5) == 2 — and the
                # client recomputes autos live with Math.round).
                amt = float(int(base * effective_rate + 0.5))
                fee_line_auto[ln.id] = True
            else:
                continue
            fee_by_line[ln.id] = amt
            if sec is not None:
                sec_fee_sums[sec] = sec_fee_sums.get(sec, 0.0) + amt
        # Auto-injected amounts (no BudgetLine): rounded auto share only.
        _pseudo = [(workers_comp_amount, 6000),
                   (production_insurance_amount, 6000),
                   (payroll_fee_amount, 6500)]
        if not exclude_fringes:
            # Fringes get a dispersed-fee share only when the fee applies
            # to fringes at all — one share per department line, in 6500.
            _pseudo += [(_fr, FRINGE_HOME_SECTION)
                        for _frsec, _fr in section_fringe.items() if _fr]
        for _amt, _sec in _pseudo:
            if _amt and _sec not in _excluded_codes:
                _share = float(int(_amt * effective_rate + 0.5))
                if _share:
                    fee_pseudo_by_sec[_sec] = fee_pseudo_by_sec.get(_sec, 0.0) + _share
                    sec_fee_sums[_sec] = sec_fee_sums.get(_sec, 0.0) + _share
        for row in rows:
            raw = row["estimated"]
            row["raw_estimated"] = raw
            fee_amt = round(sec_fee_sums.get(row["code"], 0.0), 2)
            row["fee_amount"] = fee_amt
            row["estimated"]  = round(raw + fee_amt, 2)
        # Fee total = sum of the explicit shares (may differ from
        # pct × base by the per-line dollar rounding + any overrides —
        # intentional; the user tunes lines and the total follows).
        company_fee_est = round(sum(sec_fee_sums.values()), 2)
        grand_total_est = round(subtotal_est + company_fee_est, 2)
    else:
        for row in rows:
            row["raw_estimated"] = row["estimated"]
            row["fee_amount"]    = 0.0
        grand_total_est = round(subtotal_est + company_fee_est, 2)

    grand_total_act = subtotal_act   # no fee on actuals (pass-through)
    grand_variance  = grand_total_est - grand_total_act

    return {
        "rows":              rows,
        # Per-line calc results ({line_id: calc_line(...) dict}) so callers
        # that need both the roll-up AND line detail (mobile /api/v1 budget
        # summary) get them from ONE computation — additive key, existing
        # callers unaffected.
        "line_totals":       line_totals,
        "subtotal_estimated": round(subtotal_est, 2),
        "subtotal_actual":    round(subtotal_act, 2),
        "company_fee_pct":    fee_pct,
        "company_fee_mode":   fee_mode,
        "company_fee_flat":   round(fee_flat, 2),
        "company_fee":        round(company_fee_est, 2),
        "company_fee_base":   round(fee_base, 2),
        "company_fee_excluded_codes": sorted(_excluded_codes),
        "company_fee_exclude_fringes": exclude_fringes,
        "company_fee_total_fringes":   round(sum(section_fringe.values()), 2),
        "company_fee_dispersed": dispersed,
        # Per-line dispersal detail (2026-09-04): {line_id: dollars} shares,
        # which of them are auto vs user overrides, the rounded shares given
        # to the auto-injected WC/PI/PF amounts (keyed by section), and the
        # effective rate autos were computed at (pct, or flat ÷ base).
        "fee_by_line":        fee_by_line,
        "fee_line_auto":      fee_line_auto,
        "fee_pseudo_by_sec":  fee_pseudo_by_sec,
        "company_fee_effective_rate": effective_rate,
        "grand_total_estimated": round(grand_total_est, 2),
        "grand_total_actual":    round(grand_total_act, 2),
        "grand_variance":        round(grand_variance, 2),
        "gross_labor_wages":     round(gross_labor_wages, 2),
        "workers_comp_pct":      workers_comp_pct,
        # Always on since Phase 4 (kept for templates / API that read it).
        "fringe_rollup":         True,
        "fringe_rollup_amount":  fringe_rollup_amount,
        # {labor section_code: fringe $} — one entry per department with
        # fringe; each is the estimate of that department's "Payroll
        # Fringes — <Department>" line in 6500 Administrative.
        "fringe_by_section":     {_frsec: round(_fr, 2)
                                  for _frsec, _fr in section_fringe.items() if _fr},
        "fringe_home_section":   FRINGE_HOME_SECTION,
        "workers_comp_amount":   workers_comp_amount,
        "payroll_fee_pct":       payroll_fee_pct,
        "payroll_fee_amount":    payroll_fee_amount,
        "production_insurance_mode":   pi_mode,
        "production_insurance_pct":    pi_pct,
        "production_insurance_flat":   pi_flat,
        "production_insurance_amount": production_insurance_amount,
    }


def calc_line_detail(line, schedule_days, fringe_configs, payroll_profile=None, payroll_week_start=0):
    """
    Verbose payroll breakdown for the View Calc popover.
    Returns per-week ST/OT/DT hours + costs, plus totals and the rule description.
    Read-only display data only — does not affect any stored values.
    """
    from datetime import timedelta
    from collections import defaultdict

    rate      = _float(line.rate)
    qty       = 1.0 if line.is_labor else _float(line.quantity, 1.0)
    rate_type = line.rate_type or 'day_10'
    hours_pd  = RATE_TYPE_HOURS.get(rate_type)

    cfg        = fringe_configs.get(line.fringe_type) if fringe_configs else None
    ot_applies = getattr(cfg, 'ot_applies', True) if cfg is not None else True
    eff_prof   = payroll_profile if ot_applies else None
    use_hourly = bool(eff_prof and hours_pd)
    week_start = int(payroll_week_start or 0)

    def week_key(d):
        return d - timedelta(days=(d.weekday() - week_start) % 7)

    active  = [d for d in sorted(schedule_days, key=lambda x: x.date) if d.day_type != 'off']
    by_week = defaultdict(list)
    for d in active:
        by_week[week_key(d.date)].append(d)

    weeks_out = []

    if use_hourly:
        daily_st = eff_prof.daily_st_hours
        daily_dt = eff_prof.daily_dt_hours
        weekly_st = eff_prof.weekly_st_hours
        seventh   = eff_prof.seventh_day_rule
        ot_mult   = _float(eff_prof.ot_multiplier, 1.5)
        dt_mult   = _float(eff_prof.dt_multiplier, 2.0)
        hourly    = rate / hours_pd
        wk_accum  = defaultdict(float)
        wk_work   = defaultdict(int)

        for wk in sorted(by_week):
            st_h = ot_h = dt_h = 0.0
            for d in by_week[wk]:
                if d.day_type in ('work', 'travel'):
                    ot_added = _float(getattr(d, 'est_ot_hours', None), 0.0)
                    total_h = hours_pd + ot_added
                    wk_work[wk] += 1
                    is7 = (seventh == 'ot_all' and wk_work[wk] == 7)
                    if is7:
                        d_st, d_ot, d_dt = 0.0, min(total_h, 8.0), max(0.0, total_h - 8.0)
                    else:
                        # Typed-in overtime is paid as overtime (see
                        # _run_payroll_calc); only base hours are split.
                        d_st, d_ot, d_dt = calc_day_labor_hours(hours_pd, daily_st, daily_dt)
                        if weekly_st is not None:
                            rem = max(0.0, float(weekly_st) - wk_accum[wk])
                            if d_st > rem:
                                d_ot += d_st - rem
                                d_st  = rem
                            wk_accum[wk] += d_st
                        d_ot += ot_added
                else:
                    m = (_float(d.rate_multiplier, 1.0) if d.day_type == 'custom'
                         else DAY_TYPE_MULTIPLIERS.get(d.day_type, 0.0))
                    d_st, d_ot, d_dt = hours_pd * m, 0.0, 0.0
                    if m > 0 and d.day_type != 'kill_fee':
                        d_ot = _float(getattr(d, 'est_ot_hours', None), 0.0)
                st_h += d_st
                ot_h += d_ot
                dt_h += d_dt

            weeks_out.append({
                'week_of':  wk.strftime('%-m/%-d/%y'),
                'days':     len(by_week[wk]),
                'st_hours': round(st_h, 2),
                'ot_hours': round(ot_h, 2),
                'dt_hours': round(dt_h, 2),
                'st_cost':  round(hourly * st_h * qty, 2),
                'ot_cost':  round(hourly * ot_mult * ot_h * qty, 2),
                'dt_cost':  round(hourly * dt_mult * dt_h * qty, 2),
            })
    else:
        for wk in sorted(by_week):
            wk_days = by_week[wk]
            cost = sum(
                rate * (DAY_TYPE_MULTIPLIERS.get(d.day_type, 0.0)
                        if d.day_type != 'custom'
                        else _float(getattr(d, 'rate_multiplier', 1.0), 1.0))
                for d in wk_days
            ) * qty
            weeks_out.append({
                'week_of':  wk.strftime('%-m/%-d/%y'),
                'days':     len(wk_days),
                'st_hours': None, 'ot_hours': None, 'dt_hours': None,
                'st_cost':  round(cost, 2), 'ot_cost': 0.0, 'dt_cost': 0.0,
            })

    # Authoritative totals from existing calc
    if schedule_days:
        totals = calc_line_from_schedule(line, schedule_days, fringe_configs,
                                         payroll_profile, payroll_week_start)
    else:
        totals = calc_line(line, fringe_configs)

    # Rule description
    if not ot_applies:
        rule = 'Exempt fringe — no OT/DT'
    elif eff_prof:
        parts = []
        if eff_prof.daily_st_hours:
            parts.append(f'OT after {float(eff_prof.daily_st_hours):.0f}h/day')
        if eff_prof.weekly_st_hours:
            parts.append(f'OT after {float(eff_prof.weekly_st_hours):.0f}h/week')
        if eff_prof.seventh_day_rule == 'ot_all':
            parts.append('7th-day OT')
        if not parts:
            parts.append('flat rate')
        rule = f'{eff_prof.name}: {", ".join(parts)}'
    else:
        rule = 'No payroll profile — flat rate'

    # Hourly rates (only meaningful when rate type has defined hours/day)
    if use_hourly and hours_pd:
        ot_mult_val = _float(eff_prof.ot_multiplier, 1.5) if eff_prof else 1.5
        dt_mult_val = _float(eff_prof.dt_multiplier, 2.0) if eff_prof else 2.0
        st_hourly = round(rate / hours_pd, 4)
        ot_hourly = round(st_hourly * ot_mult_val, 4)
        dt_hourly = round(st_hourly * dt_mult_val, 4)
    else:
        st_hourly = ot_hourly = dt_hourly = None

    return {
        'label':          line.description or line.account_name,
        'rate':           rate,
        'rate_type':      rate_type,
        'hours_per_day':  hours_pd,
        'st_hourly':      st_hourly,
        'ot_hourly':      ot_hourly,
        'dt_hourly':      dt_hourly,
        'qty':            qty,
        'fringe_type':    line.fringe_type,
        'ot_applies':     ot_applies,
        'rule':           rule,
        'total_days':     len(active),
        'total_st_hours': round(sum(w['st_hours'] or 0 for w in weeks_out), 2),
        'total_ot_hours': round(sum(w['ot_hours'] or 0 for w in weeks_out), 2),
        'total_dt_hours': round(sum(w['dt_hours'] or 0 for w in weeks_out), 2),
        'weeks':          weeks_out,
        'st_cost':        totals.get('st_amount', totals.get('subtotal', 0.0)),
        'ot_cost':        totals.get('ot_amount', 0.0),
        'dt_cost':        totals.get('dt_amount', 0.0),
        'fringe_cost':    totals['fringe_amount'],
        'agent_cost':     totals['agent_amount'],
        'total_cost':     totals['total'],
    }


def seed_fringes(db_session):
    """Seed global fringe defaults. Creates missing rows and syncs all default
    fields on existing rows whose rate is still the original 0 placeholder.

    Historical note: earlier versions of this app seeded N / U / S / I / D
    with rate=0, so every labor line using them computed a $0 fringe. We
    overwrite any row whose current rate is 0 but whose default is non-zero,
    and always keep ot_applies current."""
    from models import FringeConfig
    from decimal import Decimal
    for ft, label, rate, is_flat, flat_amt, ot_applies in FP_FRINGE_DEFAULTS:
        existing = db_session.query(FringeConfig).filter_by(
            project_id=None, fringe_type=ft
        ).first()
        if not existing:
            db_session.add(FringeConfig(
                project_id=None,
                fringe_type=ft,
                label=label,
                rate=rate,
                is_flat=is_flat,
                flat_amount=flat_amt,
                ot_applies=ot_applies,
            ))
        else:
            # Always sync ot_applies in case column was just added
            existing.ot_applies = ot_applies
            # Heal stale rows: if rate is still 0 but the default is non-zero,
            # overwrite the rate and flat config. Don't touch rows that admins
            # have deliberately customized to a non-zero value.
            try:
                cur_rate = float(existing.rate or 0)
            except Exception:
                cur_rate = 0.0
            try:
                cur_flat = float(existing.flat_amount or 0)
            except Exception:
                cur_flat = 0.0
            default_nonzero = (rate and rate > 0) or (is_flat and flat_amt and flat_amt > 0)
            if default_nonzero and cur_rate == 0 and cur_flat == 0:
                existing.rate        = Decimal(str(rate))
                existing.is_flat     = is_flat
                existing.flat_amount = (Decimal(str(flat_amt)) if flat_amt is not None else None)
                existing.label       = label
    db_session.commit()


def seed_payroll_profiles(db_session):
    """Seed built-in payroll profiles if not already present."""
    from models import PayrollProfile
    for (name, desc, d_st, d_dt, ot_m, dt_m, w_st, w_ot_m, seventh, wk_start, sort) in SYSTEM_PAYROLL_PROFILES:
        exists = db_session.query(PayrollProfile).filter_by(
            name=name, is_system=True).first()
        if not exists:
            db_session.add(PayrollProfile(
                name=name, description=desc, is_system=True,
                daily_st_hours=d_st, daily_dt_hours=d_dt,
                ot_multiplier=ot_m, dt_multiplier=dt_m,
                weekly_st_hours=w_st, weekly_ot_multiplier=w_ot_m,
                seventh_day_rule=seventh,
                payroll_week_start=wk_start,
                sort_order=sort,
            ))
    db_session.commit()


# Which sections carry labor by default (for the FP Standard template). Any
# section not listed here seeds non-labor (False).
IS_LABOR_MAP = {
    1100: True,   # Development Labor
    2000: True,   # Production Staff
    2100: True,   # Talent
    2200: True,   # Casting
    4000: True,   # Post-Production Staff
}


def seed_standard_template(db_session):
    """Seed the 'FP Standard' budget template with all COA lines at $0.

    Derives from FP_COA_SECTIONS + IS_LABOR_MAP so the COA has a single
    source of truth (no parallel hardcoded list to drift).
    """
    from models import BudgetTemplate, BudgetTemplateLine

    existing = db_session.query(BudgetTemplate).filter_by(name="FP Standard").first()
    if existing:
        return

    tmpl = BudgetTemplate(
        name="FP Standard",
        description="Framework Productions standard budget template — all COA sections at $0"
    )
    db_session.add(tmpl)
    db_session.flush()

    for i, (code, name) in enumerate(FP_COA_SECTIONS):
        db_session.add(BudgetTemplateLine(
            template_id=tmpl.id,
            account_code=code,
            account_name=name,
            is_labor=IS_LABOR_MAP.get(code, False),
            sort_order=i,
        ))
    db_session.commit()


# ── Catalog seed ──────────────────────────────────────────────────────────────
# (code, name, label, group, is_labor, rate, qty, days, kit, fringe, union_fringe,
#  agent_pct, comp, unit)
FP_CATALOG_SEED = [
    # ── 1000 Development Rights & Story ──────────────────────────────────────
    (1000, "Development Rights & Story", "Story Rights / Option",          None, False, 5000, 1, 1, 0, None, None, 0.00, "expense",  "flat"),
    (1000, "Development Rights & Story", "Research",                       None, False, 1000, 1, 1, 0, None, None, 0.00, "expense",  "flat"),
    (1000, "Development Rights & Story", "Pitch Deck",                     None, False, 1500, 1, 1, 0, None, None, 0.00, "expense",  "flat"),
    (1000, "Development Rights & Story", "Sizzle / Proof-of-Concept Edit", None, False, 3000, 1, 1, 0, None, None, 0.00, "expense",  "flat"),
    (1000, "Development Rights & Story", "Legal (Development)",            None, False, 1500, 1, 1, 0, None, None, 0.00, "expense",  "flat"),
    (1000, "Development Rights & Story", "Development Office / Admin",     None, False, 1000, 1, 1, 0, None, None, 0.00, "expense",  "month"),
    (1000, "Development Rights & Story", "Treatment / Outline",            None, False,  500, 1, 1, 0, None, None, 0.00, "expense",  "flat"),
    (1000, "Development Rights & Story", "Script Copies (Dev)",            None, False,  100, 1, 1, 0, None, None, 0.00, "purchase", "flat"),

    # ── 1100 Development Labor (key personnel only) ──────────────────────────
    (1100, "Development Labor", "Development Executive Producer", "Development", True, 1500, 1, 1, 0, "N", None, 0.00, "labor", "day"),
    (1100, "Development Labor", "Development Producer",           "Development", True, 1200, 1, 1, 0, "N", None, 0.00, "labor", "day"),
    (1100, "Development Labor", "Showrunner",                     "Development", True, 1500, 1, 1, 0, "N", None, 0.00, "labor", "day"),
    (1100, "Development Labor", "Writer (Development)",           "Development", True, 1200, 1, 1, 0, "N", None, 0.00, "labor", "day"),
    (1100, "Development Labor", "Creative Director (Dev)",        "Development", True, 1200, 1, 1, 0, "N", None, 0.00, "labor", "day"),
    (1100, "Development Labor", "Story Consultant",               "Development", True,  800, 1, 1, 0, "N", None, 0.00, "labor", "day"),

    # ── 2000 Production Staff — ATL Executives ───────────────────────────────
    (2000, "Production Staff", "Director",                  "Executives", True, 1500, 1, 1, 0, "N", "D", 0.00, "labor", "day"),
    (2000, "Production Staff", "Executive Producer",        "Executives", True, 1200, 1, 1, 0, "N", "N", 0.00, "labor", "day"),
    (2000, "Production Staff", "Producer",                  "Executives", True, 1000, 1, 1, 0, "N", "N", 0.00, "labor", "day"),
    (2000, "Production Staff", "Creative Director",         "Executives", True, 1200, 1, 1, 0, "N", "N", 0.00, "labor", "day"),
    (2000, "Production Staff", "Writer Fee",                "Executives", False,   0, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    # ── 2000 Production Staff — Production Management ────────────────────────
    (2000, "Production Staff", "Line Producer",             "Production", True, 1200, 1, 1, 0, "N", "D", 0.00, "labor", "day"),
    (2000, "Production Staff", "UPM",                       "Production", True, 1000, 1, 1, 0, "N", "D", 0.00, "labor", "day"),
    (2000, "Production Staff", "Supervising Producer",      "Production", True,  800, 1, 1, 0, "N", "N", 0.00, "labor", "day"),
    (2000, "Production Staff", "Production Supervisor",     "Production", True,  900, 1, 1, 0, "N", "N", 0.00, "labor", "day"),
    (2000, "Production Staff", "Production Coordinator",    "Production", True,  750, 1, 1, 0, "N", "N", 0.00, "labor", "day"),
    (2000, "Production Staff", "APOC",                      "Production", True,  800, 1, 1, 0, "N", "N", 0.00, "labor", "day"),
    (2000, "Production Staff", "Production Accountant",     "Production", True,  900, 1, 1, 0, "N", "N", 0.00, "labor", "day"),
    (2000, "Production Staff", "Payroll Coordinator",       "Production", True,  650, 1, 1, 0, "N", "N", 0.00, "labor", "day"),
    (2000, "Production Staff", "Travel Coordinator",        "Production", True,  650, 1, 1, 0, "N", "N", 0.00, "labor", "day"),
    (2000, "Production Staff", "Production Secretary",      "Production", True,  650, 1, 1, 0, "N", "N", 0.00, "labor", "day"),
    # ── 2000 Production Staff — Direction / AD ───────────────────────────────
    (2000, "Production Staff", "Live Director",             "Direction / AD", True,  700, 1, 1, 0, "N", "D", 0.00, "labor", "day"),
    (2000, "Production Staff", "1st AD",                    "Direction / AD", True,  900, 1, 1, 0, "N", "D", 0.00, "labor", "day"),
    (2000, "Production Staff", "2nd AD",                    "Direction / AD", True,  750, 1, 1, 0, "N", "D", 0.00, "labor", "day"),
    (2000, "Production Staff", "2nd 2nd AD",                "Direction / AD", True,  650, 1, 1, 0, "N", "D", 0.00, "labor", "day"),
    (2000, "Production Staff", "Script Supervisor",         "Direction / AD", True,  750, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Key PA",                    "Direction / AD", True,  350, 1, 1, 0, "N", "N", 0.00, "labor", "day"),
    (2000, "Production Staff", "Set PA",                    "Direction / AD", True,  300, 1, 1, 0, "N", "N", 0.00, "labor", "day"),
    (2000, "Production Staff", "Office PA",                 "Direction / AD", True,  300, 1, 1, 0, "N", "N", 0.00, "labor", "day"),
    (2000, "Production Staff", "Second Unit Director",      "Direction / AD", True, 1200, 1, 1, 0, "N", "D", 0.00, "labor", "day"),
    # ── 2000 Production Staff — Camera ───────────────────────────────────────
    (2000, "Production Staff", "Director of Photography",   "Camera", True, 1200, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Camera Operator",           "Camera", True,  900, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Robotic Camera Operator",   "Camera", True,  500, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "1st AC",                    "Camera", True,  800, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "2nd AC",                    "Camera", True,  650, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "DIT",                       "Camera", True,  850, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Steadicam Operator",        "Camera", True,  900, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Data Wrangler",             "Camera", True,  700, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Second Unit DP",            "Camera", True, 1000, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Video Engineer",            "Camera", True,  750, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "VTR Operator",              "Camera", True,  650, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    # ── 2000 Production Staff — Grip & Electric ──────────────────────────────
    (2000, "Production Staff", "Lighting Designer",         "Grip & Electric", True, 1000, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Gaffer",                    "Grip & Electric", True,  825, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Key Grip",                  "Grip & Electric", True,  825, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Best Boy Electric",         "Grip & Electric", True,  800, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Best Boy Grip",             "Grip & Electric", True,  800, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Electric",                  "Grip & Electric", True,  775, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Grip",                      "Grip & Electric", True,  775, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Generator Operator",        "Grip & Electric", True,  775, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Swing (Electric)",          "Grip & Electric", True,  750, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Swing (Grip)",              "Grip & Electric", True,  750, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    # ── 2000 Production Staff — Sound ────────────────────────────────────────
    (2000, "Production Staff", "Sound Mixer",               "Sound", True,  900, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Boom Operator",             "Sound", True,  650, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Utility Sound",             "Sound", True,  750, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    # ── 2000 Production Staff — Art Department ───────────────────────────────
    (2000, "Production Staff", "Production Designer",       "Art", True, 1000, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Art Director",              "Art", True,  825, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Set Dresser",               "Art", True,  775, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Props Master",              "Art", True,  825, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Props Assistant",           "Art", True,  650, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    # ── 2000 Production Staff — Hair & Makeup ────────────────────────────────
    (2000, "Production Staff", "Key Makeup Artist",         "Hair & Makeup", True, 825, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Makeup Artist",             "Hair & Makeup", True, 775, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Hair Stylist",              "Hair & Makeup", True, 825, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "HMU (Hair & Makeup)",       "Hair & Makeup", True, 800, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "SFX Makeup Artist",         "Hair & Makeup", True, 900, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    # ── 2000 Production Staff — Wardrobe ─────────────────────────────────────
    (2000, "Production Staff", "Wardrobe Stylist",          "Wardrobe", True, 825, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Wardrobe Assistant",        "Wardrobe", True, 650, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    # ── 2000 Production Staff — Locations ────────────────────────────────────
    (2000, "Production Staff", "Location Manager",          "Locations", True, 900, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Location Assistant",        "Locations", True, 650, 1, 1, 0, "N", "N", 0.00, "labor", "day"),
    # ── 2000 Production Staff — Transportation ───────────────────────────────
    (2000, "Production Staff", "Transportation Coordinator","Transportation", True, 800, 1, 1, 0, "N", "N", 0.00, "labor", "day"),
    (2000, "Production Staff", "Driver (Captain)",          "Transportation", True, 700, 1, 1, 0, "N", "N", 0.00, "labor", "day"),
    (2000, "Production Staff", "Driver",                    "Transportation", True, 600, 1, 1, 0, "N", "N", 0.00, "labor", "day"),
    # ── 2000 Production Staff — Control Room ─────────────────────────────────
    (2000, "Production Staff", "Technical Producer",        "Control Room", True, 1000, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Technical Director",        "Control Room", True,  900, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Graphics and Playback",     "Control Room", True,  500, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "Switcher Operator",         "Control Room", True,  750, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    # ── 2000 Production Staff — EPK / BTS ────────────────────────────────────
    (2000, "Production Staff", "EPK Videographer",          "EPK / BTS", True, 800, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (2000, "Production Staff", "EPK Photographer",          "EPK / BTS", True, 750, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    # ── 2000 Production Staff — Craft Services ───────────────────────────────
    (2000, "Production Staff", "Craft Services Coordinator","Craft Services", True, 600, 1, 1, 0, "N", "N", 0.00, "labor", "day"),

    # ── 2100 Talent ──────────────────────────────────────────────────────────
    (2100, "Talent", "Principal Talent",   None, True,  825, 1, 1, 0, "N", "S", 0.10, "labor",   "day"),
    (2100, "Talent", "Host",                None, True, 1000, 1, 1, 0, "N", "S", 0.10, "labor",   "day"),
    (2100, "Talent", "Stunt Performer",     None, True,  825, 1, 1, 0, "N", "S", 0.10, "labor",   "day"),
    (2100, "Talent", "Extra / Background",  None, True,  200, 1, 1, 0, "N", "S", 0.00, "labor",   "day"),
    (2100, "Talent", "Voice Over Talent",   None, False, 500, 1, 1, 0, None, None, 0.00, "expense","session"),

    # ── 2200 Casting ─────────────────────────────────────────────────────────
    (2200, "Casting", "Casting Director",  None, True,  900, 1, 1, 0, "N", None, 0.00, "labor",   "day"),
    (2200, "Casting", "Casting Associate", None, True,  650, 1, 1, 0, "N", None, 0.00, "labor",   "day"),
    (2200, "Casting", "Casting Space",     None, False, 500, 1, 1, 0, None, None, 0.00, "expense", "day"),
    (2200, "Casting", "Casting Tapes",     None, False, 200, 1, 1, 0, None, None, 0.00, "expense", "flat"),

    # ── 2300 Rehearsal ───────────────────────────────────────────────────────
    (2300, "Rehearsal", "Rehearsal Space", None, False, 500, 1, 1, 0, None, None, 0.00, "expense", "day"),
    (2300, "Rehearsal", "Choreographer",   None, True,  800, 1, 1, 0, "N", None, 0.00, "labor",   "day"),
    (2300, "Rehearsal", "Table Read",      None, False, 300, 1, 1, 0, None, None, 0.00, "expense", "flat"),

    # ── 2600 Camera Equipment ────────────────────────────────────────────────
    (2600, "Camera Equipment", "Camera Package Rental",     None, False, 1500, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (2600, "Camera Equipment", "Lens Kit Rental",           None, False,  500, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (2600, "Camera Equipment", "Monitor Rental",            None, False,  150, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (2600, "Camera Equipment", "Gimbal / Stabilizer",       None, False,  200, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (2600, "Camera Equipment", "Drone Package",             None, False,  800, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (2600, "Camera Equipment", "Teleprompter Rental",       None, False,  300, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (2600, "Camera Equipment", "Media Cards / Hard Drives", None, False,  300, 1, 1, 0, None, None, 0.00, "purchase","flat"),
    (2600, "Camera Equipment", "Camera Expendables",        None, False,  100, 1, 1, 0, None, None, 0.00, "purchase","flat"),

    # ── 2700 Grip & Electric Equipment ───────────────────────────────────────
    (2700, "Grip & Electric Equipment", "Lighting Package",          None, False, 1500, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (2700, "Grip & Electric Equipment", "Grip Package",              None, False,  800, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (2700, "Grip & Electric Equipment", "Generator Rental",          None, False,  400, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (2700, "Grip & Electric Equipment", "Additional Fixtures",       None, False,  300, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (2700, "Grip & Electric Equipment", "Expendables (Gels/Tape)",   None, False,  300, 1, 1, 0, None, None, 0.00, "purchase","flat"),
    (2700, "Grip & Electric Equipment", "Extension Cords / Stingers",None, False,  100, 1, 1, 0, None, None, 0.00, "purchase","flat"),

    # ── 2800 Sound Equipment ─────────────────────────────────────────────────
    (2800, "Sound Equipment", "Sound Package Rental",   None, False, 600, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (2800, "Sound Equipment", "Wireless Mic Kit",       None, False, 200, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (2800, "Sound Equipment", "Walkie Talkies",         None, False, 200, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (2800, "Sound Equipment", "IFB System",             None, False, 150, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (2800, "Sound Equipment", "Audio Playback System",  None, False, 400, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (2800, "Sound Equipment", "Sound Expendables",      None, False, 100, 1, 1, 0, None, None, 0.00, "purchase","flat"),

    # ── 2900 Control Room Equipment ──────────────────────────────────────────
    (2900, "Control Room Equipment", "Control Room Rental",     None, False, 2000, 1, 1, 0, None, None, 0.00, "rental", "day"),
    (2900, "Control Room Equipment", "Video Playback System",   None, False,  500, 1, 1, 0, None, None, 0.00, "rental", "day"),
    (2900, "Control Room Equipment", "Switcher / Mixer Rental", None, False,  400, 1, 1, 0, None, None, 0.00, "rental", "day"),
    (2900, "Control Room Equipment", "Broadcast Equipment",     None, False, 1000, 1, 1, 0, None, None, 0.00, "rental", "day"),

    # ── 3000 Art & Sets Costs ────────────────────────────────────────────────
    (3000, "Art & Sets Costs", "Props Purchase",      None, False,  500, 1, 1, 0, None, None, 0.00, "purchase", "flat"),
    (3000, "Art & Sets Costs", "Props Rental",        None, False,  300, 1, 1, 0, None, None, 0.00, "rental",   "flat"),
    (3000, "Art & Sets Costs", "Set Dressing / Décor",None, False,  500, 1, 1, 0, None, None, 0.00, "purchase", "flat"),
    (3000, "Art & Sets Costs", "Fabrication / Build", None, False, 1000, 1, 1, 0, None, None, 0.00, "expense",  "flat"),
    (3000, "Art & Sets Costs", "Printing / Signage",  None, False,  300, 1, 1, 0, None, None, 0.00, "expense",  "flat"),
    (3000, "Art & Sets Costs", "Art Supplies",        None, False,  200, 1, 1, 0, None, None, 0.00, "purchase", "flat"),
    (3000, "Art & Sets Costs", "Floral / Greenery",   None, False,  400, 1, 1, 0, None, None, 0.00, "purchase", "flat"),

    # ── 3100 Hair & Makeup Costs ─────────────────────────────────────────────
    (3100, "Hair & Makeup Costs", "Makeup Supplies / Kit", None, False, 200, 1, 1, 0, None, None, 0.00, "purchase", "flat"),
    (3100, "Hair & Makeup Costs", "Hair Supplies / Kit",   None, False, 150, 1, 1, 0, None, None, 0.00, "purchase", "flat"),
    (3100, "Hair & Makeup Costs", "SFX Makeup Supplies",   None, False, 400, 1, 1, 0, None, None, 0.00, "purchase", "flat"),
    (3100, "Hair & Makeup Costs", "Touch-Up Supplies",     None, False, 100, 1, 1, 0, None, None, 0.00, "purchase", "flat"),

    # ── 3200 Wardrobe Costs ──────────────────────────────────────────────────
    (3200, "Wardrobe Costs", "Wardrobe Purchase",       None, False, 500, 1, 1, 0, None, None, 0.00, "purchase", "flat"),
    (3200, "Wardrobe Costs", "Wardrobe Rental",         None, False, 300, 1, 1, 0, None, None, 0.00, "rental",   "flat"),
    (3200, "Wardrobe Costs", "Alterations / Tailoring", None, False, 200, 1, 1, 0, None, None, 0.00, "expense",  "flat"),
    (3200, "Wardrobe Costs", "Laundry & Cleaning",      None, False, 150, 1, 1, 0, None, None, 0.00, "expense",  "flat"),
    (3200, "Wardrobe Costs", "Accessories",             None, False, 200, 1, 1, 0, None, None, 0.00, "purchase", "flat"),

    # ── 3300 Locations (pre-pro + on-shoot merged) ───────────────────────────
    (3300, "Locations", "Location Scout Day",        None, False,  500, 1, 1, 0, None, None, 0.00, "expense",  "day"),
    (3300, "Locations", "Tech Scout",                None, False,  500, 1, 1, 0, None, None, 0.00, "expense",  "day"),
    (3300, "Locations", "Pre-Production Office",     None, False, 2000, 1, 1, 0, None, None, 0.00, "expense",  "week"),
    (3300, "Locations", "Script Copies / Printing",  None, False,  100, 1, 1, 0, None, None, 0.00, "purchase", "flat"),
    (3300, "Locations", "Office Supplies (Pre-Pro)", None, False,  200, 1, 1, 0, None, None, 0.00, "purchase", "flat"),
    (3300, "Locations", "Location Fee",              None, False, 2000, 1, 1, 0, None, None, 0.00, "expense",  "day"),
    (3300, "Locations", "Permit Fee",                None, False,  500, 1, 1, 0, None, None, 0.00, "expense",  "flat"),
    (3300, "Locations", "Police / Fire Support",     None, False,  800, 1, 1, 0, None, None, 0.00, "expense",  "day"),
    (3300, "Locations", "Location Hold Fee",         None, False, 1000, 1, 1, 0, None, None, 0.00, "expense",  "day"),
    (3300, "Locations", "Location Cleaning",         None, False,  300, 1, 1, 0, None, None, 0.00, "expense",  "flat"),
    (3300, "Locations", "Damage Deposit",            None, False, 1000, 1, 1, 0, None, None, 0.00, "expense",  "flat"),
    (3300, "Locations", "Generator (Location)",      None, False,  400, 1, 1, 0, None, None, 0.00, "rental",   "day"),

    # ── 3400 Transportation ──────────────────────────────────────────────────
    (3400, "Transportation", "Cargo Van Rental",      None, False, 150, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (3400, "Transportation", "Cube Truck Rental",     None, False, 250, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (3400, "Transportation", "Passenger Van Rental",  None, False, 150, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (3400, "Transportation", "Production Car",        None, False, 100, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (3400, "Transportation", "Fuel",                  None, False, 100, 1, 1, 0, None, None, 0.00, "expense", "day"),
    (3400, "Transportation", "Parking",               None, False,  50, 1, 1, 0, None, None, 0.00, "expense", "day"),
    (3400, "Transportation", "Tolls",                 None, False,  30, 1, 1, 0, None, None, 0.00, "expense", "day"),
    (3400, "Transportation", "Mileage Reimbursement", None, False, 200, 1, 1, 0, None, None, 0.00, "expense", "flat"),

    # ── 3500 Travel ──────────────────────────────────────────────────────────
    (3500, "Travel", "Airfare",               None, False, 600, 1, 1, 0, None, None, 0.00, "expense", "each"),
    (3500, "Travel", "Hotel",                 None, False, 200, 1, 1, 0, None, None, 0.00, "expense", "night"),
    (3500, "Travel", "Per Diem",              None, False,  75, 1, 1, 0, None, None, 0.00, "expense", "day"),
    (3500, "Travel", "Ground Transportation", None, False, 100, 1, 1, 0, None, None, 0.00, "expense", "day"),
    (3500, "Travel", "Car Service",           None, False, 150, 1, 1, 0, None, None, 0.00, "expense", "trip"),
    (3500, "Travel", "Baggage Fees",          None, False,  60, 1, 1, 0, None, None, 0.00, "expense", "each"),
    (3500, "Travel", "Travel Agent Fee",      None, False, 200, 1, 1, 0, None, None, 0.00, "expense", "flat"),

    # ── 3600 Shipping ────────────────────────────────────────────────────────
    (3600, "Shipping", "Equipment Shipping", None, False, 500, 1, 1, 0, None, None, 0.00, "expense",  "flat"),
    (3600, "Shipping", "Courier / Messenger",None, False, 100, 1, 1, 0, None, None, 0.00, "expense",  "each"),
    (3600, "Shipping", "Overnight Shipping", None, False,  75, 1, 1, 0, None, None, 0.00, "expense",  "each"),
    (3600, "Shipping", "Packaging Supplies", None, False, 100, 1, 1, 0, None, None, 0.00, "purchase", "flat"),

    # ── 3700 Production Meals & Craft Services ───────────────────────────────
    (3700, "Production Meals & Craft Services", "Catering (Breakfast)",    None, False,  20, 30, 1, 0, None, None, 0.00, "expense", "person/day"),
    (3700, "Production Meals & Craft Services", "Catering (Lunch)",        None, False,  25, 30, 1, 0, None, None, 0.00, "expense", "person/day"),
    (3700, "Production Meals & Craft Services", "Craft Services (daily)",  None, False, 300, 1, 1, 0, None, None, 0.00, "expense", "day"),
    (3700, "Production Meals & Craft Services", "Craft Services Supplies", None, False, 150, 1, 1, 0, None, None, 0.00, "purchase","day"),
    (3700, "Production Meals & Craft Services", "Coffee Service",          None, False, 100, 1, 1, 0, None, None, 0.00, "expense", "day"),
    (3700, "Production Meals & Craft Services", "Catering Gratuity",       None, False, 100, 1, 1, 0, None, None, 0.00, "expense", "day"),

    # ── 3800 Sanitation ──────────────────────────────────────────────────────
    (3800, "Sanitation", "Portable Toilets",  None, False, 300, 1, 1, 0, None, None, 0.00, "rental",   "day"),
    (3800, "Sanitation", "Cleaning Crew",     None, False, 400, 1, 1, 0, None, None, 0.00, "expense",  "day"),
    (3800, "Sanitation", "Trash Removal",     None, False, 200, 1, 1, 0, None, None, 0.00, "expense",  "day"),
    (3800, "Sanitation", "Cleaning Supplies", None, False, 100, 1, 1, 0, None, None, 0.00, "purchase", "flat"),

    # ── 4000 Post-Production Staff ───────────────────────────────────────────
    (4000, "Post-Production Staff", "Editor",                     None, True,  900, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (4000, "Post-Production Staff", "Assistant Editor",           None, True,  650, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (4000, "Post-Production Staff", "Post Production Supervisor", None, True,  900, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (4000, "Post-Production Staff", "Colorist",                   None, True,  900, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (4000, "Post-Production Staff", "VFX Supervisor",             None, True, 1000, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (4000, "Post-Production Staff", "Motion Graphics Designer",   None, True,  850, 1, 1, 0, "N", "I", 0.00, "labor", "day"),
    (4000, "Post-Production Staff", "Sound Designer",             None, True,  900, 1, 1, 0, "N", "I", 0.00, "labor", "day"),

    # ── 4500 Post-Production Equipment ───────────────────────────────────────
    (4500, "Post-Production Equipment", "Edit System Rental",   None, False, 200, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (4500, "Post-Production Equipment", "External Hard Drives", None, False, 150, 2, 1, 0, None, None, 0.00, "purchase","each"),
    (4500, "Post-Production Equipment", "RAID Array",           None, False, 500, 1, 1, 0, None, None, 0.00, "rental",  "flat"),
    (4500, "Post-Production Equipment", "Software Licenses",    None, False, 300, 1, 1, 0, None, None, 0.00, "expense", "flat"),

    # ── 4600 Post-Production Facilities ──────────────────────────────────────
    (4600, "Post-Production Facilities", "Edit Suite Rental",  None, False, 1000, 1, 1, 0, None, None, 0.00, "rental", "day"),
    (4600, "Post-Production Facilities", "Color Suite Rental", None, False, 1500, 1, 1, 0, None, None, 0.00, "rental", "day"),
    (4600, "Post-Production Facilities", "Mix Studio Rental",  None, False, 1200, 1, 1, 0, None, None, 0.00, "rental", "day"),
    (4600, "Post-Production Facilities", "Screening Room",     None, False,  800, 1, 1, 0, None, None, 0.00, "rental", "day"),

    # ── 4700 Post-Production Services ────────────────────────────────────────
    (4700, "Post-Production Services", "Color Grading",           None, False, 2000, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (4700, "Post-Production Services", "Audio Mix",               None, False, 1500, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (4700, "Post-Production Services", "Transcription",           None, False,  300, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (4700, "Post-Production Services", "Closed Captions",         None, False,  400, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (4700, "Post-Production Services", "Subtitles / Translation", None, False,  500, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (4700, "Post-Production Services", "VFX Work",                None, False,    0, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (4700, "Post-Production Services", "Mastering / Encoding",    None, False,  500, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (4700, "Post-Production Services", "Delivery / Output",       None, False,  300, 1, 1, 0, None, None, 0.00, "expense", "flat"),

    # ── 4800 Music & Composition ─────────────────────────────────────────────
    (4800, "Music & Composition", "Composer Fee",            None, False, 2000, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (4800, "Music & Composition", "Music Recording Session", None, False, 1500, 1, 1, 0, None, None, 0.00, "expense", "session"),
    (4800, "Music & Composition", "Studio Time",             None, False, 1000, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (4800, "Music & Composition", "Mastering Fee",           None, False,  500, 1, 1, 0, None, None, 0.00, "expense", "flat"),

    # ── 4900 Title Sequence ──────────────────────────────────────────────────
    (4900, "Title Sequence", "Title Design",                None, False, 2000, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (4900, "Title Sequence", "Animation / Motion Graphics", None, False, 2500, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (4900, "Title Sequence", "Render Time",                 None, False,  200, 1, 1, 0, None, None, 0.00, "expense", "flat"),

    # ── 5000 Processing & Lab ────────────────────────────────────────────────
    (5000, "Processing & Lab", "Hard Drives (Shoot)",       None, False, 150, 2, 1, 0, None, None, 0.00, "purchase","each"),
    (5000, "Processing & Lab", "RAID / Backup System",      None, False, 500, 1, 1, 0, None, None, 0.00, "rental",  "flat"),
    (5000, "Processing & Lab", "Cloud Delivery / Transfer", None, False, 200, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (5000, "Processing & Lab", "LTO Archival",              None, False, 400, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (5000, "Processing & Lab", "Encoder / Decoder Unit",    None, False, 600, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (5000, "Processing & Lab", "Video Processor",           None, False, 400, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (5000, "Processing & Lab", "Audio Processor",           None, False, 300, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (5000, "Processing & Lab", "Signal Conversion Gear",    None, False, 400, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (5000, "Processing & Lab", "Frame Sync / Converter",    None, False, 300, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (5000, "Processing & Lab", "SDI Distribution Amp",      None, False, 200, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (5000, "Processing & Lab", "Fiber / Transport System",  None, False, 500, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (5000, "Processing & Lab", "Playback / Replay System",  None, False, 800, 1, 1, 0, None, None, 0.00, "rental",  "day"),
    (5000, "Processing & Lab", "Processing Expendables",    None, False, 100, 1, 1, 0, None, None, 0.00, "purchase","flat"),

    # ── 6000 Insurance ───────────────────────────────────────────────────────
    (6000, "Insurance", "Production Insurance",      None, False, 2000, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6000, "Insurance", "Equipment Insurance",       None, False,  500, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6000, "Insurance", "E&O Insurance",             None, False, 3000, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6000, "Insurance", "Workers Comp (% of labor)", None, False,    0, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6000, "Insurance", "General Liability",         None, False, 1500, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6000, "Insurance", "Auto / Vehicle Insurance",  None, False,  400, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6000, "Insurance", "Umbrella / Excess",         None, False,  500, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6000, "Insurance", "COI Fee",                   None, False,  100, 1, 1, 0, None, None, 0.00, "expense", "each"),

    # ── 6100 Licensing ───────────────────────────────────────────────────────
    (6100, "Licensing", "Music License",         None, False, 1000, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6100, "Licensing", "Stock Footage License", None, False,  500, 1, 1, 0, None, None, 0.00, "expense", "each"),
    (6100, "Licensing", "Photo License",         None, False,  200, 1, 1, 0, None, None, 0.00, "expense", "each"),
    (6100, "Licensing", "Archival Rights",       None, False,  500, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6100, "Licensing", "Clearance Research",    None, False,  500, 1, 1, 0, None, None, 0.00, "expense", "flat"),

    # ── 6200 Distribution ────────────────────────────────────────────────────
    (6200, "Distribution", "Festival Submission Fees",  None, False, 100, 5, 1, 0, None, None, 0.00, "expense", "each"),
    (6200, "Distribution", "Distribution Platform Fee", None, False, 500, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6200, "Distribution", "DCP (Digital Cinema Pkg)",  None, False, 800, 1, 1, 0, None, None, 0.00, "expense", "each"),
    (6200, "Distribution", "Screener Copies",           None, False, 200, 1, 1, 0, None, None, 0.00, "expense", "flat"),

    # ── 6300 Marketing & EPK (merged) ────────────────────────────────────────
    (6300, "Marketing & EPK", "Graphic Design",         None, False, 1000, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6300, "Marketing & EPK", "Social Media Content",   None, False,  500, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6300, "Marketing & EPK", "Press Materials",        None, False,  300, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6300, "Marketing & EPK", "Advertising Placement",  None, False,    0, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6300, "Marketing & EPK", "Trailer / Sizzle Edit",  None, False, 1500, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6300, "Marketing & EPK", "BTS Edit",               None, False, 1000, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6300, "Marketing & EPK", "Still Photos (license)", None, False,  300, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6300, "Marketing & EPK", "EPK Package",            None, False, 2000, 1, 1, 0, None, None, 0.00, "expense", "flat"),

    # ── 6400 Software & Digital Tools ────────────────────────────────
    (6400, "Software & Digital Tools", "Production Software", None, False, 500, 1, 1, 0, None, None, 0.00, "expense",  "flat"),
    (6400, "Software & Digital Tools", "Cloud Storage",       None, False, 100, 1, 1, 0, None, None, 0.00, "expense",  "month"),
    (6400, "Software & Digital Tools", "Office Supplies",     None, False, 200, 1, 1, 0, None, None, 0.00, "purchase", "flat"),
    (6400, "Software & Digital Tools", "Printer Ink / Paper", None, False, 100, 1, 1, 0, None, None, 0.00, "purchase", "flat"),
    (6400, "Software & Digital Tools", "Phone & Internet",    None, False, 150, 1, 1, 0, None, None, 0.00, "expense",  "month"),

    # ── 6500 Administrative ──────────────────────────────────────────────────
    (6500, "Administrative", "Accounting / Bookkeeping", None, False, 500, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6500, "Administrative", "Legal Fees",               None, False, 500, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6500, "Administrative", "Bank / Wire Fees",         None, False,  50, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6500, "Administrative", "Contract Review",          None, False, 300, 1, 1, 0, None, None, 0.00, "expense", "flat"),

    # ── 6600 Residuals ───────────────────────────────────────────────────────
    (6600, "Residuals", "SAG Residuals",          None, False, 0, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6600, "Residuals", "WGA Residuals",          None, False, 0, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6600, "Residuals", "DGA Residuals",          None, False, 0, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6600, "Residuals", "Residual Administration",None, False, 0, 1, 1, 0, None, None, 0.00, "expense", "flat"),

    # ── 6700 Miscellaneous ───────────────────────────────────────────────────
    (6700, "Miscellaneous", "Petty Cash",     None, False, 500, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6700, "Miscellaneous", "Contingency",    None, False,   0, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6700, "Miscellaneous", "Rush Charges",   None, False,   0, 1, 1, 0, None, None, 0.00, "expense", "flat"),
    (6700, "Miscellaneous", "Miscellaneous",  None, False,   0, 1, 1, 0, None, None, 0.00, "expense", "flat"),
]


# ── QE Categories frozen snapshot ─────────────────────────────────────────────
# Mirrors the current JS QE_CATEGORIES in templates/budget.html at commit
# e3410e6 (Task 1 renumber + Task 3 exports applied). Used by the Task 4
# audit report to diff against CatalogItem rows in the DB.
#
# Format: list of (category_code:int, category_name:str, label:str).
# Only labels live here — no rates/qty/etc. — because the audit compares
# existence, not values.
QE_CATEGORIES_FROZEN = [
    # 3300 Locations (merged old 100 Pre-Prod Locations)
    (3300, "Locations", "Tech Scout"),
    (3300, "Locations", "Permit Runner"),
    (3300, "Locations", "Scout Day"),
    # 2000 Production Staff (absorbs old 600 ATL + old 1000 crew)
    (2000, "Production Staff", "Director"),
    (2000, "Production Staff", "Executive Producer"),
    (2000, "Production Staff", "Producer"),
    (2000, "Production Staff", "Creative Director"),
    (2000, "Production Staff", "Writer Fee"),
    # 2100 Talent
    (2100, "Talent", "Principal Talent"),
    (2100, "Talent", "Host"),
    (2100, "Talent", "Stunt Performer"),
    (2100, "Talent", "Extra / Background"),
    (2100, "Talent", "Voice Over"),
    # 2300 Rehearsal
    (2300, "Rehearsal", "Rehearsal Stage Rental"),
    (2300, "Rehearsal", "Rehearsal Day Rate"),
    # 2200 Casting
    (2200, "Casting", "Casting Director"),
    (2200, "Casting", "Casting Session Fee"),
    # 2000 Production Staff (crew roles from old 1000)
    (2000, "Production Staff (crew)", "Line Producer"),
    (2000, "Production Staff (crew)", "UPM"),
    (2000, "Production Staff (crew)", "Supervising Producer"),
    (2000, "Production Staff (crew)", "Production Supervisor"),
    (2000, "Production Staff (crew)", "Production Coordinator"),
    (2000, "Production Staff (crew)", "Production Assistant"),
    (2000, "Production Staff (crew)", "Live Director"),
    (2000, "Production Staff (crew)", "1st AD"),
    (2000, "Production Staff (crew)", "2nd AD"),
    (2000, "Production Staff (crew)", "Key PA"),
    (2000, "Production Staff (crew)", "Director of Photography"),
    (2000, "Production Staff (crew)", "Camera Operator"),
    (2000, "Production Staff (crew)", "Robotic Camera Operator"),
    (2000, "Production Staff (crew)", "1st AC"),
    (2000, "Production Staff (crew)", "2nd AC"),
    (2000, "Production Staff (crew)", "DIT"),
    (2000, "Production Staff (crew)", "Video Engineer"),
    (2000, "Production Staff (crew)", "Lighting Designer"),
    (2000, "Production Staff (crew)", "Gaffer"),
    (2000, "Production Staff (crew)", "Key Grip"),
    (2000, "Production Staff (crew)", "Sound Mixer"),
    (2000, "Production Staff (crew)", "Boom Operator"),
    (2000, "Production Staff (crew)", "Technical Producer"),
    (2000, "Production Staff (crew)", "Technical Director"),
    (2000, "Production Staff (crew)", "Graphics and Playback"),
    (2000, "Production Staff (crew)", "Switcher Operator"),
    # 4000 Post-Production Staff
    (4000, "Post-Production Staff", "Editor"),
    (4000, "Post-Production Staff", "Assistant Editor"),
    (4000, "Post-Production Staff", "Post Supervisor"),
    (4000, "Post-Production Staff", "Colorist"),
    (4000, "Post-Production Staff", "VFX Supervisor"),
    (4000, "Post-Production Staff", "Motion Graphics Artist"),
    (4000, "Post-Production Staff", "Sound Designer"),
    # 2600 Camera Equipment
    (2600, "Camera Equipment", "Camera Package Rental"),
    (2600, "Camera Equipment", "Lens Kit Rental"),
    (2600, "Camera Equipment", "Media / Hard Drives"),
    # 2700 Grip & Electric Equipment
    (2700, "Grip & Electric Equipment", "Lighting Package"),
    (2700, "Grip & Electric Equipment", "Grip Package"),
    # 5000 Processing & Lab
    (5000, "Processing & Lab", "SDI Distribution Amp"),
    (5000, "Processing & Lab", "Encoder / Decoder Unit"),
    # 2900 Control Room Equipment
    (2900, "Control Room Equipment", "Control Room Rental"),
    (2900, "Control Room Equipment", "Video Playback System"),
    (2900, "Control Room Equipment", "Switcher / Mixer Rental"),
    # 2800 Sound Equipment
    (2800, "Sound Equipment", "Sound Package Rental"),
    (2800, "Sound Equipment", "Wireless Mic Kit"),
    # 3000 Art & Sets Costs
    (3000, "Art & Sets Costs", "Prop Rentals"),
    (3000, "Art & Sets Costs", "Set Dressing Materials"),
    # 3100 Hair & Makeup Costs
    (3100, "Hair & Makeup Costs", "Hair Stylist"),
    (3100, "Hair & Makeup Costs", "Makeup Artist"),
    # 3200 Wardrobe Costs
    (3200, "Wardrobe Costs", "Wardrobe Stylist"),
    # 3400 Transportation
    (3400, "Transportation", "Production Car"),
    (3400, "Transportation", "15-Passenger Van Rental"),
    (3400, "Transportation", "Fuel"),
    (3400, "Transportation", "Parking"),
    (3400, "Transportation", "Mileage Reimbursement"),
    # 3500 Travel
    (3500, "Travel", "Flight"),
    (3500, "Travel", "Hotel Night"),
    # 3600 Shipping
    (3600, "Shipping", "FedEx / UPS"),
    # 3700 Production Meals & Craft Services
    (3700, "Production Meals & Craft Services", "Craft Services"),
    (3700, "Production Meals & Craft Services", "Catering (Lunch)"),
    # 3800 Sanitation
    (3800, "Sanitation", "Restroom Trailer"),
    # 3300 Locations (on-shoot from old 9000)
    (3300, "Locations (on-shoot)", "Studio / Stage Rental"),
    (3300, "Locations (on-shoot)", "Location Fee"),
    # 4500 Post-Production Equipment
    (4500, "Post-Production Equipment", "Edit Suite Rental"),
    # 4600 Post-Production Facilities
    (4600, "Post-Production Facilities", "Color Bay"),
    (4600, "Post-Production Facilities", "Audio Mix Stage"),
    # 4700 Post-Production Services
    (4700, "Post-Production Services", "Online Conform"),
    (4700, "Post-Production Services", "Closed Captioning"),
    # 6100 Licensing
    (6100, "Licensing", "Music License"),
    (6100, "Licensing", "Stock Footage License"),
    # 4800 Music & Composition
    (4800, "Music & Composition", "Composer Fee"),
    (4800, "Music & Composition", "Music Supervisor"),
    # 6200 Distribution
    (6200, "Distribution", "Delivery to Network"),
    # 6400 Software & Digital Tools
    (6400, "Software & Digital Tools", "Software Subscriptions"),
    (6400, "Software & Digital Tools", "Office Supplies"),
    # 6000 Insurance
    (6000, "Insurance", "Production Insurance"),
    (6000, "Insurance", "Errors & Omissions"),
    # 6500 Administrative
    (6500, "Administrative", "Office Rental"),
    (6500, "Administrative", "Bookkeeping"),
    # 6300 Marketing & EPK (merged old 16000 + 17000)
    (6300, "Marketing & EPK", "Marketing Campaign"),
    (6300, "Marketing & EPK (BTS)", "BTS Photographer"),
    # 4900 Title Sequence
    (4900, "Title Sequence", "Title Sequence Design"),
    # 6600 Residuals
    (6600, "Residuals", "Talent Residuals"),
    # 6700 Miscellaneous
    (6700, "Miscellaneous", "Contingency"),
]


def seed_catalog(db_session):
    """Seed the global Quick Entry catalog from FP_CATALOG_SEED.

    Idempotent: only inserts (code, label) pairs that are NOT already in
    the DB. Each row is committed in its own transaction so one bad row
    (e.g. constraint violation) never blocks the rest of the batch.
    Failures are logged with the offending row so they can be diagnosed
    instead of silently vanishing.

    Returns (added:int, failed:list[tuple[row, err]]).
    """
    import logging
    from models import CatalogItem

    existing_keys = {(c.category_code, c.label) for c in CatalogItem.query.all()}
    added = 0
    failed = []

    for i, row in enumerate(FP_CATALOG_SEED):
        try:
            (code, cname, label, group, is_labor, rate, qty, days, kit,
             fringe, union_fringe, agent_pct, comp, unit) = row
        except Exception as e:
            logging.warning("seed_catalog: bad row shape at idx %d: %s (%s)", i, row, e)
            failed.append((row, str(e)))
            continue

        if (code, label) in existing_keys:
            continue

        try:
            db_session.add(CatalogItem(
                category_code=code,
                # The section name is FP_COA_NAMES' — the tuple's copy is
                # only a reading aid (Cleanup D; a test pins they agree).
                category_name=FP_COA_NAMES.get(code, cname),
                label=label,
                group_name=group,
                is_labor=is_labor,
                rate=rate,
                qty=qty,
                days=days,
                kit_fee=kit,
                fringe=fringe,
                union_fringe=union_fringe,
                agent_pct=agent_pct,
                comp=comp,
                unit=unit,
                sort_order=i * 10,
                is_active=True,
            ))
            # Per-row commit so a later row failing can't roll back earlier
            # successful inserts.
            db_session.commit()
            added += 1
            existing_keys.add((code, label))
        except Exception as e:
            db_session.rollback()
            logging.warning("seed_catalog: failed to insert (%s, %r): %s", code, label, e)
            failed.append((row, str(e)))

    if added or failed:
        logging.info("seed_catalog: inserted=%d failed=%d total_seed=%d",
                     added, len(failed), len(FP_CATALOG_SEED))
    return added, failed

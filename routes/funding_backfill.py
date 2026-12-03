"""Admin → Maintenance → "Backfill card / account on charges" (2026-12-03).

Owner (Dec 3): "our transactions are coming in, but there's no card data
or account data on most of them". Every QuickBooks row carries the account
the money moved on (qbo_account_id); the qbo_account mirror names it and
actuals.funding_account is the ONE rule that reads it. Rows synced before
the mirror existed have card_last4 NULL and, when uncoded, a display
string the old sync stuffed into account_code_name ("CC: 1234" /
"Acct: 1101"). This tool fills the gap once:

  GET  /admin/actuals/funding-backfill            Preview: per funding
       account, how many rows get their last four, how many get the
       account's name, how many legacy strings are cleared, how many
       cannot be resolved (no account on the row and nothing to read)
  POST /admin/actuals/funding-backfill?apply=1    Run: the same pass,
       writing (actuals.funding_backfill(apply=True)); one activity row,
       system_task_log 'funding_backfill' for the card's last-run time.

The mirror is refreshed from QuickBooks first when it is empty and
QuickBooks is connected (fail-open). Idempotent: a second Run finds
nothing. No row is deleted; a coded row's COA name is never touched.

Module pattern: routes/__init__.py (plain @app.route on the same app,
imported at the bottom of app.py).
"""
import logging
from datetime import datetime

from flask import jsonify, request
from flask_login import current_user, login_required
from sqlalchemy import text

from app import app, maintenance_required, _log_activity
from models import db, QBOConnection, QBOAccount
from actuals import funding_backfill, account_index, invalidate_account_index

TASK = 'funding_backfill'


def _ensure_mirror():
    """Fill the account mirror from QuickBooks when it is empty (so the
    backfill has names and last fours to read). Fail-open."""
    try:
        if QBOAccount.query.count():
            return
        conn = QBOConnection.query.first()
        if not (conn and conn.refresh_token):
            return
        import qbo_sync
        qbo_sync.refresh_account_mirror(conn, db)
        db.session.commit()
        invalidate_account_index()
    except Exception as e:
        db.session.rollback()
        logging.warning(f"[funding-backfill] mirror refresh skipped: {e}")


def _mark_run(result):
    try:
        db.session.execute(text(
            "CREATE TABLE IF NOT EXISTS system_task_log ("
            " task_name VARCHAR(80) PRIMARY KEY,"
            " last_run_at TIMESTAMP NOT NULL,"
            " last_result TEXT)"))
        db.session.execute(text("DELETE FROM system_task_log WHERE task_name = :t"), {"t": TASK})
        db.session.execute(text(
            "INSERT INTO system_task_log (task_name, last_run_at, last_result) VALUES (:t, :at, :r)"),
            {"t": TASK, "at": datetime.utcnow(), "r": result[:200]})
        db.session.commit()
    except Exception as e:
        db.session.rollback()
        logging.warning(f"[funding-backfill] task log not written: {e}")


@app.route("/admin/actuals/funding-backfill", methods=["GET", "POST"])
@login_required
@maintenance_required
def admin_funding_backfill():
    _ensure_mirror()
    idx = account_index(refresh=True)
    if request.method == "GET" or str(request.args.get("apply") or "") != "1":
        r = funding_backfill(apply=False, index=idx)
        r.update({"ok": True,
                  "run": "Run sets card_last4 where it is blank (the account's last four), records the "
                         "account's name on the row and clears the legacy \"CC: …\" / \"Acct: …\" strings "
                         "from account_code_name on uncoded rows. Nothing is deleted; a second run finds nothing."})
        return jsonify(r)
    try:
        r = funding_backfill(apply=True, index=idx)
        db.session.commit()
    except Exception as e:
        db.session.rollback()
        logging.exception("[funding-backfill] run failed")
        return jsonify({"ok": False, "error": f"Backfill failed: {type(e).__name__}: {e}"}), 500
    summary = (f"{r['last4_set']} last-four set, {r['named']} named, {r['legacy_cleared']} legacy strings "
               f"cleared, {r['unresolved']} unresolved of {r['rows']} QuickBooks rows")
    _mark_run(summary)
    try:
        _log_activity(action='maintenance', entity_type='transaction', entity_id=0,
                      entity_label='Backfill card / account on charges',
                      after={k: r[k] for k in ('rows', 'last4_set', 'named', 'legacy_cleared', 'unresolved')},
                      note=(f"Backfill card / account on charges (by "
                            f"{getattr(current_user, 'name', None) or getattr(current_user, 'email', 'admin')}): "
                            f"{summary}")[:500])
    except Exception:
        pass
    r.update({"ok": True, "summary": summary, "finished_at": datetime.utcnow().isoformat() + "Z"})
    return jsonify(r)

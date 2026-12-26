"""Who else is changing this project (2026-12-25).

The budget page marks a line somebody else changed (static/budget-js/b23.js).
Actuals, Docs and call sheets had nothing: a second person saw old figures
until a reload. They now ask, every 15 seconds while the tab is visible:

  GET /projects/<pid>/changes.json?since=<activity id>&areas=charge,doc
        what OTHER people changed since then, from the activity log (shared by
        every server worker). Without `since`: just the starting point.
  GET /projects/<pid>/budget/<bid>/callsheet/<date>/rev.json
        the version of one call sheet day.

static/live-changes.js shows a note with an Update button (and an icon on the
row in Actuals and Docs). Nothing on the page changes until it is clicked.
"""
from datetime import datetime

from flask import jsonify, request
from flask_login import current_user, login_required

from app import app, _require_project_role
from models import db, ActivityLog, Budget, CallSheetData, User

AREAS = {
    'charge': ('transaction', 'transaction_match', 'transaction_dup', 'receipt_request', 'qbo_sync'),
    'doc': ('doc_upload', 'doc_upload_bulk', 'payee_doc', 'receipt_request'),
}
_BULK = ('qbo_sync', 'doc_upload_bulk')


@app.route("/projects/<int:pid>/changes.json")
@login_required
def project_changes_json(pid):
    _require_project_role(pid, 'viewer')
    top = db.session.query(db.func.max(ActivityLog.id)).scalar() or 0
    since = request.args.get('since', type=int)
    if since is None:
        return jsonify({"ok": True, "cursor": top, "changes": []})
    kinds = {k for a in (request.args.get('areas') or '').split(',') for k in AREAS.get(a, ())}
    if not kinds or since >= top:
        return jsonify({"ok": True, "cursor": max(top, since), "changes": []})
    rows = (db.session.query(ActivityLog.id, ActivityLog.entity_type, ActivityLog.entity_id,
                             ActivityLog.entity_label, User.name)
            .outerjoin(User, User.id == ActivityLog.user_id)
            .filter(ActivityLog.id > since, ActivityLog.project_id == pid, ActivityLog.entity_type.in_(kinds),
                    db.or_(ActivityLog.user_id.is_(None), ActivityLog.user_id != current_user.id))
            .order_by(ActivityLog.id).limit(300).all())
    out = []
    for _i, kind, eid, label, name in rows:
        out.append({"kind": kind, "id": (None if kind in _BULK or kind == 'receipt_request' else eid),
                    "who": name or '', "what": (label or '')[:120]})
    return jsonify({"ok": True, "cursor": top, "changes": out})


@app.route("/projects/<int:pid>/budget/<int:bid>/callsheet/<date_str>/rev.json")
@login_required
def callsheet_rev_json(pid, bid, date_str):
    _require_project_role(pid, 'viewer')
    b = Budget.query.filter_by(id=bid, project_id=pid).first_or_404()
    try:
        day = datetime.strptime(date_str, "%Y-%m-%d").date()
    except ValueError:
        return jsonify({"error": "invalid date"}), 400
    rec = CallSheetData.query.filter_by(budget_id=bid, date=day,
                                        schedule_mode='working' if b.budget_mode == 'working' else 'estimated').first()
    return jsonify({"ok": True, "rev": rec.updated_at.isoformat() if rec and rec.updated_at else ''})

"""Import receipts from a Dropbox folder into a project (Cliburn 2025 wrap,
2026-12-04). Admin → Maintenance → "Import receipts from a Dropbox folder".

The Cliburn 2025 receipts (847 in CLIBURN 25's
01_ADMIN/PROCESSED DOCUMENTS/RECEIPTS, 14 in "@_Actual Receipts do not
delete") belong to the live project (313), whose charges sit under Needs
backup. This tool:

  Preview  lists the folder: how many files, how many this project already
           holds (same original filename), how many it would import. Nothing
           is written.
  Run      imports the next batch (default 6 files; the page repeats until
           the folder is done): each file is downloaded and goes through
           app._ingest_document_bytes — the SAME pipeline as an upload
           (OCR, the filename date / amount prior, byte-hash and near
           duplicate checks, auto-filing into the project's folder, the
           document's expense row). The source files are never moved or
           deleted. Batches walk the folder in path order with an `after`
           cursor, so a file the pipeline calls a duplicate is never
           retried in a loop.
  Match    when the folder is done, runs the ONE matching engine
           (actuals.refresh_match_suggestions) with a look-back that
           reaches the project's start, so receipts pair with its charges.
           It writes `suggested` only — a person confirms in Actuals →
           Review matches. Never auto-confirmed.

An Estimate takes no documents (project_codes.accepts_spend) — refused.
Super-admin / AI Agent only (maintenance_required): the source may be in
another project's folder.

Module pattern: routes/__init__.py (plain @app.route on the same app,
imported at the bottom of app.py).
"""
import logging
import mimetypes
from datetime import date, datetime

from flask import jsonify, render_template, request
from flask_login import current_user, login_required

import app as core
from app import app, maintenance_required, _log_activity
from models import db, DocUpload, ProjectSheet, Transaction
import project_codes as pc

log = logging.getLogger(__name__)

RECEIPT_EXTS = {'pdf', 'jpg', 'jpeg', 'png', 'heic', 'heif', 'gif', 'tif', 'tiff', 'webp'}
SKIP_NAMES = {'.ds_store', 'thumbs.db', 'desktop.ini', 'icon\r'}
MAX_BYTES = 25 * 1024 * 1024
BATCH_DEFAULT, BATCH_MAX = 6, 20


def _project(pid):
    p = db.session.get(ProjectSheet, pid) if pid else None
    if p is None:
        return None, ("Pick a project.", 400)
    if not pc.accepts_spend(p):
        return None, (pc.ESTIMATE_MESSAGE, 409)
    if (p.status or 'active') != 'active':
        return None, ("That project is not active.", 409)
    return p, None


def _have_names(pid):
    names = set()
    for o, f in (db.session.query(DocUpload.original_filename, DocUpload.filed_filename)
                 .filter(DocUpload.project_id == pid).all()):
        for nm in (o, f):
            if nm:
                names.add(nm.strip().lower())
    return names


def _listing(src):
    """Every receipt-type file under `src`, in path order, plus why others
    were skipped. Refuses on an incomplete listing."""
    status = {}
    files, skipped = [], {'not a receipt type': 0, 'too large': 0, 'empty': 0}
    for e in core._walk_dbx_files(core._dbx_client(), src, status=status):
        nm = (e.name or '')
        if nm.lower() in SKIP_NAMES or nm.startswith('.'):
            continue
        ext = nm.rsplit('.', 1)[-1].lower() if '.' in nm else ''
        if ext not in RECEIPT_EXTS:
            skipped['not a receipt type'] += 1
        elif not getattr(e, 'size', 0):
            skipped['empty'] += 1
        elif e.size > MAX_BYTES:
            skipped['too large'] += 1
        else:
            files.append(e)
    if status.get('truncated'):
        raise RuntimeError(f"Dropbox listing was incomplete ({status.get('error')}); try again.")
    files.sort(key=lambda e: (e.path_lower or e.path_display or '').lower())
    return files, skipped


def _source(raw):
    src = core._resolve_dbx_path(raw)
    if not src or src.rstrip('/') in ('', '/'):
        return None
    return src


def _body():
    return request.get_json(silent=True) or request.form.to_dict() or {}


def _lookback_days(p):
    """Days back to the project's start (or its oldest own charge), so the
    engine reaches a wrap-time project's receipts; never less than the
    engine's default."""
    import actuals
    start = p.start_date
    oldest = (db.session.query(db.func.min(Transaction.txn_date))
              .filter(Transaction.project_id == p.id, Transaction.txn_date.isnot(None)).scalar())
    try:
        oldest = datetime.strptime(str(oldest)[:10], '%Y-%m-%d').date() if oldest else None
    except ValueError:
        oldest = None
    first = min([d for d in (start, oldest) if d] or [date.today()])
    return max(actuals.MATCH_LOOKBACK_DAYS, (date.today() - first).days + 31)


@app.route("/admin/actuals/receipt-import", methods=["GET"])
@login_required
@maintenance_required
def receipt_import_page():
    projects = (ProjectSheet.query.filter(ProjectSheet.status == 'active')
                .order_by(ProjectSheet.name).all())
    projects = [p for p in projects if pc.accepts_spend(p)]
    return render_template("admin_receipt_import.html", projects=projects,
                           pid=request.args.get('project', type=int))


@app.route("/admin/actuals/receipt-import/preview.json", methods=["POST"])
@login_required
@maintenance_required
def receipt_import_preview():
    b = _body()
    p, err = _project(int(b.get('pid') or 0))
    if err:
        return jsonify({'error': err[0]}), err[1]
    src = _source(b.get('source_path'))
    if not src:
        return jsonify({'error': 'Give the Dropbox folder to import from.'}), 400
    try:
        files, skipped = _listing(src)
    except Exception as e:
        return jsonify({'error': f'Could not list {src}: {e}'}), 502
    have = _have_names(p.id)
    new = [e for e in files if e.name.strip().lower() not in have]
    return jsonify({
        'project': p.name, 'source_path': src, 'files': len(files),
        'already_here': len(files) - len(new), 'to_import': len(new),
        'skipped': {k: v for k, v in skipped.items() if v},
        'sample': [e.name for e in new[:12]],
        'note': ("Nothing is written by Preview. Run imports in batches through the "
                 "upload pipeline; the source files stay where they are."),
    })


@app.route("/admin/actuals/receipt-import/run.json", methods=["POST"])
@login_required
@maintenance_required
def receipt_import_run():
    b = _body()
    p, err = _project(int(b.get('pid') or 0))
    if err:
        return jsonify({'error': err[0]}), err[1]
    src = _source(b.get('source_path'))
    if not src:
        return jsonify({'error': 'Give the Dropbox folder to import from.'}), 400
    try:
        limit = max(1, min(int(b.get('limit') or BATCH_DEFAULT), BATCH_MAX))
    except (TypeError, ValueError):
        limit = BATCH_DEFAULT
    after = (b.get('after') or '').lower()
    try:
        files, _ = _listing(src)
    except Exception as e:
        return jsonify({'error': f'Could not list {src}: {e}'}), 502
    have = _have_names(p.id)
    todo = [e for e in files if (e.path_lower or '').lower() > after
            and e.name.strip().lower() not in have]
    batch, rest = todo[:limit], todo[limit:]
    dbx = core._dbx_client()
    out = []
    last = after
    for e in batch:
        row = {'name': e.name}
        try:
            _md, resp = dbx.files_download(e.path_display)
            ctype = mimetypes.guess_type(e.name)[0] or 'application/octet-stream'
            payload, code = core._ingest_document_bytes(p.id, p, e.name, ctype, resp.content,
                                                        uploader=current_user)
            row.update(status=payload.get('status') or ('error' if code >= 400 else 'ok'),
                       upload_id=payload.get('upload_id'),
                       error=payload.get('error'))
        except Exception as ex:
            db.session.rollback()
            row.update(status='error', error=f'{type(ex).__name__}: {ex}')
            log.warning("[receipt import] %s failed: %s", e.path_display, ex)
        out.append(row)
        last = (e.path_lower or '').lower()
    counts = {}
    for r in out:
        counts[r['status']] = counts.get(r['status'], 0) + 1
    res = {'project': p.name, 'done': out, 'counts': counts, 'after': last,
           'remaining': len(rest), 'finished': not rest}
    try:
        _log_activity(action='import', entity_type='project', entity_id=p.id,
                      entity_label=p.name, project_id=p.id,
                      after={'source_path': src, 'counts': counts, 'remaining': len(rest)},
                      note=f'Imported {len(out)} receipt file(s) from {src}'[:500])
    except Exception:
        pass
    return jsonify(res)


@app.route("/admin/actuals/receipt-import/match.json", methods=["POST"])
@login_required
@maintenance_required
def receipt_import_match():
    """The ONE matching engine over the project's whole span. Suggestions
    only; a person confirms them in Actuals → Review matches."""
    import actuals
    b = _body()
    p, err = _project(int(b.get('pid') or 0))
    if err:
        return jsonify({'error': err[0]}), err[1]
    days = _lookback_days(p)
    counts = actuals.refresh_match_suggestions(p.id, days=days)
    return jsonify({'project': p.name, 'lookback_days': days, **(counts or {}),
                    'note': 'Suggested only. Confirm them in Actuals → Review matches.'})

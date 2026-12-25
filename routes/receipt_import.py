"""Import receipts from a Dropbox folder into a project (Cliburn 2025 wrap,
2026-12-04). Admin → Maintenance → "Import receipts from a Dropbox folder".

The Cliburn 2025 receipts (847 in CLIBURN 25's
01_ADMIN/PROCESSED DOCUMENTS/RECEIPTS, 14 in "@_Actual Receipts do not
delete") belong to the live project (313), whose charges sit under Needs
backup. This tool:

  Preview  lists the folder: how many files, how many this project already
           holds (same name and size), how many it would import. Nothing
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
import hashlib
import logging
import mimetypes
from datetime import date, datetime

from flask import jsonify, render_template, request
from flask_login import current_user, login_required

import app as core
from app import app, maintenance_required, _log_activity
from models import db, BackgroundJob, DocUpload, ProjectSheet, Transaction, User
import jobs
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


class _OnFile:
    """What this project already holds, for "already on file" (audit
    2026-12-24). A name alone proves nothing: two folders each have an
    IMG_0001.jpg. A file is on file when a live document has the same name
    AND the same size (checked before download), or the same bytes (checked
    after download, before the scanner is paid to read it again). Deleted
    documents never count."""

    def __init__(self, pid):
        self.by_name, self.by_hash = {}, {}
        q = (db.session.query(DocUpload.id, DocUpload.original_filename, DocUpload.filed_filename,
                              DocUpload.file_size, DocUpload.file_hash)
             .filter(DocUpload.project_id == pid, DocUpload.deleted_at.is_(None),
                     db.or_(DocUpload.status.is_(None),
                            DocUpload.status.notin_(('deleted', 'error'))))
             .order_by(DocUpload.id))
        for i, o, f, size, h in q.all():
            for nm in (o, f):
                if nm and size:
                    self.by_name.setdefault((nm.strip().lower(), int(size)), i)
            if h:
                self.by_hash.setdefault(h, i)

    @staticmethod
    def _key(e):
        return (e.name or '').strip().lower(), int(getattr(e, 'size', 0) or 0)

    def named(self, e):
        return self.by_name.get(self._key(e))

    def same_bytes(self, content):
        return self.by_hash.get(hashlib.sha256(content).hexdigest())

    def add(self, e, content, doc_id):
        self.by_name[self._key(e)] = doc_id
        self.by_hash[hashlib.sha256(content).hexdigest()] = doc_id


# FPBudget's own holding folders inside a project: copies a person already
# judged duplicates, and the untouched originals behind filed documents.
_OWN_FOLDERS = ('/_duplicates/', '/_source_archive/')


def _listing(src):
    """Every receipt-type file under `src`, in path order, plus why others
    were skipped. Refuses on an incomplete listing."""
    status = {}
    files, skipped = [], {'not a receipt type': 0, 'too large': 0, 'empty': 0,
                          'in a duplicates or archive folder': 0}
    for e in core._walk_dbx_files(core._dbx_client(), src, status=status):
        nm = (e.name or '')
        if nm.lower() in SKIP_NAMES or nm.startswith('.'):
            continue
        ext = nm.rsplit('.', 1)[-1].lower() if '.' in nm else ''
        rel = (e.path_lower or e.path_display or '').lower()[len(src.rstrip('/')):]
        if any(f in rel for f in _OWN_FOLDERS):
            skipped['in a duplicates or archive folder'] += 1
        elif ext not in RECEIPT_EXTS:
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
    have = _OnFile(p.id)
    new = [e for e in files if not have.named(e)]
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
    have = _OnFile(p.id)
    todo = [e for e in files if (e.path_lower or '').lower() > after
            and not have.named(e)]
    batch, rest = todo[:limit], todo[limit:]
    dbx = core._dbx_client()
    out = []
    last = after
    for e in batch:
        row = {'name': e.name}
        try:
            _md, resp = dbx.files_download(e.path_display)
            content = resp.content
            same = have.same_bytes(content)
            if same:
                payload, code = {'status': 'already', 'upload_id': same}, 200
            else:
                ctype = mimetypes.guess_type(e.name)[0] or 'application/octet-stream'
                payload, code = core._ingest_document_bytes(p.id, p, e.name, ctype, content,
                                                            uploader=current_user)
                if payload.get('upload_id'):
                    have.add(e, content, payload['upload_id'])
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


# ── The bulk import as a background job (Receipts handoff, 2026-12-04) ────
# Choose Dropbox folders → read → review → done. The job runs in the
# background (jobs.py: progress in the database, safe to leave, resumed if
# its worker is recycled). Every file goes through the SAME pipeline as an
# upload and the ONE matching engine; nothing in Dropbox is moved or
# renamed; nothing is confirmed — a person approves the strong matches
# with checkboxes (matches/confirm-bulk) or one by one in the pop-up.

JOB_KIND = 'receipt_import'
LISTS = (('strong', 'Strong matches'), ('look', 'Needs a look'), ('no_charge', 'No charge found'),
         ('on_file', 'Already on file'), ('unreadable', 'Could not read'))


@jobs.handler(JOB_KIND)
def _run_import(job):
    import actuals
    prm = jobs.params(job)
    pid = int(prm['pid'])
    p = db.session.get(ProjectSheet, pid)
    user = db.session.get(User, job.created_by) if job.created_by else None
    res = jobs.result(job)
    items = res.setdefault('items', [])
    seen = {it.get('path') for it in items}
    prog = jobs.progress(job) or {}
    prog.update(phase='listing', done=len(items))
    jobs.beat(job, progress=prog)
    todo = []
    skipped = {}
    for src in prm.get('source_paths') or []:
        files, sk = _listing(src)
        for k, v in sk.items():
            if v:
                skipped[k] = skipped.get(k, 0) + v
        todo.extend(files)
    prog.update(phase='reading', total=len(todo), skipped=skipped)
    on_file = _OnFile(pid)
    dbx = core._dbx_client()
    for e in todo:
        path = (e.path_lower or e.path_display or '').lower()
        if path in seen:
            continue
        row = {'name': e.name, 'path': path}
        have = on_file.named(e)
        if have:
            row.update(status='already', upload_id=have)
        else:
            try:
                _md, resp = dbx.files_download(e.path_display)
                content = resp.content
                same = on_file.same_bytes(content)
                if same:
                    payload, code = {'status': 'already', 'upload_id': same}, 200
                else:
                    ctype = mimetypes.guess_type(e.name)[0] or 'application/octet-stream'
                    payload, code = core._ingest_document_bytes(pid, p, e.name, ctype, content,
                                                                uploader=user)
                row.update(status=payload.get('status') or ('error' if code >= 400 else 'ok'),
                           upload_id=payload.get('upload_id'), error=payload.get('error'))
                if payload.get('upload_id'):
                    on_file.add(e, content, payload['upload_id'])
            except Exception as ex:
                db.session.rollback()
                row.update(status='error', error=f'{type(ex).__name__}: {ex}'[:300])
                log.warning("[receipt import] %s failed: %s", e.path_display, ex)
            job = db.session.get(BackgroundJob, job.id)
        items.append(row)
        seen.add(path)
        prog.update(done=len(items), last=e.name)
        jobs.beat(job, progress=prog, result=res)
    prog.update(phase='matching')
    jobs.beat(job, progress=prog, result=res)
    try:
        counts = actuals.refresh_match_suggestions(pid, days=_lookback_days(p))
        res['match'] = {k: counts.get(k) for k in ('suggestions', 'cleared')} if counts else {}
    except Exception as ex:
        db.session.rollback()
        res['match'] = {'error': str(ex)[:300]}
    job = db.session.get(BackgroundJob, job.id)
    prog.update(phase='done')
    jobs.beat(job, progress=prog, result=res)
    try:
        _log_activity(action='import', entity_type='project', entity_id=pid, entity_label=p.name,
                      project_id=pid,
                      after={'source_paths': prm.get('source_paths'), 'files': len(items), 'job_id': job.id},
                      note=f'Bulk receipt import: {len(items)} file(s) read from Dropbox; '
                           f'matches are suggestions until approved'[:500])
        db.session.commit()
    except Exception:
        db.session.rollback()


def _job_payload(job):
    """Progress + the five result lists + Needs backup before / after."""
    import actuals
    from routes import receipts as rc
    prm, res = jobs.params(job), jobs.result(job)
    pid = int(prm.get('pid') or job.project_id)
    items = res.get('items') or []
    ids = [it['upload_id'] for it in items if it.get('upload_id')]
    rows = {r["doc_id"]: r for r in rc.receipt_rows(pid, ids)} if ids else {}
    lists = {k: [] for k, _ in LISTS}
    linked = 0
    for it in items:
        r = rows.get(it.get('upload_id'))
        base = {"name": it.get('name'), "doc_id": it.get('upload_id'), "note": None}
        if it.get('status') == 'error' or (not it.get('upload_id')):
            lists['unreadable'].append({**base, "note": it.get('error') or 'Could not be read'})
            continue
        if r is None:
            # Not a receipt / invoice after reading (or removed since).
            d = db.session.get(DocUpload, it['upload_id'])
            if d is None or (d.status or '') in ('deleted', 'duplicate') or d.deleted_at is not None:
                lists['on_file'].append({**base, "note": 'A copy was already on file'})
            else:
                lists['look'].append({**base, "vendor": d.vendor, "amount": float(d.amount) if d.amount is not None else None,
                                      "date": d.doc_date.isoformat() if d.doc_date else None,
                                      "note": f'Filed as {d.category or "a document"}, not a receipt'})
            continue
        row = {**base, "vendor": r["vendor"], "amount": r["amount"], "date": r["date"],
               "conflict": bool(r["conflict"]), "best": r["best"], "number": r["number"]}
        b = rc.bucket(r)
        if it.get('status') == 'already' and b not in ('linked',):
            row["note"] = 'Already in this project'
        if b == 'linked':
            linked += 1
            continue
        if r["conflict"]:
            row["note"] = 'File name and scan disagree'
        lists[b].append(row)
    bl = actuals.get_live_budget(pid)
    return {**jobs.job_json(job), "pid": pid, "source_paths": prm.get('source_paths') or [],
            "budget_id": (bl.id if bl else None),
            "lists": lists, "labels": dict(LISTS), "linked": linked,
            "counts": {k: len(v) for k, v in lists.items()},
            "needs_backup": {"before": prm.get('needs_backup_before'),
                             "after": rc.needs_backup_counts(pid)},
            "match": res.get('match')}


@app.route("/admin/actuals/receipt-import/start.json", methods=["POST"])
@login_required
@maintenance_required
def receipt_import_start():
    from routes import receipts as rc
    b = _body()
    p, err = _project(int(b.get('pid') or 0))
    if err:
        return jsonify({'error': err[0]}), err[1]
    raw = b.get('source_paths') or [b.get('source_path')]
    if isinstance(raw, str):
        raw = raw.splitlines()
    paths = [x for x in (_source(r) for r in raw if r and str(r).strip()) if x]
    if not paths:
        return jsonify({'error': 'Give at least one Dropbox folder to import from.'}), 400
    running = jobs.active(JOB_KIND, p.id)
    if running is not None:
        jobs.ensure_running(running)
        return jsonify({'ok': True, 'job_id': running.id, 'already_running': True})
    job = jobs.start(JOB_KIND, p.id, {'pid': p.id, 'source_paths': paths,
                                      'needs_backup_before': rc.needs_backup_counts(p.id)},
                     user_id=current_user.id)
    return jsonify({'ok': True, 'job_id': job.id})


@app.route("/admin/actuals/receipt-import/job/<int:jid>.json")
@login_required
@maintenance_required
def receipt_import_job(jid):
    job = BackgroundJob.query.filter_by(id=jid, kind=JOB_KIND).first_or_404()
    jobs.ensure_running(job)
    if request.args.get('brief') and job.status in ('queued', 'running'):
        return jsonify(jobs.job_json(job))
    return jsonify(_job_payload(job))


@app.route("/admin/actuals/receipt-import/job/<int:jid>/cancel", methods=["POST"])
@login_required
@maintenance_required
def receipt_import_job_cancel(jid):
    job = BackgroundJob.query.filter_by(id=jid, kind=JOB_KIND).first_or_404()
    jobs.cancel(job)
    return jsonify(jobs.job_json(job))


@app.route("/admin/actuals/receipt-import/latest.json")
@login_required
@maintenance_required
def receipt_import_latest():
    pid = request.args.get('pid', type=int)
    job = jobs.latest(JOB_KIND, pid) if pid else None
    return jsonify({'job_id': job.id if job else None, 'status': job.status if job else None})

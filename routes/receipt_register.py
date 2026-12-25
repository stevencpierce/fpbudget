"""The receipt register (Receipts handoff, 2026-12-04) — the Wrap tab's
list of every charge coded to a project with its number and its backup.

  GET  /projects/<pid>/receipt-register            the page (?by=line)
  GET  /projects/<pid>/receipt-register.json       the same rows as data
  GET  /projects/<pid>/receipt-register.xlsx       one row per charge + a
                                                   second sheet totalling
                                                   each budget line
  POST /projects/<pid>/receipt-register/binder     start the PDF binder
                                                   (background job)
  GET  /projects/<pid>/receipt-register/binder.json   its progress / parts
  GET  /projects/<pid>/receipt-register/binder/<jid>/part/<n>.pdf

Rules it reads, never copies: the backup rule (routes.receipts.
backup_levels → actuals.backup_level), numbers (project_codes.ref_labels /
backup_label), paid with (actuals.funding_account), amounts
(actuals.signed_amount_value). Reading the register numbers anything coded
since the last flush (assign_ref_numbers / assign_backup_indexes) — numbers
are never reused or renumbered.

  GET  /projects/<pid>/receipt-register/rename.json   how many backups
                                                   still carry their old
                                                   file name + the job
  POST /projects/<pid>/receipt-register/rename     rename them (background
                                                   job); {undo: <job id>}
                                                   puts the old names back

  GET  /projects/<pid>/wrap/file-log.xlsx          the last wrap's file log

The wrap file name (wrap_name: CL313_0147A_250601_Uber_23.10.pdf — no
dashes, no special characters) is shown on the register. The files are
renamed BY WRAP (Steven, 2026-12-04: "that should happen with wrap … all
files verified as named and organized, with logs"): POST /projects/<pid>/
wrap starts _run_wrap — rename every backup (Dropbox move in place + the
document row; the old names can be put back), check each file is where
its row says and carries its wrap name, write the wrap file log (filed in
WRAP BOOK and kept on the job), and only then app._wrap_finish. A file
that could not be renamed or found stops the wrap; "Wrap anyway" is a
person's click.

Module pattern: routes/__init__.py (plain @app.route on the same app,
imported at the bottom of app.py).
"""
import io
import json
import logging
import os
import re
import tempfile
from datetime import datetime

from flask import Response, abort, jsonify, render_template, request, send_file
from flask_login import current_user, login_required

import app as core
from app import app, _log_activity, _require_project_role
from models import (db, BackgroundJob, BudgetLine, DocUpload, ExpenseEvidence, ProjectSheet,
                    Transaction, TransactionSplit)
import actuals
import jobs
import project_codes as pc
from routes import receipts as rc

log = logging.getLogger(__name__)

BINDER_KIND = 'receipt_binder'
BINDER_PART_PAGES = 150
LEVEL_LABEL = {'red': 'Needs backup', 'yellow': 'No backup', 'green': 'Backed up'}


def _line_label(ln):
    return f"{ln.account_code} · {(ln.description or ln.account_name or 'untitled')[:70]}"


def _clean(s, n=40):
    """Letters, digits and single spaces only — safe on every drive."""
    s = re.sub(r'[^A-Za-z0-9 ]+', ' ', s or '')
    return re.sub(r'\s+', ' ', s).strip()[:n].strip() or 'Unknown'


def wrap_name(label, txn_date, vendor, amount, filename):
    """The backup's file name at wrap: CL313_0147A_250601_Uber_23.10.pdf —
    no dashes or special characters (project_codes.file_number). The
    number on screen stays CL-313-0147-A."""
    ext = re.sub(r'[^a-z0-9.]', '', (os.path.splitext(filename or '')[1] or '').lower())
    d = (txn_date or '')[:10].replace('-', '')[2:] or 'nodate'
    return f"{pc.file_number(label)}_{d}_{_clean(vendor)}_{abs(float(amount or 0)):.2f}{ext}"


def _may_number(pid):
    """Looking at the register never writes for a viewer (audit 2026-12-24);
    an editor's look still numbers anything the flush hook missed."""
    return core._user_project_role(pid) in ('owner', 'editor', 'collaborator')


def register_rows(pid, number=True):
    """One dict per coded charge, in number order: {id, number, seq, date,
    vendor, amount, paid_with, level, status, reason, backups: [{doc_id,
    label, name, wrap_name}], pieces: [{key, label, amount}]}.
    Numbers anything not yet numbered (unless number=False); the caller
    commits."""
    if number:
        pc.assign_ref_numbers(pid)
        pc.assign_backup_indexes(pid=pid)
        db.session.flush()
    levels = {tid: v for tid, v in rc.backup_levels(pid).items() if v['level']}
    if not levels:
        return []
    txns = [v['txn'] for v in levels.values()]
    for t in txns:
        db.session.refresh(t)
    ids = [t.id for t in txns]
    refs = pc.ref_labels(txns)
    ev, splits, kids = {}, {}, {}
    for i in range(0, len(ids), 500):
        chunk = ids[i:i + 500]
        for e in (ExpenseEvidence.query.filter(ExpenseEvidence.transaction_id.in_(chunk))
                  .order_by(ExpenseEvidence.backup_index, ExpenseEvidence.id).all()):
            ev.setdefault(e.transaction_id, []).append(e)
        for sp in TransactionSplit.query.filter(TransactionSplit.transaction_id.in_(chunk)).all():
            splits.setdefault(sp.transaction_id, []).append(sp)
        for k in Transaction.query.filter(Transaction.parent_transaction_id.in_(chunk)).all():
            kids.setdefault(k.parent_transaction_id, []).append(k)
    doc_ids = {e.doc_upload_id for es in ev.values() for e in es} | {t.doc_upload_id for t in txns if t.doc_upload_id}
    docs = {d.id: d for d in DocUpload.query.filter(DocUpload.id.in_(doc_ids)).all()} if doc_ids else {}
    line_ids = ({t.budget_line_id for t in txns if t.budget_line_id}
                | {sp.budget_line_id for s in splits.values() for sp in s if sp.budget_line_id}
                | {k.budget_line_id for s in kids.values() for k in s if k.budget_line_id})
    lines = {ln.id: ln for ln in BudgetLine.query.filter(BudgetLine.id.in_(line_ids)).all()} if line_ids else {}
    try:
        acct = actuals.account_index()
    except Exception:
        acct = None

    def target(line_id, code):
        if line_id and line_id in lines:
            return f"line:{line_id}", _line_label(lines[line_id])
        if code:
            return f"sec:{code}", f"Section {code}"
        return "none", "No line"

    out = []
    for t in txns:
        amt = actuals.signed_amount_value(t.amount, t.is_expense) or 0.0
        sign = -1.0 if amt < 0 else 1.0
        ref = refs.get(t.id)
        backups, seen = [], set()
        for e in ev.get(t.id, []):
            d = docs.get(e.doc_upload_id)
            if d is None or e.doc_upload_id in seen:
                continue
            seen.add(d.id)
            label = pc.backup_label(ref, e.backup_index) or ref
            nm = d.filed_filename or d.original_filename or f"Upload #{d.id}"
            backups.append({"doc_id": d.id, "label": label, "name": nm,
                            "wrap_name": wrap_name(label, t.txn_date, t.vendor, amt, nm) if label else None})
        if t.doc_upload_id and t.doc_upload_id not in seen and t.doc_upload_id in docs and (
                t.source == 'doc_upload' or (t.match_status or '') == 'confirmed'):
            d = docs[t.doc_upload_id]
            nm = d.filed_filename or d.original_filename or f"Upload #{d.id}"
            backups.append({"doc_id": d.id, "label": ref, "name": nm,
                            "wrap_name": wrap_name(ref, t.txn_date, t.vendor, amt, nm) if ref else None})
        pieces = []
        for sp in splits.get(t.id, []):
            k, lb = target(sp.budget_line_id, getattr(sp, 'account_code', None))
            pieces.append({"key": k, "label": lb, "amount": round(sign * abs(float(sp.amount or 0)), 2)})
        for kd in kids.get(t.id, []):
            k, lb = target(kd.budget_line_id, kd.account_code)
            pieces.append({"key": k, "label": lb,
                           "amount": round(actuals.signed_amount_value(kd.amount, kd.is_expense) or 0.0, 2)})
        if not pieces:
            k, lb = target(t.budget_line_id, t.account_code)
            pieces.append({"key": k, "label": lb, "amount": round(amt, 2)})
        try:
            fa = actuals.funding_account(t, acct) or {}
        except Exception:
            fa = {}
        lvl = levels[t.id]['level']
        out.append({"id": t.id, "number": ref, "seq": t.ref_seq,
                    "date": (t.txn_date or '')[:10] or None, "vendor": t.vendor or '—',
                    "amount": round(amt, 2), "paid_with": fa.get('label') or '',
                    "level": lvl, "status": LEVEL_LABEL[lvl], "reason": levels[t.id]['reason'],
                    "backups": backups, "pieces": pieces})
    out.sort(key=lambda r: (r["seq"] is None, r["seq"] or 0, r["date"] or '', r["id"]))
    return out


def by_line(rows):
    """[{key, label, count, actual, rows: [(row, piece amount)]}] in budget
    order (account code text), 'No line' last."""
    groups = {}
    for r in rows:
        for pz in r["pieces"]:
            g = groups.setdefault(pz["key"], {"key": pz["key"], "label": pz["label"],
                                              "count": 0, "actual": 0.0, "rows": []})
            g["count"] += 1
            g["actual"] = round(g["actual"] + pz["amount"], 2)
            g["rows"].append((r, pz["amount"]))
    return sorted(groups.values(), key=lambda g: (g["key"] == 'none', g["label"]))


def _counts(rows):
    c = {'red': 0, 'yellow': 0, 'green': 0}
    for r in rows:
        c[r["level"]] += 1
    return c


def _stem(p):
    return pc.file_safe_code(p.project_code) or f"project{p.id}"


# ── screens ──────────────────────────────────────────────────────────────

@app.route("/projects/<int:pid>/receipt-register")
@login_required
def receipt_register(pid):
    _require_project_role(pid, 'viewer')
    p = ProjectSheet.query.get_or_404(pid)
    rows = register_rows(pid, number=_may_number(pid))
    db.session.commit()
    by = 'line' if request.args.get('by') == 'line' else 'number'
    show = request.args.get('show') if request.args.get('show') in ('red', 'yellow') else None
    counts = _counts(rows)
    shown = [r for r in rows if not show or r["level"] == show]
    return render_template("receipt_register.html", project=p, rows=shown, by=by, show=show,
                           groups=by_line(shown) if by == 'line' else [], counts=counts,
                           total=round(sum(r["amount"] for r in shown), 2),
                           can_edit=core._user_project_role(pid) in ('owner', 'editor'),
                           is_owner=core._user_project_role(pid) == 'owner')


@app.route("/projects/<int:pid>/receipt-register.json")
@login_required
def receipt_register_json(pid):
    _require_project_role(pid, 'viewer')
    ProjectSheet.query.get_or_404(pid)
    rows = register_rows(pid, number=_may_number(pid))
    db.session.commit()
    return jsonify({"rows": rows, "counts": _counts(rows),
                    "lines": [{k: g[k] for k in ('key', 'label', 'count', 'actual')} for g in by_line(rows)]})


def register_sheets(rows):
    reg = [["No.", "Date", "Vendor", "Amount", "Paid with", "Backup number", "Backup file name",
            "File name at wrap", "Budget line", "Status", "Reason"]]
    for r in rows:
        reg.append([r["number"] or '', r["date"] or '', r["vendor"], r["amount"], r["paid_with"],
                    ", ".join(b["label"] or '' for b in r["backups"]),
                    ", ".join(b["name"] for b in r["backups"]),
                    ", ".join(b["wrap_name"] or '' for b in r["backups"]),
                    "; ".join(pz["label"] for pz in r["pieces"]),
                    r["status"], r["reason"] or ''])
    lines = [["Budget line", "Charges", "Actual"]]
    for g in by_line(rows):
        lines.append([g["label"], g["count"], g["actual"]])
    lines.append(["Total", len(rows), round(sum(r["amount"] for r in rows), 2)])
    return {"Register": reg, "By line": lines}


@app.route("/projects/<int:pid>/receipt-register.xlsx")
@login_required
def receipt_register_xlsx(pid):
    import ledger_export as lx
    _require_project_role(pid, 'viewer')
    p = ProjectSheet.query.get_or_404(pid)
    rows = register_rows(pid, number=_may_number(pid))
    db.session.commit()
    body = lx.ledger_xlsx(register_sheets(rows))
    name = f"{_stem(p)}_receipt_register_{datetime.utcnow().strftime('%Y%m%d')}.xlsx"
    return Response(body, mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                    headers={'Content-Disposition': f'attachment; filename="{name}"'})


# ── the PDF binder (background job) ──────────────────────────────────────

def _local_dir(job_id):
    d = os.path.join(tempfile.gettempdir(), 'fp-binder', str(job_id))
    os.makedirs(d, exist_ok=True)
    return d


def _page_images(content, fname, width=1500):
    """A backup's pages as RGB images (PDF through pypdfium2, HEIC through
    pillow-heif). A generator: one page in memory at a time."""
    from PIL import Image, ImageOps
    if content[:4] == b'%PDF':
        import pypdfium2 as pdfium
        pdf = pdfium.PdfDocument(content)
        try:
            for i in range(len(pdf)):
                pg = pdf[i]
                scale = max(0.5, min(3.0, width / max(1.0, pg.get_size()[0])))
                yield pg.render(scale=scale).to_pil().convert("RGB")
        finally:
            pdf.close()
        return
    ext = (os.path.splitext(fname or '')[1] or '').lower()
    if ext in ('.heic', '.heif') or content[4:8] == b'ftyp':
        try:
            import pillow_heif
            pillow_heif.register_heif_opener()
        except Exception:
            pass
    img = ImageOps.exif_transpose(Image.open(io.BytesIO(content))).convert("RGB")
    if img.width > width:
        img = img.resize((width, max(1, int(img.height * width / float(img.width)))), Image.LANCZOS)
    yield img


def _stamped_page_pdf(img, text):
    """One page as a one-page PDF with the backup number in a band on top."""
    from PIL import Image, ImageDraw, ImageFont
    band = max(44, img.width // 26)
    page = Image.new("RGB", (img.width, img.height + band), "white")
    page.paste(img, (0, band))
    try:
        font = ImageFont.load_default(size=int(band * 0.6))
    except TypeError:
        font = ImageFont.load_default()
    ImageDraw.Draw(page).text((int(band * 0.3), int(band * 0.15)), text, fill="black", font=font)
    buf = io.BytesIO()
    page.save(buf, format="PDF", resolution=150.0, quality=80)
    return buf.getvalue()


def _note_page_pdf(text):
    from PIL import Image
    return _stamped_page_pdf(Image.new("RGB", (1500, 300), "white"), text)


def _store_part(p, job_id, name, data):
    """File a binder part in the project's Dropbox folder (WRAP BOOK /
    RECEIPT BINDER); without Dropbox, keep it on this server."""
    try:
        if p.dropbox_folder:
            path = f"{core._project_root_for(p)}/01_ADMIN/WRAP BOOK/RECEIPT BINDER/{name}"
            md = core._dbx_client().files_upload(data, path, autorename=True)
            return {"dropbox": getattr(md, 'path_display', None) or path}
    except Exception as ex:
        log.warning("[binder] Dropbox filing failed, keeping it here: %s", ex)
    path = os.path.join(_local_dir(job_id), name)
    with open(path, 'wb') as fh:
        fh.write(data)
    return {"local": path}


@jobs.handler(BINDER_KIND)
def _run_binder(job):
    from pypdf import PdfReader, PdfWriter
    from weasyprint import HTML
    prm = jobs.params(job)
    pid = int(prm['pid'])
    p = db.session.get(ProjectSheet, pid)
    rows = register_rows(pid)
    db.session.commit()
    job = db.session.get(BackgroundJob, job.id)
    items = [(r, b) for r in rows for b in r["backups"]]
    res = jobs.result(job)
    parts = res.setdefault('parts', [])
    missing = res.setdefault('missing', [])
    prog = jobs.progress(job) or {}
    start = int(prog.get('next') or 0)
    prog.update(phase='building', total=len(items), done=start)
    jobs.beat(job, progress=prog, result=res)
    stamp = datetime.utcnow().strftime('%Y-%m-%d')

    def new_writer():
        w = PdfWriter()
        if not parts:
            html = render_template("receipt_register_pdf.html", project=p, rows=rows,
                                   groups=by_line(rows), counts=_counts(rows), stamp=stamp,
                                   total=round(sum(r["amount"] for r in rows), 2))
            w.append(PdfReader(io.BytesIO(HTML(string=html).write_pdf())))
        return w

    def flush(w, first, last):
        buf = io.BytesIO()
        w.write(buf)
        name = f"{_stem(p)}_receipt_binder_{stamp.replace('-', '')}_part{len(parts) + 1:02d}.pdf"
        where = _store_part(p, job.id, name, buf.getvalue())
        parts.append({"name": name, "pages": len(w.pages), "first": first, "last": last, **where})

    with app.test_request_context():
        w, first, i = new_writer(), None, start
        while i < len(items):
            r, b = items[i]
            label = b["label"] or r["number"] or f"Charge {r['id']}"
            text = f"{label}   {r['date'] or ''}   {r['vendor'][:40]}   {r['amount']:,.2f}"
            first = first or label
            d = db.session.get(DocUpload, b["doc_id"])
            content, fname = core._docs_fetch_bytes(d) if d is not None else (None, None)
            try:
                if not content:
                    raise ValueError('file not found')
                for img in _page_images(content, fname):
                    w.append(PdfReader(io.BytesIO(_stamped_page_pdf(img, text))))
            except Exception as ex:
                db.session.rollback()
                missing.append({"label": label, "name": b["name"], "error": str(ex)[:160]})
                w.append(PdfReader(io.BytesIO(_note_page_pdf(f"{text}   (file could not be opened: {b['name'][:60]})"))))
            i += 1
            if len(w.pages) >= BINDER_PART_PAGES or i == len(items):
                flush(w, first, label)
                w, first = PdfWriter(), None
                prog['next'] = i
            job = db.session.get(BackgroundJob, job.id)
            prog.update(done=i, last=label)
            jobs.beat(job, progress=prog, result=res)
        if not parts:                      # nothing to bind: the register alone
            flush(w, None, None)
    job = db.session.get(BackgroundJob, job.id)
    prog.update(phase='done', done=len(items))
    jobs.beat(job, progress=prog, result=res)
    try:
        _log_activity(action='export', entity_type='project', entity_id=pid, entity_label=p.name,
                      project_id=pid, after={'job_id': job.id, 'parts': [x["name"] for x in parts],
                                             'backups': len(items), 'missing': len(missing)},
                      note=f'Receipt binder built: {len(items)} backup(s) in {len(parts)} PDF file(s)'[:500])
        db.session.commit()
    except Exception:
        db.session.rollback()


def _binder_json(job):
    if job is None:
        return {"job_id": None}
    res = jobs.result(job)
    return {**jobs.job_json(job),
            "parts": [{"n": i + 1, "name": x["name"], "pages": x.get("pages"), "first": x.get("first"),
                       "last": x.get("last"), "in_dropbox": bool(x.get("dropbox")),
                       "url": f"/projects/{job.project_id}/receipt-register/binder/{job.id}/part/{i + 1}.pdf"}
                      for i, x in enumerate(res.get('parts') or [])],
            "missing": res.get('missing') or []}


@app.route("/projects/<int:pid>/receipt-register/binder", methods=["POST"])
@login_required
def receipt_register_binder_start(pid):
    _require_project_role(pid, 'editor')
    ProjectSheet.query.get_or_404(pid)
    running = jobs.active(BINDER_KIND, pid)
    if running is not None:
        jobs.ensure_running(running)
        return jsonify(_binder_json(running))
    job = jobs.start(BINDER_KIND, pid, {'pid': pid}, user_id=current_user.id)
    return jsonify(_binder_json(job))


@app.route("/projects/<int:pid>/receipt-register/binder.json")
@login_required
def receipt_register_binder_status(pid):
    _require_project_role(pid, 'viewer')
    job = jobs.latest(BINDER_KIND, pid)
    if job is not None:
        jobs.ensure_running(job)
    return jsonify(_binder_json(job))


@app.route("/projects/<int:pid>/receipt-register/binder/<int:jid>/part/<int:n>.pdf")
@login_required
def receipt_register_binder_part(pid, jid, n):
    _require_project_role(pid, 'viewer')
    job = BackgroundJob.query.filter_by(id=jid, kind=BINDER_KIND, project_id=pid).first_or_404()
    parts = jobs.result(job).get('parts') or []
    if n < 1 or n > len(parts):
        abort(404)
    x = parts[n - 1]
    if x.get('dropbox'):
        try:
            _md, resp = core._dbx_client().files_download(x['dropbox'])
            return Response(resp.content, mimetype='application/pdf',
                            headers={'Content-Disposition': f'attachment; filename="{x["name"]}"'})
        except Exception as ex:
            log.warning("[binder] part download failed: %s", ex)
            return jsonify({"error": "This file is no longer where it was filed in Dropbox. Build the binder again."}), 404
    if x.get('local') and os.path.exists(x['local']):
        return send_file(x['local'], mimetype='application/pdf', as_attachment=True, download_name=x["name"])
    return jsonify({"error": "This file is no longer on the server. Build the binder again."}), 404


# ── renaming the backups at wrap (background job) ────────────────────────

RENAME_KIND = 'backup_rename'


def rename_plan(pid, rows=None):
    """[{doc_id, label, old, new}] — filed backups whose file name is not
    yet the wrap name. A document that backs several charges takes the
    first charge's number. Unfiled documents are left out."""
    rows = rows if rows is not None else register_rows(pid)
    ids = {b["doc_id"] for r in rows for b in r["backups"]}
    docs = {d.id: d for d in DocUpload.query.filter(DocUpload.id.in_(ids)).all()} if ids else {}
    plan, seen = [], set()
    for r in rows:
        for b in r["backups"]:
            d = docs.get(b["doc_id"])
            if d is None or d.id in seen or not b["wrap_name"] or not d.filed_dropbox_path:
                continue
            seen.add(d.id)
            old = os.path.basename(d.filed_dropbox_path)
            if old != b["wrap_name"]:
                plan.append({"doc_id": d.id, "label": b["label"], "old": old, "new": b["wrap_name"]})
    return plan


def _move_doc(d, new_name):
    """Rename one filed document in place; returns the name Dropbox gave."""
    old_path = d.filed_dropbox_path
    parent = os.path.dirname(old_path) or ''
    res = core._dbx_client().files_move_v2(old_path, f"{parent}/{new_name}", autorename=True)
    final = getattr(getattr(res, 'metadata', None), 'path_display', None) or f"{parent}/{new_name}"
    d.filed_filename, d.filed_dropbox_path = os.path.basename(final), final
    return d.filed_filename


@jobs.handler(RENAME_KIND)
def _run_rename(job, keepalive=None):
    """`keepalive` = the id of a wrap job this rename runs inside: its
    heartbeat is kept fresh so no other worker takes the wrap for dead."""
    prm = jobs.params(job)
    pid = int(prm['pid'])
    p = db.session.get(ProjectSheet, pid)
    res = jobs.result(job)
    done = res.setdefault('renamed', [])
    failed = res.setdefault('failed', [])
    skip = {x["doc_id"] for x in done} | {x["doc_id"] for x in failed}
    undo_of = prm.get('undo_job')
    if undo_of:
        src = db.session.get(BackgroundJob, int(undo_of))
        todo = [{"doc_id": x["doc_id"], "label": x.get("label"), "old": x["new"], "new": x["old"]}
                for x in (jobs.result(src).get('renamed') or [])] if src is not None else []
    else:
        todo = rename_plan(pid)
        db.session.commit()
    todo = [x for x in todo if x["doc_id"] not in skip]
    job = db.session.get(BackgroundJob, job.id)
    prog = jobs.progress(job) or {}
    prog.update(phase='renaming', total=len(todo) + len(skip), done=len(skip))
    jobs.beat(job, progress=prog, result=res)
    for x in todo:
        d = db.session.get(DocUpload, x["doc_id"])
        try:
            if d is None or not d.filed_dropbox_path:
                raise ValueError('not filed in Dropbox')
            if undo_of and os.path.basename(d.filed_dropbox_path) != x["old"]:
                raise ValueError('renamed again since')
            name = _move_doc(d, x["new"])
            db.session.commit()
            done.append({"doc_id": x["doc_id"], "label": x.get("label"), "old": x["old"], "new": name})
        except Exception as ex:
            db.session.rollback()
            failed.append({"doc_id": x["doc_id"], "label": x.get("label"), "old": x["old"],
                           "error": f"{type(ex).__name__}: {ex}"[:200]})
            log.warning("[backup rename] doc %s failed: %s", x["doc_id"], ex)
        job = db.session.get(BackgroundJob, job.id)
        prog.update(done=len(done) + len(failed), last=x.get("label") or x["new"])
        jobs.beat(job, progress=prog, result=res)
        if keepalive:
            jobs.beat(db.session.get(BackgroundJob, keepalive),
                      progress={'phase': 'renaming', 'done': prog['done'], 'total': prog['total']})
    prog.update(phase='done')
    jobs.beat(job, progress=prog, result=res)
    try:
        what = 'old file names put back on' if undo_of else 'renamed for wrap:'
        _log_activity(action='update', entity_type='project', entity_id=pid, entity_label=p.name,
                      project_id=pid,
                      before={'files': [{"doc_id": x["doc_id"], "name": x["old"]} for x in done][:500]},
                      after={'job_id': job.id, 'undo_of': undo_of, 'renamed': len(done), 'failed': len(failed),
                             'files': [{"doc_id": x["doc_id"], "name": x["new"]} for x in done][:500]},
                      note=f'Backup files {what} {len(done)} file(s)'
                           + (f', {len(failed)} could not be renamed' if failed else ''))
        db.session.commit()
    except Exception:
        db.session.rollback()


def last_rename(pid):
    """The newest rename that is running or changed a file name (a wrap
    that found nothing to rename leaves an empty one behind)."""
    for j in (BackgroundJob.query.filter_by(kind=RENAME_KIND, project_id=pid)
              .order_by(BackgroundJob.id.desc()).limit(12).all()):
        if j.status in ('queued', 'running') or (jobs.result(j).get('renamed') or []):
            return j
    return None


def _rename_json(pid, with_plan=True):
    job = last_rename(pid)
    out = {"job": None, "waiting": None, "sample": []}
    if job is not None:
        jobs.ensure_running(job)
        res = jobs.result(job)
        out["job"] = {**jobs.job_json(job), "undo_of": jobs.params(job).get('undo_job'),
                      "renamed": len(res.get('renamed') or []), "failed": (res.get('failed') or [])[:50]}
    if with_plan and not (job is not None and job.status in ('queued', 'running')):
        plan = rename_plan(pid)
        db.session.commit()
        out["waiting"], out["sample"] = len(plan), plan[:5]
    return out


@app.route("/projects/<int:pid>/receipt-register/rename.json")
@login_required
def receipt_register_rename_status(pid):
    _require_project_role(pid, 'viewer')
    ProjectSheet.query.get_or_404(pid)
    return jsonify(_rename_json(pid))


@app.route("/projects/<int:pid>/receipt-register/rename", methods=["POST"])
@login_required
def receipt_register_rename_start(pid):
    _require_project_role(pid, 'owner')
    ProjectSheet.query.get_or_404(pid)
    body = request.get_json(silent=True) or {}
    running = jobs.active(RENAME_KIND, pid)
    if running is not None:
        jobs.ensure_running(running)
        return jsonify(_rename_json(pid, with_plan=False))
    prm = {'pid': pid}
    if not body.get('undo'):
        # Renaming happens with wrap (POST /projects/<pid>/wrap), never alone.
        return jsonify({"error": "Backup files are renamed when the project wraps."}), 409
    if body.get('undo'):
        src = BackgroundJob.query.filter_by(id=int(body['undo']), kind=RENAME_KIND, project_id=pid).first_or_404()
        if jobs.params(src).get('undo_job') or not (jobs.result(src).get('renamed') or []):
            return jsonify({"error": "There is nothing to put back from that rename."}), 409
        prm['undo_job'] = src.id
    jobs.start(RENAME_KIND, pid, prm, user_id=current_user.id)
    return jsonify(_rename_json(pid, with_plan=False))


# ── wrap: rename, verify, log, then wrap (ONE job) ───────────────────────

WRAP_KIND = 'project_wrap'
WRAP_INLINE_MAX = 25          # this many backups or fewer: the request does it
FILE_OK = 'OK'


def _backup_files(rows):
    """One entry per backup document, in number order."""
    out, seen = [], set()
    for r in rows:
        for b in r["backups"]:
            if b["doc_id"] in seen:
                continue
            seen.add(b["doc_id"])
            out.append({"doc_id": b["doc_id"], "label": b["label"], "want": b["wrap_name"],
                        "vendor": r["vendor"], "date": r["date"], "amount": r["amount"]})
    return out


def _check_file(p, d, want, dbx):
    """(status, note) for one backup: named and where its row says."""
    if d is None:
        return 'Document row is gone', ''
    if not d.filed_dropbox_path:
        return 'Not filed in Dropbox', ''
    name = os.path.basename(d.filed_dropbox_path)
    if want and name != want:
        return 'Not renamed', ''
    note = ''
    try:
        root = (core._project_root_for(p) or '').lower().rstrip('/')
        if root and not d.filed_dropbox_path.lower().startswith(root + '/'):
            note = 'Outside the project folder'
    except Exception:
        pass
    if dbx is None:
        return 'Could not check Dropbox', note
    try:
        dbx.files_get_metadata(d.filed_dropbox_path)
    except Exception as ex:
        try:
            gone = core._dbx_is_path_error(ex)
        except Exception:
            gone = False
        return ('Missing from Dropbox' if gone else 'Could not check Dropbox'), note
    return FILE_OK, note


def wrap_log_sheets(p, res):
    files = res.get('files') or []
    log_rows = [["Backup number", "Date", "Vendor", "Amount", "Name before wrap", "File name", "Dropbox path",
                 "Renamed at wrap", "Status", "Note"]]
    for f in files:
        log_rows.append([f.get("label") or '', f.get("date") or '', f.get("vendor") or '', f.get("amount"),
                         f.get("old") or '', f.get("name") or '', f.get("path") or '',
                         'Yes' if f.get("renamed") else '', f.get("status") or '', f.get("note") or ''])
    bad = [f for f in files if f.get("status") != FILE_OK]
    summary = [["Wrap file log", p.name], ["Project code", p.project_code or ''],
               ["Checked", datetime.utcnow().strftime('%Y-%m-%d %H:%M UTC')],
               ["Backup files", len(files)], ["Renamed at wrap", sum(1 for f in files if f.get("renamed"))],
               ["Named and in place", len(files) - len(bad)], ["Need attention", len(bad)]]
    return {"Summary": summary, "Files": log_rows}


@jobs.handler(WRAP_KIND)
def _run_wrap(job):
    from flask_login import login_user
    from models import User
    import ledger_export as lx
    prm = jobs.params(job)
    pid = int(prm['pid'])
    p = db.session.get(ProjectSheet, pid)
    res = jobs.result(job)
    prog = jobs.progress(job) or {}
    if p.status == 'wrapped':             # resumed after the wrap itself landed
        res['wrapped'] = True
        jobs.beat(job, progress={**prog, 'phase': 'done'}, result=res)
        return

    # 1. rename (its own job row, so the old names can be put back)
    rj = db.session.get(BackgroundJob, res['rename_job']) if res.get('rename_job') else None
    if rj is None:
        rj = BackgroundJob(kind=RENAME_KIND, project_id=pid, status='running',
                           params_json=json.dumps({'pid': pid}), progress_json='{}', result_json='{}',
                           created_by=job.created_by, created_at=datetime.utcnow(), heartbeat_at=datetime.utcnow())
        db.session.add(rj)
        db.session.commit()
        res['rename_job'] = rj.id
    prog.update(phase='renaming')
    jobs.beat(job, progress=prog, result=res)
    if rj.status != 'done':
        _run_rename(rj, keepalive=job.id)
        job = db.session.get(BackgroundJob, job.id)
        rj = db.session.get(BackgroundJob, res['rename_job'])
        rj.status, rj.finished_at = 'done', datetime.utcnow()
        db.session.commit()
    rres = jobs.result(rj)
    renamed = {x["doc_id"]: x for x in rres.get('renamed') or []}
    failed = {x["doc_id"]: x for x in rres.get('failed') or []}

    # 2. verify every backup: named, and where its row says
    todo = _backup_files(register_rows(pid))
    db.session.commit()
    job = db.session.get(BackgroundJob, job.id)
    files = res.setdefault('files', [])
    have = {f["doc_id"] for f in files}
    prog.update(phase='checking', total=len(todo), done=len(files))
    jobs.beat(job, progress=prog, result=res)
    try:
        dbx = core._dbx_client()
    except Exception:
        dbx = None
    for x in todo:
        if x["doc_id"] in have:
            continue
        d = db.session.get(DocUpload, x["doc_id"])
        status, note = _check_file(p, d, x["want"], dbx)
        if x["doc_id"] in failed and status != FILE_OK:
            note = (note + ' ' if note else '') + (failed[x["doc_id"]].get("error") or '')
        files.append({**x, "old": (renamed.get(x["doc_id"]) or {}).get("old"),
                      "renamed": x["doc_id"] in renamed,
                      "name": os.path.basename(d.filed_dropbox_path) if d is not None and d.filed_dropbox_path
                      else (d.filed_filename or d.original_filename if d is not None else None),
                      "path": d.filed_dropbox_path if d is not None else None,
                      "status": status, "note": note})
        job = db.session.get(BackgroundJob, job.id)
        prog.update(done=len(files), last=x["label"])
        jobs.beat(job, progress=prog, result=res)

    # 3. the log, filed with the Wrap Book before the folder moves
    bad = [f for f in files if f["status"] != FILE_OK]
    res.update(problems=len(bad), checked=len(files), renamed=len(renamed))
    try:
        if p.dropbox_folder and dbx is not None and not res.get('log_path'):
            name = f"{_stem(p)}_wrap_file_log_{datetime.utcnow().strftime('%Y%m%d')}.xlsx"
            md = dbx.files_upload(lx.ledger_xlsx(wrap_log_sheets(p, res)),
                                  f"{core._project_root_for(p)}/01_ADMIN/WRAP BOOK/{name}", autorename=True)
            res['log_path'] = getattr(md, 'path_display', None) or name
    except Exception as ex:
        log.warning("[wrap] file log not filed: %s", ex)
    prog.update(phase='wrapping')
    jobs.beat(job, progress=prog, result=res)

    with app.test_request_context(base_url=prm.get('host_url') or None):
        user = db.session.get(User, job.created_by) if job.created_by else None
        if user is not None:
            try:
                login_user(user)
            except Exception:
                pass
        if bad and not prm.get('force'):
            res['stopped'] = True
            try:
                _log_activity(action='update', entity_type='project', entity_id=pid, entity_label=p.name,
                              project_id=pid, after={'job_id': job.id, 'checked': len(files),
                                                     'renamed': len(renamed), 'problems': len(bad)},
                              note=f'Wrap stopped: {len(bad)} of {len(files)} backup file(s) need attention '
                                   f'({len(renamed)} renamed)')
                db.session.commit()
            except Exception:
                db.session.rollback()
        else:
            try:
                _log_activity(action='update', entity_type='project', entity_id=pid, entity_label=p.name,
                              project_id=pid, after={'job_id': job.id, 'checked': len(files),
                                                     'renamed': len(renamed), 'problems': len(bad),
                                                     'forced': bool(bad), 'log': res.get('log_path')},
                              note=f'Wrap file check: {len(files)} backup file(s) checked, {len(renamed)} renamed, '
                                   f'{len(bad)} need attention' + (' (wrapped anyway)' if bad else ''))
                db.session.commit()
            except Exception:
                db.session.rollback()
            p = db.session.get(ProjectSheet, pid)
            res['flash'] = core._wrap_finish(p, prm.get('host_url'))
            res['wrapped'] = True
            if len(files):
                res['flash'] += (f" {len(files)} backup file(s) checked, {len(renamed)} renamed"
                                 + (f", {len(bad)} need attention" if bad else "") + ".")
    job = db.session.get(BackgroundJob, job.id)
    prog.update(phase='done')
    jobs.beat(job, progress=prog, result=res)


def start_wrap(p, force=False, host_url=None, user_id=None):
    """Start (or return the running) wrap job. A small project is done
    inside the request; a large one runs in the background."""
    running = jobs.active(WRAP_KIND, p.id)
    if running is not None:
        jobs.ensure_running(running)
        return running
    try:
        n = len(_backup_files(register_rows(p.id)))
        db.session.commit()
    except Exception:
        db.session.rollback()
        n = 0
    return jobs.start(WRAP_KIND, p.id, {'pid': p.id, 'force': bool(force), 'host_url': host_url},
                      user_id=user_id, sync=n <= WRAP_INLINE_MAX)


def wrap_result(job):
    job = db.session.get(BackgroundJob, job.id)
    return jobs.result(job) if job is not None and job.status == 'done' else {}


def wrap_status(pid):
    """The latest wrap job for the wrap review page (None when never run)."""
    job = jobs.latest(WRAP_KIND, pid)
    if job is None:
        return None
    jobs.ensure_running(job)
    res = jobs.result(job)
    files = res.get('files') or []
    return {"id": job.id, "status": job.status, "error": job.error, "progress": jobs.progress(job),
            "running": job.status in ('queued', 'running'),
            "stopped": bool(res.get('stopped')), "wrapped": bool(res.get('wrapped')),
            "checked": res.get('checked'), "renamed": res.get('renamed'), "problems": res.get('problems'),
            "bad": [f for f in files if f.get("status") != FILE_OK][:100],
            "log_path": res.get('log_path'), "has_log": bool(files)}


@app.route("/projects/<int:pid>/wrap/file-log.xlsx")
@login_required
def project_wrap_file_log(pid):
    import ledger_export as lx
    _require_project_role(pid, 'viewer')
    p = ProjectSheet.query.get_or_404(pid)
    job = jobs.latest(WRAP_KIND, pid)
    if job is None:
        abort(404)
    name = f"{_stem(p)}_wrap_file_log_{(job.created_at or datetime.utcnow()).strftime('%Y%m%d')}.xlsx"
    return Response(lx.ledger_xlsx(wrap_log_sheets(p, jobs.result(job))),
                    mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                    headers={'Content-Disposition': f'attachment; filename="{name}"'})

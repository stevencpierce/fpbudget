"""Receipts: the full-width list, the review pop-up's payload, the two
readings of a receipt, duplicates, and the upload outcome (Receipts Build
Handoff, 2026-12-04).

  GET  /projects/<pid>/actuals/receipts.json
         every receipt / invoice of the project, one row each: number,
         vendor, file name, source, amount, date, best match, status
         (to_review | no_charge | duplicate | linked) and the counts the
         filter chips show. `receipt_rows(pid)` is the ONE read model —
         the bulk import's result lists and the upload tray's summary use
         it too (never a private copy of "which receipts are strong").
  GET  /projects/<pid>/actuals/receipt/<did>/review.json[?tid=]
         one receipt for the review pop-up: what was read, the file-name /
         scan disagreement, the best match + other candidates (the ONE
         matching engine), the linked charge and its number, the possible
         duplicate it was flagged against.
  POST /projects/<pid>/actuals/doc/<did>/reading
         "Which is right?" — {amount: name|ocr, date: name|ocr}
         (actuals.settle_reading; logged; suggestions are refreshed).
  POST /projects/<pid>/actuals/receipt/<did>/duplicate
         {answer: remove | different | keep_other} — the three answers of
         the duplicate compare, through app._apply_dup_resolution.
  POST /projects/<pid>/actuals/receipts/outcome.json
         {upload_ids: [...]} — runs the matching engine (suggested only)
         and says how many are strong / need a look / have no charge.
  GET  /docs/upload/<uid>/page.jpg?p=1&w=2000
         one page of a document as a JPEG for the zoomable viewer (PDFs
         through pypdfium2, HEIC through pillow-heif); X-Pages carries the
         page count.

Nothing here confirms a match: Confirm in the pop-up posts to the existing
confirm-match / link-doc routes, which a person clicks.

Module pattern: routes/__init__.py (plain @app.route on the same app,
imported at the bottom of app.py).
"""
import io
import json
import logging
import os

from flask import Response, jsonify, request
from flask_login import current_user, login_required

import app as core
from app import app, _log_activity, _require_project_role
from models import (db, BudgetLine, DocUpload, ExpenseEvidence, ProjectSheet,
                    Transaction, TransactionSplit)
import actuals
import project_codes as pc

log = logging.getLogger(__name__)

RECEIPT_CATEGORIES = ('receipt', 'invoice')
STATUSES = ('to_review', 'no_charge', 'duplicate', 'linked')


# ── helpers ──────────────────────────────────────────────────────────────

def _f(v):
    return float(v) if v is not None else None


def _doc_name(d):
    return (d.filed_filename or d.original_filename or f"Upload #{d.id}")[:160]


def _doc_source(d):
    """Where the file came from, in words."""
    arch = (getattr(d, 'source_archive_path', None) or '').lower()
    note = (getattr(d, 'note', None) or '').lower()
    if '_inbox' in arch or 'drop folder' in note:
        return 'Dropbox drop folder'
    if note.startswith('sent by '):
        return (d.note or '').split(' · ')[0].replace(' from a receipt request', '')
    if getattr(d, 'uploader_id', None):
        return 'Uploaded'
    return 'Imported'


def _line_label(ln):
    if ln is None:
        return None
    return f"{ln.account_code} · {(ln.description or ln.account_name or 'untitled')[:60]}"


def _charge_json(t, refs=None, lines=None, split_ids=frozenset()):
    ln = None
    if t.budget_line_id:
        ln = (lines or {}).get(t.budget_line_id) or db.session.get(BudgetLine, t.budget_line_id)
    if ln is not None:
        target = _line_label(ln)
    elif t.account_code:
        target = f"Section {t.account_code}"
    elif t.id in split_ids:
        target = 'Split across lines'
    else:
        target = None
    fa = {}
    try:
        fa = actuals.funding_account(t) or {}
    except Exception:
        fa = {}
    return {"id": t.id, "vendor": t.vendor or '—', "date": (t.txn_date or '')[:10] or None,
            "amount": actuals.signed_amount_value(t.amount, t.is_expense),
            "funding": fa.get('short') or fa.get('label'),
            "source": t.source, "qbo_txn_type": t.qbo_txn_type,
            "line": target, "coded": bool(target),
            "number": (refs or {}).get(t.id),
            "credit": actuals.is_refund_or_credit(t)}


def _lookback(p):
    """Days back to the project's start so a wrap-time project's receipts
    still meet their charges (never less than the engine's default)."""
    from datetime import date
    first = p.start_date or date.today()
    return max(actuals.MATCH_LOOKBACK_DAYS, (date.today() - first).days + 62)


def receipt_rows(pid, doc_ids=None):
    """THE read model for a project's receipts and invoices. One dict per
    document: {doc_id, name, original_name, vendor, amount, date, category,
    source, status, number, numbers, conflict, best, linked, dup_of, thumb}.

    status:
      linked     a charge carries it (evidence row, a confirmed match, or
                 it is its own activated expense — cash / personal card)
      duplicate  flagged as a possible duplicate, waiting for an answer
      to_review  the engine suggests a charge (never confirmed here)
      no_charge  nothing suggested
    best = the suggested charge + confidence + strong (strong is what the
    engine wrote at its last run, and never while the file name and the
    scan disagree)."""
    q = (DocUpload.query.filter(DocUpload.project_id == pid,
                                DocUpload.category.in_(RECEIPT_CATEGORIES),
                                DocUpload.deleted_at.is_(None)))
    if doc_ids is not None:
        doc_ids = [int(x) for x in doc_ids if x]
        if not doc_ids:
            return []
        q = q.filter(DocUpload.id.in_(doc_ids))
    docs = [d for d in q.all() if (d.status or '') not in ('deleted', 'duplicate')]
    if not docs:
        return []
    ids = [d.id for d in docs]
    ev_by_doc, txn_ids = {}, set()
    for i in range(0, len(ids), 500):
        chunk = ids[i:i + 500]
        for e in ExpenseEvidence.query.filter(ExpenseEvidence.doc_upload_id.in_(chunk)).all():
            ev_by_doc.setdefault(e.doc_upload_id, []).append(e)
            txn_ids.add(e.transaction_id)
    rows_by_doc = {}
    for i in range(0, len(ids), 500):
        for t in Transaction.query.filter(Transaction.doc_upload_id.in_(ids[i:i + 500])).all():
            rows_by_doc.setdefault(t.doc_upload_id, []).append(t)
            txn_ids.add(t.id)
    txns = {}
    tl = sorted(txn_ids)
    for i in range(0, len(tl), 500):
        for t in Transaction.query.filter(Transaction.id.in_(tl[i:i + 500])).all():
            txns[t.id] = t
    refs = pc.ref_labels(list(txns.values()))
    line_ids = {t.budget_line_id for t in txns.values() if t.budget_line_id}
    lines = {}
    ll = sorted(line_ids)
    for i in range(0, len(ll), 500):
        for ln in BudgetLine.query.filter(BudgetLine.id.in_(ll[i:i + 500])).all():
            lines[ln.id] = ln
    split_ids = set()
    for i in range(0, len(tl), 500):
        split_ids |= {r[0] for r in db.session.query(TransactionSplit.transaction_id)
                      .filter(TransactionSplit.transaction_id.in_(tl[i:i + 500])).all()}
    out = []
    for d in docs:
        conflict = actuals.reading_conflict(d)
        linked, numbers = [], []
        seen = set()
        for e in sorted(ev_by_doc.get(d.id, []), key=lambda e: e.id):
            t = txns.get(e.transaction_id)
            if t is None or t.id in seen:
                continue
            seen.add(t.id)
            cj = _charge_json(t, refs, lines, split_ids)
            cj["backup_number"] = pc.backup_label(refs.get(t.id), e.backup_index)
            linked.append(cj)
            numbers.append(cj["backup_number"] or cj["number"])
        own, best = None, None
        for t in rows_by_doc.get(d.id, []):
            if t.source == 'doc_upload':
                own = t
            elif t.match_status == 'confirmed' and t.id not in seen:
                seen.add(t.id)
                cj = _charge_json(t, refs, lines, split_ids)
                cj["backup_number"] = None
                linked.append(cj)
                numbers.append(cj["number"])
            elif t.match_status == 'suggested' and best is None:
                best = {**_charge_json(t, refs, lines, split_ids),
                        "confidence": float(t.match_confidence or 0),
                        "strong": bool(getattr(t, 'match_strong', False)) and not conflict,
                        "match_source": t.match_source or 'heuristic'}
        if not linked and own is not None and own.activated_at is not None \
                and not own.not_project_expense:
            cj = _charge_json(own, refs, lines, split_ids)
            cj["backup_number"] = None
            cj["own"] = True
            linked.append(cj)
            numbers.append(cj["number"])
        if linked:
            status = 'linked'
        elif d.is_duplicate:
            status = 'duplicate'
        elif best is not None:
            status = 'to_review'
        else:
            status = 'no_charge'
        out.append({
            "doc_id": d.id, "name": _doc_name(d), "original_name": d.original_filename,
            "vendor": d.vendor, "amount": _f(d.amount),
            "date": d.doc_date.isoformat() if d.doc_date else None,
            "category": d.category, "source": _doc_source(d),
            "uploaded_at": d.uploaded_at.isoformat() if d.uploaded_at else None,
            "status": status, "number": next((n for n in numbers if n), None),
            "numbers": [n for n in numbers if n],
            "conflict": conflict or None,
            "best": best if status == 'to_review' else None,
            "linked": linked, "dup_of": d.duplicate_of_id if d.is_duplicate else None,
            "unreadable": d.amount is None and not d.vendor,
            "thumb": f"/docs/upload/{d.id}/thumb",
        })
    return out


def _mark_combinations(pid, project, rows):
    """A receipt no single charge matches, but 2 to 4 charges add up to, is
    something to review: r['combo'] = how many (actuals.find_combination)."""
    todo = [r for r in rows if r["status"] == 'no_charge' and r["amount"] and r["date"]]
    if not todo:
        return
    try:
        pool = [(t, actuals.match_facts(t)) for t in actuals.open_charges(pid, _lookback(project))]
        for r in todo:
            f = actuals.match_facts({"amount": r["amount"], "date": r["date"], "vendor": r["vendor"]})
            n = len(actuals._combination_facts(f, True, pool))
            if n:
                r["combo"], r["status"] = n, 'to_review'
    except Exception:
        db.session.rollback()
        log.warning("[receipts] combinations skipped", exc_info=True)


MISFILED_CATEGORIES = ('purchase_order', 'estimate', 'quote', 'misc')


def misfiled_receipts(pid):
    """Documents filed as something else that read as proof of payment and
    back no charge: nothing offers them as a match until they are receipts."""
    from fp_analyzer import paid_document_type
    docs = (DocUpload.query.filter(DocUpload.project_id == pid,
                                   DocUpload.category.in_(MISFILED_CATEGORIES),
                                   DocUpload.amount.isnot(None),
                                   DocUpload.is_duplicate == False,          # noqa: E712
                                   DocUpload.deleted_at.is_(None),
                                   db.or_(DocUpload.status.is_(None),
                                          DocUpload.status.notin_(('deleted', 'duplicate', 'error')))).all())
    if not docs:
        return []
    ids = [d.id for d in docs]
    used = {r[0] for r in db.session.query(ExpenseEvidence.doc_upload_id)
            .filter(ExpenseEvidence.doc_upload_id.in_(ids)).all()}
    used |= {r[0] for r in db.session.query(Transaction.doc_upload_id)
             .filter(Transaction.doc_upload_id.in_(ids)).all()}
    out = []
    for d in docs:
        if d.id in used:
            continue
        name = d.original_filename or d.filed_filename or ''
        text = ''
        if d.category == 'purchase_order' and d.veryfi_data:
            try:
                text = (json.loads(d.veryfi_data) or {}).get('ocr_text') or ''
            except (TypeError, ValueError):
                text = ''
        kind = paid_document_type(name, text)
        if not kind:
            continue
        out.append({"doc_id": d.id, "name": _doc_name(d), "original_name": d.original_filename,
                    "vendor": d.vendor, "amount": _f(d.amount),
                    "date": d.doc_date.isoformat() if d.doc_date else None,
                    "category": d.category, "should_be": kind, "source": _doc_source(d),
                    "status": "misfiled", "number": None, "numbers": [], "conflict": None, "best": None,
                    "linked": [], "thumb": f"/docs/upload/{d.id}/thumb"})
    return out


def bucket(row):
    """Which of the result lists a receipt belongs to — the ONE rule for
    the upload tray's summary and the bulk import: strong | look |
    no_charge | on_file | unreadable | linked."""
    if row["status"] == 'linked':
        return 'linked'
    if row["status"] == 'duplicate':
        return 'on_file'
    if row.get("unreadable"):
        return 'unreadable'
    if row["status"] == 'to_review':
        return 'strong' if (row["best"] or {}).get("strong") else 'look'
    return 'no_charge'


def receipt_counts(rows):
    c = {s: 0 for s in STATUSES}
    strong = 0
    for r in rows:
        c[r["status"]] += 1
        if r["status"] == 'to_review' and (r["best"] or {}).get("strong"):
            strong += 1
    c["all"] = len(rows)
    c["strong"] = strong
    # File name and scan disagree and nobody has said which is right — linked
    # receipts too, or nobody is ever asked (219 on Cliburn 2025, Dec 2026).
    c["needs_answer"] = sum(1 for r in rows if r.get("conflict"))
    return c


def backup_levels(pid):
    """{txn_id: {'level', 'txn', 'reason'}} for the project's own charges —
    THE backup rule (actuals.backup_level) applied to every row: 'red'
    (Needs backup, blocks wrap), 'yellow' (refund / credit, never blocks),
    'green' (a receipt, an invoice, or a written reason), None (not coded
    here / Not project). Own rows only: a coded charge is always claimed."""
    rows = (Transaction.query
            .filter(Transaction.project_id == pid,
                    Transaction.backup_of_txn_id.is_(None),
                    Transaction.parent_transaction_id.is_(None))
            .all())
    if not rows:
        return {}
    ids = [t.id for t in rows]
    with_ev, split = set(), set()
    for i in range(0, len(ids), 500):
        chunk = ids[i:i + 500]
        with_ev |= {r[0] for r in db.session.query(ExpenseEvidence.transaction_id)
                    .filter(ExpenseEvidence.transaction_id.in_(chunk)).all()}
        split |= {r[0] for r in db.session.query(TransactionSplit.transaction_id)
                  .filter(TransactionSplit.transaction_id.in_(chunk)).all()}
    kids = {r[0] for r in db.session.query(Transaction.parent_transaction_id)
            .filter(Transaction.project_id == pid,
                    Transaction.parent_transaction_id.isnot(None)).all()}
    out = {}
    for t in rows:
        if t.source == 'doc_upload' and t.activated_at is None:
            continue
        assigned = bool(t.budget_line_id or t.account_code or t.id in split or t.id in kids)
        reason = (t.no_charge_reason or '').strip() or None
        has = bool(reason) or (t.id in with_ev) or bool(t.doc_upload_id and (
            t.source == 'doc_upload' or (t.match_status or '') == 'confirmed'))
        out[t.id] = {'level': actuals.backup_level(t, assigned=assigned, has_backup=has,
                                                   excluded=bool(t.not_project_expense)),
                     'txn': t, 'reason': reason}
    return out


def needs_backup_counts(pid):
    """{'red': n, 'yellow': n} — coded charges with no backup and no
    reason, from backup_levels: red blocks wrap, yellow does not."""
    out = {'red': 0, 'yellow': 0}
    for v in backup_levels(pid).values():
        if v['level'] in out:
            out[v['level']] += 1
    return out


# ── the list ─────────────────────────────────────────────────────────────

@app.route("/projects/<int:pid>/actuals/receipts.json")
@login_required
def actuals_receipts_json(pid):
    _require_project_role(pid, 'viewer')
    p = ProjectSheet.query.get_or_404(pid)
    rows = receipt_rows(pid)
    _mark_combinations(pid, p, rows)
    rows.sort(key=lambda r: (r["date"] or '', r["doc_id"]), reverse=True)
    misfiled = misfiled_receipts(pid)
    return jsonify({"ok": True, "project": {"id": p.id, "name": p.name, "code": p.project_code},
                    "receipts": rows, "counts": {**receipt_counts(rows), "misfiled": len(misfiled)},
                    "misfiled": misfiled,
                    "needs_backup": needs_backup_counts(pid)})


# ── the review pop-up ────────────────────────────────────────────────────

def _boxes(d):
    """{vendor|amount|date: {page, x, y, w, h}} in 0..1 of the page, read
    from the OCR payload when it carries bounding boxes; {} otherwise (the
    pop-up then leaves the field unclickable — never a guess)."""
    try:
        data = json.loads(d.veryfi_data) if d.veryfi_data else {}
    except Exception:
        return {}
    if not isinstance(data, dict):
        return {}
    out = {}

    def _box(v):
        if not isinstance(v, dict):
            return None
        b = v.get('bounding_box') or v.get('bounding_region')
        if not isinstance(b, (list, tuple)):
            return None
        nums = [x for x in b if isinstance(x, (int, float))]
        page = 1
        if len(nums) == 5:                      # [page, x1, y1, x2, y2]
            page, nums = int(nums[0]) + 1, nums[1:]
        if len(nums) == 8:                      # four corners
            xs, ys = nums[0::2], nums[1::2]
            nums = [min(xs), min(ys), max(xs), max(ys)]
        if len(nums) != 4:
            return None
        x1, y1, x2, y2 = nums
        if max(nums) > 1.5:                     # pixels: need the page size
            w = (data.get('img_width') or data.get('width') or 0)
            h = (data.get('img_height') or data.get('height') or 0)
            if not w or not h:
                return None
            x1, x2, y1, y2 = x1 / w, x2 / w, y1 / h, y2 / h
        if x2 <= x1 or y2 <= y1:
            return None
        return {"page": page, "x": round(x1, 4), "y": round(y1, 4),
                "w": round(x2 - x1, 4), "h": round(y2 - y1, 4)}
    kept = data.get('_boxes') if isinstance(data.get('_boxes'), dict) else {}
    vend = data.get('vendor') if isinstance(data.get('vendor'), dict) else {}
    for field, keys in (('vendor', ('vendor.name', 'vendor.raw_name', 'vendor')),
                        ('amount', ('total',)), ('date', ('date',))):
        for k in keys:
            # fp_analyzer.flatten_boxes keeps them under _boxes; an answer
            # stored before that may still carry the box on the field.
            b = _box(kept.get(k)) or _box(data.get(k)) or (
                _box(vend.get(k.split('.', 1)[1])) if k.startswith('vendor.') else None)
            if b:
                out[field] = b
                break
    return out


def _doc_review(d):
    return {
        "doc_id": d.id, "name": _doc_name(d), "original_name": d.original_filename,
        "vendor": d.vendor, "amount": _f(d.amount),
        "date": d.doc_date.isoformat() if d.doc_date else None,
        "time": getattr(d, 'receipt_time', None), "ref": getattr(d, 'receipt_ref', None) or d.doc_number,
        "card": getattr(d, 'card_last4', None),
        "category": d.category, "source": _doc_source(d),
        "image": f"/docs/upload/{d.id}/page.jpg", "raw": f"/docs/upload/{d.id}/raw",
        "thumb": f"/docs/upload/{d.id}/thumb",
        "boxes": _boxes(d), "conflict": actuals.reading_conflict(d) or None,
        "settled": bool(getattr(d, 'reading_settled_at', None)),
        "readings": {"name_amount": _f(getattr(d, 'name_amount', None)),
                     "ocr_amount": _f(getattr(d, 'ocr_amount', None)),
                     "name_date": d.name_date.isoformat() if getattr(d, 'name_date', None) else None,
                     "ocr_date": d.ocr_date.isoformat() if getattr(d, 'ocr_date', None) else None},
    }


@app.route("/projects/<int:pid>/actuals/receipt/<int:did>/review.json")
@login_required
def actuals_receipt_review(pid, did):
    _require_project_role(pid, 'viewer')
    p = ProjectSheet.query.get_or_404(pid)
    d = DocUpload.query.filter_by(id=did, project_id=pid).first_or_404()
    row = (receipt_rows(pid, [did]) or [None])[0]
    doc = _doc_review(d)
    out = {"ok": True, "doc": doc, "status": (row or {}).get("status") or 'no_charge',
           "number": (row or {}).get("number"), "linked": (row or {}).get("linked") or [],
           "best": None, "candidates": [], "duplicate": None,
           "can_edit": core._user_project_role(pid) in ('owner', 'editor')}
    if d.is_duplicate and d.duplicate_of_id:
        o = db.session.get(DocUpload, d.duplicate_of_id)
        if o is not None:
            orow = (receipt_rows(o.project_id, [o.id]) or [None])[0] if o.project_id else None
            out["duplicate"] = {"this": doc, "other": _doc_review(o),
                                "other_status": (orow or {}).get("status"),
                                "other_number": (orow or {}).get("number"),
                                "other_project_id": o.project_id,
                                # Suggested keeper: the one a charge already
                                # carries, else the earlier upload.
                                "keeper": o.id, "keeper_reason": (
                                    "it is already linked to a charge" if (orow or {}).get("status") == 'linked'
                                    else "it was uploaded first")}
    if out["status"] in ('to_review', 'no_charge', 'duplicate'):
        try:
            want = request.args.get('tid', type=int)
            ranked = actuals.match_candidates(pid, doc=d, limit=8, days=_lookback(p))
            cands = []
            refs = pc.ref_labels([c["item"] for c in ranked])
            for c in ranked:
                cj = _charge_json(c["item"], refs)
                cj.update(confidence=c["confidence"], reasons=c.get("reasons") or [],
                          strong=bool(c.get("strong")),
                          suggested=(c["item"].doc_upload_id == d.id
                                     and c["item"].match_status == 'suggested'))
                cands.append(cj)
            if want and not any(c["id"] == want for c in cands):
                t = core.db.session.get(Transaction, want)
                if t is not None and (t.project_id in (None, pid)):
                    s = actuals.score_match(t, d) or {}
                    cj = _charge_json(t, pc.ref_labels([t]))
                    cj.update(confidence=s.get("confidence"), reasons=s.get("reasons") or [],
                              strong=False, suggested=False)
                    cands.insert(0, cj)
            if want:
                cands.sort(key=lambda c: c["id"] != want)
            else:
                cands.sort(key=lambda c: not c["suggested"])
            out["best"] = cands[0] if cands else None
            out["candidates"] = cands[1:]
            # Nothing matches to the cent: do several charges add up to it?
            if d.amount and not (ranked and ranked[0]["amount_score"] == 1.0):
                parts = actuals.find_combination(d, actuals.open_charges(pid, _lookback(p)))
                prefs = pc.ref_labels(parts)
                out["combo"] = [_charge_json(t, prefs) for t in parts]
        except Exception as e:
            log.exception("[receipts] review candidates failed")
            out["candidates_error"] = str(e)
    return jsonify(out)


# ── Which is right? ──────────────────────────────────────────────────────

@app.route("/projects/<int:pid>/actuals/doc/<int:did>/reading", methods=["POST"])
@login_required
def actuals_doc_reading(pid, did):
    _require_project_role(pid, 'editor')
    d = DocUpload.query.filter_by(id=did, project_id=pid).first_or_404()
    body = request.get_json(silent=True) or {}
    try:
        res = actuals.settle_reading(d, {k: body.get(k) for k in ('amount', 'date')})
    except ValueError as e:
        db.session.rollback()
        return jsonify({"error": str(e)}), 400
    db.session.commit()
    act = None
    try:
        picked = res["after"]["picked"]
        act = _log_activity(action='update', entity_type='doc_upload', entity_id=d.id,
                            entity_label=_doc_name(d)[:80], project_id=pid,
                            before=res["before"], after=res["after"],
                            note=('File name vs scan: ' + ', '.join(
                                f'{f} from the {"file name" if v == "name" else "scan"}'
                                for f, v in picked.items()))[:500])
        db.session.commit()
    except Exception:
        db.session.rollback()
    # The engine can now call this receipt strong again.
    try:
        p = db.session.get(ProjectSheet, pid)
        actuals.refresh_match_suggestions(pid, days=_lookback(p))
    except Exception:
        db.session.rollback()
        log.warning("[receipts] refresh after reading failed", exc_info=True)
    return jsonify({"ok": True, "activity_id": (act.id if act else None), "doc": _doc_review(d)})


# ── Duplicate answers ────────────────────────────────────────────────────

@app.route("/projects/<int:pid>/actuals/receipt/<int:did>/duplicate", methods=["POST"])
@login_required
def actuals_receipt_duplicate(pid, did):
    """remove      this copy is the extra: its file goes to _DUPLICATES/
                   (app._apply_dup_resolution 'confirm'; undoable there)
       different   they are two receipts: the flag is cleared, remembered
       keep_other  the OTHER one is the extra: the flag moves to it, then
                   it is removed the same way (same project only)."""
    _require_project_role(pid, 'editor')
    d = DocUpload.query.filter_by(id=did, project_id=pid).first_or_404()
    body = request.get_json(silent=True) or {}
    answer = (body.get('answer') or '').strip().lower()
    force = bool(body.get('force'))
    if answer not in ('remove', 'different', 'keep_other'):
        return jsonify({"error": "answer must be remove, different or keep_other"}), 400
    if not d.is_duplicate:
        return jsonify({"error": "This receipt is not flagged as a duplicate."}), 409
    target, other_id = d, d.duplicate_of_id
    if answer == 'keep_other':
        o = db.session.get(DocUpload, other_id) if other_id else None
        if o is None or o.project_id != pid or (o.status or '') in ('deleted', 'duplicate'):
            return jsonify({"error": "The other copy is not in this project, so it cannot be removed from here."}), 409
        d.is_duplicate, d.duplicate_of_id = False, None
        o.is_duplicate, o.duplicate_of_id = True, d.id
        target = o
    ok, info, err = core._apply_dup_resolution(target, 'keep' if answer == 'different' else 'confirm',
                                               force=force)
    if not ok:
        db.session.rollback()
        return jsonify({"error": err, **(info or {})}), (409 if (info or {}).get("needs_force") else 400)
    db.session.commit()
    act = None
    try:
        act = _log_activity(action='update', entity_type='doc_upload', entity_id=target.id,
                            entity_label=_doc_name(target)[:80], project_id=pid,
                            before={'is_duplicate': True, 'duplicate_of_id': other_id},
                            after={'answer': answer, **{k: v for k, v in (info or {}).items()
                                                        if k in ('moved_to', 'resolved')}},
                            note={'remove': 'Duplicate receipt: removed the extra copy',
                                  'different': 'Duplicate receipt: they are different, both kept',
                                  'keep_other': 'Duplicate receipt: kept this one, removed the other copy'}[answer])
        db.session.commit()
    except Exception:
        db.session.rollback()
    return jsonify({"ok": True, "answer": answer, "removed_id": (target.id if answer != 'different' else None),
                    "activity_id": (act.id if act else None), **(info or {})})


# ── Upload outcome (the tray's summary) ──────────────────────────────────

@app.route("/projects/<int:pid>/actuals/receipts/outcome.json", methods=["POST"])
@login_required
def actuals_receipts_outcome(pid):
    _require_project_role(pid, 'viewer')
    p = ProjectSheet.query.get_or_404(pid)
    body = request.get_json(silent=True) or {}
    ids = [int(x) for x in (body.get('upload_ids') or []) if str(x).isdigit()][:500]
    if ids and core._user_project_role(pid) in ('owner', 'editor') and pc.accepts_spend(p):
        try:
            actuals.refresh_match_suggestions(pid, days=_lookback(p))
        except Exception:
            db.session.rollback()
            log.warning("[receipts] outcome refresh failed", exc_info=True)
    rows = receipt_rows(pid, ids) if ids else []
    counts = {'strong': 0, 'look': 0, 'no_charge': 0, 'on_file': 0, 'unreadable': 0, 'linked': 0}
    for r in rows:
        counts[bucket(r)] += 1
    first = next((r["doc_id"] for r in rows if bucket(r) == 'strong'), None) \
        or next((r["doc_id"] for r in rows if bucket(r) == 'look'), None)
    return jsonify({"ok": True, "counts": counts, "other": max(0, len(ids) - len(rows)),
                    "first_review": first,
                    "rows": [{"doc_id": r["doc_id"], "bucket": bucket(r)} for r in rows]})


@app.route("/docs/<int:pid>/upload/recent.json")
@login_required
def docs_upload_recent(pid):
    """Did a file with this name and size land in the last half hour (from
    me)? The upload tray asks before re-sending a file that was mid-upload
    when the page changed — it would only come back as a duplicate."""
    from datetime import datetime, timedelta
    from werkzeug.utils import secure_filename
    _require_project_role(pid, 'viewer')
    name = (request.args.get('name') or '').strip()
    size = request.args.get('size', type=int) or 0
    if not name:
        return jsonify({"upload_id": None})
    names = {name.lower(), secure_filename(name).lower()}
    q = (DocUpload.query.filter(DocUpload.project_id == pid,
                                DocUpload.uploader_id == current_user.id,
                                DocUpload.uploaded_at >= datetime.utcnow() - timedelta(minutes=30))
         .order_by(DocUpload.id.desc()).limit(200))
    for d in q:
        if (d.original_filename or '').lower() in names and (not size or not d.file_size or d.file_size == size):
            return jsonify({"upload_id": d.id, "status": d.status})
    return jsonify({"upload_id": None})


# ── One page of a document as an image ───────────────────────────────────

@app.route("/docs/upload/<int:uid>/page.jpg")
@login_required
def docs_upload_page_image(uid):
    upload = DocUpload.query.get_or_404(uid)
    deny = core._docs_check_row_access(upload)
    if deny:
        return deny
    try:
        page = max(1, int(request.args.get('p') or 1))
        width = max(400, min(3000, int(request.args.get('w') or 2000)))
    except (TypeError, ValueError):
        page, width = 1, 2000
    content, fname = core._docs_fetch_bytes(upload)
    if not content:
        return jsonify({"error": core.DOC_MISSING_MESSAGE if hasattr(core, 'DOC_MISSING_MESSAGE')
                        else "The file could not be opened.", "missing": True}), 404
    pages = 1
    try:
        from PIL import Image, ImageOps
        if content[:4] == b'%PDF':
            import pypdfium2 as pdfium
            pdf = pdfium.PdfDocument(content)
            try:
                pages = len(pdf)
                if page > pages:
                    return jsonify({"error": "No such page", "pages": pages}), 404
                pg = pdf[page - 1]
                scale = min(4.0, width / max(1.0, pg.get_size()[0]))
                img = pg.render(scale=max(0.5, scale)).to_pil()
            finally:
                pdf.close()
        else:
            if page > 1:
                return jsonify({"error": "No such page", "pages": 1}), 404
            ext = (os.path.splitext(fname or '')[1] or '').lower()
            if ext in ('.heic', '.heif') or content[4:8] == b'ftyp':
                try:
                    import pillow_heif  # noqa: F401 — registers the opener
                    pillow_heif.register_heif_opener()
                except Exception:
                    pass
            img = Image.open(io.BytesIO(content))
            img = ImageOps.exif_transpose(img)
        img = img.convert("RGB")
        if img.width > width:
            img = img.resize((width, max(1, int(img.height * width / float(img.width)))), Image.LANCZOS)
        buf = io.BytesIO()
        img.save(buf, format="JPEG", quality=86)
    except Exception as e:
        log.warning("[docs/page] render failed for %s: %s", uid, e)
        return jsonify({"error": "This file cannot be shown as an image. Open the original instead."}), 415
    resp = Response(buf.getvalue(), mimetype="image/jpeg")
    resp.headers["Cache-Control"] = "private, max-age=3600"
    resp.headers["X-Pages"] = str(pages)
    resp.headers["Content-Disposition"] = "inline"
    return resp

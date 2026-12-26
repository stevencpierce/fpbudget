"""Ask a person for a missing receipt (2026-12-25).

The part the receipt tools people like have in common (Expensify's Concierge,
Ramp, BILL, Mercury): whoever spent the money is asked by text, takes a
photo, and is done. No sign-in.

  GET  /projects/<pid>/actuals/receipt-requests.json   people to ask + what is open
  POST /projects/<pid>/actuals/receipt-requests
         {transaction_ids, payee_id | name, phone, email, by: text|email|both, save}
         one message with one link, however many charges. A person clicks
         Send; nothing here ever sends on its own.
  POST /projects/<pid>/actuals/receipt-requests/<id>/cancel
  GET  /r/<token>                    the page behind the link (public)
  POST /r/<token>/<rid>/photo        a photo or PDF for one charge
  POST /r/<token>/<rid>/none         {reason} "I don't have it"
  POST /webhook/receipt-text         Twilio: a photo sent back as a reply
  GET|POST /admin/receipt-texts      is reply-by-photo on / turn it on (?apply=1)

An answer files the document like any upload and SUGGESTS it on that charge
(match_source='request', which the matcher never rewrites); a person still
approves. "I don't have it" is shown to the person who asked, never written
as the charge's reason by itself.

Texts go out 8 am to 9 pm Eastern only. The page shows just the charges the
person was asked about: vendor, amount, date, last four.
"""
import logging
import os
import re
import secrets
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from flask import Response, jsonify, render_template, request, url_for
from flask_login import current_user, login_required

import app as core
import jobs
import project_codes as pc
from actuals import funding_account, is_strong_pair, reading_conflict, score_match, claim_for, ClaimError
from app import app, _log_activity, _require_project_role, maintenance_required
from models import (db, CompanySettings, CrewMember, DocUpload, ExpenseEvidence, ProjectSheet,
                    ReceiptRequest, Transaction, User)

log = logging.getLogger(__name__)

TZ = ZoneInfo('America/New_York')
TEXT_HOURS = (8, 21)
LINK_DAYS = 60
MAX_BYTES = 20 * 1024 * 1024
MAX_CHARGES = 25
OK_EXT = {'.jpg', '.jpeg', '.png', '.heic', '.heif', '.webp', '.pdf', '.gif'}
QUIET_MESSAGE = "Texts go out between 8 am and 9 pm Eastern. Send it by email, or try again in the morning."


def _now_et():
    return datetime.now(TZ)


def _quiet():
    return not TEXT_HOURS[0] <= _now_et().hour < TEXT_HOURS[1]


def _company():
    try:
        c = CompanySettings.query.first()
        for k in ('company_name', 'name', 'legal_name'):
            if c is not None and getattr(c, k, None):
                return getattr(c, k)
    except Exception:
        db.session.rollback()
    return 'Framework Productions'


def _digits(phone):
    return re.sub(r'\D', '', phone or '')[-10:]


def _day(s):
    try:
        return datetime.strptime((s or '')[:10], '%Y-%m-%d').strftime('%b %-d')
    except ValueError:
        return ''


def _money(v):
    return f"${abs(float(v or 0)):,.2f}"


def _link(token):
    return f"{core._callsheet_base_url() or request.url_root.rstrip('/')}/r/{token}"


def _has_backup(t):
    return bool((t.doc_upload_id and t.match_status == 'confirmed') or (t.no_charge_reason or '').strip()
                or db.session.query(ExpenseEvidence.id).filter_by(transaction_id=t.id).first())


def requests_by_charge(pid):
    """{transaction id: what the Actuals row says about its request}: the
    newest one per charge, cancelled ones left out."""
    out = {}
    try:
        rows = (ReceiptRequest.query.filter(ReceiptRequest.project_id == pid,
                                            ReceiptRequest.status != 'cancelled')
                .order_by(ReceiptRequest.id).all())
    except Exception:
        db.session.rollback()
        log.warning("[receipt-request] table unavailable", exc_info=True)
        return out
    for r in rows:
        out[r.transaction_id] = {"id": r.id, "name": r.name, "status": r.status, "reason": r.reason,
                                 "at": (r.sent_at or r.created_at).isoformat() + 'Z', "times": r.times_sent,
                                 "seen": bool(r.viewed_at)}
    return out


# ── Asking ───────────────────────────────────────────────────────────────

@app.route("/projects/<int:pid>/actuals/receipt-requests.json")
@login_required
def receipt_requests_json(pid):
    _require_project_role(pid, 'editor')
    people = [{"id": p.id, "name": p.name, "phone": p.phone or '', "email": p.email or ''}
              for p in CrewMember.query.filter(CrewMember.active.isnot(False), CrewMember.is_vendor.isnot(True))
              .order_by(CrewMember.name).all() if p.name]
    # Who answered for this card last time is who to suggest now.
    last = {}
    for r in (ReceiptRequest.query.filter(ReceiptRequest.account_key.isnot(None))
              .order_by(ReceiptRequest.id.desc()).limit(500).all()):
        last.setdefault(r.account_key, {"payee_id": r.payee_id, "name": r.name,
                                        "phone": r.phone or '', "email": r.email or ''})
    return jsonify({"ok": True, "people": people, "last_by_account": last, "quiet": _quiet(),
                    "can_text": bool(os.getenv('TWILIO_FROM_NUMBER')), "requests": requests_by_charge(pid)})


@app.route("/projects/<int:pid>/actuals/receipt-requests", methods=["POST"])
@login_required
def receipt_requests_send(pid):
    _require_project_role(pid, 'editor')
    p = ProjectSheet.query.get_or_404(pid)
    if not pc.accepts_spend(p):
        return jsonify({"error": pc.ESTIMATE_MESSAGE}), 409
    b = request.get_json(silent=True) or {}
    ids = list(dict.fromkeys(int(x) for x in (b.get('transaction_ids') or []) if str(x).isdigit()))
    if not ids:
        return jsonify({"error": "Pick at least one charge."}), 400
    if len(ids) > MAX_CHARGES:
        return jsonify({"error": f"Ask for up to {MAX_CHARGES} receipts at a time."}), 400
    person = db.session.get(CrewMember, int(b['payee_id'])) if str(b.get('payee_id') or '').isdigit() else None
    name = (b.get('name') or (person.name if person else '') or '').strip()[:200]
    phone = (b.get('phone') or '').strip()[:50]
    email = (b.get('email') or '').strip()[:200]
    by = b.get('by') if b.get('by') in ('text', 'email', 'both') else 'text'
    if not name:
        return jsonify({"error": "Say who to ask."}), 400
    if by in ('text', 'both'):
        if not core._sms_number(phone):
            return jsonify({"error": "That is not a mobile number we can text."}), 400
        if _quiet():
            return jsonify({"error": QUIET_MESSAGE, "quiet": True}), 409
    if by in ('email', 'both') and not re.fullmatch(r'[^@\s]+@[^@\s]+\.[^@\s]+', email):
        return jsonify({"error": "That is not an email address."}), 400
    txns = {t.id: t for t in Transaction.query.filter(Transaction.id.in_(ids)).all()}
    todo = []
    for i in ids:
        t = txns.get(i)
        if t is None or t.project_id not in (None, pid) or _has_backup(t):
            continue
        todo.append(t)
    if not todo:
        return jsonify({"error": "Those charges already have their backup."}), 409

    token = secrets.token_urlsafe(9)          # 72 bits; short enough for one text
    now = datetime.utcnow()
    rows = []
    for t in todo:
        prev = ReceiptRequest.query.filter_by(project_id=pid, transaction_id=t.id, status='open').all()
        times = sum(x.times_sent or 0 for x in prev)
        for x in prev:
            x.status = 'cancelled'            # the new link replaces the old one
        r = ReceiptRequest(token=token, project_id=pid, transaction_id=t.id,
                           payee_id=(person.id if person else None), name=name, phone=phone or None,
                           email=email or None, account_key=(funding_account(t).get('key') or None),
                           status='open', sent_at=now, times_sent=times + 1, created_by=current_user.id)
        db.session.add(r)
        rows.append((r, t))
    if person is not None and b.get('save'):
        if phone and not person.phone:
            person.phone = phone
        if email and not person.email:
            person.email = email
    db.session.commit()

    link, first, co = _link(token), name.split()[0], _company()
    t0 = rows[0][1]
    what = f"{(t0.vendor or 'a charge')[:28]} {_money(t0.amount)}" + (f" ({_day(t0.txn_date)})" if t0.txn_date else '')
    more = f" and {len(rows) - 1} more" if len(rows) > 1 else ''
    sent = {}
    if by in ('text', 'both'):
        sent['text'] = bool(core._send_sms(phone, f"Hi {first}, {co} needs your receipt for {what}{more}. "
                                                  f"Take a photo here: {link} Reply STOP to opt out."))
    if by in ('email', 'both'):
        lines = "\n".join(f"  {t.vendor or 'Charge'}   {_money(t.amount)}   {_day(t.txn_date)}" for _r, t in rows)
        s = '' if len(rows) == 1 else 's'
        sent['email'] = bool(core._send_email(
            email, f"Receipt{s} needed: {what}{more}",
            f"Hi {first},\n\nWe are missing the receipt{s} for:\n\n{lines}\n\n"
            f"Open this link on your phone and take a photo, or upload the file. No sign-in needed:\n{link}\n\n"
            f"If you don't have one, you can say so there.\n\nThank you,\n{current_user.name or co}\n{co}",
            reply_to=current_user.email, sender_name=f"{current_user.name or co} via {co}"))
    if not any(sent.values()):
        for r, _t in rows:
            r.status = 'cancelled'
        db.session.commit()
        return jsonify({"error": "The message could not be sent. Check the number or address and try again.",
                        "sent": sent}), 502
    try:
        _log_activity(action='create', entity_type='receipt_request', entity_id=rows[0][0].id,
                      entity_label=f"Asked {name} for {len(rows)} receipt{'s' if len(rows) != 1 else ''}"[:300], project_id=pid,
                      after={"transaction_ids": [t.id for _r, t in rows], "by": by, "sent": sent})
    except Exception:
        log.warning("[receipt-request] activity log failed", exc_info=True)
    return jsonify({"ok": True, "asked": len(rows), "skipped": len(ids) - len(rows), "sent": sent, "name": name})


@app.route("/projects/<int:pid>/actuals/receipt-requests/<int:rid>/cancel", methods=["POST"])
@login_required
def receipt_requests_cancel(pid, rid):
    _require_project_role(pid, 'editor')
    r = ReceiptRequest.query.filter_by(id=rid, project_id=pid).first_or_404()
    if r.status == 'open':
        r.status = 'cancelled'
        db.session.commit()
    return jsonify({"ok": True})


# ── The page behind the link ─────────────────────────────────────────────

def _live(token):
    """The link's requests, newest rules applied; [] for a dead link."""
    rows = ReceiptRequest.query.filter_by(token=token).order_by(ReceiptRequest.id).all()
    rows = [r for r in rows if r.status != 'cancelled'
            and (r.sent_at or r.created_at) > datetime.utcnow() - timedelta(days=LINK_DAYS)]
    return rows


@app.route("/r/<token>")
def receipt_request_page(token):
    rows = _live(token)
    if not rows:
        return render_template("receipt_request.html", items=[], dead=True, company=_company(), token=token), 404
    if not rows[0].viewed_at:
        for r in rows:
            r.viewed_at = datetime.utcnow()
        db.session.commit()
    txns = {t.id: t for t in Transaction.query.filter(Transaction.id.in_([r.transaction_id for r in rows])).all()}
    items = []
    for r in rows:
        t = txns.get(r.transaction_id)
        if t is None:
            continue
        status = 'answered' if r.status == 'open' and _has_backup(t) else r.status
        fund = funding_account(t)
        items.append({"id": r.id, "vendor": t.vendor or 'Card charge', "amount": _money(t.amount), "day": _day(t.txn_date),
                      "last4": ((fund.get('last4') or '') if fund.get('kind') == 'card' else ''), "status": status, "reason": r.reason})
    resp = Response(render_template("receipt_request.html", items=items, dead=False, company=_company(),
                                    first=rows[0].name.split()[0], token=token))
    resp.headers['Cache-Control'] = 'no-store'
    resp.headers['X-Robots-Tag'] = 'noindex'
    resp.headers['Referrer-Policy'] = 'no-referrer'
    return resp


def _file_answer(r, filename, content_type, data):
    """File the photo in the request's project and suggest it on its charge.
    Returns (ok, message, payload)."""
    p = db.session.get(ProjectSheet, r.project_id)
    uploader = db.session.get(User, r.created_by) if r.created_by else None
    uploader = uploader or User.query.filter_by(role='super_admin', is_active=True).first()
    rid, name = r.id, r.name
    payload, status = core._ingest_document_bytes(r.project_id, p, filename, content_type, data, uploader=uploader)
    r = db.session.get(ReceiptRequest, rid)
    did = (payload or {}).get('upload_id') or (payload or {}).get('id')
    if status >= 400 or not did:
        log.warning("[receipt-request] %s not filed: %s", rid, payload)
        return False, "We could not save that file. Please try again.", payload
    d = db.session.get(DocUpload, int(did))
    d.note = (f"Sent by {name} from a receipt request" + (f" · {d.note}" if d.note else ''))[:500]
    if d.category not in ('receipt', 'invoice'):
        d.category = 'receipt'                 # they were asked for one
    t = db.session.get(Transaction, r.transaction_id)
    s = None
    if t is not None and not (t.doc_upload_id and t.match_status == 'confirmed'):
        s = score_match(t, d)
        t.doc_upload_id = d.id
        t.match_status = 'suggested'
        t.match_source = 'request'
        t.match_confidence = max(0.75, (s or {}).get('confidence') or 0)
        t.match_strong = bool(s and s["amount_score"] == 1.0 and not reading_conflict(d)) or bool(is_strong_pair(s) and not reading_conflict(d))
        t.updated_at = datetime.utcnow()
        try:
            claim_for(t, r.project_id, why='receipt suggested', receipt=True)
        except ClaimError:
            log.info("[receipt-request] charge %s is claimed elsewhere", t.id)
    r.status, r.doc_upload_id, r.answered_at = 'answered', d.id, datetime.utcnow()
    db.session.commit()
    try:
        _log_activity(action='create', entity_type='receipt_request', entity_id=r.id, project_id=r.project_id,
                      entity_label=f"{name} sent a receipt for {(t.vendor if t else '') or 'a charge'}"[:300],
                      after={"doc_upload_id": d.id, "transaction_id": r.transaction_id})
    except Exception:
        db.session.rollback()
    return True, "Got it, thank you.", {"doc_id": d.id, "amount_ok": bool(s and s["amount_score"] >= 0.55)}


@app.route("/r/<token>/<int:rid>/photo", methods=["POST"])
def receipt_request_photo(token, rid):
    r = next((x for x in _live(token) if x.id == rid), None)
    if r is None:
        return jsonify({"error": "This link is no longer active. Ask production to send a new one."}), 404
    f = request.files.get('file')
    if f is None or not f.filename:
        return jsonify({"error": "No photo came through. Please try again."}), 400
    ext = os.path.splitext(f.filename)[1].lower()
    if ext not in OK_EXT:
        return jsonify({"error": "Please send a photo or a PDF."}), 400
    data = f.read(MAX_BYTES + 1)
    if len(data) > MAX_BYTES:
        return jsonify({"error": "That file is over 20 MB. Please send a smaller photo."}), 413
    if not data:
        return jsonify({"error": "That file is empty. Please try again."}), 400
    ok, msg, extra = _file_answer(r, os.path.basename(f.filename), f.mimetype, data)
    return jsonify({"ok": ok, "message": msg, **({"error": msg} if not ok else {"amount_ok": extra["amount_ok"]})}), (200 if ok else 502)


@app.route("/r/<token>/<int:rid>/none", methods=["POST"])
def receipt_request_none(token, rid):
    r = next((x for x in _live(token) if x.id == rid), None)
    if r is None:
        return jsonify({"error": "This link is no longer active. Ask production to send a new one."}), 404
    reason = ((request.get_json(silent=True) or {}).get('reason') or '').strip()[:300]
    if not reason:
        return jsonify({"error": "Say briefly what happened to it."}), 400
    if r.status != 'answered':
        r.status, r.reason, r.answered_at = 'none', reason, datetime.utcnow()
        db.session.commit()
    return jsonify({"ok": True})


# ── Replying with the photo ──────────────────────────────────────────────

def _twiml(text=''):
    from xml.sax.saxutils import escape
    body = f"<Message>{escape(text)}</Message>" if text else ''
    return Response(f'<?xml version="1.0" encoding="UTF-8"?><Response>{body}</Response>', mimetype='text/xml')


def _open_for_phone(phone):
    d = _digits(phone)
    if len(d) != 10:
        return []
    since = datetime.utcnow() - timedelta(days=LINK_DAYS)
    return [r for r in ReceiptRequest.query.filter(ReceiptRequest.status == 'open', ReceiptRequest.phone.isnot(None),
                                                   ReceiptRequest.created_at > since)
            .order_by(ReceiptRequest.id).all() if _digits(r.phone) == d]


def _signature_ok():
    token = os.getenv('TWILIO_AUTH_TOKEN', '')
    if not token:
        return False
    from twilio.request_validator import RequestValidator
    url = url_for('receipt_text_webhook', _external=True)
    sig = request.headers.get('X-Twilio-Signature', '')
    v = RequestValidator(token)
    return any(v.validate(u, request.form.to_dict(), sig) for u in {url, url.replace('http://', 'https://', 1)})


@app.route("/webhook/receipt-text", methods=["POST"])
def receipt_text_webhook():
    """A reply to a receipt text. Only a person with an open request is
    listened to; everything else gets no answer."""
    if not _signature_ok():
        return Response("bad signature", status=403, mimetype='text/plain')
    rows = _open_for_phone(request.form.get('From'))
    if not rows:
        return _twiml()
    media = []
    for i in range(min(int(request.form.get('NumMedia') or 0), 10)):
        u = request.form.get(f'MediaUrl{i}') or ''
        if re.match(r'https://api\.twilio\.com/', u):
            media.append({"url": u, "type": request.form.get(f'MediaContentType{i}') or 'image/jpeg'})
    if not media:
        if (request.form.get('Body') or '').strip().upper() in ('STOP', 'STOPALL', 'UNSUBSCRIBE', 'CANCEL', 'END', 'QUIT', 'START', 'HELP'):
            return _twiml()                    # Twilio answers these itself
        return _twiml(f"Send a photo of the receipt, or open {_link(rows[-1].token)} if you don't have it.")
    jobs.start('receipt_text', rows[0].project_id, {"phone": request.form.get('From'), "media": media})
    return _twiml()


@jobs.handler('receipt_text')
def _receipt_text_job(job):
    """Download each photo, file it, put it on the charge it fits, say so."""
    import requests as _rq
    p = jobs.params(job)
    done = jobs.progress(job).get('done') or []
    said = []
    for i, m in enumerate(p.get('media') or []):
        if i in done:
            continue
        jobs.beat(job, {"done": done})
        open_ = _open_for_phone(p.get('phone'))
        if not open_:
            break
        try:
            resp = _rq.get(m['url'], auth=(os.getenv('TWILIO_ACCOUNT_SID', ''), os.getenv('TWILIO_AUTH_TOKEN', '')), timeout=30)
            resp.raise_for_status()
        except Exception as e:
            log.warning("[receipt-text] download failed: %s", e)
            said.append("One photo did not come through. Please send it again.")
            continue
        ext = {'image/png': '.png', 'image/heic': '.heic', 'application/pdf': '.pdf', 'image/gif': '.gif'}.get(m['type'], '.jpg')
        if len(resp.content) > MAX_BYTES:
            said.append("That photo is over 20 MB. Please send a smaller one.")
            continue
        r = open_[0]
        ok, msg, extra = _file_answer(r, f"text_{r.id}_{i + 1}{ext}", m['type'], resp.content)
        if ok and len(open_) > 1:
            r = _settle_on_best(r.id, extra['doc_id'], [x.id for x in open_])
        done.append(i)
        jobs.beat(job, {"done": done})
        t = db.session.get(Transaction, r.transaction_id)
        said.append(f"Got your {t.vendor or 'card'} receipt for {_money(t.amount)}." if ok else msg)
    left = len(_open_for_phone(p.get('phone')))
    if said:
        core._send_sms(p.get('phone'), ' '.join(dict.fromkeys(said)) + (f" {left} still to go." if left else " That's everything, thank you."))


def _settle_on_best(rid, did, open_ids):
    """Several receipts were asked for and a photo came with no word on which:
    move it to the request whose charge it fits best."""
    d = db.session.get(DocUpload, did)
    cur = db.session.get(ReceiptRequest, rid)
    best, score = cur, -1.0
    for i in open_ids:
        r = db.session.get(ReceiptRequest, i)
        t = db.session.get(Transaction, r.transaction_id)
        s = score_match(t, d) if t is not None else None
        if s and s["confidence"] > score:
            best, score = r, s["confidence"]
    if best.id == cur.id:
        return cur
    a, b = db.session.get(Transaction, cur.transaction_id), db.session.get(Transaction, best.transaction_id)
    s = score_match(b, d)
    a.doc_upload_id, a.match_status, a.match_source, a.match_confidence, a.match_strong = None, 'unmatched', None, None, None
    b.doc_upload_id, b.match_status, b.match_source = d.id, 'suggested', 'request'
    b.match_confidence, b.match_strong = s["confidence"], bool(is_strong_pair(s) and not reading_conflict(d))
    cur.status, cur.doc_upload_id, cur.answered_at = 'open', None, None
    best.status, best.doc_upload_id, best.answered_at = 'answered', d.id, datetime.utcnow()
    db.session.commit()
    return best


# ── Turning replies on ───────────────────────────────────────────────────

@app.route("/admin/receipt-texts", methods=["GET", "POST"])
@login_required
@maintenance_required
def admin_receipt_texts():
    """Does a photo sent back to our texting number reach FPBudget? POST
    ?apply=1 points the number's incoming messages here (Twilio setting)."""
    sid, tok, num = (os.getenv(k, '') for k in ('TWILIO_ACCOUNT_SID', 'TWILIO_AUTH_TOKEN', 'TWILIO_FROM_NUMBER'))
    if not (sid and tok and num):
        return jsonify({"ok": False, "error": "Texting is not set up on this server."}), 409
    want = url_for('receipt_text_webhook', _external=True).replace('http://', 'https://', 1)
    try:
        from twilio.rest import Client
        found = Client(sid, tok).incoming_phone_numbers.list(phone_number=num, limit=1)
        if not found:
            return jsonify({"ok": False, "error": f"Twilio does not list {num} on this account (a messaging service number is set in Twilio)."}), 409
        n = found[0]
        before = n.sms_url or ''
        if request.method == 'POST' and request.args.get('apply') == '1':
            n = n.update(sms_url=want, sms_method='POST')
            _log_activity(action='update', entity_type='maintenance_tool', entity_label='Reply-by-photo turned on',
                          before={"sms_url": before}, after={"sms_url": want})
    except Exception as e:
        log.warning("[receipt-text] twilio setting failed", exc_info=True)
        return jsonify({"ok": False, "error": f"Twilio answered: {str(e)[:200]}"}), 502
    return jsonify({"ok": True, "number": num, "replies_reach_fpbudget": n.sms_url == want,
                    "goes_to_now": n.sms_url or 'nowhere', "was": before or 'nowhere'})

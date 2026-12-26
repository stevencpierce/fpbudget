/* FPBudget Actuals workspace — a07: ask a person for a missing receipt
   (2026-12-25, routes/receipt_requests.py). "Ask for receipt" on a row, or
   on the ticked rows, opens one dialog: who, how, Send. It suggests whoever
   answered for that card last time. Nothing is sent without that click. */
(function () {
  'use strict';
  const AW = window.AW; if (!AW) return;
  const $ = AW.$, S = AW.state, PID = AW.PID, esc = AW.esc, money = AW.money;
  const A = AW.actions = AW.actions || {};
  const dlg = $('aw-ask'); if (!dlg) return;
  let info = null, charges = [], person = null, busy = false;

  const needs = t => t && !t.receipt && !t.has_backup;
  function count() { return charges.length === 1 ? 'receipt' : 'receipts'; }

  A['ask-receipt'] = async btn => {
    const tid = +(btn && btn.dataset && btn.dataset.tid) || 0;
    const list = tid ? [S.byId.get(tid)] : Array.from(S.sel).map(id => S.byId.get(id));
    charges = list.filter(needs);
    if (!charges.length) { AW.toast('Those charges already have their backup.', 'yellow'); return; }
    if (charges.length > 25) { AW.toast('Ask for up to 25 receipts at a time.', 'yellow'); return; }
    $('aw-ask-err').textContent = '';
    $('aw-ask-title').textContent = charges.length === 1 ? 'Ask for this receipt' : `Ask for ${charges.length} receipts`;
    $('aw-ask-list').innerHTML = charges.slice(0, 6).map(t => `<li><span class="ell">${esc(t.vendor)} · ${esc(AW.shortDate(t.date))}</span><span class="num">${money(t.amount)}</span></li>`).join('')
      + (charges.length > 6 ? `<li class="muted">and ${charges.length - 6} more</li>` : '');
    if (!dlg.open) dlg.showModal();
    try { info = await AW.get(`/projects/${PID}/actuals/receipt-requests.json`); }
    catch (e) { $('aw-ask-err').textContent = e.message || 'Could not load the people list.'; return; }
    $('aw-ask-people').innerHTML = info.people.map(p => `<option value="${esc(p.name)}"></option>`).join('');
    // Whoever was asked before for the same charge, else for the same card.
    const asked = charges.map(t => t.asked && t.asked.name).filter(Boolean)[0];
    const keys = new Set(charges.map(t => (t.funding || {}).key).filter(Boolean));
    const last = keys.size === 1 ? info.last_by_account[Array.from(keys)[0]] : null;
    pick(asked ? find(asked) || { name: asked } : last);
    $('aw-ask-text').disabled = !info.can_text;
    const quiet = info.quiet || !info.can_text;
    $(quiet ? 'aw-ask-email' : 'aw-ask-text').checked = true;
    $('aw-ask-quiet').hidden = !info.quiet;
    how();
    $('aw-ask-name').focus();
  };

  const find = n => (info.people || []).find(p => p.name.toLowerCase() === (n || '').trim().toLowerCase());
  function pick(p) {
    person = p && (p.id || p.payee_id) ? { id: p.id || p.payee_id } : null;
    $('aw-ask-name').value = (p && p.name) || '';
    $('aw-ask-phone').value = (p && p.phone) || '';
    $('aw-ask-mail').value = (p && p.email) || '';
  }
  function how() {
    const by = (dlg.querySelector('input[name=aw-ask-by]:checked') || {}).value || 'text';
    $('aw-ask-phone-row').hidden = by === 'email';
    $('aw-ask-mail-row').hidden = by === 'text';
    $('aw-ask-send').textContent = by === 'email' ? 'Send email' : by === 'text' ? 'Send text' : 'Send both';
    return by;
  }
  dlg.addEventListener('change', e => { if (e.target.name === 'aw-ask-by') how(); });
  $('aw-ask-name').addEventListener('input', () => {
    const p = find($('aw-ask-name').value);
    if (p) { person = { id: p.id }; $('aw-ask-phone').value = p.phone; $('aw-ask-mail').value = p.email; } else person = null;
  });
  dlg.addEventListener('keydown', e => { if (e.key === 'Enter' && e.target.tagName === 'INPUT' && e.target.type !== 'radio') { e.preventDefault(); $('aw-ask-send').click(); } });

  $('aw-ask-send').addEventListener('click', async () => {
    if (busy) return;
    const b = $('aw-ask-send'), err = $('aw-ask-err'), by = how();
    err.textContent = ''; busy = true; b.disabled = true; b.textContent = 'Sending';
    try {
      const r = await AW.post(`/projects/${PID}/actuals/receipt-requests`, {
        transaction_ids: charges.map(t => t.id), payee_id: person ? person.id : null, name: $('aw-ask-name').value,
        phone: $('aw-ask-phone').value, email: $('aw-ask-mail').value, by, save: true });
      dlg.close();
      const failed = Object.keys(r.sent).filter(k => !r.sent[k]);
      AW.toast(`Asked ${r.name} for ${r.asked} ${r.asked === 1 ? 'receipt' : 'receipts'}${failed.length ? ` · the ${failed.join(' and ')} did not go through` : ''}`, failed.length ? 'yellow' : '');
      S.sel.clear();
      await AW.load({ keepFocus: true });
    } catch (e) { err.textContent = e.message || 'Could not send'; }
    finally { busy = false; b.disabled = false; how(); }
  });

  // "I don't have it": their words, ready to save as the written reason.
  A['use-reason'] = btn => {
    const t = S.byId.get(+btn.dataset.tid); if (!t || !t.asked) return;
    A['add-reason'](btn);
    $('aw-backup-text').value = `${t.asked.name}: ${t.asked.reason}`.slice(0, 300);
  };
})();

/* FPBudget Actuals workspace — a06: the Receipts tab, full width.
   (Receipts Build Handoff, 2026-12-04.)

   No right-hand pane on this view: the list takes the page and a row
   click opens the review pop-up (static/receipt-review.js, FPReview).
   ONE payload: /projects/<pid>/actuals/receipts.json (routes/receipts.py).

     · the drop strip names the project; files dropped anywhere on the
       page upload to THIS project through the upload tray (FPTray)
     · filter chips with counts: To review, No charge, Duplicate, Linked, All
     · "Review N strong matches" opens the pop-up on the first strong one
     · bulk approve: a checkbox per row, Select all, Deselect all, then
       Approve N selected (matches/confirm-bulk — logged; a receipt whose
       file name and scan disagree has no checkbox)
     · a Duplicate chip opens the two-photo compare */
(function () {
  'use strict';
  const AW = window.AW; if (!AW) return;
  const S = AW.state, $ = AW.$, PID = AW.PID, esc = AW.esc, money = AW.money, shortDate = AW.shortDate;
  const A = AW.actions = AW.actions || {};
  const J = window.__AJ || {};
  const RV = { data: null, loading: false, error: null, filter: 'to_review', q: '', sel: new Set(), last: null };
  try { const f = new URLSearchParams(location.search).get('show'); if (f) RV.filter = f; } catch (e) { /* default */ }
  const CHIPS = [['to_review', 'To review'], ['needs_answer', 'Needs your answer'], ['no_charge', 'No charge'], ['duplicate', 'Duplicate'], ['linked', 'Linked'], ['all', 'All']];

  // Proof of payment filed as a purchase order (or an estimate): nothing
  // offers it as a match until it is a receipt. The chip shows only then.
  const chips = () => (((RV.data || {}).counts || {}).misfiled ? CHIPS.slice(0, 2).concat([['misfiled', 'Filed as something else']], CHIPS.slice(2)) : CHIPS);
  function rows() {
    const all = RV.filter === 'misfiled' ? (RV.data && RV.data.misfiled) || [] : (RV.data && RV.data.receipts) || [];
    const q = RV.q.trim().toLowerCase();
    return all.filter(r => (RV.filter === 'all' || (RV.filter === 'needs_answer' ? !!r.conflict : r.status === RV.filter))
      && (!q || [r.vendor, r.name, r.original_name, r.number, r.amount != null ? r.amount.toFixed(2) : '', r.date].join(' ').toLowerCase().includes(q)));
  }
  const approvable = r => (r.status === 'to_review' && r.best && !r.conflict) || r.status === 'misfiled';
  const strongRows = () => ((RV.data && RV.data.receipts) || []).filter(r => r.status === 'to_review' && r.best && r.best.strong);

  async function load(quiet) {
    if (RV.loading) return;
    RV.loading = true; RV.error = null;
    if (!quiet && S.view === 'receipts') paint();
    try { RV.data = await AW.get(`/projects/${PID}/actuals/receipts.json`); }
    catch (e) { RV.error = e.message || String(e); }
    finally { RV.loading = false; }
    if (RV.filter === 'misfiled' && !((RV.data || {}).misfiled || []).length) RV.filter = 'to_review';
    const have = new Set(((RV.data && RV.data.receipts) || []).concat((RV.data && RV.data.misfiled) || []).filter(approvable).map(r => r.doc_id));
    RV.sel.forEach(id => { if (!have.has(id)) RV.sel.delete(id); });
    if (S.view === 'receipts') paint();
  }

  function statusChip(r) {
    if (r.status === 'misfiled') return `<span class="aw-flag yellow" title="It reads as proof of payment">${esc(({ purchase_order: 'Purchase order', estimate: 'Estimate', quote: 'Quote' })[r.category] || 'Other')}</span>`;
    if (r.status === 'linked' && !r.conflict) return `<span class="aw-flag green">Linked</span>`;
    if (r.status === 'duplicate') return `<button type="button" class="aw-flag yellow linky" data-ract="compare" data-doc="${r.doc_id}" title="Compare the two photos">Duplicate</button>`;
    if (r.conflict) return `<span class="aw-flag yellow" title="The file name and the scan disagree">Which is right?</span>`;
    if (r.status === 'to_review') return r.best && r.best.strong ? `<span class="aw-flag green">Strong match</span>` : `<span class="aw-flag yellow">Needs a look</span>`;
    return `<span class="aw-flag none">No charge</span>`;
  }
  function bestCell(r) {
    const b = r.status === 'linked' ? (r.linked || [])[0] : r.best;
    if (!b) return r.combo ? `<span class="rc-best"><span class="ell">${r.combo} charges add up to it</span></span>` : '<span class="muted">—</span>';
    const pct = b.confidence != null ? ' · ' + Math.round(b.confidence * 100) + '%' : '';
    return `<span class="rc-best"><span class="ell">${esc(b.vendor)} · ${money(b.amount)}</span>
      <span class="ell muted">${esc(shortDate(b.date))}${b.funding ? ' · ' + esc(b.funding) : ''}${pct}${b.line ? ' · ' + esc(b.line) : ''}</span></span>`;
  }

  function paint() {
    const host = $('aw-table'), summary = $('aw-summary'), hint = $('aw-hint');
    host.setAttribute('aria-label', 'Receipts');
    const c = (RV.data && RV.data.counts) || {};
    const list = rows();
    const strong = strongRows().length;
    const canApprove = list.filter(approvable);
    summary.textContent = RV.data ? `${c.all || 0} receipt${c.all === 1 ? '' : 's'} · ${c.to_review || 0} to review` : '';
    let h = `<div class="rc-strip" id="rc-strip">
        <button type="button" class="aw-btn lg primary" data-ract="upload">Upload receipts</button>
        <div class="rc-strip-txt"><b>Drop receipts anywhere on this page.</b> They go to <b>${esc(J.projectName || 'this project')}</b>.
          <a href="${esc((J.urls || {}).upload || '/upload')}?pid=${PID}">Change project</a></div>
        <span class="rc-strip-right">
          ${strong ? `<button type="button" class="aw-btn lg" data-ract="review-strong">Review ${strong} strong match${strong === 1 ? '' : 'es'}</button>` : ''}
          ${J.canImport ? `<a class="aw-btn lg" href="/admin/actuals/receipt-import?project=${PID}">Import a folder</a>` : ''}
        </span>
        <input type="file" id="rc-file" class="vis-hidden" multiple accept="image/*,.pdf,application/pdf,.heic,.heif" tabindex="-1" aria-hidden="true">
      </div>
      <div class="rc-bar">
        <div class="rc-chips" role="group" aria-label="Filter receipts">${chips().map(([k, label]) =>
          `<button type="button" class="rc-chip${RV.filter === k ? ' on' : ''}" data-ract="filter" data-f="${k}" aria-pressed="${RV.filter === k}">${label} <span class="num">${c[k] != null ? c[k] : 0}</span></button>`).join('')}</div>
        <input type="search" id="rc-q" placeholder="Search vendor, file, number, amount" value="${esc(RV.q)}" autocomplete="off">
        ${canApprove.length ? `<span class="rc-bulk">
          <button type="button" class="aw-btn sm" data-ract="sel-all">Select all</button>
          <button type="button" class="aw-btn sm" data-ract="sel-none" ${RV.sel.size ? '' : 'disabled'}>Deselect all</button>
          <span class="muted num" aria-live="polite">${RV.sel.size} of ${canApprove.length} selected</span>
          ${RV.filter === 'misfiled'
            ? `<button type="button" class="aw-btn sm primary" data-ract="refile" ${RV.sel.size ? '' : 'disabled'}>File ${RV.sel.size || ''} as receipt${RV.sel.size === 1 ? '' : 's'}</button>`
            : `<button type="button" class="aw-btn sm primary" data-ract="approve" ${RV.sel.size ? '' : 'disabled'}>Approve ${RV.sel.size || ''} selected</button>`}</span>` : ''}
      </div>`;
    if (RV.error) h += `<p class="aw-empty" style="color:var(--red)">${esc(RV.error)}</p>`;
    else if (!RV.data) h += `<p class="aw-empty">Loading</p>`;
    else if (!list.length) h += `<p class="aw-empty">${({ to_review: 'Nothing to review. Receipts with a suggested charge show here.', needs_answer: 'Every file name agrees with its scan, or you have said which is right.', no_charge: 'Every receipt has a charge or a suggestion.', misfiled: 'Nothing is filed in the wrong place.', duplicate: 'No duplicates waiting.', linked: 'No receipt is linked yet.', all: 'No receipts yet. Upload some, or import a folder.' })[RV.filter] || 'Nothing here.'}</p>`;
    else {
      h += `<div class="rc-table" role="table" aria-label="Receipts">
        <div class="rc-row rc-head" role="row"><span></span><span>No.</span><span>Receipt</span><span class="right">Amount</span><span>Date</span><span>Best match</span><span>Status</span><span></span></div>`
        + list.map((r, i) => `<div class="rc-row" role="row" tabindex="0" data-rdoc="${r.doc_id}" data-i="${i}">
          <span class="rc-ck">${approvable(r) ? `<input type="checkbox" data-ract="tick" data-doc="${r.doc_id}" ${RV.sel.has(r.doc_id) ? 'checked' : ''} aria-label="Select ${esc(r.vendor || r.name)}">` : ''}</span>
          <span class="num rc-no">${esc(r.number || '—')}</span>
          <span class="rc-rcpt"><img class="aw-thumb" src="${esc(r.thumb)}" alt="" loading="lazy" onerror="this.style.visibility='hidden'">
            <span class="rc-rt"><span class="vendor ell">${esc(r.vendor || 'Unread')}</span><span class="ell muted">${esc(r.name)} · ${esc(r.source || '')}</span></span></span>
          <span class="num right amt">${r.amount != null ? money(r.amount) : '—'}</span>
          <span class="num muted">${esc(shortDate(r.date))}</span>
          <span class="rc-bestc">${bestCell(r)}</span>
          <span>${statusChip(r)}</span>
          <span class="rc-act"><button type="button" class="aw-btn sm" data-ract="open" data-doc="${r.doc_id}">${r.status === 'linked' && !r.conflict ? 'View' : 'Review'}</button></span>
        </div>`).join('') + `</div>`;
    }
    host.innerHTML = h;
    hint.innerHTML = 'Click a receipt to review it against its charge · <kbd>M</kbd> confirms · <kbd>N</kbd> not a match · <kbd>←</kbd> <kbd>→</kbd> previous / next';
  }

  // Each through the document editor's own save, which moves the Dropbox
  // file and logs it; then the matcher looks for their charges.
  async function refile(btn) {
    const list = rows().filter(r => RV.sel.has(r.doc_id));
    if (!list.length || !window.confirm(`File ${list.length} document${list.length === 1 ? '' : 's'} as receipts? Each file moves to the receipts folder in Dropbox.`)) return;
    let ok = 0, bad = 0;
    for (const r of list) {
      btn.disabled = true; btn.textContent = `Filing ${ok + bad + 1} of ${list.length}`;
      try { await AW.post(`/docs/upload/${r.doc_id}/update`, { category: r.should_be }); ok++; } catch (x) { bad++; }
    }
    try { await AW.post(`/projects/${PID}/actuals/receipts/outcome.json`, { upload_ids: list.map(r => r.doc_id) }); } catch (x) { /* suggestions refresh at the next sync */ }
    AW.toast(`${ok} filed as receipts${bad ? ` · ${bad} could not be filed, still listed` : ''}`, bad ? 'red' : '');
    RV.sel.clear();
    await Promise.all([load(true), AW.load({ keepFocus: true })]);
  }

  function openReview(docId, list) {
    list = list || rows();
    const queue = list.map(r => ({ doc: r.doc_id }));
    let index = Math.max(0, queue.findIndex(q => q.doc === docId));
    if (!queue.length) { queue.push({ doc: docId }); index = 0; }
    FPReview.open({ pid: PID, budgetId: AW.BID, queue, index, onChange: () => { load(true); AW.load({ keepFocus: true }); } });
  }
  AW.openReceiptReview = openReview;

  AW.receiptsView = {
    render() { if (!RV.data && !RV.loading) load(); else paint(); },
    refresh() { return load(true); },
    state: RV,
  };

  const table = $('aw-table');
  table.addEventListener('click', async e => {
    if (S.view !== 'receipts') return;
    const b = e.target.closest('[data-ract]');
    if (b) {
      const act = b.dataset.ract;
      if (act === 'upload') { $('rc-file').click(); return; }
      if (act === 'filter') { RV.filter = b.dataset.f; RV.last = null; RV.sel.clear(); paint(); return; }
      if (act === 'refile') { refile(b); return; }
      if (act === 'review-strong') { const s = strongRows(); if (s.length) openReview(s[0].doc_id, s); return; }
      if (act === 'compare') { e.stopPropagation(); FPReview.compare({ pid: PID, budgetId: AW.BID, doc: +b.dataset.doc, onChange: () => { load(true); AW.load({ keepFocus: true }); } }); return; }
      if (act === 'open') { openReview(+b.dataset.doc); return; }
      if (act === 'tick') {
        const id = +b.dataset.doc, list = rows(), idx = list.findIndex(r => r.doc_id === id);
        if (e.shiftKey && RV.last != null && idx >= 0) {
          const [a, z] = [Math.min(RV.last, idx), Math.max(RV.last, idx)];
          for (let i = a; i <= z; i++) if (approvable(list[i])) { if (b.checked) RV.sel.add(list[i].doc_id); else RV.sel.delete(list[i].doc_id); }
        } else if (b.checked) RV.sel.add(id); else RV.sel.delete(id);
        RV.last = idx; paint(); return;
      }
      if (act === 'sel-all') { rows().filter(approvable).forEach(r => RV.sel.add(r.doc_id)); paint(); return; }
      if (act === 'sel-none') { RV.sel.clear(); paint(); return; }
      if (act === 'approve') {
        const by = new Map(((RV.data && RV.data.receipts) || []).map(r => [r.doc_id, r]));
        const tids = Array.from(RV.sel).map(id => by.get(id)).filter(r => r && approvable(r)).map(r => ({ tid: r.best.id, doc_id: r.doc_id }));
        if (!tids.length) return;
        if (!window.confirm(`Link ${tids.length} receipt${tids.length === 1 ? '' : 's'} to ${tids.length === 1 ? 'its charge' : 'their charges'}? You can undo each from the charge.`)) return;
        b.disabled = true;
        try {
          const r = await AW.post(`/projects/${PID}/actuals/matches/confirm-bulk`, { pairs: tids });
          AW.toast(`${r.confirmed || 0} approved${r.held ? ' · ' + r.held + ' held for "Which is right?"' : ''}${r.changed ? ' · ' + r.changed + ' changed since you looked, check again' : ''}${r.failed ? ' · ' + r.failed + ' failed' : ''}`, r.failed ? 'red' : '');
          RV.sel.clear();
          await Promise.all([load(true), AW.load({ keepFocus: true })]);
        } catch (x) { b.disabled = false; AW.toast(x.message || 'Could not approve', 'red'); }
        return;
      }
      return;
    }
    if (e.target.closest('a, input, button')) return;
    const row = e.target.closest('.rc-row[data-rdoc]');
    if (row) {
      const r = rows().find(x => x.doc_id === +row.dataset.rdoc);
      if (r && r.status === 'duplicate') FPReview.compare({ pid: PID, budgetId: AW.BID, doc: r.doc_id, onChange: () => { load(true); AW.load({ keepFocus: true }); } });
      else openReview(+row.dataset.rdoc);
    }
  });
  table.addEventListener('keydown', e => {
    if (S.view !== 'receipts') return;
    const row = e.target.closest && e.target.closest('.rc-row[data-rdoc]');
    if (row && e.target === row && e.key === 'Enter') { e.preventDefault(); openReview(+row.dataset.rdoc); }
  });
  table.addEventListener('input', e => {
    if (e.target.id !== 'rc-q') return;
    RV.q = e.target.value;
    const pos = e.target.selectionStart;
    paint();
    const q = $('rc-q'); if (q) { q.focus(); try { q.setSelectionRange(pos, pos); } catch (x) { /* fine */ } }
  });
  table.addEventListener('change', e => {
    if (e.target.id !== 'rc-file') return;
    const files = Array.from(e.target.files || []);
    e.target.value = '';
    if (files.length && window.FPTray) FPTray.add(files, { pid: PID, projectName: J.projectName });
  });

  // Files dropped ANYWHERE on the page upload to the current project
  // (unless a row's own drop target took them, e.g. a charge row).
  let depth = 0;
  const hasFiles = e => e.dataTransfer && Array.from(e.dataTransfer.types || []).includes('Files');
  const root = document.querySelector('.aw-root') || document.body;
  document.addEventListener('dragenter', e => { if (hasFiles(e)) { depth++; root.classList.add('rc-dropping'); } });
  document.addEventListener('dragleave', e => { if (hasFiles(e)) { depth = Math.max(0, depth - 1); if (!depth) root.classList.remove('rc-dropping'); } });
  document.addEventListener('dragover', e => { if (hasFiles(e) && !e.defaultPrevented) { e.preventDefault(); e.dataTransfer.dropEffect = 'copy'; } });
  document.addEventListener('drop', async e => {
    depth = 0; root.classList.remove('rc-dropping');
    if (!hasFiles(e) || e.defaultPrevented) return;
    if (e.target.closest && e.target.closest('dialog[open]')) return;
    e.preventDefault();
    let files = [];
    try { files = (window.FP && FP.collectDroppedFiles) ? await FP.collectDroppedFiles(e.dataTransfer) : Array.from(e.dataTransfer.files || []); }
    catch (x) { files = Array.from(e.dataTransfer.files || []); }
    if (window.FP && FP.filterDocFiles) { try { const f = FP.filterDocFiles(files); files = Array.isArray(f) ? f : (f && f.files) || files; } catch (x) { /* take them all */ } }
    if (files.length && window.FPTray) FPTray.add(files, { pid: PID, projectName: J.projectName });
  });

  // The tray says an upload batch finished: refresh, and "Review now".
  window.addEventListener('fp-tray-done', e => {
    if (e.detail && e.detail.pid === PID) { load(true); AW.load({ keepFocus: true }); }
  });
  window.addEventListener('fp-tray-review', e => {
    if (!e.detail || e.detail.pid !== PID) return;
    e.preventDefault();
    AW.setView('receipts');
    const ids = e.detail.docs || [];
    FPReview.open({ pid: PID, budgetId: AW.BID, queue: ids.map(d => ({ doc: d })), index: 0, onChange: () => { load(true); AW.load({ keepFocus: true }); } });
  });

  // The header's Upload receipts: this project, never the last-used one.
  A['go-receipts'] = () => { AW.setView('receipts'); const f = $('rc-file'); if (f) f.click(); };
  const up = $('aw-upload');
  if (up) up.addEventListener('click', e => { e.preventDefault(); A['go-receipts'](); });

  // Review matches and Find backup open the same pop-up.
  const oldReview = A['review-matches'];
  A['review-matches'] = () => {
    const pairs = ((S.data || {}).transactions || []).filter(t => t.receipt_suggestion)
      .sort((a, b) => (b.receipt_suggestion.strong - a.receipt_suggestion.strong) || (b.receipt_suggestion.confidence - a.receipt_suggestion.confidence));
    if (!pairs.length) { if (oldReview) oldReview(); return; }
    FPReview.open({ pid: PID, budgetId: AW.BID, title: 'Review matches', index: 0,
      queue: pairs.map(t => ({ doc: t.receipt_suggestion.doc_id, tid: t.id })),
      onChange: () => { load(true); AW.load({ keepFocus: true }); } });
  };
  A['find-backup'] = btn => {
    const tid = +(btn && btn.dataset && btn.dataset.tid) || (S.sel.size === 1 ? Array.from(S.sel)[0] : 0);
    if (!tid) return;
    FPReview.openCharge({ pid: PID, budgetId: AW.BID, tid, onChange: () => { load(true); AW.load({ keepFocus: true }); } });
  };

  // ?review=<doc id> (the tray's "Review now" from another page).
  try {
    const p = new URLSearchParams(location.search);
    const ids = (p.get('review') || '').split(',').map(x => +x).filter(Boolean);
    if (ids.length) setTimeout(() => FPReview.open({ pid: PID, budgetId: AW.BID, queue: ids.map(d => ({ doc: d })), index: 0, onChange: () => { load(true); AW.load({ keepFocus: true }); } }), 400);
  } catch (e) { /* no query */ }
})();

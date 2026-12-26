/* FPBudget — the receipt review pop-up and the duplicate compare for
   receipts (Receipts Build Handoff, 2026-12-04).

   ONE component, opened from the Receipts list, Needs backup, Find backup
   and Review matches:
     FPReview.open({pid, budgetId, queue: [{doc, tid?}], index, onChange})
     FPReview.openCharge({pid, budgetId, tid, onChange})   Find backup
     FPReview.compare({pid, budgetId, doc, onChange})      two photos

   ONE payload: /projects/<pid>/actuals/receipt/<did>/review.json
   (routes/receipts.py). Nothing links until a person presses Confirm.

   The source image is always there, large, and it zooms and drags:
     + / −   zoom        0  fit        1 2 3  jump to vendor / amount / date
     B  brighten         R  rotate     M  confirm      N  not a match
     ← →  previous / next              Esc  close
   Keys work only while the dialog is open and never while a text field
   has focus. Pinch and drag work on an iPad. */
(function () {
  'use strict';
  const esc = FP.esc;
  const money = FP.money;
  const shortDate = iso => {
    if (!iso) return '—';
    const m = /^(\d{4})-(\d{2})-(\d{2})/.exec(iso); if (!m) return iso;
    return ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'][+m[2] - 1] + ' ' + (+m[3]) + ', ' + m[1];
  };
  const pct = c => (c == null ? '' : Math.round(c * 100) + '%');

  async function api(url, body) {
    const init = body === undefined ? { credentials: 'same-origin' }
      : { method: 'POST', credentials: 'same-origin', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body || {}) };
    const r = await fetch(url, init);
    const d = await r.json().catch(() => ({}));
    if (!r.ok) { const e = new Error(d.error || ('HTTP ' + r.status)); e.data = d; e.status = r.status; throw e; }
    return d;
  }

  // ── The viewer: one image that zooms (1x–5x), drags, rotates, brightens ──
  const BRIGHT = [1, 1.35, 1.75];
  function Viewer(host) {
    const v = this;
    v.host = host;
    host.classList.add('fv');
    host.innerHTML = `<div class="fv-stage" tabindex="-1"><div class="fv-move"><img class="fv-img" alt="" draggable="false"><div class="fv-box" hidden></div></div>
      <div class="fv-msg" hidden></div></div>
      <div class="fv-bar" role="toolbar" aria-label="Image">
        <button type="button" class="fv-b" data-fv="out" title="Zoom out (−)" aria-label="Zoom out">−</button>
        <span class="fv-zoom" aria-live="off">100%</span>
        <button type="button" class="fv-b" data-fv="in" title="Zoom in (+)" aria-label="Zoom in">+</button>
        <button type="button" class="fv-b txt" data-fv="fit" title="Fit (0)">Fit</button>
        <button type="button" class="fv-b txt" data-fv="rot" title="Rotate 90° (R)">Rotate</button>
        <button type="button" class="fv-b txt" data-fv="bright" title="Brighten (B)" aria-pressed="false">Brighten</button>
        <span class="fv-pages" hidden><button type="button" class="fv-b" data-fv="pprev" aria-label="Previous page">‹</button><span class="fv-pn"></span><button type="button" class="fv-b" data-fv="pnext" aria-label="Next page">›</button></span>
        <a class="fv-b txt fv-open" target="_blank" rel="noopener" title="Open the original file">Original</a>
      </div>`;
    v.stage = host.querySelector('.fv-stage'); v.move = host.querySelector('.fv-move');
    v.img = host.querySelector('.fv-img'); v.box = host.querySelector('.fv-box'); v.msg = host.querySelector('.fv-msg');
    v.s = 1; v.tx = 0; v.ty = 0; v.rot = 0; v.bi = 0; v.page = 1; v.pages = 1; v.base = null; v.peer = null; v.onchange = null;
    v.img.addEventListener('load', () => { v.layout(); v.apply(); });
    host.querySelector('.fv-bar').addEventListener('click', e => {
      const b = e.target.closest('[data-fv]'); if (!b) return;
      const a = b.dataset.fv;
      if (a === 'in') v.zoomBy(1.4); else if (a === 'out') v.zoomBy(1 / 1.4);
      else if (a === 'fit') v.fit(); else if (a === 'rot') v.rotate(); else if (a === 'bright') v.brighten();
      else if (a === 'pprev') v.goPage(v.page - 1); else if (a === 'pnext') v.goPage(v.page + 1);
    });
    // Wheel zooms around the pointer.
    v.stage.addEventListener('wheel', e => {
      e.preventDefault();
      const r = v.stage.getBoundingClientRect();
      v.zoomBy(e.deltaY < 0 ? 1.15 : 1 / 1.15, e.clientX - r.left - r.width / 2, e.clientY - r.top - r.height / 2);
    }, { passive: false });
    // Drag pans; two fingers pinch.
    const pts = new Map(); let pinch = null;
    v.stage.addEventListener('pointerdown', e => {
      if (e.button != null && e.button > 0) return;
      v.stage.setPointerCapture(e.pointerId);
      pts.set(e.pointerId, { x: e.clientX, y: e.clientY });
      if (pts.size === 2) { const [a, b] = [...pts.values()]; pinch = { d: Math.hypot(a.x - b.x, a.y - b.y), s: v.s }; }
      v.stage.classList.add('drag');
    });
    v.stage.addEventListener('pointermove', e => {
      const p = pts.get(e.pointerId); if (!p) return;
      const dx = e.clientX - p.x, dy = e.clientY - p.y;
      p.x = e.clientX; p.y = e.clientY;
      if (pts.size === 2 && pinch) {
        const [a, b] = [...pts.values()];
        const d = Math.hypot(a.x - b.x, a.y - b.y);
        const r = v.stage.getBoundingClientRect();
        const target = Math.max(1, Math.min(5, pinch.s * d / (pinch.d || 1)));
        v.zoomBy(target / v.s, (a.x + b.x) / 2 - r.left - r.width / 2, (a.y + b.y) / 2 - r.top - r.height / 2);
      } else if (pts.size === 1) { v.tx += dx; v.ty += dy; v.apply(); }
    });
    const up = e => { pts.delete(e.pointerId); if (pts.size < 2) pinch = null; if (!pts.size) v.stage.classList.remove('drag'); };
    v.stage.addEventListener('pointerup', up); v.stage.addEventListener('pointercancel', up);
    v.stage.addEventListener('dblclick', e => {
      const r = v.stage.getBoundingClientRect();
      if (v.s > 1.05) v.fit(); else v.zoomBy(2.5, e.clientX - r.left - r.width / 2, e.clientY - r.top - r.height / 2);
    });
    if (window.ResizeObserver) new ResizeObserver(() => { v.layout(); v.apply(true); }).observe(v.stage);
  }
  Viewer.prototype.load = function (base, rawUrl) {
    const v = this;
    v.base = base; v.page = 1; v.pages = 1; v.s = 1; v.tx = 0; v.ty = 0; v.rot = 0; v.bi = 0;
    v.box.hidden = true; v.host.querySelector('.fv-open').href = rawUrl || base;
    v.host.querySelector('[data-fv="bright"]').setAttribute('aria-pressed', 'false');
    return v.goPage(1);
  };
  Viewer.prototype.goPage = async function (n) {
    const v = this;
    if (!v.base || n < 1 || n > v.pages) return;
    const token = v._tok = (v._tok || 0) + 1;
    v.msg.hidden = false; v.msg.textContent = 'Loading the image'; v.img.style.visibility = 'hidden';
    try {
      const r = await fetch(v.base + '?p=' + n + '&w=2200', { credentials: 'same-origin' });
      if (token !== v._tok) return;
      if (!r.ok) { const d = await r.json().catch(() => ({})); throw new Error(d.error || 'The image could not be loaded.'); }
      v.pages = +(r.headers.get('X-Pages') || 1) || 1; v.page = n;
      const blob = await r.blob();
      if (token !== v._tok) return;
      if (v._url) URL.revokeObjectURL(v._url);
      v._url = URL.createObjectURL(blob);
      v.box.hidden = true;
      v.img.src = v._url; v.img.style.visibility = ''; v.msg.hidden = true;
      const pg = v.host.querySelector('.fv-pages');
      pg.hidden = v.pages < 2; v.host.querySelector('.fv-pn').textContent = v.page + ' / ' + v.pages;
    } catch (e) {
      if (token !== v._tok) return;
      v.img.removeAttribute('src'); v.msg.hidden = false; v.msg.textContent = e.message || 'The image could not be loaded.';
    }
  };
  Viewer.prototype.layout = function () {
    const v = this, W = v.stage.clientWidth, H = v.stage.clientHeight;
    const iw = v.img.naturalWidth || 1, ih = v.img.naturalHeight || 1;
    const turned = v.rot % 180 !== 0;
    const k = Math.min(W / (turned ? ih : iw), H / (turned ? iw : ih)) * 0.96;
    v.dw = iw * k; v.dh = ih * k;
    v.move.style.width = v.dw + 'px'; v.move.style.height = v.dh + 'px';
    v.move.style.left = ((W - v.dw) / 2) + 'px'; v.move.style.top = ((H - v.dh) / 2) + 'px';
  };
  Viewer.prototype.apply = function (quiet) {
    const v = this, W = v.stage.clientWidth, H = v.stage.clientHeight;
    const turned = v.rot % 180 !== 0;
    const w = (turned ? v.dh : v.dw) * v.s, h = (turned ? v.dw : v.dh) * v.s;
    const mx = Math.max(0, (w - W) / 2 + 40), my = Math.max(0, (h - H) / 2 + 40);
    v.tx = Math.max(-mx, Math.min(mx, v.tx)); v.ty = Math.max(-my, Math.min(my, v.ty));
    v.move.style.transform = `translate(${v.tx}px, ${v.ty}px) scale(${v.s}) rotate(${v.rot}deg)`;
    v.img.style.filter = v.bi ? `brightness(${BRIGHT[v.bi]}) contrast(1.08)` : '';
    v.host.querySelector('.fv-zoom').textContent = Math.round(v.s * 100) + '%';
    if (!quiet && v.onchange) v.onchange(v);
  };
  Viewer.prototype.zoomBy = function (f, cx, cy) {
    const v = this, s2 = Math.max(1, Math.min(5, v.s * f));
    cx = cx || 0; cy = cy || 0;
    v.tx = cx - (cx - v.tx) * (s2 / v.s); v.ty = cy - (cy - v.ty) * (s2 / v.s);
    v.s = s2; if (s2 === 1) { v.tx = 0; v.ty = 0; }
    v.apply();
  };
  Viewer.prototype.fit = function () { this.s = 1; this.tx = 0; this.ty = 0; this.box.hidden = true; this.apply(); };
  Viewer.prototype.rotate = function () { this.rot = (this.rot + 90) % 360; this.layout(); this.apply(); };
  Viewer.prototype.brighten = function () {
    this.bi = (this.bi + 1) % BRIGHT.length;
    this.host.querySelector('[data-fv="bright"]').setAttribute('aria-pressed', this.bi ? 'true' : 'false');
    this.apply();
  };
  // Zoom to a box read by the OCR: {page, x, y, w, h} in 0..1 of the page.
  Viewer.prototype.zoomTo = async function (b) {
    const v = this; if (!b) return false;
    if (b.page && b.page !== v.page) { await v.goPage(b.page); await new Promise(r => setTimeout(r, 60)); }
    const W = v.stage.clientWidth, H = v.stage.clientHeight;
    const s = Math.max(1.6, Math.min(5, Math.min(W / (b.w * v.dw), H / (b.h * v.dh)) * 0.45));
    let bx = (b.x + b.w / 2 - 0.5) * v.dw, by = (b.y + b.h / 2 - 0.5) * v.dh;
    const a = v.rot * Math.PI / 180, rx = bx * Math.cos(a) - by * Math.sin(a), ry = bx * Math.sin(a) + by * Math.cos(a);
    v.s = s; v.tx = -rx * s; v.ty = -ry * s;
    Object.assign(v.box.style, { left: (b.x * 100) + '%', top: (b.y * 100) + '%', width: (b.w * 100) + '%', height: (b.h * 100) + '%' });
    v.box.hidden = false;
    v.apply();
    return true;
  };
  Viewer.prototype.copyFrom = function (o) { this.s = o.s; this.tx = o.tx; this.ty = o.ty; this.apply(true); };

  // ── The dialog ───────────────────────────────────────────────────────
  let dlg = null, V = null, V2 = null;
  const R = { pid: null, bid: null, queue: [], i: 0, data: null, picks: {}, use: null, onChange: null, changed: false, mode: 'review', busy: false, search: null };

  function build() {
    if (dlg) return;
    dlg = document.createElement('dialog');
    dlg.className = 'rv'; dlg.setAttribute('aria-labelledby', 'rv-title');
    dlg.innerHTML = `<div class="rv-shell">
      <header class="rv-head">
        <div class="rv-htxt"><h2 id="rv-title">Review receipt</h2><span class="rv-pos" id="rv-pos"></span></div>
        <button type="button" class="rv-x" data-rv="close" aria-label="Close">×</button>
      </header>
      <div class="rv-main" id="rv-main">
        <div class="rv-view" id="rv-view"></div>
        <div class="rv-view two" id="rv-view2" hidden></div>
        <aside class="rv-side" id="rv-side"></aside>
      </div>
      <footer class="rv-keys" id="rv-keys"></footer>
      <div class="rv-toasts" id="rv-toasts" aria-live="polite"></div>
    </div>`;
    document.body.appendChild(dlg);
    V = new Viewer(dlg.querySelector('#rv-view'));
    V2 = new Viewer(dlg.querySelector('#rv-view2'));
    dlg.addEventListener('click', onClick);
    dlg.addEventListener('keydown', onKey);
    dlg.addEventListener('close', () => {
      const cb = R.onChange, ch = R.changed;
      R.onChange = null; R.changed = false;
      if (cb && ch) try { cb(); } catch (e) { /* the page refreshes itself */ }
    });
    dlg.addEventListener('input', e => {
      if (e.target.id !== 'rv-search') return;
      clearTimeout(R._st); const q = e.target.value.trim();
      R._st = setTimeout(() => runSearch(q), 250);
    });
    dlg.addEventListener('change', e => {
      if (e.target.id === 'rv-together') { syncPeers(e.target.checked); }
    });
  }
  const $ = id => dlg.querySelector('#' + id);

  function toast(msg, kind, activityId) {
    if (window.FP && FP.explain && /^(err|error|bad|red)$/.test(kind || '')) msg = FP.explain(msg);
    const el = document.createElement('div');
    el.className = 'rv-toast' + (kind ? ' ' + kind : ''); el.setAttribute('role', 'status');
    el.innerHTML = `<span>${esc(msg)}</span>`;
    if (activityId && R.bid) {
      const u = document.createElement('button');
      u.type = 'button'; u.className = 'rv-btn'; u.textContent = 'Undo';
      u.addEventListener('click', async () => {
        u.disabled = true; u.textContent = 'Undoing';
        try {
          const r = await api(`/projects/${R.pid}/budget/${R.bid}/activity/${activityId}/undo`, {});
          if (r.ok === false) throw new Error(r.message || r.error || 'Could not undo');
          el.remove(); R.changed = true; toast('Undone', '');
          if (R.mode === 'review') show(R.i);
        } catch (x) { u.disabled = false; u.textContent = 'Undo'; toast(x.message || 'Could not undo', 'red'); }
      });
      el.appendChild(u);
    }
    $('rv-toasts').appendChild(el);
    setTimeout(() => el.remove(), activityId ? 9000 : 4200);
  }

  function keysLegend(dup, boxes) {
    // A key that would do nothing is not offered: 1 / 2 / 3 only when the scan has positions.
    boxes = boxes || {};
    const k = (a, b) => `<span class="rv-key"><kbd>${a}</kbd>${b}</span>`;
    $('rv-keys').innerHTML = dup
      ? k('+', '') + k('−', 'zoom') + k('0', 'fit') + k('B', 'brighten') + k('R', 'rotate') + k('Esc', 'close')
      : k('+', '') + k('−', 'zoom') + k('0', 'fit') + (boxes.vendor ? k('1', 'vendor') : '') + (boxes.amount ? k('2', 'amount') : '') + (boxes.date ? k('3', 'date') : '') + k('B', 'brighten') + k('R', 'rotate')
        + k('M', 'confirm') + k('N', 'not a match') + k('←', '') + k('→', 'previous / next') + k('Esc', 'close');
  }

  // ── Review mode ──────────────────────────────────────────────────────
  async function show(i) {
    if (!R.queue.length) { close(); return; }
    R.i = Math.max(0, Math.min(R.queue.length - 1, i));
    const it = R.queue[R.i];
    R.data = null; R.picks = {}; R.use = null; R.search = null;
    $('rv-pos').textContent = R.queue.length > 1 ? `${R.i + 1} of ${R.queue.length}` : '';
    $('rv-side').innerHTML = '<p class="rv-muted" style="padding:18px">Loading</p>';
    try {
      const d = await api(`/projects/${R.pid}/actuals/receipt/${it.doc}/review.json` + (it.tid ? '?tid=' + it.tid : ''));
      if (R.queue[R.i] !== it) return;
      R.data = d;
      V.load(d.doc.image, d.doc.raw);          // the view resets for each receipt
      render();
    } catch (e) {
      $('rv-side').innerHTML = `<p class="rv-err" style="padding:18px">${esc(e.message || 'Could not load this receipt.')}</p>`;
    }
  }

  function chargeCard(c, label) {
    return `<div class="rv-card${c.strong ? ' strong' : ''}">
      <div class="rv-cl">${esc(label)}${c.confidence != null ? `<span class="rv-conf${c.strong ? ' strong' : ''}">${pct(c.confidence)}${c.strong ? ' · strong' : ''}</span>` : ''}</div>
      <div class="rv-c1"><span class="ell">${esc(c.vendor)}</span><span class="num">${c.amount != null ? money(c.amount) : '—'}</span></div>
      <div class="rv-c2">${esc(shortDate(c.date))}${c.funding ? ' · ' + esc(c.funding) : ''}${c.number || c.backup_number ? ' · <b class="num">' + esc(c.backup_number || c.number) + '</b>' : ''}</div>
      <div class="rv-c2">${c.line ? 'Budget line: ' + esc(c.line) : 'Not on a budget line yet'}</div>
      ${(c.reasons || []).length ? `<ul class="rv-why">${c.reasons.map(r => `<li>${esc(r)}</li>`).join('')}</ul>` : ''}
    </div>`;
  }

  function current() {
    const d = R.data; if (!d) return null;
    return R.use || d.best || null;
  }

  function render() {
    const d = R.data, doc = d.doc, boxes = doc.boxes || {}, conflict = doc.conflict || null;
    keysLegend(false, boxes);
    const field = (n, key, label, val) => {
      const has = !!boxes[key];
      return `<${has ? 'button type="button"' : 'div'} class="rv-field${has ? ' can' : ''}" ${has ? `data-rv="field" data-field="${key}" title="Show it on the image (${n})"` : ''}>
        <span class="k">${has ? `<kbd>${n}</kbd>` : ''}${label}</span><span class="v${key === 'amount' ? ' num' : ''}">${val}</span></${has ? 'button' : 'div'}>`;
    };
    let h = `<section class="rv-sec"><div class="rv-name ell" title="${esc(doc.name)}">${esc(doc.name)}</div>
      <div class="rv-muted">${esc(doc.source || '')}${d.number ? ' · <b class="num">' + esc(d.number) + '</b>' : ''}</div></section>
      <section class="rv-sec"><h3>What we read</h3>
        ${field(1, 'vendor', 'Vendor', esc(doc.vendor || '—'))}
        ${field(2, 'amount', 'Amount', doc.amount != null ? money(doc.amount) : '—')}
        ${field(3, 'date', 'Date', esc(shortDate(doc.date)) + (doc.time ? ' · ' + esc(doc.time) : ''))}
        ${doc.ref ? `<div class="rv-field"><span class="k">Reference</span><span class="v">${esc(doc.ref)}</span></div>` : ''}
        ${doc.card ? `<div class="rv-field"><span class="k">Card</span><span class="v num">••${esc(doc.card)}</span></div>` : ''}
      </section>`;
    if (conflict) {
      const row = (f, label, fmt) => conflict[f] ? `<div class="rv-which-row"><span class="k">${label}</span>
          <button type="button" class="rv-pick${R.picks[f] === 'name' ? ' on' : ''}" data-rv="pick" data-f="${f}" data-v="name" aria-pressed="${R.picks[f] === 'name'}"><small>File name</small><b>${fmt(conflict[f].name)}</b></button>
          <button type="button" class="rv-pick${R.picks[f] === 'ocr' ? ' on' : ''}" data-rv="pick" data-f="${f}" data-v="ocr" aria-pressed="${R.picks[f] === 'ocr'}"><small>Scan</small><b>${fmt(conflict[f].ocr)}</b></button></div>` : '';
      const done = Object.keys(conflict).every(f => R.picks[f]);
      h += `<section class="rv-sec rv-which"><h3>Which is right?</h3>
        <p class="rv-muted">The file name and the scan disagree. Nothing is linked until you choose.</p>
        ${row('amount', 'Amount', money)}${row('date', 'Date', shortDate)}
        ${d.can_edit ? `<button type="button" class="rv-btn primary" data-rv="settle" ${done ? '' : 'disabled'}>Use my choice</button>` : ''}</section>`;
    }
    if (d.duplicate) {
      h += `<section class="rv-sec rv-dupnote"><h3>Possible duplicate</h3>
        <p class="rv-muted">This looks like a receipt already on file (${esc(d.duplicate.other.name)}).</p>
        <button type="button" class="rv-btn" data-rv="compare">Compare the two photos</button></section>`;
    }
    const c = current();
    if (d.status === 'linked') {
      h += `<section class="rv-sec"><h3>Linked</h3>${(d.linked || []).map(x => chargeCard(x, x.own ? 'Its own expense' : 'Backs this charge')).join('')}</section>`;
    } else {
      const combo = d.combo || [];
      if (combo.length) {
        h += `<section class="rv-sec rv-combo"><h3>${combo.length} charges add up to this receipt</h3>
          ${combo.map(x => `<div class="rv-comborow"><span class="ell">${esc(x.vendor)} · ${esc(shortDate(x.date))}</span><span class="num">${money(x.amount)}</span></div>`).join('')}
          <div class="rv-comborow total"><span>Total</span><span class="num">${money(combo.reduce((n, x) => n + (x.amount || 0), 0))}</span></div>
          ${d.can_edit ? `<button type="button" class="rv-btn primary lg" data-rv="combo" ${conflict ? 'disabled' : ''}>Link to all ${combo.length}</button>` : ''}</section>`;
      }
      h += `<section class="rv-sec"><h3>Best match</h3>${c ? chargeCard(c, R.use ? 'Charge you picked' : (c.suggested ? 'Suggested charge' : 'Closest charge'))
        : '<p class="rv-muted">No charge matches this receipt yet. Search below, or leave it for later.</p>'}
        ${d.can_edit ? `<div class="rv-acts">
          <button type="button" class="rv-btn primary lg" data-rv="confirm" ${c && !conflict ? '' : 'disabled'} title="${conflict ? 'Choose which reading is right first' : 'Link this receipt to the charge (M)'}">Confirm <kbd>M</kbd></button>
          <button type="button" class="rv-btn lg" data-rv="reject" ${c ? '' : 'disabled'} title="Not a match (N)">Not a match <kbd>N</kbd></button>
        </div>` : ''}
        <details class="rv-other" ${R.search != null ? 'open' : ''}><summary>Other charges${(d.candidates || []).length ? ' (' + d.candidates.length + ')' : ''}</summary>
          <input type="search" id="rv-search" placeholder="Search vendor, amount, date, last four" autocomplete="off" value="${esc(R.search || '')}">
          <div id="rv-cands">${candList(R.searchRows || d.candidates || [])}</div></details>
      </section>`;
    }
    $('rv-side').innerHTML = h;
  }

  function candList(rows) {
    if (!rows.length) return '<p class="rv-muted">Nothing else close.</p>';
    return rows.map(c => `<button type="button" class="rv-cand" data-rv="use" data-id="${c.id}">
      <span class="l1"><span class="ell">${esc(c.vendor)}</span><span class="num">${c.amount != null ? money(c.amount) : '—'}</span></span>
      <span class="l2">${esc(shortDate(c.date))}${c.funding && typeof c.funding === 'string' ? ' · ' + esc(c.funding) : (c.funding && c.funding.short ? ' · ' + esc(c.funding.short) : '')}${c.confidence != null ? ' · ' + pct(c.confidence) : ''}</span></button>`).join('');
  }
  async function runSearch(q) {
    R.search = q;
    if (!q) { R.searchRows = null; $('rv-cands').innerHTML = candList((R.data || {}).candidates || []); return; }
    try {
      const it = R.queue[R.i];
      const d = await api(`/projects/${R.pid}/actuals/doc/${it.doc}/charge-candidates?limit=8&q=` + encodeURIComponent(q));
      if (R.search !== q) return;
      R.searchRows = (d.pool || []).map(c => Object.assign({}, c, { line: c.assigned ? 'Assigned' : null }));
      $('rv-cands').innerHTML = candList(R.searchRows);
    } catch (e) { $('rv-cands').innerHTML = `<p class="rv-err">${esc(e.message)}</p>`; }
  }

  function dropCurrent() {
    R.queue.splice(R.i, 1);
    if (!R.queue.length) { close(); return; }
    show(Math.min(R.i, R.queue.length - 1));
  }

  async function confirm() {
    const d = R.data, c = current();
    if (!d || !c || d.doc.conflict || R.busy || !d.can_edit || d.status === 'linked') return;
    R.busy = true;
    const doc = d.doc.doc_id;
    try {
      const url = `/projects/${R.pid}/actuals/transaction/${c.id}/`;
      const r = (c.suggested && !R.use) ? await api(url + 'confirm-match', {}) : await api(url + 'link-doc', { doc_upload_id: doc });
      R.changed = true;
      let num = '';
      try { const again = await api(`/projects/${R.pid}/actuals/receipt/${doc}/review.json`); num = again.number || ''; } catch (e) { /* the toast goes without it */ }
      toast(num ? `Linked · ${num}` : 'Linked', '', r.activity_id);
      dropCurrent();
    } catch (e) {
      toast(e.message || 'Could not link', 'red');
      if (e.status === 409) show(R.i);
    } finally { R.busy = false; }
  }
  // One receipt behind several charges: each gets the same receipt.
  async function linkAll() {
    const d = R.data; if (!d || !(d.combo || []).length || d.doc.conflict || R.busy || !d.can_edit) return;
    R.busy = true;
    let done = 0;
    try {
      for (const c of d.combo) {
        await api(`/projects/${R.pid}/actuals/transaction/${c.id}/link-doc`, { doc_upload_id: d.doc.doc_id });
        done++; R.changed = true;
      }
      toast(`Linked to ${done} charges`, '');
      dropCurrent();
    } catch (e) {
      toast(`${done ? 'Linked to ' + done + ' of ' + d.combo.length + ' charges. ' : ''}${e.message || 'Could not link'}`, 'red');
      show(R.i);
    } finally { R.busy = false; }
  }
  async function reject() {
    const d = R.data, c = current();
    if (!d || !c || R.busy || !d.can_edit || d.status === 'linked') return;
    R.busy = true;
    try {
      if (c.suggested && !R.use) {
        const r = await api(`/projects/${R.pid}/actuals/transaction/${c.id}/dismiss-suggestion`, { remember: true });
        R.changed = true;
        toast('Not a match. It will not be suggested again.', '', r.activity_id);
      }
      dropCurrent();
    } catch (e) { toast(e.message || 'Could not update', 'red'); }
    finally { R.busy = false; }
  }
  async function settle() {
    const d = R.data; if (!d || !d.doc.conflict) return;
    try {
      const r = await api(`/projects/${R.pid}/actuals/doc/${d.doc.doc_id}/reading`, R.picks);
      R.changed = true;
      toast('Saved. The receipt uses the value you chose.', '', r.activity_id);
      show(R.i);
    } catch (e) { toast(e.message || 'Could not save', 'red'); }
  }

  // ── Duplicate compare (two photos) ───────────────────────────────────
  function syncPeers(on) {
    V.onchange = on ? (v => V2.copyFrom(v)) : null;
    V2.onchange = on ? (v => V.copyFrom(v)) : null;
  }
  async function showCompare(doc) {
    R.mode = 'dup';
    dlg.classList.add('dup');
    $('rv-view2').hidden = false;
    $('rv-title').textContent = 'Compare duplicate receipts'; $('rv-pos').textContent = '';
    keysLegend(true);
    $('rv-side').innerHTML = '<p class="rv-muted" style="padding:18px">Loading</p>';
    try {
      const d = await api(`/projects/${R.pid}/actuals/receipt/${doc}/review.json`);
      R.data = d;
      const dup = d.duplicate;
      if (!dup) { $('rv-side').innerHTML = '<p class="rv-muted" style="padding:18px">This receipt is no longer flagged as a duplicate.</p>'; V.load(d.doc.image, d.doc.raw); $('rv-view2').hidden = true; return; }
      const a = dup.this, b = dup.other;
      V.load(a.image, a.raw); V2.load(b.image, b.raw);
      syncPeers(true);
      const rows = [['Vendor', a.vendor, b.vendor], ['Total', a.amount != null ? money(a.amount) : null, b.amount != null ? money(b.amount) : null],
        ['Date', a.date ? shortDate(a.date) : null, b.date ? shortDate(b.date) : null], ['Time', a.time, b.time],
        ['Check / reference', a.ref, b.ref], ['Card', a.card ? '••' + a.card : null, b.card ? '••' + b.card : null],
        ['File', a.name, b.name]];
      const same = dup.other_project_id === R.pid;
      $('rv-side').innerHTML = `<section class="rv-sec"><h3>What each photo says</h3>
        <table class="rv-cmp"><thead><tr><th></th><th>Left · this upload</th><th>Right · on file</th></tr></thead><tbody>
        ${rows.map(([k, x, y]) => `<tr class="${(x || '') !== (y || '') ? 'diff' : ''}"><th>${k}</th><td>${esc(x || '—')}</td><td>${esc(y || '—')}</td></tr>`).join('')}
        </tbody></table>
        <label class="rv-chk"><input type="checkbox" id="rv-together" checked> Move together</label></section>
        <section class="rv-sec"><h3>Suggested</h3>
        <p>Keep the one on the right: ${esc(dup.keeper_reason)}${dup.other_number ? ' (' + esc(dup.other_number) + ')' : ''}.</p>
        <p class="rv-muted">Removing the extra moves its file to the project's _DUPLICATES folder. Nothing is deleted, and it can be undone from the Trash. A charge linked to the copy you keep is not touched.</p>
        ${d.can_edit ? `<div class="rv-acts col">
          <button type="button" class="rv-btn primary lg" data-rv="dup" data-answer="remove">Remove the extra (left)</button>
          <button type="button" class="rv-btn lg" data-rv="dup" data-answer="different">They are different</button>
          <button type="button" class="rv-btn lg" data-rv="dup" data-answer="keep_other" ${same ? '' : 'disabled title="The other copy is in another project"'}>Keep the left one instead</button>
        </div>` : ''}</section>`;
    } catch (e) {
      $('rv-side').innerHTML = `<p class="rv-err" style="padding:18px">${esc(e.message || 'Could not load.')}</p>`;
    }
  }
  async function answerDup(answer, force) {
    const d = R.data; if (!d || R.busy) return;
    R.busy = true;
    try {
      const r = await api(`/projects/${R.pid}/actuals/receipt/${d.doc.doc_id}/duplicate`, { answer, force: !!force });
      R.changed = true;
      toast({ remove: 'Extra copy removed', different: 'Kept both. They will not be flagged again.', keep_other: 'Kept the left one, removed the other' }[answer], '', r.activity_id);
      setTimeout(close, 900);
    } catch (e) {
      if (e.data && e.data.needs_force && window.confirm((e.message || 'This copy is coded.') + '\n\nRemove it anyway?')) { R.busy = false; return answerDup(answer, true); }
      toast(e.message || 'Could not update', 'red');
    } finally { R.busy = false; }
  }

  // ── Events ───────────────────────────────────────────────────────────
  function onClick(e) {
    const b = e.target.closest('[data-rv]'); if (!b || b.disabled) return;
    const a = b.dataset.rv;
    if (a === 'close') close();
    else if (a === 'field') V.zoomTo((R.data.doc.boxes || {})[b.dataset.field]);
    else if (a === 'pick') { R.picks[b.dataset.f] = b.dataset.v; render(); }
    else if (a === 'settle') settle();
    else if (a === 'confirm') confirm();
    else if (a === 'reject') reject();
    else if (a === 'combo') linkAll();
    else if (a === 'use') {
      const id = +b.dataset.id;
      const all = (R.searchRows || []).concat((R.data || {}).candidates || [], [(R.data || {}).best].filter(Boolean));
      const c = all.find(x => x.id === id);
      if (c) { R.use = Object.assign({ reasons: [] }, c, { funding: typeof c.funding === 'string' ? c.funding : (c.funding && c.funding.short) || null }); render(); }
    }
    else if (a === 'compare') showCompare(R.data.doc.doc_id);
    else if (a === 'dup') answerDup(b.dataset.answer);
  }
  function onKey(e) {
    const t = e.target, tag = (t.tagName || '').toLowerCase();
    if (tag === 'input' || tag === 'textarea' || tag === 'select' || t.isContentEditable) return;
    if (e.metaKey || e.ctrlKey || e.altKey) return;
    const k = e.key;
    const hit = () => { e.preventDefault(); e.stopPropagation(); };
    if (k === '+' || k === '=') { hit(); V.zoomBy(1.4); }
    else if (k === '-' || k === '_' || k === '−') { hit(); V.zoomBy(1 / 1.4); }
    else if (k === '0') { hit(); V.fit(); if (R.mode === 'dup') V2.fit(); }
    else if (k === 'b' || k === 'B') { hit(); V.brighten(); if (R.mode === 'dup') V2.brighten(); }
    else if (k === 'r' || k === 'R') { hit(); V.rotate(); }
    else if (R.mode !== 'review') return;
    else if (k === '1' || k === '2' || k === '3') {
      // With no box the key does nothing.
      const b = ((R.data || {}).doc || {}).boxes || {};
      const f = { 1: 'vendor', 2: 'amount', 3: 'date' }[k];
      if (b[f]) { hit(); V.zoomTo(b[f]); }
    }
    else if (k === 'm' || k === 'M') { hit(); confirm(); }
    else if (k === 'n' || k === 'N') { hit(); reject(); }
    else if (k === 'ArrowRight') { hit(); if (R.i < R.queue.length - 1) show(R.i + 1); }
    else if (k === 'ArrowLeft') { hit(); if (R.i > 0) show(R.i - 1); }
  }

  function close() { if (dlg && dlg.open) dlg.close(); }
  function start(o) {
    build();
    R.pid = o.pid; R.bid = o.budgetId || (window.AW && AW.BID) || null;
    R.onChange = o.onChange || null; R.changed = false; R.busy = false;
    R.mode = 'review';
    dlg.classList.remove('dup'); $('rv-view2').hidden = true; syncPeers(false);
    $('rv-title').textContent = o.title || 'Review receipt';
    keysLegend(false);
    if (!dlg.open) dlg.showModal();
    V.stage.focus();
  }

  window.FPReview = {
    open(o) {
      start(o);
      R.queue = (o.queue || []).map(q => (typeof q === 'object' ? q : { doc: q })).filter(q => q && q.doc);
      if (!R.queue.length) { $('rv-side').innerHTML = '<p class="rv-muted" style="padding:18px">Nothing to review.</p>'; return; }
      show(o.index || 0);
    },
    async openCharge(o) {
      start(Object.assign({ title: 'Find backup' }, o));
      R.queue = [];
      $('rv-side').innerHTML = '<p class="rv-muted" style="padding:18px">Looking for receipts that could back this charge</p>';
      try {
        const d = await api(`/projects/${o.pid}/actuals/transaction/${o.tid}/receipt-candidates?limit=8`);
        R.queue = (d.candidates || []).map(c => ({ doc: c.doc_id, tid: o.tid }));
        if (!R.queue.length) {
          $('rv-side').innerHTML = '<section class="rv-sec"><h3>No receipt found</h3><p class="rv-muted">No uploaded receipt is close to this charge. Upload its receipt, or give the charge a written reason from its row.</p></section>';
          $('rv-pos').textContent = '';
          return;
        }
        show(0);
      } catch (e) { $('rv-side').innerHTML = `<p class="rv-err" style="padding:18px">${esc(e.message)}</p>`; }
    },
    compare(o) { start(Object.assign({ title: 'Compare duplicate receipts' }, o)); R.queue = []; showCompare(o.doc); },
    close,
    Viewer,
  };
})();

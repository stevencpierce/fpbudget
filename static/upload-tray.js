/* FPBudget — the upload tray (Receipts Build Handoff, 2026-12-04).

   A tray in the bottom corner of every page. FPTray.add(files, {pid,
   projectName}) queues files for ONE project and uploads three at a time
   through the same route as every other upload (/docs/<pid>/upload).

   The queue lives in IndexedDB, so in-app navigation does not drop it:
   the next page picks it up and carries on. One tab uploads at a time
   (Web Locks); the others show the same state.

   States: uploading (per-file status, an overall bar, the project named),
   done (how many are strong matches / need a look / have no charge, with
   Review now — it stays until dismissed), a failed file with Try again,
   a tab-close guard, and offline — raised only after FPBudget's own
   server fails to answer twice (FP.confirmOffline), never from
   navigator.onLine. */
(function () {
  'use strict';
  if (window.FPTray) return;
  const DB = 'fp-upload-tray', STORE = 'items', CONC = 3;
  const esc = (window.FP && FP.esc) || (s => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c])));
  const tabId = Math.random().toString(36).slice(2);
  let items = [], el = null, open = true, offline = false, running = 0, isLeader = false, navigating = false;
  let summaries = {};     // pid → outcome
  const chan = ('BroadcastChannel' in window) ? new BroadcastChannel('fp-upload-tray') : null;

  // ── IndexedDB ────────────────────────────────────────────────────────
  let dbp = null;
  function db() {
    if (dbp) return dbp;
    dbp = new Promise((res, rej) => {
      let rq;
      try { rq = indexedDB.open(DB, 1); } catch (e) { rej(e); return; }
      rq.onupgradeneeded = () => { rq.result.createObjectStore(STORE, { keyPath: 'id', autoIncrement: true }); };
      rq.onsuccess = () => res(rq.result); rq.onerror = () => rej(rq.error);
    });
    return dbp;
  }
  function tx(mode, fn) {
    return db().then(d => new Promise((res, rej) => {
      const t = d.transaction(STORE, mode), st = t.objectStore(STORE);
      let out; try { out = fn(st); } catch (e) { rej(e); return; }
      t.oncomplete = () => res(out && out.result !== undefined ? out.result : out);
      t.onerror = () => rej(t.error); t.onabort = () => rej(t.error);
    }));
  }
  const idbAll = () => tx('readonly', st => st.getAll());
  const idbAdd = rec => tx('readwrite', st => st.add(rec));
  const idbPut = rec => tx('readwrite', st => st.put(rec)).catch(() => {});
  const idbDel = id => tx('readwrite', st => st.delete(id)).catch(() => {});
  const lite = it => { const o = Object.assign({}, it); delete o.blob; return o; };

  // ── UI ───────────────────────────────────────────────────────────────
  function ensure() {
    if (el) return;
    const st = document.createElement('style');
    st.textContent = `.fpt{position:fixed;right:16px;bottom:16px;z-index:1200;width:min(380px,calc(100vw - 24px));background:var(--bg-2,#1a1d27);color:var(--text,#e2e6f0);
      border:1px solid var(--border,#2e3349);border-radius:12px;box-shadow:0 8px 30px rgba(0,0,0,.5);font:13px var(--font,system-ui);overflow:hidden}
      .fpt[hidden]{display:none}.fpt-h{display:flex;align-items:center;gap:8px;padding:10px 12px;cursor:pointer;min-height:44px}
      .fpt-h b{flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-weight:600}
      .fpt-x{border:0;background:transparent;color:var(--text-muted,#6b7394);min-width:32px;min-height:32px;border-radius:6px;cursor:pointer;font-size:16px}
      .fpt-x:hover{background:var(--bg-3,#22263a);color:var(--text,#e2e6f0)}
      .fpt-bar{height:4px;background:var(--bg-3,#22263a)}.fpt-bar i{display:block;height:100%;background:var(--accent,#4f7ef8);transition:width .25s}
      .fpt-b{max-height:min(46vh,340px);overflow-y:auto;padding:4px 12px 10px}
      .fpt.min .fpt-b{display:none}
      .fpt-g{padding:8px 0;border-top:1px solid var(--border,#2e3349)}.fpt-g:first-child{border-top:0}
      .fpt-g h4{margin:0 0 4px;font-size:11px;font-weight:600;letter-spacing:.04em;text-transform:uppercase;color:var(--text-muted,#6b7394)}
      .fpt-i{display:flex;align-items:center;gap:8px;padding:3px 0;min-height:26px}
      .fpt-i .n{flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
      .fpt-i .s{flex:0 0 auto;font-size:11.5px;color:var(--text-muted,#6b7394)}
      .fpt-i.failed .s{color:var(--red,#e74c3c)}.fpt-i.done .s{color:var(--green,#2ecc71)}
      .fpt-btn{height:30px;padding:0 10px;border-radius:6px;border:1px solid var(--border,#2e3349);background:var(--bg-2,#1a1d27);color:var(--text,#e2e6f0);font:500 12.5px var(--font,system-ui);cursor:pointer}
      .fpt-btn.primary{background:var(--accent,#4f7ef8);border-color:var(--accent,#4f7ef8);color:#fff}
      .fpt-sum{display:flex;flex-direction:column;gap:6px;padding:6px 0}.fpt-sum .row{display:flex;gap:8px;flex-wrap:wrap;align-items:center}
      .fpt-off{padding:8px 12px;background:color-mix(in srgb,var(--yellow,#f1c40f) 16%,transparent);color:var(--yellow,#f1c40f);font-size:12.5px}
      @media (pointer:coarse){.fpt-btn,.fpt-x{min-height:44px;min-width:44px}}`;
    document.head.appendChild(st);
    el = document.createElement('section');
    el.className = 'fpt'; el.hidden = true; el.setAttribute('aria-label', 'Uploads');
    document.body.appendChild(el);
    el.addEventListener('click', onClick);
  }
  const STATUS = { queued: 'Waiting', uploading: 'Uploading', checking: 'Checking', done: 'Uploaded', dup: 'Already on file', review: 'Uploaded · needs a look', failed: 'Failed' };

  function render() {
    ensure();
    if (!items.length) { el.hidden = true; return; }
    el.hidden = false;
    const active = items.filter(i => i.status === 'queued' || i.status === 'uploading' || i.status === 'checking');
    const failed = items.filter(i => i.status === 'failed');
    const finished = items.length - active.length;
    const title = active.length ? `Uploading ${finished + 1 > items.length ? items.length : finished + 1} of ${items.length}`
      : failed.length ? `${failed.length} upload${failed.length === 1 ? '' : 's'} failed` : `Upload finished · ${items.length} file${items.length === 1 ? '' : 's'}`;
    const byPid = new Map();
    items.forEach(i => { if (!byPid.has(i.pid)) byPid.set(i.pid, []); byPid.get(i.pid).push(i); });
    let body = '';
    byPid.forEach((list, pid) => {
      const name = list[0].projectName || ('Project ' + pid);
      const act = list.some(i => i.status === 'queued' || i.status === 'uploading' || i.status === 'checking');
      const s = summaries[pid];
      body += `<div class="fpt-g"><h4>To ${esc(name)}</h4>`;
      if (!act && s) {
        const c = s.counts || {};
        const parts = [];
        if (c.strong) parts.push(`${c.strong} strong match${c.strong === 1 ? '' : 'es'}`);
        if (c.look) parts.push(`${c.look} need${c.look === 1 ? 's' : ''} a look`);
        if (c.no_charge) parts.push(`${c.no_charge} with no charge yet`);
        if (c.on_file) parts.push(`${c.on_file} already on file`);
        if (c.unreadable) parts.push(`${c.unreadable} could not be read`);
        if (c.linked) parts.push(`${c.linked} linked`);
        if (s.other) parts.push(`${s.other} other document${s.other === 1 ? '' : 's'}`);
        body += `<div class="fpt-sum"><div>${esc(parts.join(' · ') || 'Uploaded.')}</div><div class="row">
          ${(c.strong || c.look) ? `<button type="button" class="fpt-btn primary" data-t="review" data-pid="${pid}">Review now</button>` : ''}
          <a class="fpt-btn" style="display:inline-flex;align-items:center;text-decoration:none" href="/projects/${pid}/actuals?view=receipts&show=all">Open Receipts</a></div></div>`;
      }
      list.filter(i => act || i.status === 'failed' || !s).forEach(i => {
        const cls = i.status === 'failed' ? 'failed' : (i.status === 'done' || i.status === 'dup' || i.status === 'review') ? 'done' : '';
        body += `<div class="fpt-i ${cls}"><span class="n" title="${esc(i.name)}">${esc(i.name)}</span>
          <span class="s" title="${esc(i.error || '')}">${esc(i.status === 'failed' ? (i.error || 'Failed') : STATUS[i.status] || i.status)}</span>
          ${i.status === 'failed' ? `<button type="button" class="fpt-btn" data-t="retry" data-id="${i.id}">Try again</button>` : ''}</div>`;
      });
      body += `</div>`;
    });
    el.className = 'fpt' + (open ? '' : ' min');
    el.innerHTML = `<div class="fpt-h" data-t="toggle"><b>${esc(title)}</b>
        ${active.length ? '' : `<button type="button" class="fpt-btn" data-t="dismiss">Dismiss</button>`}
        <button type="button" class="fpt-x" data-t="toggle" aria-label="${open ? 'Minimise' : 'Expand'}">${open ? '▾' : '▴'}</button></div>
      <div class="fpt-bar"><i style="width:${items.length ? Math.round(100 * finished / items.length) : 0}%"></i></div>
      ${offline ? `<div class="fpt-off" role="status">FPBudget is not answering. Your files stay queued and upload when it is back.</div>` : ''}
      <div class="fpt-b">${body}</div>`;
  }

  function onClick(e) {
    const b = e.target.closest('[data-t]'); if (!b) return;
    const t = b.dataset.t;
    if (t === 'toggle') { if (e.target.closest('.fpt-btn')) return; open = !open; render(); }
    else if (t === 'dismiss') { e.stopPropagation(); dismiss(); }
    else if (t === 'retry') {
      const it = items.find(i => i.id === +b.dataset.id);
      if (it) { it.status = 'queued'; it.error = null; it.tries = 0; save(it); delete summaries[it.pid]; render(); pump(); }
    } else if (t === 'review') {
      const pid = +b.dataset.pid, s = summaries[pid] || {};
      const docs = (s.rows || []).filter(r => r.bucket === 'strong' || r.bucket === 'look')
        .sort((a, z) => (a.bucket === 'strong' ? 0 : 1) - (z.bucket === 'strong' ? 0 : 1)).map(r => r.doc_id);
      const ev = new CustomEvent('fp-tray-review', { detail: { pid, docs }, cancelable: true });
      if (window.dispatchEvent(ev)) location.href = `/projects/${pid}/actuals?view=receipts&review=${docs.slice(0, 60).join(',')}`;
    }
  }
  async function dismiss() {
    const gone = items.filter(i => i.status !== 'queued' && i.status !== 'uploading' && i.status !== 'checking');
    items = items.filter(i => !gone.includes(i));
    summaries = {};
    await Promise.all(gone.map(i => idbDel(i.id)));
    announce(); render();
  }

  // ── Queue ────────────────────────────────────────────────────────────
  function announce() { if (chan) try { chan.postMessage({ from: tabId }); } catch (e) { /* closed */ } }
  function save(it) {
    const rec = Object.assign({}, it); delete rec.file; delete rec._taken;
    if (it.file && !rec.blob) rec.blob = it.file;
    return idbPut(rec).then(announce);
  }

  async function add(files, o) {
    o = o || {};
    const pid = +o.pid;
    files = Array.from(files || []).filter(f => f && f.name);
    if (!pid || !files.length) return 0;
    ensure();
    delete summaries[pid];
    const batch = Date.now();
    for (const f of files) {
      const it = { pid, projectName: o.projectName || '', name: f.fpRelativePath || f.name, size: f.size, type: f.type || '', status: 'queued', error: null, tries: 0, uploadId: null, addedAt: Date.now(), batch, file: f, blob: f };
      try { it.id = await idbAdd(Object.assign({}, it, { file: undefined })); }
      catch (e) { it.id = -Math.floor(Math.random() * 1e9); it.memory = true; }   // private mode: this page only
      items.push(it);
    }
    open = true; announce(); render(); lead();
    return files.length;
  }

  function fileOf(it) {
    if (it.file) return it.file;
    if (it.blob) { try { return new File([it.blob], it.name.split('/').pop(), { type: it.type || it.blob.type }); } catch (e) { return it.blob; } }
    return null;
  }

  async function alreadyUploaded(it) {
    // A file that was mid-upload when the page changed may have landed:
    // ask before sending it again (it would come back as a duplicate).
    try {
      const u = `/docs/${it.pid}/upload/recent.json?name=${encodeURIComponent(it.name.split('/').pop())}&size=${it.size || 0}`;
      const r = await fetch(u, { credentials: 'same-origin' });
      if (!r.ok) return null;
      const d = await r.json();
      return d.upload_id || null;
    } catch (e) { return null; }
  }

  async function uploadOne(it) {
    running++;
    try {
      if (it.resumed) {
        it.status = 'checking'; render();
        let got = await alreadyUploaded(it);
        if (!got) { await new Promise(r => setTimeout(r, 12000)); got = await alreadyUploaded(it); }
        it.resumed = false;
        if (got) { it.status = 'done'; it.uploadId = got; await save(it); return; }
      }
      const f = fileOf(it);
      if (!f) { it.status = 'failed'; it.error = 'The file is no longer available. Add it again.'; await save(it); return; }
      it.status = 'uploading'; it.startedAt = Date.now(); await save(it); render();
      const fd = new FormData(); fd.append('file', f, it.name.split('/').pop());
      const ctl = new AbortController(); const timer = setTimeout(() => ctl.abort(), 110000);
      let resp, data = {};
      try { resp = await fetch(`/docs/${it.pid}/upload`, { method: 'POST', body: fd, signal: ctl.signal, credentials: 'same-origin' }); }
      finally { clearTimeout(timer); }
      try { data = await resp.json(); } catch (e) { data = {}; }
      it.uploadId = data.upload_id || null;
      if (data.status === 'duplicate' || data.status === 'review_dup') it.status = 'dup';
      else if (resp.ok && data.status !== 'error') it.status = data.status === 'review' ? 'review' : 'done';
      else if (resp.status === 401 || resp.status === 403) { it.status = 'failed'; it.error = resp.status === 401 ? 'Signed out. Sign in and try again.' : (data.error || 'Not allowed for this project.'); }
      else { it.status = 'failed'; it.error = data.error || ('The server said ' + resp.status); }
      await save(it);
    } catch (e) {
      // No answer at all: is the server there? Two failed answers = offline.
      it.tries = (it.tries || 0) + 1;
      const off = window.FP && FP.confirmOffline ? await FP.confirmOffline() : false;
      if (off) { it.status = 'queued'; setOffline(true); }
      else if (it.tries < 3) it.status = 'queued';
      else { it.status = 'failed'; it.error = 'The upload did not finish. Try again.'; }
      await save(it);
    } finally { running--; render(); pump(); }
  }

  let offTimer = null;
  function setOffline(v) {
    if (offline === v) return;
    offline = v; render();
    clearInterval(offTimer);
    if (v) offTimer = setInterval(async () => { if (await FP.pingServer()) { setOffline(false); pump(); } }, 10000);
  }

  async function summarise() {
    const pids = Array.from(new Set(items.map(i => i.pid)));
    for (const pid of pids) {
      const list = items.filter(i => i.pid === pid);
      if (summaries[pid] || list.some(i => i.status === 'queued' || i.status === 'uploading' || i.status === 'checking')) continue;
      const ids = list.map(i => i.uploadId).filter(Boolean);
      if (!ids.length) continue;
      summaries[pid] = { counts: {}, pending: true };
      try {
        const r = await fetch(`/projects/${pid}/actuals/receipts/outcome.json`, { method: 'POST', credentials: 'same-origin', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ upload_ids: ids }) });
        summaries[pid] = r.ok ? await r.json() : { counts: {} };
      } catch (e) { summaries[pid] = { counts: {} }; }
      render();
      window.dispatchEvent(new CustomEvent('fp-tray-done', { detail: { pid } }));
    }
  }

  function pump() {
    if (!isLeader || offline) { if (!items.some(i => i.status === 'queued' || i.status === 'uploading' || i.status === 'checking')) summarise(); return; }
    while (running < CONC) {
      const next = items.find(i => i.status === 'queued' && !i._taken);
      if (!next) break;
      next._taken = true;
      uploadOne(next).finally(() => { next._taken = false; });
    }
    if (!running && !items.some(i => i.status === 'queued')) summarise();
  }

  let leading = false;
  function lead() {
    if (leading) { pump(); return; }
    leading = true;
    const run = () => new Promise(() => { isLeader = true; pump(); });     // held until this page goes away
    if (navigator.locks && navigator.locks.request) navigator.locks.request('fp-upload-tray', run).catch(() => { isLeader = true; pump(); });
    else run();
  }

  async function restore() {
    let recs = [];
    try { recs = await idbAll(); } catch (e) { return; }
    if (!recs.length && !items.length) return;
    const mine = new Map(items.map(i => [i.id, i]));
    items = recs.map(r => {
      const have = mine.get(r.id);
      if (have) return Object.assign(have, isLeader ? {} : lite(r));
      return r;
    }).concat(items.filter(i => i.memory));
    render();
  }

  async function boot() {
    let recs = [];
    try { recs = await idbAll(); } catch (e) { return; }
    if (!recs.length) return;
    items = recs.map(r => { delete r._taken; return r; });
    ensure(); render();
    lead();
  }
  // When this tab becomes the uploader, anything left "uploading" by a page
  // that went away is checked before it is sent again.
  const origLead = lead;
  lead = function () {
    if (!leading) items.forEach(i => { if (i.status === 'uploading' || i.status === 'checking') { i.status = 'queued'; i.resumed = true; } });
    origLead();
  };

  if (chan) chan.onmessage = m => { if (m.data && m.data.from !== tabId && !isLeader) restore(); };

  // Tab-close guard: a queue in flight asks before the tab closes. A click
  // on a link inside FPBudget does not ask — the queue resumes on the next page.
  document.addEventListener('click', e => {
    const a = e.target.closest && e.target.closest('a[href]');
    if (a && !a.target && a.origin === location.origin) { navigating = true; setTimeout(() => { navigating = false; }, 2500); }
  }, true);
  document.addEventListener('submit', () => { navigating = true; setTimeout(() => { navigating = false; }, 2500); }, true);
  window.addEventListener('beforeunload', e => {
    if (navigating) return;
    if (items.some(i => i.status === 'queued' || i.status === 'uploading' || i.status === 'checking')) { e.preventDefault(); e.returnValue = ''; }
  });

  window.FPTray = { add, dismiss, get items() { return items.map(lite); }, get offline() { return offline; }, _pump: pump };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
})();

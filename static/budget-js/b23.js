// "Ask me first": other people's changes wait for a click (Steven, 2026-12-25,
// the way DaVinci Resolve marks a timeline that somebody else changed).
//
// A choice each person makes for their own browser, off unless switched on:
//   auto - as always: another person's change appears by itself.
//   ask  - the line keeps what you were looking at and shows a refresh icon.
//          Click it: the line, its section, the computed rows and the totals
//          (…/totals.json, b22.js) update together.
//
// What a row shows is remembered as the server data it was last painted from
// (`shown`), so a waiting change is "server != shown", never a guess from the
// text in the cells. b11.js (the 10-second check) and collab.js (the live
// channel) hand their data here when `on()`.
(function () {
  'use strict';
  if (typeof window.refreshLineRow !== 'function') return;
  var KEY = 'fp-others-changes';
  var FIELDS = { description: 'Description', rate: 'Rate', quantity: 'Qty', days: 'Duration', days_unit: 'Duration unit',
                 rate_type: 'Rate type', fringe_type: 'Fringe', agent_pct: 'Agent / discount', payroll_co: 'Payroll co.' };
  var mode = 'auto';
  try { mode = localStorage.getItem(KEY) === 'ask' ? 'ask' : 'auto'; } catch (e) {}

  var shown = {}, paintedAt = {}, seenLog = {}, waiting = {}, saving = {};
  var based = false, lines = null, moved = null, lastOwn = 0, others = 0, inTotal = false;

  function on() { return mode === 'ask'; }
  function row(id) { return document.querySelector('.line-row[data-id="' + id + '"]'); }
  function num(v) { return Math.round((parseFloat(v) || 0) * 10000) / 10000; }
  function norm(d) {
    var f = d.fields || {}, o = { subtotal: num(d.subtotal), est_total: num(d.est_total), agent_amount: num(d.agent_amount) };
    Object.keys(FIELDS).forEach(function (k) {
      o[k] = typeof f[k] === 'number' ? num(f[k]) : String(f[k] == null ? '' : f[k]).trim();
    });
    return o;
  }
  function same(a, b) { return JSON.stringify(a) === JSON.stringify(b); }

  function say(k, v) {
    if (k === 'rate') return FP.money(v);
    if (k === 'agent_pct') return Math.round(v * 1000) / 10 + '%';
    return v === '' ? 'blank' : String(v);
  }
  // Lists show codes ("day_10") in the data and words ("10hr Day") on screen.
  function word(id, k, v) {
    var o = Array.prototype.filter.call(row(id).querySelectorAll('select[data-field="' + k + '"] option'), function (x) { return x.value === v; })[0];
    return o ? o.textContent.trim() : say(k, v);
  }
  function changes(id) {
    var a = shown[id], b = norm(waiting[id].data), out = [];
    Object.keys(FIELDS).forEach(function (k) {
      if (k === 'rate_type' && !row(id).classList.contains('labor-line')) return;   // the server's own tidy-up
      if (a[k] !== b[k]) out.push(FIELDS[k] + ' ' + word(id, k, a[k]) + ' → ' + word(id, k, b[k]));
    });
    if (a.est_total !== b.est_total) out.push('Total ' + FP.money(a.est_total) + ' → ' + FP.money(b.est_total));
    return out;
  }

  // ── What the row shows ────────────────────────────────────────────────────
  var inner = window.refreshLineRow;
  window.refreshLineRow = function (id, data) {
    var out = inner.apply(this, arguments);
    if (data && data.fields) shown[id] = norm(data); else delete shown[id];   // partial data: the next check re-reads it
    paintedAt[id] = Date.now();
    if (waiting[id]) { delete waiting[id]; draw(id); pill(); }
    return out;
  };

  // Your own save of a field that somebody changed meanwhile: ask, so their
  // figure is never overwritten unseen.
  var patch = window.patchLine;
  if (typeof patch === 'function') window.patchLine = function (id, fields) {
    var w = on() && waiting[id], self = this, args = arguments;
    if (w && shown[id]) {
      var now = norm(w.data);
      var hit = Object.keys(fields || {}).filter(function (k) { return FIELDS[k] && now[k] !== shown[id][k]; })[0];
      if (hit && !window.confirm((w.name || 'Someone') + ' changed ' + FIELDS[hit] + ' to ' + say(hit, now[hit]) +
          ' while you were working.\n\nOK saves yours. Cancel keeps theirs.')) {
        setTimeout(function () { accept([id]); }, 0);
        return Promise.resolve();
      }
    }
    saving[id] = (saving[id] || 0) + 1;
    var p = Promise.resolve(patch.apply(self, args));
    function done() { saving[id]--; paintedAt[id] = Date.now(); if (Object.keys(waiting).length) { inTotal = true; pill(); } }
    p.then(done, done);
    return p;
  };

  // Schedule and crew edits change lines on the server too. When this page has
  // just saved something, a change with no other name on it is yours.
  var fetch_ = window.fetch;
  window.fetch = function (u, o) {
    var m = ((o && o.method) || (u && u.method) || 'GET').toUpperCase();
    if (m !== 'GET' && String((u && u.url) || u).indexOf('/presence') < 0) lastOwn = Date.now();
    return fetch_.apply(this, arguments);
  };
  if (typeof window._renderViewers === 'function') {
    var viewers = window._renderViewers;
    window._renderViewers = function (list) {
      others = (list || []).filter(function (v) { return v.user_id !== MY_ID; }).length;
      return viewers.apply(this, arguments);
    };
  }

  // ── A change arrives ──────────────────────────────────────────────────────
  function hold(id, data, name) {
    waiting[id] = { data: data, name: name || (waiting[id] && waiting[id].name) || '' };
    draw(id);
  }

  // The 10-second check. `asked` = when the request left: a row painted after
  // that is newer than the answer.
  function poll(d, asked) {
    var by = d.by || {}, quiet = 0;
    Object.keys(d.lines).forEach(function (id) {
      if (saving[id] || paintedAt[id] >= asked || !row(id)) return;
      var res = d.lines[id], now = norm(res), who = by[id], fresh = who && who.log > (seenLog[id] || 0);
      if (!based || !shown[id]) {
        // First look: the page was painted a moment ago; catch a change in between.
        if (Math.abs((parseFloat(row(id).dataset.subtotal) || 0) - now.subtotal) >= 0.006) { window.refreshLineRow(id, res); quiet++; }
        shown[id] = now;
        if (who) seenLog[id] = who.log;
        return;
      }
      if (same(now, shown[id])) {
        if (who) seenLog[id] = who.log;
        if (waiting[id]) { delete waiting[id]; draw(id); }      // changed back
        return;
      }
      var theirs = fresh ? who.user !== MY_ID : (!!waiting[id] || (others > 0 && Date.now() - lastOwn > 15000));
      if (theirs) hold(id, res, fresh ? who.name : '');
      else { window.refreshLineRow(id, res); quiet++; }
      if (who) seenLog[id] = who.log;
    });
    if (quiet) document.querySelectorAll('.line-table').forEach(function (t) { window.refreshSectionTotals(t); });

    // Lines added or removed.
    var ids = d.line_ids || [];
    if (lines) {
      var add = ids.filter(function (i) { return lines.indexOf(i) < 0; });
      var gone = lines.filter(function (i) { return ids.indexOf(i) < 0; });
      if (add.length || gone.length) {
        var w = by[add.concat(gone)[0]];
        if ((!w || w.user === MY_ID) && !Object.keys(waiting).length && !busy()) { reloadWithTab(); return; }
        moved = { add: add.length, gone: gone.length, name: w && w.user !== MY_ID ? w.name : '' };
      } else moved = null;
    } else lines = ids;
    based = true;
    pill();
  }
  function busy() { var a = document.activeElement; return !!a && /^(INPUT|TEXTAREA|SELECT)$/.test(a.tagName); }

  // The live channel: same rule, sooner.
  function remote(m) {
    var id = m.line_id;
    if (!row(id) || !shown[id] || !m.data.fields || saving[id]) return;   // the next check picks it up
    if (same(norm(m.data), shown[id])) return;
    hold(id, m.data, m.user_name);
    pill();
  }

  // ── Icon, pill, switch ────────────────────────────────────────────────────
  var ICON = '<svg aria-hidden="true" width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" ' +
             'stroke-linecap="round" stroke-linejoin="round"><path d="M21 12a9 9 0 1 1-2.6-6.4"></path><path d="M21 3v6h-6"></path></svg>';

  function draw(id) {
    var r = row(id); if (!r) return;
    var b = r.querySelector('.line-refresh');
    if (!waiting[id]) { r.classList.remove('has-refresh'); if (b) b.remove(); return; }
    if (!b) {
      b = document.createElement('button');
      b.type = 'button'; b.className = 'line-refresh'; b.innerHTML = ICON;
      b.addEventListener('click', function (ev) { ev.preventDefault(); ev.stopPropagation(); accept([id]); });
      r.cells[0].insertBefore(b, r.cells[0].firstChild);
    }
    r.classList.add('has-refresh');
    var t = (waiting[id].name || 'Someone') + ' changed this line\n' + changes(id).join('\n') + '\nClick to update';
    b.title = t; b.setAttribute('aria-label', t.replace(/\n/g, '. '));
  }

  function accept(ids) {
    var tables = [];
    ids.forEach(function (id) {
      var w = waiting[id], r = row(id); if (!w || !r) return;
      window.refreshLineRow(id, w.data);                       // b22 fetches the totals from here
      r.classList.add('line-refreshed');
      setTimeout(function () { r.classList.remove('line-refreshed'); }, 1600);
      var t = r.closest('table'); if (t && tables.indexOf(t) < 0) tables.push(t);
    });
    tables.forEach(function (t) { window.refreshSectionTotals(t); });
    pill();
  }

  var box = document.createElement('div');
  box.id = 'line-refresh-pill'; box.setAttribute('role', 'status'); box.hidden = true;
  box.innerHTML = '<span></span><button type="button" class="btn btn-sm btn-primary"></button>';
  document.body.appendChild(box);
  box.lastChild.addEventListener('click', function () { if (moved) reloadWithTab(); else accept(Object.keys(waiting)); });

  function pill() {
    var ids = Object.keys(waiting), n = ids.length, parts = [], who = [];
    if (!n) inTotal = false;
    ids.forEach(function (i) { var w = waiting[i].name; if (w && who.indexOf(w) < 0) who.push(w); });
    if (moved && moved.name && who.indexOf(moved.name) < 0) who.push(moved.name);
    function count(k, word) { if (k) parts.push(k + (k > 1 ? ' lines ' : ' line ') + word); }
    count(n, 'changed');
    if (moved) { count(moved.add, 'added'); count(moved.gone, 'removed'); }
    box.hidden = !on() || !parts.length;
    box.firstChild.textContent = parts.join(', ') + (who.length ? ' by ' + who.join(', ') : '') + (inTotal ? ' (already in the total)' : '');
    box.lastChild.textContent = moved ? 'Reload to update' : (n > 1 ? 'Update all' : 'Update');
  }

  var sw = document.getElementById('others-changes');
  if (sw) {
    sw.value = mode;
    sw.addEventListener('change', function () {
      mode = sw.value;
      try { localStorage.setItem(KEY, mode); } catch (e) {}
      if (!on()) accept(Object.keys(waiting));
      shown = {}; based = false; lines = null; moved = null; pill();
      if (typeof _collabLivePatch === 'function') _collabLivePatch();
    });
  }

  window.FPLineRefresh = { on: on, poll: poll, remote: remote };
})();

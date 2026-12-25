// Totals after an edit come from the server (engine audit, 2026-12-25).
// Classic script, loaded last on the budget page.
//
// The page used to add up what it could see: a changed labor rate moved the
// line, but not the fringes, Workers' Comp, insurance or payroll fee that
// follow from it, so the bar at the foot was off until a reload, and the
// Overview and Top Sheet tabs did not move at all. Now a changed line asks
// …/totals.json (calc_top_sheet, the ONE rule) for the computed rows and the
// bar, and the Overview / Top Sheet refresh when they are next opened.
(function () {
  'use strict';
  var bar = document.getElementById('budget-float-bar');
  var URL_ = window.__FP_TOTALS_URL;
  if (!bar || !URL_ || bar.dataset.frozen === '1' || typeof window.refreshLineRow !== 'function') return;

  var TABS = ['topsheet', 'topsheet-detail'];
  var stale = {}, timer = null, asked = 0, painted = 0;

  function sig(id) {
    var r = document.querySelector('.line-row[data-id="' + id + '"]');
    if (!r) return null;
    var s = r.querySelector('.line-working strong') || r.querySelector('.line-total strong');
    return [r.dataset.subtotal || 0, r.dataset.fringe || 0, r.dataset.agent || 0, s ? s.dataset.base : 0]
      .map(function (v) { return (parseFloat(v) || 0).toFixed(2); }).join('|');
  }

  var inner = window.refreshLineRow;
  window.refreshLineRow = function (id, data) {
    var before = sig(id);
    var out = inner.apply(this, arguments);
    if (sig(id) !== before) ask();
    return out;
  };

  // A typed fee share changes no line amount, so it asks here.
  var patch = window.patchLine;
  if (typeof patch === 'function') window.patchLine = function (id, fields) {
    var p = patch.apply(this, arguments);
    if (fields && 'fee_disperse_amount' in fields) Promise.resolve(p).then(ask, function () {});
    return p;
  };

  function ask() {
    TABS.forEach(function (t) { stale[t] = true; });
    clearTimeout(timer);
    timer = setTimeout(load, 350);
  }

  function load() {
    var mine = ++asked;
    fetch(URL_, { credentials: 'same-origin', cache: 'no-store' })
      .then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); })
      .then(function (d) { if (mine > painted && mine === asked) { painted = mine; paint(d); } })
      .catch(function () { /* the page's own sum stays; the next edit asks again */ });
    var open = document.querySelector('.tab-btn.active[data-tab]');
    if (open && TABS.indexOf(open.dataset.tab) >= 0) freshen();
  }

  function cells(row, amount, shown) {
    var td = row.children;
    if (td[6]) td[6].textContent = FP.money(amount);
    [10, 11].forEach(function (i) { if (td[i] && td[i].textContent.trim()) td[i].textContent = FP.money(shown); });
  }

  // Dispersed fee: each line's share as the server has it. A line that was $0
  // when the page loaded has no chip yet; a flat fee moves every share.
  function lineFees(d, tables) {
    if (!_FLOAT_DISPERSED) return;
    _FEE_EFF_RATE = d.fee_rate;
    _FEE_PSEUDO_TOTAL = Object.keys(d.auto).reduce(function (n, k) { return n + d.auto[k].fee; }, 0);
    Object.keys(d.line_fees || {}).forEach(function (id) {
      var row = document.querySelector('.line-row[data-id="' + id + '"]');
      var strong = row && row.querySelector(d.mode === 'working' ? '.line-working strong' : '.line-total strong');
      if (!strong) return;
      var amt = d.line_fees[id][0], auto = d.line_fees[id][1];
      var chip = row.querySelector('.fee-chip');
      if (!chip) {
        if (!amt) return;
        chip = document.createElement('span');
        chip.dataset.lineId = id;
        chip.title = 'Includes dispersed Prod Co Fee share. Click to edit; blank resets to auto';
        chip.innerHTML = '+<span class="fee-chip-val"></span>';
        chip.addEventListener('click', function (ev) { editLineFee(ev, +id); });
        strong.insertAdjacentElement('afterend', chip);
      }
      chip.className = 'fee-chip ' + (auto ? 'fee-chip-auto' : 'fee-chip-override');
      chip.dataset.auto = auto ? '1' : '0';
      chip.dataset.amt = amt;
      chip.querySelector('.fee-chip-val').textContent = FP.money(amt);
      strong.textContent = FP.money((parseFloat(strong.dataset.base) || 0) + amt);
      var t = row.closest('table');
      if (t && tables.indexOf(t) < 0) tables.push(t);
    });
  }

  function paint(d) {
    var tables = [];
    lineFees(d, tables);
    Object.keys(d.auto).forEach(function (k) {
      var row = k.indexOf('FR-') === 0 ? document.getElementById('fr-6500-' + k.slice(3))
                                       : document.querySelector('tr.auto-calc-line[data-auto-key="' + k + '"]');
      if (!row) return;                       // a brand-new computed row appears on the next load
      var a = d.auto[k];
      if (k !== 'PCF') row.dataset.autoAmount = a.amount;
      cells(row, a.amount, a.amount + a.fee);
      var t = row.closest('table');
      if (t && tables.indexOf(t) < 0) tables.push(t);
      if (k.indexOf('FR-') === 0) {
        var s = document.querySelector('.fringe-summary-row[data-fringe-for="' + k.slice(3) + '"]');
        if (s) cells(s, a.amount, a.amount);
      }
    });
    var home = document.querySelector('.section-block[data-section="' + d.fringe_home + '"]');
    if (home) home.dataset.sectionFringe = d.fringe_total;
    if (typeof window.refreshSectionTotals === 'function') tables.forEach(function (t) { window.refreshSectionTotals(t); });
    // Last word: the server's own subtotal, fee and grand total.
    var p = { subtotal: d.subtotal, fee: d.fee, view: d.mode };
    p[d.mode] = d.grand;
    if (d.mode === 'estimated' || !d.has_estimated) p.estimated = d.grand;
    FP.budgetFloatBar.update(p);
  }

  // Overview / Top Sheet: take the server's fresh figures, cell by cell, so
  // open menus, handlers and the scroll position are left alone.
  function same(a, b) { return a.innerHTML === b.innerHTML; }
  function copyAttrs(a, b) {
    Array.prototype.forEach.call(b.attributes, function (x) {
      if (x.name.indexOf('data-') === 0 && a.getAttribute(x.name) !== x.value) a.setAttribute(x.name, x.value);
    });
  }
  function copyTable(a, b) {
    ['thead', 'tbody', 'tfoot'].forEach(function (part) {
      var pa = a.querySelector(part), pb = b.querySelector(part);
      if (!pa || !pb) return;
      if (pa.rows.length !== pb.rows.length) { pa.innerHTML = pb.innerHTML; return; }
      Array.prototype.forEach.call(pa.rows, function (ra, i) {
        var rb = pb.rows[i];
        copyAttrs(ra, rb);
        if (ra.cells.length !== rb.cells.length) { ra.innerHTML = rb.innerHTML; return; }
        Array.prototype.forEach.call(ra.cells, function (ca, j) {
          var cb = rb.cells[j];
          copyAttrs(ca, cb);
          if (!same(ca, cb)) ca.innerHTML = cb.innerHTML;
        });
      });
    });
  }
  var fetching = false;
  function freshen() {
    if (fetching || !TABS.some(function (t) { return stale[t]; })) return;
    fetching = true;
    TABS.forEach(function (t) { stale[t] = false; });
    fetch(location.pathname + location.search, { credentials: 'same-origin', cache: 'no-store' })
      .then(function (r) { if (!r.ok) throw new Error(r.status); return r.text(); })
      .then(function (html) {
        var doc = new DOMParser().parseFromString(html, 'text/html');
        TABS.forEach(function (t) {
          var a = document.getElementById('tab-' + t), b = doc.getElementById('tab-' + t);
          if (!a || !b) return;
          var ca = a.querySelector('.ov-cards'), cb = b.querySelector('.ov-cards');
          if (ca && cb) ca.innerHTML = cb.innerHTML;
          var ta = a.querySelectorAll('table'), tb = b.querySelectorAll('table');
          if (ta.length === tb.length) Array.prototype.forEach.call(ta, function (x, i) { copyTable(x, tb[i]); });
        });
        if (window._reapplyVarianceBasis) window._reapplyVarianceBasis();
      })
      .catch(function () { TABS.forEach(function (t) { stale[t] = true; }); })
      .then(function () { fetching = false; });
  }
  document.querySelectorAll('.tab-btn[data-tab]').forEach(function (b) {
    if (TABS.indexOf(b.dataset.tab) >= 0) b.addEventListener('click', freshen);
  });
})();

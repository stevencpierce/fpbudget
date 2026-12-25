/* FPBudget page behaviour shared by every screen (UI pass, 2026-12-25).
 * Loaded by base.html right after fp-utils.js. ONE copy of each rule:
 *
 *   FP.explain(msg)    an error in plain words WITH the next step. A message
 *                      that already says what to do is returned untouched.
 *   FP.say(msg, kind)  the in-page notice ('error' | 'warn' | 'ok' | 'info').
 *                      window.alert goes through it, so nothing stops the page.
 *                      Errors stay until closed; the rest leave by themselves.
 *                      A notice shown just before a reload comes back after it.
 *   scroll             a form that saves and returns to the same page returns
 *                      to the same place on it.
 *   progress           a submitted form's button says "Working…" and cannot be
 *                      pressed twice; a slow request shows a bar at the top.
 *   labels             a <label> with no `for` focuses the field it sits over.
 *
 * A greyed-out button is explained in the markup: put <span class="why">…</span>
 * right after it; style.css shows it only while the button is off.
 */
(function () {
  'use strict';
  var FP = window.FP = window.FP || {};

  // ── Errors explain the fix ─────────────────────────────────────────────
  var SIGNED_OUT = 'You may be signed out, or this page is out of date. Refresh the page, then try again.';
  var RULES = [
    [/failed to fetch|networkerror|network error|load failed|network request failed/i,
      'FPBudget could not be reached. Check your connection, then try again.'],
    [/unexpected token|not valid json|json\.parse|unexpected end of json|csrf|\b(401|419)\b/i, SIGNED_OUT],
    [/\b403\b|^forbidden\.?$/i, 'Your access to this project does not include this change. Ask the project owner or an admin for editor access.'],
    [/\b404\b|^not found\.?$/i, 'This item may have been moved or deleted. Refresh the page to see what is there now.'],
    [/\b409\b/, 'Someone else changed this first. Refresh the page to see the latest, then make your change again.'],
    [/\b413\b/, 'That file is too large. Export a smaller copy or split it, then try again.'],
    [/\b429\b/, 'Too many requests at once. Wait a minute, then try again.'],
    [/\b(http|status|failed|error)\b[^a-z0-9]*5\d\d\b/i,
      'FPBudget had a problem on its side. Wait a minute and try again. If it happens again, tell an admin what you clicked and the time.']
  ];
  var BARE = /^[^.!?\n]{0,70}\b(failed|error|could not|couldn[’']t|cannot|unable to)\b[^.!?\n]{0,70}[.!]?$/i;

  function explain(msg) {
    var s = String(msg == null ? '' : (msg.message || msg)).trim().replace(/:?\s*(undefined|null|unknown)$/i, '');
    if (!s) return 'That did not work. Refresh the page, then try again.';
    // Two sentences or a second line: the caller already said what to do.
    if (/[.!?]\s+[A-Z]|\n/.test(s) && !/unexpected token|failed to fetch/i.test(s)) return s;
    for (var i = 0; i < RULES.length; i++) {
      if (!RULES[i][0].test(s)) continue;
      var m = s.match(/^([A-Z][^:(]{2,48}?(?: failed| error)?)\s*[:(]/);
      var lead = m && !/^(error|http|typeerror|syntaxerror|failed|network error)\b/i.test(m[1]) ? m[1].trim() + '. ' : '';
      return lead + RULES[i][1];
    }
    if (BARE.test(s)) return s.replace(/[.!:\s]+$/, '') + '. Try again. If it keeps happening, refresh the page.';
    return s;
  }
  FP.explain = explain;

  // ── The notice ─────────────────────────────────────────────────────────
  var ICON = { error: '!', warn: '!', ok: '✓', info: 'i' };
  var KEY = 'fp.notice';
  function kindOf(s) {
    if (/\b(failed|error|could not|couldn[’']t|cannot|can[’']t|unable|refused|forbidden|denied|invalid)\b/i.test(s)) return 'error';
    if (/\b(required|select|pick|choose|enter|type a|set both|first\.)\b/i.test(s)) return 'warn';
    if (/✓|\b(saved|linked|added|approved|attached|updated|restored)\b/i.test(s)) return 'ok';
    return 'info';
  }
  function host() {
    var h = document.getElementById('fp-notices');
    if (!h) {
      h = document.createElement('div');
      h.id = 'fp-notices';
      h.setAttribute('aria-live', 'polite');
      document.body.appendChild(h);
    }
    return h;
  }
  function show(text, kind) {
    var h = host();
    var twin = Array.prototype.find.call(h.children, function (c) { return c.dataset.text === text; });
    if (twin) twin.remove();
    var n = document.createElement('div');
    n.className = 'fp-notice ' + kind;
    n.dataset.text = text;
    n.setAttribute('role', kind === 'error' ? 'alert' : 'status');
    var i = document.createElement('span'); i.className = 'ic'; i.setAttribute('aria-hidden', 'true'); i.textContent = ICON[kind];
    var t = document.createElement('div'); t.className = 'tx'; t.textContent = text;
    var x = document.createElement('button'); x.type = 'button'; x.className = 'x'; x.setAttribute('aria-label', 'Close message'); x.textContent = '×';
    x.onclick = function () { n.remove(); };
    n.appendChild(i); n.appendChild(t); n.appendChild(x);
    h.appendChild(n);
    while (h.children.length > 4) h.firstChild.remove();
    if (kind !== 'error') setTimeout(function () { n.remove(); }, Math.max(6000, text.length * 70));
    return n;
  }
  var pending = null;
  FP.say = function (msg, kind) {
    var raw = String(msg == null ? '' : (msg.message || msg)).trim();
    kind = ICON[kind] ? kind : kindOf(raw);
    var text = kind === 'error' ? explain(raw) : raw;
    if (!text) return;
    pending = { text: text, kind: kind, at: Date.now() };
    if (document.body) show(text, kind);
    else document.addEventListener('DOMContentLoaded', function () { show(text, kind); });
  };
  window.alert = function (msg) { FP.say(msg); };
  window.addEventListener('pagehide', function () {
    // alert() used to hold the page until OK was pressed, so callers reload
    // straight after it. Carry the message across.
    try {
      if (pending && Date.now() - pending.at < 1500) sessionStorage.setItem(KEY, JSON.stringify(pending));
    } catch (e) { /* private mode */ }
  });

  // ── Keep your place ────────────────────────────────────────────────────
  // The budget page and the Docs list restore their own position.
  var SKEY = 'fp.place';
  var OWN = /^\/projects\/\d+\/(budget\/\d+|docs)\/?$/;
  function here() { return location.pathname + location.search; }
  function savePlace() {
    if (OWN.test(location.pathname)) return;
    var inner = [];
    document.querySelectorAll('[id]').forEach(function (e) {
      if (e.scrollTop > 0 && inner.length < 12) inner.push([e.id, e.scrollTop]);
    });
    try { sessionStorage.setItem(SKEY, JSON.stringify({ p: here(), y: window.scrollY, i: inner, at: Date.now() })); } catch (e) { /* ignore */ }
  }
  function restorePlace() {
    var s = null;
    try { s = JSON.parse(sessionStorage.getItem(SKEY) || 'null'); sessionStorage.removeItem(SKEY); } catch (e) { return; }
    if (!s || s.p !== here() || location.hash || Date.now() - s.at > 60000) return;
    var moved = false;
    ['wheel', 'touchstart', 'keydown', 'mousedown'].forEach(function (ev) {
      window.addEventListener(ev, function () { moved = true; }, { once: true, passive: true });
    });
    var tries = 0;
    (function go() {
      if (moved) return;
      s.i.forEach(function (r) { var e = document.getElementById(r[0]); if (e) e.scrollTop = r[1]; });
      window.scrollTo(0, s.y);
      // Lists that load after the page make it tall enough a moment later.
      if (Math.abs(window.scrollY - s.y) > 4 && tries++ < 15) setTimeout(go, 100);
    })();
  }

  // ── Show progress ──────────────────────────────────────────────────────
  function busy(btn) {
    if (!btn || btn.disabled || btn.tagName !== 'BUTTON') return;
    var html = btn.innerHTML;
    btn.style.minWidth = btn.offsetWidth + 'px';
    btn.disabled = true; btn.setAttribute('aria-busy', 'true'); btn.classList.add('is-busy');
    if (btn.textContent.trim().length > 2) btn.textContent = 'Working…';
    function back() {
      if (!btn.classList.contains('is-busy')) return;
      btn.innerHTML = html; btn.disabled = false; btn.style.minWidth = '';
      btn.removeAttribute('aria-busy'); btn.classList.remove('is-busy');
    }
    setTimeout(back, 20000);              // a file download never leaves the page
    window.addEventListener('pageshow', back, { once: true });
  }
  window.addEventListener('submit', function (ev) {
    var f = ev.target;
    if (ev.defaultPrevented || !f || (f.method || '').toLowerCase() !== 'post') return;
    if (f.target && f.target !== '_self') return;
    savePlace();
    var b = ev.submitter || f.querySelector('button[type=submit], button:not([type])');
    if (!f.hasAttribute('data-no-busy')) setTimeout(function () { busy(b); }, 0);
  });

  var acted = 0, open = 0, bar = null, timer = null;
  ['click', 'submit', 'change', 'drop'].forEach(function (ev) {
    document.addEventListener(ev, function () { acted = Date.now(); }, true);
  });
  function sync() {
    if (open && !timer && !(bar && !bar.hidden)) {
      timer = setTimeout(function () {
        timer = null;
        if (!open || !document.body) return;
        if (!bar) {
          bar = document.createElement('div'); bar.id = 'fp-progress';
          bar.setAttribute('role', 'progressbar'); bar.setAttribute('aria-label', 'Working');
          document.body.appendChild(bar);
        }
        bar.hidden = false;
      }, 400);
    }
    if (!open) { clearTimeout(timer); timer = null; if (bar) bar.hidden = true; }
  }
  var prior = window.fetch;
  if (prior) {
    // Only requests a person just caused: background checks stay quiet.
    window.fetch = function () {
      var mine = Date.now() - acted < 800;
      var p = prior.apply(this, arguments);
      if (mine) {
        open++; sync();
        var done = function () { open = Math.max(0, open - 1); sync(); };
        p.then(done, done);
      }
      return p;
    };
  }

  // ── Labels ─────────────────────────────────────────────────────────────
  var CTRL = 'input:not([type=hidden]):not([type=checkbox]):not([type=radio]), select, textarea';
  var seq = 0;
  function linkLabels(root) {
    root.querySelectorAll('label:not([for])').forEach(function (l) {
      if (l.control || !l.parentElement) return;
      var found = l.parentElement.querySelectorAll(CTRL);
      if (found.length !== 1) return;       // two fields under one label: leave it
      if (found[0].labels && found[0].labels.length) return;
      if (!found[0].id) found[0].id = 'fp-f' + (++seq);
      l.htmlFor = found[0].id;
    });
  }
  FP.linkLabels = linkLabels;

  document.addEventListener('DOMContentLoaded', function () {
    linkLabels(document);
    restorePlace();
    try {
      var s = JSON.parse(sessionStorage.getItem(KEY) || 'null');
      sessionStorage.removeItem(KEY);
      if (s && s.text && Date.now() - s.at < 30000) show(String(s.text), ICON[s.kind] ? s.kind : 'info');
    } catch (e) { /* ignore */ }
  });
})();

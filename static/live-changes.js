// Somebody else changed this (2026-12-25, routes/live_changes.py): the same
// idea as the refresh icon on a budget line, for the pages that showed old
// figures until a reload. A page says what it lists and how to refresh it:
//
//   const w = FP.watchChanges({ pid, areas: 'charge', noun: 'charge',
//                               onMark: ids => {...}, update: () => {...} });
//   w.clear()     the page has just loaded everything again
//
// It asks every 15 seconds while the tab is visible and shows a note with an
// Update button. It never changes the page by itself.
(function () {
  'use strict';
  var FP = window.FP = window.FP || {};

  FP.changeNote = function (id) {
    var box = document.getElementById(id);
    if (!box) {
      box = document.createElement('div');
      box.id = id; box.className = 'change-note'; box.setAttribute('role', 'status'); box.hidden = true;
      box.innerHTML = '<span></span><button type="button" class="btn btn-sm btn-primary">Update</button>';
      document.body.appendChild(box);
    }
    return {
      show: function (text, go) {
        box.firstChild.textContent = text; box.hidden = false;
        box.lastChild.onclick = function () { box.hidden = true; go(); };
      },
      hide: function () { box.hidden = true; }
    };
  };

  FP.watchChanges = function (o) {
    var cursor = null, marked = {}, other = 0, who = [], note = FP.changeNote('change-note'), busy = false;
    function ask() {
      if (busy || document.hidden) return;
      busy = true;
      fetch('/projects/' + o.pid + '/changes.json?areas=' + o.areas + (cursor == null ? '' : '&since=' + cursor),
            { credentials: 'same-origin', cache: 'no-store' })
        .then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); })
        .then(function (d) {
          cursor = d.cursor;
          if (!d.changes.length) return;
          d.changes.forEach(function (c) {
            if (c.id != null) marked[c.id] = c.who || marked[c.id] || ''; else other++;
            if (c.who && who.indexOf(c.who) < 0) who.push(c.who);
          });
          paint();
        })
        .catch(function () { /* the next one asks again */ })
        .then(function () { busy = false; });
    }
    function paint() {
      var n = Object.keys(marked).length;
      if (!n && !other) { note.hide(); return; }
      var t = n ? n + ' ' + o.noun + (n === 1 ? '' : 's') + ' changed' : 'New ' + o.noun + 's';
      note.show(t + (who.length ? ' by ' + who.slice(0, 3).join(', ') : ''), o.update);
      if (o.onMark) o.onMark(marked);
    }
    ask();
    setInterval(ask, 15000);
    document.addEventListener('visibilitychange', ask);
    return {
      marks: function () { return marked; }, ask: ask,
      clear: function () { marked = {}; other = 0; who = []; note.hide(); }
    };
  };

  FP.refreshIcon = function (who) {
    var t = (who || 'Someone') + ' changed this. Click to update';
    return '<button type="button" class="line-refresh" data-live-update title="' + FP.esc(t) + '" aria-label="' + FP.esc(t) + '">'
      + '<svg aria-hidden="true" width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" '
      + 'stroke-linecap="round" stroke-linejoin="round"><path d="M21 12a9 9 0 1 1-2.6-6.4"></path><path d="M21 3v6h-6"></path></svg></button>';
  };
})();

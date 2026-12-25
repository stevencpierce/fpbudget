// The line ledger's "Reconcile" button needs to know which line is open: this
// wraps openLineLedger to remember it. (This file sat after the template's
// last endblock until 2026-12-25, so it never ran. Its click handler on the
// Actual column is gone: that cell opens its charges in place now.)
(function () {
  var orig = window.openLineLedger;
  if (typeof orig === 'function') {
    window.openLineLedger = function (lid) { window._llLineId = lid; return orig(lid); };
  }
})();

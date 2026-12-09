// Theme toggle
function toggleTheme() {
  var isDark = document.documentElement.dataset.theme === 'dark';
  if (isDark) {
    delete document.documentElement.dataset.theme;
    document.cookie = 'theme=light;path=/;max-age=31536000;SameSite=Lax';
  } else {
    document.documentElement.dataset.theme = 'dark';
    document.cookie = 'theme=dark;path=/;max-age=31536000;SameSite=Lax';
  }
  location.reload();
}
var _tb = document.getElementById('theme-toggle-btn');
if (_tb) _tb.addEventListener('click', toggleTheme);

// Details collapse state cookies (one per data-section key)
(function() {
  document.querySelectorAll('details.section[data-section]').forEach(function(details) {
    var key = 'sec_' + details.dataset.section;
    var m = document.cookie.match(new RegExp('(?:^|;\\s*)' + key + '=(\\d)'));
    if (m && m[1] === '0') details.removeAttribute('open');
    details.addEventListener('toggle', function() {
      var val = details.open ? '1' : '0';
      document.cookie = key + '=' + val + ';path=/;max-age=31536000;SameSite=Lax';
    });
  });
})();

// High-priority idle tab: details shown or not, remembered (the page
// renders the remembered state; this keeps it)
(function() {
  var box = document.getElementById('hpidle-details-toggle');
  var table = document.getElementById('hpidle-table');
  if (!box || !table) return;
  box.addEventListener('change', function() {
    table.classList.toggle('hide-details', !box.checked);
    document.cookie = 'hpidle_details=' + (box.checked ? '1' : '0') +
      ';path=/;max-age=31536000;SameSite=Lax';
  });
})();

// Tab switching with URL hash support
(function() {
  function activateTab(tabId) {
    var btn = document.querySelector('.tab-btn[data-tab="' + tabId + '"]');
    if (!btn) return false;
    var parent = btn.closest('main') || document;
    parent.querySelectorAll('.tab-btn').forEach(function(b) { b.classList.remove('active'); });
    parent.querySelectorAll('.tab-pane').forEach(function(p) { p.classList.remove('active'); });
    btn.classList.add('active');
    var pane = document.getElementById(tabId);
    if (pane) pane.classList.add('active');
    return true;
  }

  document.querySelectorAll('.tab-btn[data-tab]').forEach(function(btn) {
    btn.addEventListener('click', function() {
      activateTab(btn.dataset.tab);
      history.replaceState(null, '', '#' + btn.dataset.tab);
    });
  });

  // A link to a tab elsewhere on the page (the group page's tier names):
  // switch to it in place and bring the tab bar into view if it is not
  document.querySelectorAll('[data-tab-link]').forEach(function(a) {
    a.addEventListener('click', function(e) {
      if (!activateTab(a.dataset.tabLink)) return;
      e.preventDefault();
      history.replaceState(null, '', '#' + a.dataset.tabLink);
      var btn = document.querySelector('.tab-btn[data-tab="' + a.dataset.tabLink + '"]');
      btn.closest('.tab-bar').scrollIntoView({block: 'nearest'});
    });
  });

  // Activate tab from URL hash on load
  if (location.hash) {
    activateTab(location.hash.slice(1));
  }
})();

// Freshness indicator — updates every second
(function() {
  var el = document.querySelector('.freshness');
  if (!el) return;
  var updated = parseFloat(el.dataset.updated);
  if (!updated) return;

  function refresh() {
    var age = Date.now() / 1000 - updated;
    var text;
    if (age < 60) text = Math.floor(age) + 's ago';
    else if (age < 3600) text = Math.floor(age / 60) + 'm ago';
    else if (age < 86400) text = Math.floor(age / 3600) + 'h ago';
    else text = Math.floor(age / 86400) + 'd ago';
    el.textContent = text;
    el.classList.toggle('stale', age > 600);
  }
  refresh();
  setInterval(refresh, 1000);
})();

// Re-sort a table by its currently active sort column
function resortTable(table) {
  if (!table) return;
  var th = table.querySelector('th.sort-asc') || table.querySelector('th.sort-desc');
  if (th) {
    var dir = th.classList.contains('sort-asc') ? 'asc' : 'desc';
    sortTable(th, dir);
  }
}

// Table sorting
function sortTable(th, forceDir) {
  var table = th.closest('table');
  var tbody = table.querySelector('tbody');
  var idx = Array.from(th.parentNode.children).indexOf(th);
  var isNum = th.dataset.sort === 'num';
  var asc;
  if (forceDir) {
    asc = forceDir === 'asc';
  } else {
    asc = !th.classList.contains('sort-asc');
  }

  table.querySelectorAll('th').forEach(function(h) {
    h.classList.remove('sort-asc', 'sort-desc');
  });
  th.classList.add(asc ? 'sort-asc' : 'sort-desc');

  var rows = Array.from(tbody.querySelectorAll('tr'));
  rows.sort(function(a, b) {
    var av = a.children[idx].textContent.trim();
    var bv = b.children[idx].textContent.trim();
    if (isNum) {
      // a blank or text cell ("—", "no idle jobs") is not 0: it sorts
      // last in both directions
      av = parseFloat(av.replace(/,/g, ''));
      bv = parseFloat(bv.replace(/,/g, ''));
      if (isNaN(av) || isNaN(bv)) {
        return isNaN(av) - isNaN(bv);
      }
    }
    var cmp = av < bv ? -1 : av > bv ? 1 : 0;
    return asc ? cmp : -cmp;
  });
  rows.forEach(function(row) { tbody.appendChild(row); });
}

document.querySelectorAll('.data-table.sortable th').forEach(function(th) {
  th.addEventListener('click', function() { sortTable(th); });
});

// Apply default sort (data-sort-default="colIdx:dir", e.g. "2:desc")
document.querySelectorAll('.data-table.sortable[data-sort-default]').forEach(function(table) {
  var parts = table.dataset.sortDefault.split(':');
  var colIdx = parseInt(parts[0], 10);
  var dir = parts[1] || 'desc';
  var th = table.querySelectorAll('thead th')[colIdx];
  if (th) sortTable(th, dir);
});

// Cross-filter: workflows ↔ sites ↔ stats
(function() {
  var wfInput = document.querySelector('.table-filter[data-table="wf-table"]');
  var siteInput = document.querySelector('.table-filter[data-table="sites-table"]');
  var wfTable = document.getElementById('wf-table');
  var sitesTable = document.getElementById('sites-table');

  // Number formatter matching Jinja |fmt filter
  function fmt(n) {
    if (n >= 1e6) return (n/1e6).toFixed(1).replace(/\.0$/, '') + 'M';
    if (n >= 1e3) return n.toLocaleString('en-US');
    return String(n);
  }

  // Fallback: simple filter for tables without cross-filter
  document.querySelectorAll('.table-filter').forEach(function(input) {
    if (input === wfInput || input === siteInput) return;
    var tableId = input.dataset.table;
    var table = document.getElementById(tableId);
    if (!table) return;
    input.addEventListener('input', function() {
      var filter = input.value.toLowerCase();
      table.querySelectorAll('tbody tr').forEach(function(row) {
        var text = row.textContent.toLowerCase();
        row.style.display = text.indexOf(filter) !== -1 ? '' : 'none';
      });
    });
  });

  if (!wfTable) return;

  // Detect view from page URL
  var viewMatch = location.pathname.match(/^\/(\w+)\//);
  var view = viewMatch ? viewMatch[1] : '';

  // completion_cross_reference entries are three fixed 6-wide blocks:
  // [done, fail, cpu, wall, slot_ok, slot_all] x (3h, 24h, 7d).
  // WIN_OFF maps a window label to its block offset.
  var XREF_LEN = 18;
  var WIN_OFF = {'3h': 0, '24h': 6, '7d': 12};
  // Which window the server rendered the Done/Fail/Eff columns for
  // (?hours=N). The tables' own cells must be rewritten from this
  // block; the stats rows keep their own fixed windows.
  var winBar = document.querySelector('.window-bar');
  var selWin = (winBar && winBar.dataset.window) || '7d';
  var selOff = WIN_OFF[selWin] !== undefined ? WIN_OFF[selWin] : 12;
  function zeros() { return new Array(XREF_LEN).fill(0); }

  // Load cross-reference data, then apply filters if inputs have values
  var crossRef = null;
  var completionXref = null;
  if (view) {
    Promise.all([
      fetch('/' + view + '/json/cross_reference.json')
        .then(function(r) { return r.ok ? r.json() : null; }),
      fetch('/' + view + '/json/completion_cross_reference.json')
        .then(function(r) { return r.ok ? r.json() : null; })
    ]).then(function(results) {
      crossRef = results[0];
      completionXref = results[1];
      if ((wfInput && wfInput.value) || (siteInput && siteInput.value)) {
        applyFilters();
      }
    }).catch(function() {});
  }

  // Save original site cell values (innerHTML to preserve links)
  if (sitesTable) {
    sitesTable.querySelectorAll('tbody tr').forEach(function(row) {
      row._origCells = Array.from(row.querySelectorAll('td')).map(function(td) {
        return td.innerHTML;
      });
    });
  }

  // Recompute the efficiency headline as the wall-cpu-weighted
  // aggregate over the currently-visible site rows: Σcpu/Σ(wall×cpus)
  // and Σslot_ok/Σslot_all, for both the "Current (3h)" and "7d avg"
  // rows. On load this sums every real site — the no-site "Unknown"
  // bucket is not a site row, so it is excluded by construction. When
  // the site list is filtered the headline follows the visible subset.
  //
  // writeCurrent gates the 3h row: when a workflow filter is active
  // the per-workflow path owns the 3h cells (it has exact
  // per-(workflow,site) 3h weights), so we leave them alone. The 7d
  // cells are always driven from the site rows. (Under a workflow
  // filter the visible sites are those the workflows touch; exact
  // per-(workflow,site) 7d weighting is a later step — see notes.)
  function setEff(id, num, den, warnBelow) {
    var el = document.getElementById(id);
    if (!el) return;
    el.textContent = den ? (num / den * 100).toFixed(1) + '%' : '';
    el.className = (den && num / den < warnBelow) ? 'warn' : '';
  }
  function updateHeadlineFromSites(writeCurrent) {
    if (!sitesTable) return;
    var c1 = 0, w1 = 0, o1 = 0, a1 = 0;  // 3h cpu, wall, slot_ok, slot_all
    var c2 = 0, w2 = 0, o2 = 0, a2 = 0;  // 24h
    var c7 = 0, w7 = 0, o7 = 0, a7 = 0;  // 7d
    sitesTable.querySelectorAll('tbody tr').forEach(function(row) {
      if (row.style.display === 'none') return;
      var d = row.dataset;
      c1 += parseFloat(d.cpu3h)     || 0; w1 += parseFloat(d.wall3h)     || 0;
      o1 += parseFloat(d.slotok3h)  || 0; a1 += parseFloat(d.slotall3h)  || 0;
      c2 += parseFloat(d.cpu24h)    || 0; w2 += parseFloat(d.wall24h)    || 0;
      o2 += parseFloat(d.slotok24h) || 0; a2 += parseFloat(d.slotall24h) || 0;
      c7 += parseFloat(d.cpu)       || 0; w7 += parseFloat(d.wall)       || 0;
      o7 += parseFloat(d.slotok)    || 0; a7 += parseFloat(d.slotall)    || 0;
    });
    setEff('stat-cpu-eff-7d', c7, w7, 0.5);
    setEff('stat-proc-eff-7d', o7, a7, 0.8);
    setEff('stat-cpu-eff-24h', c2, w2, 0.5);
    setEff('stat-proc-eff-24h', o2, a2, 0.8);
    if (writeCurrent) {
      setEff('stat-cpu-eff', c1, w1, 0.5);
      setEff('stat-proc-eff', o1, a1, 0.8);
    }
  }
  updateHeadlineFromSites(true);

  // Rewrite a workflow row's cells to a site-subset contribution.
  // wc = [R,I,C,P]; comp = 18-el, three 6-wide window blocks (see
  // WIN_OFF). The Done/Fail/Eff cells show whichever window the server
  // rendered, so they read from selOff. Cell layout differs per view.
  function updateWfRowCells(view, cells, wc, comp) {
    function eff(num, den) { return den ? num / den : 0; }
    var o = selOff;
    if (view === 'prodview') {
      // Name Prio R I C P Done Fail Fail% CpuEff ProcEff (site subset)
      cells[2].textContent = fmt(wc[0]); cells[3].textContent = fmt(wc[1]);
      cells[4].textContent = fmt(wc[2]); cells[5].textContent = fmt(wc[3]);
      var done = comp[o], fail = comp[o + 1];
      if (cells[6]) cells[6].textContent = fmt(done);
      if (cells[7]) cells[7].textContent = fmt(fail);
      if (cells[8]) {
        cells[8].textContent = done ? (fail / done * 100).toFixed(1) + '%' : '';
        cells[8].className = (done && fail / done > 0.05) ? 'warn' : '';
      }
      var ce = eff(comp[o + 2], comp[o + 3]), pe = eff(comp[o + 4], comp[o + 5]);
      if (cells[9]) { cells[9].textContent = done ? (ce * 100).toFixed(1) + '%' : ''; cells[9].className = ce && ce < 0.5 ? 'warn' : ''; }
      if (cells[10]) { cells[10].textContent = done ? (pe * 100).toFixed(1) + '%' : ''; cells[10].className = pe && pe < 0.8 ? 'warn' : ''; }
    } else if (view === 'analysisview') {
      // Name R I C P CpuEff(7d)
      cells[1].textContent = fmt(wc[0]); cells[2].textContent = fmt(wc[1]);
      cells[3].textContent = fmt(wc[2]); cells[4].textContent = fmt(wc[3]);
      var ce7 = eff(comp[14], comp[15]);
      if (cells[5]) { cells[5].textContent = comp[12] ? (ce7 * 100).toFixed(1) + '%' : ''; cells[5].className = ce7 && ce7 < 0.5 ? 'warn' : ''; }
    } else {
      // globalview: Name Group R I C P
      cells[2].textContent = fmt(wc[0]); cells[3].textContent = fmt(wc[1]);
      cells[4].textContent = fmt(wc[2]); cells[5].textContent = fmt(wc[3]);
    }
  }

  function applyFilters() {
    var wfFilter = wfInput ? wfInput.value.toLowerCase() : '';
    var siteFilter = siteInput ? siteInput.value.toLowerCase() : '';
    var anyFilter = wfFilter || siteFilter;

    // 1. Build set of site names matching siteFilter text
    var matchingSites = null;
    if (siteFilter && sitesTable) {
      matchingSites = new Set();
      sitesTable.querySelectorAll('tbody tr').forEach(function(row) {
        if (row.dataset.name && row.dataset.name.toLowerCase().indexOf(siteFilter) !== -1) {
          matchingSites.add(row.dataset.name);
        }
      });
    }

    // 2. Filter workflow rows: text match AND site match
    var visibleWfs = new Set();
    var totals = {running: 0, idle: 0, cpusUse: 0, cpusPend: 0, count: 0,
                  done: 0, fail: 0, cpu: 0, wallCpus: 0, slotOk: 0, slotAll: 0,
                  done24: 0, fail24: 0,
                  cpu24: 0, wall24: 0, slotOk24: 0, slotAll24: 0,
                  cpu7: 0, wall7: 0, slotOk7: 0, slotAll7: 0};
    wfTable.querySelectorAll('tbody tr').forEach(function(row) {
      var textMatch = !wfFilter || row.textContent.toLowerCase().indexOf(wfFilter) !== -1;
      var siteMatch = true;
      var name = row.dataset.name;
      var cr = (crossRef && name) ? crossRef[name] : null;
      var cx = (completionXref && name) ? completionXref[name] : null;
      var wfCounts = null; // [R, I, C, P] over included sites
      var wfComp = null;   // 18-el: [done,fail,cpu,wall,sok,sall] x 3h/24h/7d
      // Build a site-subset contribution from the cross-references when
      // any filter is active. matchingSites (set only under a site
      // filter) restricts which sites count; otherwise all sites count
      // (exact totals for a workflow/user filter).
      if (anyFilter && (cr || cx)) {
        wfCounts = [0, 0, 0, 0];
        wfComp = zeros();
        var touched = false;
        if (cr) {
          for (var s in cr) {
            if (matchingSites && !matchingSites.has(s)) continue;
            touched = true;
            var v = cr[s];
            wfCounts[0] += v[0]; wfCounts[1] += v[1];
            wfCounts[2] += v[2]; wfCounts[3] += v[3];
          }
        }
        if (cx) {
          for (var s in cx) {
            if (matchingSites && !matchingSites.has(s)) continue;
            touched = true;
            var cv = cx[s];
            for (var ci = 0; ci < XREF_LEN; ci++) wfComp[ci] += cv[ci] || 0;
          }
        }
        if (matchingSites) siteMatch = touched;
      } else if (matchingSites) {
        // Site filter active but this row has no cross-ref data.
        siteMatch = false;
      }
      var visible = textMatch && siteMatch;
      row.style.display = visible ? '' : 'none';

      // Save original cell values once (innerHTML to preserve links)
      if (!row._origCells) {
        row._origCells = Array.from(row.querySelectorAll('td')).map(function(td) {
          return td.innerHTML;
        });
      }

      // Rewrite row cells only under a site filter (subset view). Under
      // a workflow-only filter the row keeps its own full values.
      var cells = row.querySelectorAll('td');
      if (matchingSites && wfCounts) {
        updateWfRowCells(view, cells, wfCounts, wfComp);
      } else if (!matchingSites) {
        row._origCells.forEach(function(v, i) { if (cells[i]) cells[i].innerHTML = v; });
      }

      if (visible) {
        if (name) visibleWfs.add(name);
        totals.count++;
        // Counts: subset by site only under a site filter; otherwise use
        // the row's own full counts (robust even if crossRef is sparse).
        if (matchingSites && wfCounts) {
          totals.running += wfCounts[0]; totals.idle += wfCounts[1];
          totals.cpusUse += wfCounts[2]; totals.cpusPend += wfCounts[3];
        } else {
          totals.running += parseInt(row.dataset.running) || 0;
          totals.idle += parseInt(row.dataset.idle) || 0;
          totals.cpusUse += parseInt(row.dataset.cpusUse) || 0;
          totals.cpusPend += parseInt(row.dataset.cpusPend) || 0;
        }
        // Completions + efficiency: exact per-(entity,site) weights when
        // available (site-subset under a site filter, else all the
        // entity's sites); fall back to the row's own counts otherwise.
        if (wfComp) {
          totals.done += wfComp[0]; totals.fail += wfComp[1];
          totals.cpu += wfComp[2]; totals.wallCpus += wfComp[3];
          totals.slotOk += wfComp[4]; totals.slotAll += wfComp[5];
          totals.done24 += wfComp[6]; totals.fail24 += wfComp[7];
          totals.cpu24 += wfComp[8]; totals.wall24 += wfComp[9];
          totals.slotOk24 += wfComp[10]; totals.slotAll24 += wfComp[11];
          totals.cpu7 += wfComp[14]; totals.wall7 += wfComp[15];
          totals.slotOk7 += wfComp[16]; totals.slotAll7 += wfComp[17];
        } else {
          // No cross-ref for this row. stat-done/stat-fail-rate live in
          // the 3h row, so fall back to the 3h attributes — data-done
          // carries the ?hours= selected window, not 3h.
          totals.done += parseInt(row.dataset.done3h) || 0;
          totals.fail += parseInt(row.dataset.fail3h) || 0;
          totals.done24 += parseInt(row.dataset.done24h) || 0;
          totals.fail24 += parseInt(row.dataset.fail24h) || 0;
        }
      }
    });

    // 3. Update stats row
    var el;
    if ((el = document.getElementById('stat-running'))) el.textContent = fmt(totals.running);
    if ((el = document.getElementById('stat-idle'))) el.textContent = fmt(totals.idle);
    if ((el = document.getElementById('stat-cpus-use'))) el.textContent = fmt(totals.cpusUse);
    if ((el = document.getElementById('stat-cpus-pend'))) el.textContent = fmt(totals.cpusPend);
    if ((el = document.getElementById('stat-count'))) el.textContent = fmt(totals.count);
    if ((el = document.getElementById('stat-done'))) el.textContent = fmt(totals.done);
    if ((el = document.getElementById('stat-fail-rate'))) {
      var rate = totals.done ? (totals.fail / totals.done * 100).toFixed(1) + '%' : '';
      el.textContent = rate;
      el.className = 'stat-value' + ((totals.done && totals.fail / totals.done > 0.05) ? ' warn' : '');
    }
    if ((el = document.getElementById('stat-done-24h'))) el.textContent = fmt(totals.done24);
    if ((el = document.getElementById('stat-fail-rate-24h'))) {
      el.textContent = totals.done24 ? (totals.fail24 / totals.done24 * 100).toFixed(1) + '%' : '';
      el.className = (totals.done24 && totals.fail24 / totals.done24 > 0.05) ? 'warn' : '';
    }
    // Efficiency headline. When a workflow/user filter is active, drive
    // both windows from the exact per-(entity,site) weights accumulated
    // above (totals). Otherwise updateHeadlineFromSites (called at the
    // end) drives them from the visible site rows.
    if (wfFilter) {
      setEff('stat-cpu-eff', totals.cpu, totals.wallCpus, 0.5);
      setEff('stat-proc-eff', totals.slotOk, totals.slotAll, 0.8);
      setEff('stat-cpu-eff-24h', totals.cpu24, totals.wall24, 0.5);
      setEff('stat-proc-eff-24h', totals.slotOk24, totals.slotAll24, 0.8);
      setEff('stat-cpu-eff-7d', totals.cpu7, totals.wall7, 0.5);
      setEff('stat-proc-eff-7d', totals.slotOk7, totals.slotAll7, 0.8);
    }

    // 4. Recompute sites from visible workflows
    if (sitesTable) {
      if (wfFilter && crossRef) {
        // Workflow filter active: recompute site values from visible workflows
        var siteTotals = {};
        var siteCompTotals = {};  // {site: 18-el, 3h/24h/7d blocks}
        visibleWfs.forEach(function(wf) {
          var sites = crossRef[wf];
          if (sites) {
            for (var site in sites) {
              var v = sites[site];
              var s = siteTotals[site];
              if (!s) { s = [0,0,0,0]; siteTotals[site] = s; }
              s[0] += v[0]; s[1] += v[1]; s[2] += v[2]; s[3] += v[3];
            }
          }
          var cSites = completionXref ? completionXref[wf] : null;
          if (cSites) {
            for (var site in cSites) {
              var cv = cSites[site];
              var sc = siteCompTotals[site];
              if (!sc) { sc = zeros(); siteCompTotals[site] = sc; }
              for (var ci = 0; ci < XREF_LEN; ci++) sc[ci] += cv[ci] || 0;
            }
          }
        });
        sitesTable.querySelectorAll('tbody tr').forEach(function(row) {
          var site = row.dataset.name;
          var counts = siteTotals[site] || [0,0,0,0];
          var comp = siteCompTotals[site] || zeros();
          // The site table's completion columns show the ?hours=
          // selected window, so read that block: done=comp[selOff],
          // fail=+1, cpu=+2, wall=+3, slot_ok=+4, slot_all=+5.
          var doneSel = comp[selOff], failSel = comp[selOff + 1];
          var cells = row.querySelectorAll('td');
          cells[1].textContent = fmt(counts[0]);
          cells[2].textContent = fmt(counts[1]);
          cells[3].textContent = fmt(counts[2]);
          cells[4].textContent = fmt(counts[3]);
          // Restore original UniquePressure
          if (cells[5] && row._origCells) cells[5].innerHTML = row._origCells[5];
          // Update completion columns (selected window)
          if (cells[6]) cells[6].textContent = fmt(doneSel);
          if (cells[7]) cells[7].textContent = fmt(failSel);
          if (cells[8]) {
            cells[8].textContent = doneSel ? (failSel / doneSel * 100).toFixed(1) + '%' : '';
            cells[8].className = (doneSel && failSel / doneSel > 0.05) ? 'warn' : '';
          }
          // Efficiency columns (selected window)
          var sCpuEff = comp[selOff + 3] ? comp[selOff + 2] / comp[selOff + 3] : 0;
          var sProcEff = comp[selOff + 5] ? comp[selOff + 4] / comp[selOff + 5] : 0;
          if (cells[9]) { cells[9].textContent = doneSel ? (sCpuEff * 100).toFixed(1) + '%' : ''; cells[9].className = sCpuEff && sCpuEff < 0.5 ? 'warn' : ''; }
          if (cells[10]) { cells[10].textContent = doneSel ? (sProcEff * 100).toFixed(1) + '%' : ''; cells[10].className = sProcEff && sProcEff < 0.8 ? 'warn' : ''; }
          var siteTextMatch = !siteFilter || site.toLowerCase().indexOf(siteFilter) !== -1;
          var hasData = counts[0] || counts[1] || doneSel;
          row.style.display = (siteTextMatch && hasData) ? '' : 'none';
        });
      } else {
        // No workflow filter — restore original values, apply site text filter only
        sitesTable.querySelectorAll('tbody tr').forEach(function(row) {
          if (row._origCells) {
            var cells = row.querySelectorAll('td');
            row._origCells.forEach(function(v, i) { if (cells[i]) cells[i].innerHTML = v; });
          }
          var siteTextMatch = !siteFilter || (row.dataset.name || '').toLowerCase().indexOf(siteFilter) !== -1;
          row.style.display = siteTextMatch ? '' : 'none';
        });
      }
    }

    // Re-sort tables after cell values changed
    resortTable(wfTable);
    resortTable(sitesTable);

    // When no workflow filter is active, drive both efficiency rows
    // from the visible site rows. Under a workflow filter the stats
    // block above already set them from exact per-(entity,site) weights.
    if (!wfFilter) updateHeadlineFromSites(true);
  }

  if (wfInput) wfInput.addEventListener('input', applyFilters);
  if (siteInput) siteInput.addEventListener('input', applyFilters);

  // Apply on load if browser restored non-empty filter values (no cross-ref needed)
  if (wfInput && wfInput.value && !siteInput?.value) applyFilters();
})();

// --- uPlot chart rendering ---
(function() {
  // Disable point markers globally for all series
  if (window.uPlot) uPlot.defaults = { points: { show: false } };
  var INTERVALS = { hourly: 3*3600, daily: 24*3600, weekly: 7*24*3600, monthly: 30*24*3600 };
  var isDark = document.documentElement.dataset.theme === 'dark';
  var CPUS_COLOR = isDark ? '#64b5f6' : '#0055D4';
  var RATIO_COLOR = isDark ? '#FF9830' : '#222222';
  var AXIS_STROKE = isDark ? '#999' : '#888';
  var AXIS_LABEL_STROKE = isDark ? '#bbb' : '#444';
  var YLIM_PAD = 0.20;
  var CHART_W = 373;
  var CHART_H = 300;
  var LABEL_H = 18;
  var GAP_H = 8;
  var XAXIS_H = 24;
  // Top panel has no x-axis labels; bottom panel has XAXIS_H for labels
  var PANEL_TOP_H = Math.floor((CHART_H - LABEL_H - GAP_H - XAXIS_H) / 2);
  var PANEL_BOT_H = Math.floor((CHART_H - LABEL_H - GAP_H + XAXIS_H) / 2);
  var LEFT_PAD = 8;
  var RIGHT_AXIS_SIZE = 58;
  var RIGHT_LABEL_OFFSET = 48;

  // Charts take their container's width (capped at CHART_W), so a
  // .graphs-row can shrink its charts instead of wrapping them. Each
  // plot is tracked on its .chart element; a ResizeObserver refits
  // them when the element's width changes (window resize, or a hidden
  // tab pane becoming visible).
  var resizeObs = window.ResizeObserver ? new ResizeObserver(function(entries) {
    entries.forEach(function(e) { fitPlots(e.target); });
  }) : null;

  function chartW(el) {
    var w = el.clientWidth;
    // data-wide: the chart takes its container's whole width
    if (el.dataset.wide) return w > 0 ? w : CHART_W;
    return w > 0 ? Math.min(w, CHART_W) : CHART_W;
  }

  function fitPlots(el) {
    var w = chartW(el);
    el._plots = el._plots.filter(function(u) { return u.root.isConnected; });
    el._plots.forEach(function(u) {
      if (u.width !== w) u.setSize({ width: w, height: u.height });
    });
  }

  // target: where uPlot mounts; el: the .chart element it sizes to
  function mkPlot(opts, data, target, el) {
    el = el || target;
    opts.width = chartW(el);
    var u = new uPlot(opts, data, target);
    if (!el._plots) {
      el._plots = [];
      if (resizeObs) resizeObs.observe(el);
    }
    el._plots.push(u);
    return u;
  }

  var PANELS = [
    { label: 'Running', cpusKey: 'CpusInUse', jobsKey: 'Running' },
    { label: 'Pending', cpusKey: 'CpusPending', jobsKey: 'MatchingIdle' },
  ];

  function fmtCount(v) {
    if (v == null) return '';
    var a = Math.abs(v);
    if (a >= 1e6) return (v/1e6).toFixed(1).replace(/\.0$/, '') + 'M';
    if (a >= 1e3) return (v/1e3).toFixed(1).replace(/\.0$/, '') + 'K';
    return v.toFixed(0);
  }

  function fmtRatio(v) {
    if (v == null) return '';
    // {:g} style — no trailing zeros
    if (v === 0) return '0';
    if (v >= 100) return v.toFixed(0);
    if (v >= 10) return v.toFixed(1).replace(/\.0$/, '');
    return v.toFixed(2).replace(/0+$/, '').replace(/\.$/, '');
  }

  function fmtTimeSplits(self, splits) {
    return splits.map(function(ts) {
      var d = new Date(ts * 1000);
      return ('0' + d.getHours()).slice(-2) + ':' + ('0' + d.getMinutes()).slice(-2);
    });
  }

  function fmtDateSplits(self, splits) {
    return splits.map(function(ts) {
      var d = new Date(ts * 1000);
      return (d.getMonth()+1) + '/' + d.getDate();
    });
  }

  // Find the latest timestamp across all series keys
  function seriesMaxTime(series, keys) {
    var maxT = 0;
    (keys || Object.keys(series)).forEach(function(k) {
      var pts = series[k] || {t:[],v:[]};
      if (pts.t.length) {
        var t = pts.t[pts.t.length - 1];
        if (t > maxT) maxT = t;
      }
    });
    return maxT;
  }

  // Build aligned uPlot data arrays from parallel-array series.
  // Returns {data: [...], tMin: N, tMax: N} or null.
  function buildAligned(series, keys, cutoff) {
    // Collect all unique timestamps >= cutoff across all keys.
    // Also remember the most-recent sample {t, v} with t < cutoff per
    // key — that's the anchor to interpolate the left edge from when
    // the chart window starts before any in-window measurement (e.g.
    // a 24h chart whose first in-window point is 2h after xMin, but
    // the series has 7d of older data).
    var tSet = {};
    var lastBefore = keys.map(function(k) {
      var pts = series[k] || {t:[],v:[]};
      var p = null;
      for (var i = 0; i < pts.t.length; i++) {
        if (pts.t[i] < cutoff) {
          p = {t: pts.t[i], v: pts.v[i]};
        } else {
          tSet[pts.t[i]] = true;
        }
      }
      return p;
    });
    var timestamps = Object.keys(tSet).map(Number).sort(function(a,b){return a-b;});
    if (!timestamps.length) {
      // No samples in the window. A series whose last sample was 0 is
      // still 0 (storage is sparse: zeros are recorded only where a
      // series goes silent); any other value is unknown, so no line.
      // Without any data, no chart.
      var hasPrior = lastBefore.some(function(p) { return p != null; });
      if (!hasPrior) return null;
      var dataEdge = [new Float64Array([cutoff])];
      lastBefore.forEach(function(p) {
        dataEdge.push(new Float64Array([p != null && p.v === 0 ? 0 : NaN]));
      });
      return {data: dataEdge, tMin: cutoff, tMax: cutoff,
              lastBefore: lastBefore};
    }

    // Build lookup per key (only timestamps inside the window)
    var lookups = keys.map(function(k) {
      var m = {};
      var pts = series[k] || {t:[],v:[]};
      for (var i = 0; i < pts.t.length; i++) {
        if (pts.t[i] >= cutoff) m[pts.t[i]] = pts.v[i];
      }
      return m;
    });

    var data = [new Float64Array(timestamps)];
    lookups.forEach(function(m) {
      var arr = new Float64Array(timestamps.length);
      for (var i = 0; i < timestamps.length; i++) {
        var v = m[timestamps[i]];
        arr[i] = v != null ? v : NaN;
      }
      data.push(arr);
    });
    return {data: data, tMin: timestamps[0],
            tMax: timestamps[timestamps.length - 1],
            lastBefore: lastBefore};
  }

  // Add points at xMin and xMax so every series has a value slot at
  // both edges of the chart window. Nothing is assumed about data we do
  // not have, and a recorded 0 is data (storage is sparse: a 0 marks
  // where a series went silent, and it stays 0 until its next sample):
  //   left edge:  linearly interpolated between the most-recent sample
  //               before the window (aligned.lastBefore, captured by
  //               buildAligned) and the first in-window sample if those
  //               are at most EDGE_MAX_GAP apart; else 0 if the sample
  //               before the window was 0; else NaN, so the line starts
  //               at the first sample instead of rising from a made-up 0.
  //   right edge: 0 if the last sample is 0; else NaN, the line ends
  //               at the last sample.
  // uPlot skips NaN points, so the x range is unchanged.
  function extendToEdges(aligned, xMin, xMax) {
    if (!aligned || !aligned.data.length) return aligned;
    var ts = aligned.data[0];
    var n = ts.length;
    var addLeft = ts[0] > xMin ? 1 : 0;
    var addRight = ts[n - 1] < xMax ? 1 : 0;
    if (!addLeft && !addRight) return aligned;
    var prior = aligned.lastBefore || [];
    var newLen = n + addLeft + addRight;
    var newData = [new Float64Array(newLen)];
    if (addLeft) newData[0][0] = xMin;
    for (var j = 0; j < n; j++) newData[0][j + addLeft] = ts[j];
    if (addRight) newData[0][n + addLeft] = xMax;
    for (var i = 1; i < aligned.data.length; i++) {
      var s = aligned.data[i];
      var ns = new Float64Array(newLen);
      if (addLeft) ns[0] = interpAtEdge(prior[i - 1], ts, s, xMin);
      for (var j = 0; j < n; j++) ns[j + addLeft] = s[j];
      if (addRight) {
        var k = n - 1;
        while (k >= 0 && isNaN(s[k])) k--;
        ns[n + addLeft] = (k >= 0 && s[k] === 0) ? 0 : NaN;
      }
      newData.push(ns);
    }
    aligned.data = newData;
    aligned.tMin = addLeft ? xMin : aligned.tMin;
    aligned.tMax = addRight ? xMax : aligned.tMax;
    return aligned;
  }

  // Longest stretch without samples that the left edge interpolates
  // across. Samples come every collector cycle (5 min), every 30 min or
  // hour once downsampled; a longer gap means no data (collector down,
  // series pruned), e.g. a month between a 2026-09-29 sample and the
  // next one on /globalview/request/dmytro.
  var EDGE_MAX_GAP = 2 * 3600;

  // Value at xMin for a series being left-extended (see
  // extendToEdges). prior = last sample before the window, {t, v} or
  // null.
  function interpAtEdge(prior, ts, vals, xMin) {
    if (prior == null) return NaN;
    var j = 0;
    while (j < vals.length && isNaN(vals[j])) j++;
    var dt = j < vals.length ? ts[j] - prior.t : Infinity;
    if (dt > EDGE_MAX_GAP) return prior.v === 0 ? 0 : NaN;
    if (dt <= 0) return prior.v;
    return prior.v + (vals[j] - prior.v) * (xMin - prior.t) / dt;
  }

  // Before averaging into buckets: sparse storage has no samples
  // inside a zero stretch (between the 0 recorded where a series went
  // silent and its next sample), so those buckets would be missing and
  // the line would bridge them at the neighbouring buckets' values.
  // Add a 0 every `step` inside each zero stretch, including one
  // running in from a 0 before the window or out to its end.
  function densifyZeros(aligned, step, xMin, xMax) {
    var ts = aligned.data[0];
    var prior = aligned.lastBefore || [];
    var add = {};  // t -> {series index: true}
    for (var s = 1; s < aligned.data.length; s++) {
      var v = aligned.data[s];
      var p = prior[s - 1];
      var zeroFrom = (p != null && p.v === 0) ? xMin - step : null;
      for (var i = 0; i <= ts.length; i++) {
        if (i < ts.length && isNaN(v[i])) continue;
        var end = i < ts.length ? ts[i] : xMax;
        if (zeroFrom != null) {
          for (var t = zeroFrom + step; t < end; t += step) {
            (add[t] = add[t] || {})[s] = true;
          }
        }
        if (i < ts.length) zeroFrom = v[i] === 0 ? ts[i] : null;
      }
    }
    var extra = Object.keys(add).map(Number).filter(function(t) {
      return t >= xMin;
    });
    if (!extra.length) return aligned;
    var idx = {};
    for (var i = 0; i < ts.length; i++) idx[ts[i]] = i;
    var allTs = Array.prototype.slice.call(ts);
    extra.forEach(function(t) { if (!(t in idx)) allTs.push(t); });
    allTs.sort(function(a, b) { return a - b; });
    var out = [new Float64Array(allTs)];
    for (var s = 1; s < aligned.data.length; s++) {
      var col = new Float64Array(allTs.length);
      for (var i = 0; i < allTs.length; i++) {
        var t = allTs[i];
        var v = (t in idx) ? aligned.data[s][idx[t]] : NaN;
        if (isNaN(v) && add[t] && add[t][s]) v = 0;
        col[i] = v;
      }
      out.push(col);
    }
    aligned.data = out;
    aligned.tMin = allTs[0];
    aligned.tMax = allTs[allTs.length - 1];
    return aligned;
  }

  // Downsample aligned data arrays by averaging into fixed-size time buckets.
  // aligned = {data: [timestamps, series1, ...], tMin, tMax}
  // bucketSec = target bucket width in seconds
  function downsampleAligned(aligned, bucketSec) {
    var src = aligned.data;
    var tsArr = src[0];
    var nSeries = src.length - 1;
    if (tsArr.length <= 1) return aligned;

    // Group indices into buckets
    var buckets = [];
    var curBucket = Math.floor(tsArr[0] / bucketSec) * bucketSec;
    var curStart = 0;
    for (var i = 0; i < tsArr.length; i++) {
      var b = Math.floor(tsArr[i] / bucketSec) * bucketSec;
      if (b !== curBucket) {
        buckets.push({t: curBucket + bucketSec / 2, start: curStart, end: i});
        curBucket = b;
        curStart = i;
      }
    }
    buckets.push({t: curBucket + bucketSec / 2, start: curStart, end: tsArr.length});

    var outTs = new Float64Array(buckets.length);
    var outSeries = [];
    for (var s = 0; s < nSeries; s++) outSeries.push(new Float64Array(buckets.length));

    for (var bi = 0; bi < buckets.length; bi++) {
      var bk = buckets[bi];
      outTs[bi] = bk.t;
      for (var s = 0; s < nSeries; s++) {
        var sum = 0, cnt = 0;
        for (var j = bk.start; j < bk.end; j++) {
          var v = src[s + 1][j];
          if (!isNaN(v)) { sum += v; cnt++; }
        }
        outSeries[s][bi] = cnt > 0 ? sum / cnt : NaN;
      }
    }

    var out = [outTs];
    for (var s = 0; s < nSeries; s++) out.push(outSeries[s]);
    return {data: out, tMin: aligned.tMin, tMax: aligned.tMax,
            lastBefore: aligned.lastBefore};
  }

  // Compute cores/job ratio array from cpus and jobs arrays
  function computeRatio(cpus, jobs) {
    var out = new Float64Array(cpus.length);
    for (var i = 0; i < cpus.length; i++) {
      var c = cpus[i], j = jobs[i];
      out[i] = (j > 0 && !isNaN(c) && !isNaN(j)) ? c / j : NaN;
    }
    return out;
  }

  function arrMax(arr) {
    var m = 0;
    for (var i = 0; i < arr.length; i++) {
      if (!isNaN(arr[i]) && arr[i] > m) m = arr[i];
    }
    return m;
  }

  // Both y-axes share GRID_N intervals so grid lines show clean
  // values on both sides simultaneously.
  var GRID_N = 4;

  // Round up to 2 significant digits — tight ceiling, no big jumps
  function ceilStep(v) {
    if (v <= 0) return 1;
    var mag = Math.pow(10, Math.floor(Math.log10(v)) - 1);
    return Math.ceil(v / mag) * mag;
  }

  // CPUs axis max: ceil step × GRID_N
  function alignedCpusMax(dataMax) {
    var padded = Math.max(dataMax, 1) * (1 + YLIM_PAD);
    return ceilStep(padded / GRID_N) * GRID_N;
  }

  // Ratio axis max: integer step × GRID_N
  function alignedRatioMax(dataMax) {
    var padded = Math.max(dataMax, 1) * (1 + YLIM_PAD);
    var step = Math.max(1, Math.ceil(padded / GRID_N));
    return step * GRID_N;
  }

  // Force exactly GRID_N intervals on any y-axis
  function gridSplits(u, axisIdx, scaleMin, scaleMax) {
    var out = [];
    var step = scaleMax / GRID_N;
    for (var i = 0; i <= GRID_N; i++) out.push(step * i);
    return out;
  }


  // Tooltip plugin — shows values on cursor hover
  function tooltipPlugin() {
    var tip;
    return {
      hooks: {
        init: function(u) {
          tip = document.createElement('div');
          tip.className = 'chart-tooltip';
          u.over.appendChild(tip);
        },
        setCursor: function(u) {
          var idx = u.cursor.idx;
          if (idx == null) {
            tip.style.display = 'none';
            return;
          }
          var ts = u.data[0][idx];
          var d = new Date(ts * 1000);
          var time = ('0'+d.getHours()).slice(-2) + ':' + ('0'+d.getMinutes()).slice(-2);
          var html = '<b>' + d.toLocaleDateString() + ' ' + time + '</b>';
          for (var i = 1; i < u.series.length; i++) {
            if (!u.series[i].show) continue;
            var v = u.data[i][idx];
            if (v != null && !isNaN(v)) {
              var color = u.series[i].stroke;
              if (typeof color === 'function') color = color(u, i);
              var sLabel = u.series[i].label;
              var formatted = (u.series[i].scale === 'ratio' || u.series[i].scale === 'pct') ? fmtRatio(v) : fmtCount(v);
              html += '<br><span style="color:' + color + '">\u25CF</span> ' + sLabel + ': ' + formatted;
            }
          }
          tip.innerHTML = html;
          tip.style.display = 'block';
          var left = u.cursor.left + 12;
          if (left + tip.offsetWidth > u.over.offsetWidth)
            left = u.cursor.left - tip.offsetWidth - 12;
          tip.style.left = left + 'px';
          tip.style.top = '4px';
        },
      }
    };
  }

  // Plugin to draw right axis label rotated same direction as left axis
  function rightLabelPlugin(text, color) {
    return {
      hooks: {
        drawAxes: function(u) {
          var ctx = u.ctx;
          var pxR = devicePixelRatio;
          // u.bbox is in canvas pixels
          var x = u.bbox.left + u.bbox.width + RIGHT_LABEL_OFFSET * pxR;
          var y = u.bbox.top + u.bbox.height / 2;
          ctx.save();
          ctx.font = (10 * pxR) + 'px sans-serif';
          ctx.fillStyle = color;
          ctx.textAlign = 'center';
          ctx.textBaseline = 'middle';
          ctx.translate(x, y);
          ctx.rotate(-Math.PI / 2);
          ctx.fillText(text, 0, 0);
          ctx.restore();
        }
      }
    };
  }

  // Compute global max ratio from ALL data (unfiltered, both panels)
  // Earliest timestamp any of `charts` displays. Series keep a 2-day
  // margin past the longest window for left-edge interpolation; shared
  // axis maxima must ignore it, or an off-screen outlier sets every
  // axis on the page (cores/job up to 232 for an 8 cores/job workload
  // on /globalview/request/dmytro, 2026-10-29).
  function shownFrom(charts) {
    var longest = 0;
    charts.forEach(function(el) {
      longest = Math.max(longest,
                         INTERVALS[el.dataset.interval] || INTERVALS.hourly);
    });
    return Math.floor(Date.now() / 1000) - longest;
  }

  function globalMaxRatio(series, tMin) {
    var maxR = 0;
    PANELS.forEach(function(p) {
      var cpusPts = series[p.cpusKey] || {t:[],v:[]};
      var jobsPts = series[p.jobsKey] || {t:[],v:[]};
      var jobsMap = {};
      for (var i = 0; i < jobsPts.t.length; i++) {
        jobsMap[jobsPts.t[i]] = jobsPts.v[i];
      }
      for (var i = 0; i < cpusPts.t.length; i++) {
        if (cpusPts.t[i] < tMin) continue;
        var j = jobsMap[cpusPts.t[i]];
        if (j > 0 && cpusPts.v[i] > 0) {
          var r = cpusPts.v[i] / j;
          if (r > maxR) maxR = r;
        }
      }
    });
    return maxR;
  }

  // Simple 3-line chart colors (colorblind-safe: blue / orange / grey)
  var RUNNING_COLOR = isDark ? '#5794F2' : '#2166AC';
  var IDLE_COLOR = isDark ? '#FF9830' : '#E55400';
  var HELD_COLOR = isDark ? '#B0B0B0' : '#878787';
  var SIMPLE_COLORS = {
    Running: RUNNING_COLOR,
    Idle: IDLE_COLOR,
    Held: HELD_COLOR,
    TotalRunning: RUNNING_COLOR,
    TotalIdle: IDLE_COLOR,
    TotalHeld: HELD_COLOR,
    TotalRunningJobs: RUNNING_COLOR,
    TotalIdleJobs: IDLE_COLOR,
    TotalHeldJobs: HELD_COLOR,
  };
  var SIMPLE_CHART_H = 282;

  function renderSimpleChart(el, series, sharedSimpleYMax) {
    var interval = INTERVALS[el.dataset.interval] || INTERVALS.hourly;

    var loader = el.querySelector('.chart-loading');
    if (loader) loader.remove();

    var label = document.createElement('div');
    label.style.cssText = 'text-align:center;font-size:11px;font-weight:600;color:' + AXIS_LABEL_STROKE + ';padding:2px 0 0';
    label.textContent = {hourly:'3 Hours', daily:'24 Hours', weekly:'7 Days', monthly:'1 Month'}[el.dataset.interval] || el.dataset.interval;
    el.appendChild(label);

    // Detect series keys (first 3 non-timestamp keys)
    var seriesKeys = Object.keys(series).slice(0, 3);
    if (!seriesKeys.length) { el.style.display = 'none'; return; }

    // Fixed x-range: right edge = now, left edge = now - interval
    var xMax = Math.floor(Date.now() / 1000);
    var xMin = xMax - interval;

    var aligned = buildAligned(series, seriesKeys, xMin);
    if (!aligned) { el.style.display = 'none'; return; }
    var bucket = interval >= 7*86400 ? 3600 : interval >= 24*3600 ? 1800 : 0;
    if (bucket) {
      densifyZeros(aligned, bucket, xMin, xMax);
      aligned = downsampleAligned(aligned, bucket);
    }
    extendToEdges(aligned, xMin, xMax);

    var xFmt = interval > 2*86400 ? fmtDateSplits : fmtTimeSplits;
    var yMax = sharedSimpleYMax || alignedCpusMax(1);

    var uSeries = [{}];
    var dataArrays = [aligned.data[0]];
    seriesKeys.forEach(function(k, i) {
      uSeries.push({
        scale: 'y',
        stroke: SIMPLE_COLORS[k] || [RUNNING_COLOR, IDLE_COLOR, HELD_COLOR][i],
        width: 2,
        label: k,
        points: { show: false },
      });
      dataArrays.push(aligned.data[i + 1]);
    });

    var opts = {
      height: SIMPLE_CHART_H,
      cursor: { show: true },
      legend: { show: false },
      padding: [10, 8, 2, LEFT_PAD],
      plugins: [tooltipPlugin()],
      scales: {
        x: { min: xMin, max: xMax },
        y: { min: 0, max: yMax, auto: false },
      },
      axes: [
        { size: XAXIS_H, font: '10px sans-serif', values: xFmt, stroke: AXIS_STROKE },
        {
          scale: 'y',
          size: 50,
          font: '10px sans-serif',
          stroke: AXIS_LABEL_STROKE,
          ticks: { size: 0 },
          splits: gridSplits,
          values: function(self, ticks) { return ticks.map(fmtCount); },
        },
      ],
      series: uSeries,
    };

    mkPlot(opts, dataArrays, el);
  }

  // Status metric chart: single line per metric with tier-based interval
  var STATUS_INTERVALS = {'24h': 24*3600, '7d': 7*86400, '1y': 365*86400};
  var STATUS_LABELS = {'24h': '24 Hours', '7d': '7 Days', '1y': '1 Year'};

  function renderStatusMetricChart(el, data) {
    var metric = el.dataset.metric;
    var tier = el.dataset.interval;
    var interval = STATUS_INTERVALS[tier];
    if (!interval || !metric) return;

    var pts = (data[metric] || {})[tier];
    if (!pts || !pts.t || !pts.t.length) {
      el.innerHTML = '<div style="text-align:center;font-size:11px;color:' + AXIS_LABEL_STROKE + ';padding:8px 0">' + STATUS_LABELS[tier] + '</div><div style="text-align:center;font-size:11px;color:#999;padding:40px 0">No data</div>';
      return;
    }

    var loader = el.querySelector('.chart-loading');
    if (loader) loader.remove();

    var label = document.createElement('div');
    label.style.cssText = 'text-align:center;font-size:11px;font-weight:600;color:' + AXIS_LABEL_STROKE + ';padding:2px 0 0';
    label.textContent = STATUS_LABELS[tier] || tier;
    el.appendChild(label);

    var xMax = Math.floor(Date.now() / 1000);
    var xMin = xMax - interval;

    // Build aligned series from tier data; convert rss_mb to GB
    var srcPts = pts;
    if (metric === 'rss_mb') {
      srcPts = {t: pts.t, v: pts.v.map(function(v) { return v / 1024; })};
    }
    var series = {};
    series[metric] = srcPts;
    var aligned = buildAligned(series, [metric], xMin);
    if (!aligned) { el.style.display = 'none'; return; }
    extendToEdges(aligned, xMin, xMax);

    var timestamps = aligned.data[0];
    var values = aligned.data[1];

    // Compute y-max
    var maxV = 0;
    for (var i = 0; i < values.length; i++) {
      if (!isNaN(values[i]) && values[i] > maxV) maxV = values[i];
    }
    var yMax = alignedCpusMax(maxV);

    var xFmt = tier === '1y' ? fmtDateSplits : (tier === '7d' ? fmtDateSplits : fmtTimeSplits);

    var opts = {
      height: SIMPLE_CHART_H,
      cursor: { show: true },
      legend: { show: false },
      padding: [10, 8, 2, LEFT_PAD],
      plugins: [tooltipPlugin()],
      scales: {
        x: { min: xMin, max: xMax },
        y: { min: 0, max: yMax, auto: false },
      },
      axes: [
        { size: XAXIS_H, font: '10px sans-serif', values: xFmt, stroke: AXIS_STROKE },
        {
          scale: 'y',
          size: 50,
          font: '10px sans-serif',
          stroke: AXIS_LABEL_STROKE,
          ticks: { size: 0 },
          splits: gridSplits,
          values: function(self, ticks) { return ticks.map(fmtCount); },
        },
      ],
      series: [
        {},
        {
          scale: 'y',
          stroke: CPUS_COLOR,
          width: 2,
          label: metric,
          points: { show: false },
        },
      ],
    };

    mkPlot(opts, [timestamps, values], el);
  }

  // Histogram height matches dual-panel total: PANEL_TOP_H + GAP_H + PANEL_BOT_H
  var HISTOGRAM_H = PANEL_TOP_H + GAP_H + PANEL_BOT_H;
  var SUCCESS_COLOR = isDark ? '#5794F2' : '#3274D9';
  var FAILURE_COLOR = isDark ? '#FF9830' : '#E55400';

  // A completion chart's period: data-interval (daily, weekly, monthly,
  // as on the request page), else 7 days. Completions are counted per
  // bin; efficiency per effBin, with a trailing window of roll bins.
  // 30 days add a request's hours before its 10-minute buckets
  // (data.hourly, kept 30 days for production requests).
  var COMP_RANGES = {
    daily: { span: 86400, bin: 600, effBin: 3600, roll: 6, title: '24 Hours' },
    weekly: { span: 7 * 86400, bin: 3600, effBin: 3600, roll: 6, title: '7 Days' },
    monthly: { span: 30 * 86400, bin: 21600, effBin: 21600, roll: 4, title: '30 Days' },
  };
  var COMP_KEYS = ['success', 'failure', 'cpu', 'wall_cpus', 'slot_ok', 'slot_all'];

  function compRange(el) {
    return COMP_RANGES[el.dataset.interval] || COMP_RANGES.weekly;
  }

  // Sums of the buckets in bins of `bin` seconds over `span` seconds up
  // to the last update; bins with no completion are zeros.
  function completionBins(data, span, bin) {
    var ts = data.timestamps;
    var end = data.updated || ts[ts.length - 1];
    var xMax = Math.floor(end / bin) * bin + bin;
    var xMin = xMax - span;
    var n = Math.round(span / bin);
    var out = { xMin: xMin, xMax: xMax, times: new Float64Array(n) };
    COMP_KEYS.forEach(function(key) { out[key] = new Float64Array(n); });
    for (var k = 0; k < n; k++) out.times[k] = xMin + k * bin;
    [data.hourly, data].forEach(function(src) {
      if (!src || !src.timestamps) return;
      for (var i = 0; i < src.timestamps.length; i++) {
        var j = Math.floor((src.timestamps[i] - xMin) / bin);
        if (j < 0 || j >= n) continue;
        COMP_KEYS.forEach(function(key) {
          if (src[key]) out[key][j] += src[key][i] || 0;
        });
      }
    });
    return out;
  }

  function renderHistogramChart(el, data) {
    var loader = el.querySelector('.chart-loading');
    if (loader) loader.remove();
    var r = compRange(el);

    var label = document.createElement('div');
    label.style.cssText = 'text-align:center;font-size:11px;font-weight:600;color:' + AXIS_LABEL_STROKE + ';padding:2px 0 0';
    label.textContent = 'Completions (' + r.title + ')';
    el.appendChild(label);

    var ts = data.timestamps;
    if (!ts || !ts.length) { el.style.display = 'none'; return; }

    var b = completionBins(data, r.span, r.bin);
    var timestamps = b.times;
    var totalArr = new Float64Array(timestamps.length);
    var failArr = new Float64Array(timestamps.length);
    for (var i = 0; i < timestamps.length; i++) {
      totalArr[i] = b.success[i] + b.failure[i];
      failArr[i] = b.failure[i];
    }

    // EMA smoothing
    var HIST_EMA = 0.2;
    var totalEma = emaSmooth(totalArr, HIST_EMA);
    var failEma = emaSmooth(failArr, HIST_EMA);

    var yMax = alignedCpusMax(arrMax(totalArr));
    var xMin = b.xMin, xMax = b.xMax;

    var opts = {
      height: HISTOGRAM_H,
      cursor: { show: true },
      legend: { show: false },
      padding: [10, 8, 2, LEFT_PAD],
      plugins: [tooltipPlugin()],
      scales: {
        x: { min: xMin, max: xMax },
        y: { min: 0, max: yMax, auto: false },
      },
      axes: [
        { size: XAXIS_H, font: '10px sans-serif', values: fmtDateSplits, stroke: AXIS_STROKE },
        {
          scale: 'y',
          size: 50,
          font: '10px sans-serif',
          stroke: AXIS_LABEL_STROKE,
          ticks: { size: 0 },
          splits: gridSplits,
          values: function(self, ticks) { return ticks.map(fmtCount); },
        },
      ],
      series: [
        {},
        // Raw success — faint
        { scale: 'y', stroke: (isDark ? '#2050A0' : '#1A4FA0') + '30', width: 1, label: 'Success (raw)', points: {show: false} },
        // Raw failure — faint
        { scale: 'y', stroke: (isDark ? '#CC6000' : '#B04000') + '30', width: 1, label: 'Failure (raw)', points: {show: false} },
        // EMA success — bold with fill
        { scale: 'y', stroke: isDark ? '#2050A0' : '#1A4FA0', fill: SUCCESS_COLOR + '30', width: 2, label: 'Success', points: {show:false} },
        // EMA failure — bold with fill
        { scale: 'y', stroke: isDark ? '#CC6000' : '#B04000', fill: FAILURE_COLOR + '30', width: 2, label: 'Failure', points: {show:false} },
      ],
    };

    mkPlot(opts, [timestamps, totalArr, failArr, totalEma, failEma], el);
  }

  var EFF_COLORS = {
    CPUEff: isDark ? '#64B5F6' : '#1976D2',
    ProcEff: isDark ? '#81C784' : '#388E3C',
  };
  var EFF_LABELS = { CPUEff: 'CPU efficiency', ProcEff: 'Processing efficiency' };
  var EFF_SHORT = { CPUEff: 'CPU', ProcEff: 'Processing' };   // chart titles
  // An hourly bin with fewer completions than EFF_MIN_JOBS, or a
  // trailing window with fewer than EFF_MIN_JOBS_ROLL, is left as a gap.
  // At 10 per window an almost idle site (1-2 running jobs, a handful of
  // completions an hour) drew the 6h line in short flickering pieces.
  var EFF_MIN_JOBS = 10;
  var EFF_MIN_JOBS_ROLL = 30;

  function fmtPct(v) { return v == null ? '–' : v.toFixed(1) + '%'; }

  function effLabel(el, title, keys) {
    var label = document.createElement('div');
    label.style.cssText = 'text-align:center;font-size:11px;font-weight:600;color:' + AXIS_LABEL_STROKE + ';padding:2px 0 0';
    var html = title;
    keys.forEach(function(k) {
      html += ' &nbsp;<span style="color:' + EFF_COLORS[k] + '">●</span> ' + EFF_SHORT[k];
    });
    label.innerHTML = html;
    el.appendChild(label);
  }

  // rows(idx) -> [[color, label, text], ...]
  function effTooltipPlugin(rows) {
    var tip;
    return {
      hooks: {
        init: function(u) {
          tip = document.createElement('div');
          tip.className = 'chart-tooltip';
          tip.style.display = 'none';
          u.over.appendChild(tip);
        },
        setCursor: function(u) {
          var idx = u.cursor.idx;
          if (idx == null) { tip.style.display = 'none'; return; }
          var d = new Date(u.data[0][idx] * 1000);
          var html = '<b>' + d.toLocaleDateString() + ' ' + ('0'+d.getHours()).slice(-2) + ':00</b>';
          rows(idx).forEach(function(r) {
            html += '<br>' + (r[0] ? '<span style="color:' + r[0] + '">●</span> ' : '') + r[1] + ': ' + r[2];
          });
          tip.innerHTML = html;
          tip.style.display = 'block';
          var left = u.cursor.left + 12;
          if (left + tip.offsetWidth > u.over.offsetWidth)
            left = u.cursor.left - tip.offsetWidth - 12;
          tip.style.left = left + 'px';
          tip.style.top = '4px';
        },
      }
    };
  }

  function effPctAxis() {
    return {
      scale: 'pct',
      size: 44,
      font: '10px sans-serif',
      stroke: AXIS_LABEL_STROKE,
      ticks: { size: 0 },
      splits: function(u, ai, mn, mx) { var o = []; for (var v = 0; v <= mx; v += 25) o.push(v); return o; },
      values: function(self, ticks) { return ticks.map(function(v) { return v + '%'; }); },
    };
  }

  // CPU Eff >100% is possible (more busy threads than provisioned cores).
  // +5 headroom so a line at the top tick isn't clipped by the frame.
  function effYMax(arrays) {
    var m = 100;
    arrays.forEach(function(a) {
      for (var i = 0; i < a.length; i++) if (a[i] != null && a[i] > m) m = a[i];
    });
    return Math.ceil(m / 25) * 25 + 5;
  }

  // Efficiency over time from completion-histogram buckets (completion
  // time attribution): CPU Eff = Σcpu/Σwall_cpus, Proc Eff =
  // Σslot_ok/Σslot_all. Faint: one bin; bold: the trailing window
  // hours. Both are ratios of sums, so they are job-weighted like the
  // headline numbers.
  function renderEfficiencyChart(el, data) {
    var loader = el.querySelector('.chart-loading');
    if (loader) loader.remove();
    var ts = data.timestamps;
    if (!ts || !ts.length || !data.wall_cpus) { el.style.display = 'none'; return; }
    var r = compRange(el);

    effLabel(el, 'Efficiency (' + r.title + ')', ['CPUEff', 'ProcEff']);

    var b = completionBins(data, r.span, r.effBin);
    var n = b.times.length, roll = r.roll;
    var xMin = b.xMin, xMax = b.xMax;
    var rollH = roll * r.effBin / 3600, binH = r.effBin / 3600;
    var jobs = new Float64Array(n), cpu = b.cpu, wall = b.wall_cpus;
    var ok = b.slot_ok, all = b.slot_all;
    for (var i = 0; i < n; i++) jobs[i] = b.success[i] + b.failure[i];

    function ratio(num, den, nj, minJobs) {
      return (nj >= minJobs && den > 0) ? 100 * num / den : null;
    }
    var times = [], cpuRaw = [], procRaw = [], cpuRoll = [], procRoll = [], jobsRoll = [];
    var sj = 0, sc = 0, sw = 0, so = 0, sa = 0;
    for (var k = 0; k < n; k++) {
      sj += jobs[k]; sc += cpu[k]; sw += wall[k]; so += ok[k]; sa += all[k];
      if (k >= roll) {
        var d = k - roll;
        sj -= jobs[d]; sc -= cpu[d]; sw -= wall[d]; so -= ok[d]; sa -= all[d];
      }
      times.push(b.times[k]);
      cpuRaw.push(ratio(cpu[k], wall[k], jobs[k], EFF_MIN_JOBS));
      procRaw.push(ratio(ok[k], all[k], jobs[k], EFF_MIN_JOBS));
      cpuRoll.push(ratio(sc, sw, sj, EFF_MIN_JOBS_ROLL));
      procRoll.push(ratio(so, sa, sj, EFF_MIN_JOBS_ROLL));
      jobsRoll.push(sj);
    }

    var cC = EFF_COLORS.CPUEff, pC = EFF_COLORS.ProcEff;
    var opts = {
      height: HISTOGRAM_H,
      cursor: { show: true },
      legend: { show: false },
      padding: [10, 8, 2, LEFT_PAD],
      plugins: [effTooltipPlugin(function(i) {
        return [
          [cC, EFF_LABELS.CPUEff + ' (' + rollH + 'h)', fmtPct(cpuRoll[i])],
          [pC, EFF_LABELS.ProcEff + ' (' + rollH + 'h)', fmtPct(procRoll[i])],
          [null, 'Jobs (' + rollH + 'h)', fmtCount(jobsRoll[i])],
          [cC + '80', EFF_LABELS.CPUEff + ' (' + binH + 'h)', fmtPct(cpuRaw[i])],
          [pC + '80', EFF_LABELS.ProcEff + ' (' + binH + 'h)', fmtPct(procRaw[i])],
          [null, 'Jobs (' + binH + 'h)', fmtCount(jobs[i])],
        ];
      })],
      scales: {
        x: { min: xMin, max: xMax },
        pct: { min: 0, max: effYMax([cpuRaw, procRaw]), auto: false },
      },
      axes: [
        { size: XAXIS_H, font: '10px sans-serif', values: fmtDateSplits, stroke: AXIS_STROKE },
        effPctAxis(),
      ],
      series: [
        {},
        { scale: 'pct', stroke: cC + '40', width: 1, label: EFF_LABELS.CPUEff + ' (' + binH + 'h)' },
        { scale: 'pct', stroke: pC + '40', width: 1, label: EFF_LABELS.ProcEff + ' (' + binH + 'h)' },
        { scale: 'pct', stroke: cC, width: 2, label: EFF_LABELS.CPUEff },
        { scale: 'pct', stroke: pC, width: 2, label: EFF_LABELS.ProcEff },
      ],
    };
    mkPlot(opts, [times, cpuRaw, procRaw, cpuRoll, procRoll], el);
  }

  // Site efficiency panel (/<view>/sites): one metric over 7d or 30d
  // from the site timeseries (trailing-3h value per collector cycle,
  // hourly means past 3.5d). Zeros are the sparse store's gap markers,
  // not measurements, and are dropped. Faint: hourly means; bold:
  // trailing mean over `roll` hours (needs a third of them non-empty).
  // Renders only while visible; the page sets data-metric/data-range
  // and calls window.gwmsmonRenderSiteEff(el) on change.
  var SITE_EFF_RANGES = {
    '7d': { sec: 7 * 86400, roll: 6, title: '7 Days' },
    '30d': { sec: 30 * 86400, roll: 24, title: '30 Days' },
  };

  function renderSiteEffChart(el, series) {
    if (series) el._effSeries = series;
    var loader = el.querySelector('.chart-loading');
    if (loader) loader.remove();
    var s = el._effSeries;
    if (!s || el.offsetParent === null) return;
    var metric = el.dataset.metric === 'ProcEff' ? 'ProcEff' : 'CPUEff';
    var range = SITE_EFF_RANGES[el.dataset.range] ? el.dataset.range : '7d';
    var key = metric + '|' + range;
    if (el._effKey === key) return;
    el._effKey = key;
    if (el._effPlot) { el._effPlot.destroy(); el._effPlot = null; }
    el.innerHTML = '';

    var cfg = SITE_EFF_RANGES[range];
    var H = 3600;
    var xMax = Math.floor(Date.now() / 1000 / H) * H + H;
    var xMin = xMax - cfg.sec;
    var n = cfg.sec / H;
    var sum = new Float64Array(n), cnt = new Float64Array(n);
    var pts = s[metric] || { t: [], v: [] };
    for (var i = 0; i < pts.t.length; i++) {
      var v = pts.v[i];
      if (!v) continue;
      var k = Math.floor((pts.t[i] - xMin) / H);
      if (k < 0 || k >= n) continue;
      sum[k] += v;
      cnt[k]++;
    }
    var times = [], raw = [], roll = [];
    var rs = 0, rc = 0, any = false;
    var need = Math.ceil(cfg.roll / 3);
    for (var k = 0; k < n; k++) {
      var m = cnt[k] ? sum[k] / cnt[k] : null;
      if (m != null) { rs += m; rc++; any = true; }
      if (k >= cfg.roll) {
        var d = k - cfg.roll;
        if (cnt[d]) { rs -= sum[d] / cnt[d]; rc--; }
      }
      times.push(xMin + k * H);
      raw.push(m);
      roll.push(rc >= need ? rs / rc : null);
    }

    effLabel(el, EFF_LABELS[metric] + ' (' + cfg.title + ')', []);
    if (!any) {
      var empty = document.createElement('div');
      empty.className = 'chart-empty';
      empty.textContent = 'No ' + EFF_LABELS[metric] + ' data';
      el.appendChild(empty);
      return;
    }

    var color = EFF_COLORS[metric];
    var opts = {
      height: SIMPLE_CHART_H,
      cursor: { show: true },
      legend: { show: false },
      padding: [10, 8, 2, LEFT_PAD],
      plugins: [effTooltipPlugin(function(i) {
        return [
          [color, EFF_LABELS[metric] + ' (' + cfg.roll + 'h)', fmtPct(roll[i])],
          [color + '80', EFF_LABELS[metric] + ' (3h)', fmtPct(raw[i])],
        ];
      })],
      scales: {
        x: { min: xMin, max: xMax },
        pct: { min: 0, max: effYMax([raw]), auto: false },
      },
      axes: [
        { size: XAXIS_H, font: '10px sans-serif', values: fmtDateSplits, stroke: AXIS_STROKE },
        effPctAxis(),
      ],
      series: [
        {},
        { scale: 'pct', stroke: color + '40', width: 1, label: '3h' },
        { scale: 'pct', stroke: color, width: 2, label: cfg.roll + 'h' },
      ],
    };
    el._effPlot = mkPlot(opts, [times, raw, roll], el);
  }
  window.gwmsmonRenderSiteEff = renderSiteEffChart;

  // Priority block colors — exact old service palette
  // Visual order bottom→top: B0(red), B1(orange), ..., B7(black)
  // Warm→cool palette, colorblind-safe (no green): B0=red → B7=grey
  var BLOCK_COLORS = [
    '#d32f2f', '#e64a19', '#ef8c08', '#f9c80e',
    '#1565c0', '#0e9480', '#5e35b1', '#78909c'
  ];
  // 50% white-blended fills
  var BLOCK_FILLS = [
    '#e99797', '#f2a48c', '#f7c583', '#fce386',
    '#8ab2df', '#86c9bf', '#ae9ad8', '#bbc7cd'
  ];
  var BLOCKS = ['B0','B1','B2','B3','B4','B5','B6','B7'];
  var SPECIAL_COLOR = '#6d4c41', SPECIAL_FILL = '#b6a5a0';
  var BLOCK_LABELS = {
    B0:'\u2265130K', B1:'110\u2013130K', B2:'90\u2013110K', B3:'85\u201390K',
    B4:'80\u201385K', B5:'70\u201380K', B6:'63\u201370K', B7:'<63K'
  };

  function renderStackedChart(el, blockData, metric, label) {
    // Special jobs (Merge, Cleanup, LogCollect) apart when the data has
    // them: below B0, which then holds main jobs only
    var blocks = BLOCKS.slice(), colors = BLOCK_COLORS.slice();
    var fills = BLOCK_FILLS.slice(), labels = {};
    Object.keys(BLOCK_LABELS).forEach(function(k) { labels[k] = BLOCK_LABELS[k]; });
    if (blockData.Special) {
      blocks.unshift('Special');
      colors.unshift(SPECIAL_COLOR);
      fills.unshift(SPECIAL_FILL);
      labels.Special = 'Special jobs';
      labels.B0 = '\u2265130K main';
    }
    var interval = INTERVALS[el.dataset.interval] || INTERVALS.hourly;
    var loader = el.querySelector('.chart-loading');
    if (loader) loader.remove();

    var titleEl = document.createElement('div');
    titleEl.style.cssText = 'text-align:center;font-size:11px;font-weight:600;color:' + AXIS_LABEL_STROKE + ';padding:2px 0 0';
    titleEl.textContent = label + ' \u2014 ' + ({hourly:'3 Hours', daily:'24 Hours', weekly:'7 Days', monthly:'1 Month'}[el.dataset.interval] || '');
    el.appendChild(titleEl);

    var xMax = Math.floor(Date.now() / 1000);
    var xMin = xMax - interval;
    var xFmt = interval > 2*86400 ? fmtDateSplits : fmtTimeSplits;

    // Collect all timestamps across all blocks; remember per block the
    // most-recent sample before the window for left-edge interpolation
    var tSet = {};
    var lastBefore = {};
    blocks.forEach(function(b) {
      var s = (blockData[b] || {})[metric] || {t:[],v:[]};
      for (var i = 0; i < s.t.length; i++) {
        if (s.t[i] >= xMin) tSet[s.t[i]] = true;
        else lastBefore[b] = {t: s.t[i], v: s.v[i]};
      }
    });
    var timestamps = Object.keys(tSet).map(Number).sort(function(a,b){return a-b;});
    if (!timestamps.length) { el.style.display = 'none'; return; }
    // Extend to both edges: left point at xMin (interpolated per block
    // below), right edge repeats the last known value through xMax.
    var addLeft = timestamps[0] > xMin ? 1 : 0;
    if (addLeft) timestamps.unshift(xMin);
    if (timestamps[timestamps.length - 1] < xMax) timestamps.push(xMax);

    // Build per-block raw value arrays aligned to timestamps
    // blockArrays[0]=B0, blockArrays[7]=B7
    var blockArrays = blocks.map(function(b) {
      var s = (blockData[b] || {})[metric] || {t:[],v:[]};
      var m = {};
      for (var i = 0; i < s.t.length; i++) m[s.t[i]] = s.v[i];
      var arr = new Float64Array(timestamps.length);
      if (addLeft) {
        // Interpolate the xMin point between the last sample before
        // the window and the first in-window sample (0 if no history)
        var j = 1;
        while (j < timestamps.length && m[timestamps[j]] == null) j++;
        var p = lastBefore[b];
        if (p == null) arr[0] = 0;
        else if (j >= timestamps.length || timestamps[j] <= p.t) arr[0] = p.v;
        else arr[0] = p.v + (m[timestamps[j]] - p.v) * (xMin - p.t) /
                      (timestamps[j] - p.t);
      }
      for (var i = addLeft; i < timestamps.length; i++) {
        // For extended/missing points, repeat the last known value
        arr[i] = m[timestamps[i]] != null ? m[timestamps[i]] :
                 (i > 0 ? arr[i-1] : 0);
      }
      return arr;
    });

    var n = timestamps.length;
    var tsArr = new Float64Array(timestamps);

    // Build cumulative stack for visible blocks
    function buildBlockStack(visibleSet) {
      var cum = [];
      for (var i = 0; i < blocks.length; i++) {
        var prev = i > 0 ? cum[i - 1] : null;
        var arr = new Float64Array(n);
        var show = visibleSet ? visibleSet.has(blocks[i]) : true;
        for (var j = 0; j < n; j++) {
          arr[j] = (show ? blockArrays[i][j] : 0) + (prev ? prev[j] : 0);
        }
        cum.push(arr);
      }
      // uPlot data: series 1=outermost (total), series 8=innermost (B0)
      var d = [tsArr];
      for (var i = blocks.length - 1; i >= 0; i--) d.push(cum[i]);
      return { data: d, yMax: alignedCpusMax(arrMax(cum[blocks.length - 1])) };
    }

    var initial = buildBlockStack(null);

    var uSeries = [{}];
    for (var si = 1; si <= blocks.length; si++) {
      var bi = blocks.length - si;
      uSeries.push({
        scale: 'y',
        stroke: colors[bi],
        fill: fills[bi],
        width: 1.5,
        label: labels[blocks[bi]] || blocks[bi],
        _color: colors[bi],
        points: { show: false },
      });
    }

    // Tooltip: show per-block raw values
    function stackedTooltipPlugin() {
      var tip;
      return {
        hooks: {
          init: function(u) {
            tip = document.createElement('div');
            tip.className = 'chart-tooltip';
            u.over.appendChild(tip);
          },
          setCursor: function(u) {
            var idx = u.cursor.idx;
            if (idx == null) { tip.style.display = 'none'; return; }
            var ts = u.data[0][idx];
            var d = new Date(ts * 1000);
            var time = ('0'+d.getHours()).slice(-2) + ':' + ('0'+d.getMinutes()).slice(-2);
            var html = '<b>' + d.toLocaleDateString() + ' ' + time + '</b>';
            for (var bi = 0; bi < blocks.length; bi++) {
              var val = blockArrays[bi][idx];
              if (val > 0) {
                html += '<br><span style="color:' + colors[bi] + '">\u25CF</span> ' + (labels[blocks[bi]] || blocks[bi]) + ': ' + fmtCount(val);
              }
            }
            tip.innerHTML = html;
            tip.style.display = 'block';
            var left = u.cursor.left + 12;
            if (left + tip.offsetWidth > u.over.offsetWidth)
              left = u.cursor.left - tip.offsetWidth - 12;
            tip.style.left = left + 'px';
            tip.style.top = '4px';
          },
        }
      };
    }

    var opts = {
      height: SIMPLE_CHART_H,
      cursor: { show: true },
      legend: { show: false },
      padding: [10, 8, 2, LEFT_PAD],
      plugins: [stackedTooltipPlugin()],
      scales: {
        x: { min: xMin, max: xMax },
        y: { min: 0, max: initial.yMax, auto: false },
      },
      axes: [
        { size: XAXIS_H, font: '10px sans-serif', values: xFmt, stroke: AXIS_STROKE },
        {
          scale: 'y',
          size: 50,
          font: '10px sans-serif',
          stroke: AXIS_LABEL_STROKE,
          ticks: { size: 0 },
          splits: gridSplits,
          values: function(self, ticks) { return ticks.map(fmtCount); },
        },
      ],
      series: uSeries,
    };

    var chartWrap = document.createElement('div');
    el.appendChild(chartWrap);
    var chart = mkPlot(opts, initial.data, chartWrap, el);

    function rebuildChart(rebuilt) {
      chart.destroy();
      opts.scales.y.max = rebuilt.yMax;
      chart = mkPlot(opts, rebuilt.data, chartWrap, el);
    }

    // Click-to-isolate legend
    var legendDiv = document.createElement('div');
    legendDiv.style.cssText = 'display:flex;gap:8px;justify-content:center;padding:4px 0;font-size:11px;cursor:pointer;flex-wrap:wrap';
    var soloMode = null;

    blocks.forEach(function(block, bi) {
      // Skip blocks with no data
      var hasData = false;
      for (var j = 0; j < n; j++) { if (blockArrays[bi][j] > 0) { hasData = true; break; } }
      if (!hasData) return;

      var item = document.createElement('span');
      item.innerHTML = '<span style="color:' + colors[bi] + '">\u25CF</span> ' + (labels[block] || block);
      item.dataset.block = block;
      item.addEventListener('click', function() {
        if (soloMode === block) {
          soloMode = null;
          rebuildChart(buildBlockStack(null));
          legendDiv.querySelectorAll('span[data-block]').forEach(function(s) { s.style.opacity = '1'; });
        } else {
          soloMode = block;
          rebuildChart(buildBlockStack(new Set([block])));
          legendDiv.querySelectorAll('span[data-block]').forEach(function(s) {
            s.style.opacity = s.dataset.block === block ? '1' : '0.3';
          });
        }
      });
      legendDiv.appendChild(item);
    });
    el.style.height = 'auto';
    el.style.overflow = 'visible';
    el.appendChild(legendDiv);
  }

  // Exponential moving average: smooths noisy series
  function emaSmooth(arr, alpha) {
    var out = new Float64Array(arr.length);
    var prev = NaN;
    var last = arr.length - 1;  // no smoothed value past the last sample
    while (last >= 0 && isNaN(arr[last])) last--;
    for (var i = 0; i < arr.length; i++) {
      var v = arr[i];
      if (i > last) { out[i] = NaN; continue; }
      if (isNaN(v)) { out[i] = prev; continue; }
      if (isNaN(prev)) { prev = v; out[i] = v; continue; }
      prev = alpha * v + (1 - alpha) * prev;
      out[i] = prev;
    }
    return out;
  }

  // Site monitor chart: stacked CPUs by category (left) + % metrics (right)
  function renderSiteMonitorChart(el, series) {
    var interval = 7 * 24 * 3600;
    var loader = el.querySelector('.chart-loading');
    if (loader) loader.remove();

    var xMax = Math.floor(Date.now() / 1000);
    var xMin = xMax - interval;

    var cpusKeys = ['CpusTier0', 'CpusProd', 'CpusAna', 'CpusOther'];
    var pctKeys = ['FailureRate', 'CPUEff', 'ProcEff'];
    var allKeys = cpusKeys.concat(pctKeys);

    // A stored 0 in a rate series is the sparse store's gap marker (an
    // opening/closing 0 around a silent stretch), not a measurement.
    // Drop them so the lines start at the first real sample instead of
    // ramping up from 0, and don't dip to 0 around gaps.
    var clean = {};
    Object.keys(series).forEach(function(k) { clean[k] = series[k]; });
    pctKeys.forEach(function(k) {
      var p = series[k];
      if (!p) return;
      var t = [], v = [];
      for (var i = 0; i < p.t.length; i++) {
        if (p.v[i]) { t.push(p.t[i]); v.push(p.v[i]); }
      }
      clean[k] = { t: t, v: v };
    });

    var aligned = buildAligned(clean, allKeys, xMin);
    if (!aligned) { el.style.display = 'none'; return; }
    aligned = downsampleAligned(aligned, 3600);
    extendToEdges(aligned, xMin, xMax);

    // Stack: other(bottom) + analysis + production + tier0(top)
    // Data order: [ts, Tier0, Prod, Ana, Other, FailRate, CPUEff, ProcEff]
    var n = aligned.data[0].length;
    var tier0 = aligned.data[1];
    var prod = aligned.data[2];
    var ana = aligned.data[3];
    var other = aligned.data[4];
    var cumOther = new Float64Array(n);
    var cumAna = new Float64Array(n);
    var cumProd = new Float64Array(n);
    var cumTier0 = new Float64Array(n);
    var cpusMax = 1;
    for (var i = 0; i < n; i++) {
      if (isNaN(other[i]) && isNaN(ana[i]) && isNaN(prod[i]) &&
          isNaN(tier0[i])) {
        // edge point with no data (see extendToEdges), not a 0 stack
        cumOther[i] = cumAna[i] = cumProd[i] = cumTier0[i] = NaN;
        continue;
      }
      cumOther[i] = (other[i] || 0);
      cumAna[i] = cumOther[i] + (ana[i] || 0);
      cumProd[i] = cumAna[i] + (prod[i] || 0);
      cumTier0[i] = cumProd[i] + (tier0[i] || 0);
      if (cumTier0[i] > cpusMax) cpusMax = cumTier0[i];
    }
    // Smooth % metrics with EMA (alpha=0.15 ~ 6-point window)
    var EMA_ALPHA = 0.15;
    aligned.data[5] = emaSmooth(aligned.data[5], EMA_ALPHA); // FailureRate
    aligned.data[6] = emaSmooth(aligned.data[6], EMA_ALPHA); // CPUEff
    aligned.data[7] = emaSmooth(aligned.data[7], EMA_ALPHA); // ProcEff

    // Keep raw values for tooltip
    var rawData = [tier0, prod, ana, other];
    aligned.data[1] = cumTier0;  // tier0 on top
    aligned.data[2] = cumProd;   // production
    aligned.data[3] = cumAna;    // analysis
    aligned.data[4] = cumOther;  // other bottom

    var yMaxCpus = alignedCpusMax(cpusMax);

    var TIER0_COLOR = '#FA6400';
    var PROD_COLOR = '#5794F2';
    var ANA_COLOR = '#E0B402';
    var OTHER_COLOR = '#56A64B';
    var FAIL_COLOR = isDark ? '#FF6B6B' : '#D32F2F';
    var CPUEFF_COLOR = isDark ? '#64B5F6' : '#1976D2';
    var PROCEFF_COLOR = isDark ? '#81C784' : '#388E3C';

    // Custom tooltip that shows raw (non-cumulative) values for stacked series
    function siteMonitorTooltip() {
      var tip;
      return {
        hooks: {
          init: [function(u) {
            tip = document.createElement('div');
            tip.className = 'chart-tooltip';
            tip.style.display = 'none';
            u.over.appendChild(tip);
          }],
          setCursor: [function(u) {
            var idx = u.cursor.idx;
            if (idx == null) { tip.style.display = 'none'; return; }
            var ts = u.data[0][idx];
            var d = new Date(ts * 1000);
            var time = ('0'+d.getHours()).slice(-2)+':'+('0'+d.getMinutes()).slice(-2);
            var html = '<b>' + d.toLocaleDateString() + ' ' + time + '</b>';
            for (var i = 1; i < u.series.length; i++) {
              if (!u.series[i].show) continue;
              // Use raw value for stacked CPU series (indices 1-4), data value for others
              var v = (i >= 1 && i <= 4) ? (rawData[i-1][idx] || 0) : u.data[i][idx];
              if (v != null && !isNaN(v)) {
                var color = u.series[i]._color || u.series[i].stroke;
                if (typeof color === 'function') color = '#000';
                var sLabel = u.series[i].label;
                var formatted = (u.series[i].scale === 'pct') ? fmtRatio(v) : fmtCount(v);
                html += '<br><span style="color:'+color+'">\u25CF</span> '+sLabel+': '+formatted;
              }
            }
            tip.innerHTML = html;
            tip.style.display = 'block';
            var left = u.cursor.left + 12;
            if (left + tip.offsetWidth > u.over.offsetWidth) left = u.cursor.left - tip.offsetWidth - 12;
            tip.style.left = left + 'px';
            tip.style.top = (u.cursor.top - 10) + 'px';
          }]
        }
      };
    }

    var opts = {
      height: SIMPLE_CHART_H,
      cursor: { show: true },
      legend: { show: false },
      padding: [10, 8, 2, LEFT_PAD],
      plugins: [siteMonitorTooltip()],
      scales: {
        x: { min: xMin, max: xMax },
        cpus: { min: 0, max: yMaxCpus, auto: false },
        pct: { min: 0, max: 100, auto: false },
      },
      axes: [
        { size: XAXIS_H, font: '10px sans-serif', values: fmtDateSplits, stroke: AXIS_STROKE },
        {
          scale: 'cpus',
          size: 50,
          font: '10px sans-serif',
          stroke: AXIS_LABEL_STROKE,
          ticks: { size: 0 },
          splits: gridSplits,
          values: function(self, ticks) { return ticks.map(fmtCount); },
        },
        {
          scale: 'pct',
          side: 1,
          size: 40,
          font: '10px sans-serif',
          stroke: AXIS_LABEL_STROKE,
          ticks: { size: 0 },
          splits: function() { return [0, 25, 50, 75, 100]; },
          values: function(self, ticks) { return ticks.map(function(v) { return v + '%'; }); },
          grid: { show: false },
        },
      ],
      series: [
        {},
        { scale: 'cpus', stroke: TIER0_COLOR, fill: '#FDB280', width: 1.5, label: 'Tier0', _color: TIER0_COLOR, points: {show:false} },
        { scale: 'cpus', stroke: PROD_COLOR, fill: '#ABCAF9', width: 1.5, label: 'Production', _color: PROD_COLOR, points: {show:false} },
        { scale: 'cpus', stroke: ANA_COLOR, fill: '#F0DA81', width: 1.5, label: 'Analysis', _color: ANA_COLOR, points: {show:false} },
        { scale: 'cpus', stroke: OTHER_COLOR, fill: '#ABD3A5', width: 1.5, label: 'Other', _color: OTHER_COLOR, points: {show:false} },
        { scale: 'pct', stroke: FAIL_COLOR, width: 1.5, label: 'Failure %', _color: FAIL_COLOR, points: {show:false} },
        { scale: 'pct', stroke: CPUEFF_COLOR, width: 1.5, label: 'CPU Eff %', _color: CPUEFF_COLOR, points: {show:false} },
        { scale: 'pct', stroke: PROCEFF_COLOR, width: 1.5, label: 'Proc Eff %', _color: PROCEFF_COLOR, points: {show:false} },
      ],
    };

    mkPlot(opts, aligned.data, el);
  }

  // Fairshare stacked chart: accounting group CPU usage over 7 days
  var FAIRSHARE_CATS = ['highprio', 'tier0', 'production', 'analysis', 'other'];
  var FAIRSHARE_COLORS = {
    highprio: '#111111',
    tier0: '#FA6400',
    production: '#5794F2',
    analysis: '#E0B402',
    other: '#56A64B',
  };
  var FAIRSHARE_FILLS = {
    highprio: '#888888',
    tier0: '#FDB280',
    production: '#ABCAF9',
    analysis: '#F0DA81',
    other: '#ABD3A5',
  };
  var FAIRSHARE_LABELS = {
    highprio: 'High Priority',
    tier0: 'Tier-0',
    production: 'Production',
    analysis: 'Analysis',
    other: 'Other',
  };

  function renderFairshareChart(el, data) {
    var loader = el.querySelector('.chart-loading');
    if (loader) loader.remove();

    var label = document.createElement('div');
    label.style.cssText = 'text-align:center;font-size:11px;font-weight:600;color:' + AXIS_LABEL_STROKE + ';padding:2px 0 0';
    label.textContent = '7 Days — CPUs by Accounting Group';
    el.appendChild(label);

    var interval = 7 * 86400;
    var xMax = Math.floor(Date.now() / 1000);
    var xMin = xMax - interval;

    // Build aligned from all categories using CpusInUse
    var series = {};
    FAIRSHARE_CATS.forEach(function(cat) {
      if (data[cat] && data[cat].CpusInUse) {
        series[cat] = data[cat].CpusInUse;
      }
    });
    var keys = FAIRSHARE_CATS.filter(function(c) { return series[c]; });
    if (!keys.length) { el.style.display = 'none'; return; }

    var aligned = buildAligned(series, keys, xMin);
    if (!aligned) { el.style.display = 'none'; return; }
    aligned = downsampleAligned(aligned, 3600);
    extendToEdges(aligned, xMin, xMax);

    var n = aligned.data[0].length;
    var rawArrays = {};
    keys.forEach(function(k, i) { rawArrays[k] = aligned.data[i + 1]; });

    var stackOrder = ['other', 'analysis', 'production', 'tier0', 'highprio'];
    // seriesOrder: reverse of stackOrder (top first) — matches uPlot data index
    var seriesOrder = stackOrder.slice().reverse();

    // Recompute cumulative stack and uPlot data for given visible set
    function buildStack(visibleSet) {
      var cum = {};
      var prev = null;
      var maxV = 1;
      // Edge points where no category has data stay empty (see
      // extendToEdges) instead of stacking to 0.
      var empty = new Uint8Array(n);
      for (var i = 0; i < n; i++) {
        empty[i] = stackOrder.every(function(cat) {
          return !rawArrays[cat] || isNaN(rawArrays[cat][i]);
        }) ? 1 : 0;
      }
      stackOrder.forEach(function(cat) {
        var arr = rawArrays[cat];
        var c = new Float64Array(n);
        var show = visibleSet ? visibleSet.has(cat) : true;
        for (var i = 0; i < n; i++) {
          if (empty[i]) { c[i] = NaN; continue; }
          c[i] = (prev ? prev[i] : 0) + (show && arr ? (arr[i] || 0) : 0);
          if (c[i] > maxV) maxV = c[i];
        }
        cum[cat] = c;
        prev = c;
      });
      var d = [aligned.data[0]];
      seriesOrder.forEach(function(cat) { d.push(cum[cat]); });
      return { data: d, yMax: alignedCpusMax(maxV) };
    }

    var initial = buildStack(null);

    // uPlot series definitions
    var uSeries = [{}];
    seriesOrder.forEach(function(cat) {
      var color = FAIRSHARE_COLORS[cat] || '#888';
      var fillColor = FAIRSHARE_FILLS[cat] || color + '80';
      uSeries.push({
        scale: 'y',
        stroke: color,
        fill: fillColor,
        width: 1.5,
        label: FAIRSHARE_LABELS[cat] || cat,
        _color: color,
        _cat: cat,
        points: { show: false },
      });
    });

    // Tooltip: show raw (non-cumulative) values
    function fairshareTooltip() {
      var tip;
      return {
        hooks: {
          init: function(u) {
            tip = document.createElement('div');
            tip.className = 'chart-tooltip';
            u.over.appendChild(tip);
          },
          setCursor: function(u) {
            var idx = u.cursor.idx;
            if (idx == null) { tip.style.display = 'none'; return; }
            var ts = u.data[0][idx];
            var d = new Date(ts * 1000);
            var time = ('0'+d.getHours()).slice(-2) + ':' + ('0'+d.getMinutes()).slice(-2);
            var html = '<b>' + d.toLocaleDateString() + ' ' + time + '</b>';
            for (var si = 1; si < u.series.length; si++) {
              if (!u.series[si].show) continue;
              var cumVal = u.data[si][idx];
              var nextVal = (si + 1 < u.data.length) ? u.data[si + 1][idx] : 0;
              var raw = cumVal - nextVal;
              if (isNaN(raw)) raw = 0;
              var color = u.series[si]._color || u.series[si].stroke;
              if (typeof color === 'function') color = color(u, si);
              html += '<br><span style="color:' + color + '">\u25CF</span> ' + u.series[si].label + ': ' + fmtCount(raw);
            }
            tip.innerHTML = html;
            tip.style.display = 'block';
            var left = u.cursor.left + 12;
            if (left + tip.offsetWidth > u.over.offsetWidth)
              left = u.cursor.left - tip.offsetWidth - 12;
            tip.style.left = left + 'px';
            tip.style.top = '4px';
          },
        }
      };
    }

    var opts = {
      height: SIMPLE_CHART_H,
      cursor: { show: true },
      legend: { show: false },
      padding: [10, 8, 2, LEFT_PAD],
      plugins: [fairshareTooltip()],
      scales: {
        x: { min: xMin, max: xMax },
        y: { min: 0, max: initial.yMax, auto: false },
      },
      axes: [
        { size: XAXIS_H, font: '10px sans-serif', values: fmtDateSplits, stroke: AXIS_STROKE },
        {
          scale: 'y',
          size: 50,
          font: '10px sans-serif',
          stroke: AXIS_LABEL_STROKE,
          ticks: { size: 0 },
          splits: gridSplits,
          values: function(self, ticks) { return ticks.map(fmtCount); },
        },
      ],
      series: uSeries,
    };

    // Chart container for destroy/recreate
    var chartWrap = document.createElement('div');
    el.appendChild(chartWrap);
    var chart = mkPlot(opts, initial.data, chartWrap, el);

    function rebuildChart(rebuilt) {
      chart.destroy();
      opts.scales.y.max = rebuilt.yMax;
      chart = mkPlot(opts, rebuilt.data, chartWrap, el);
    }

    // Click-to-isolate legend
    var legendDiv = document.createElement('div');
    legendDiv.style.cssText = 'display:flex;gap:12px;justify-content:center;padding:4px 0;font-size:11px;cursor:pointer';
    var soloMode = null;

    seriesOrder.forEach(function(cat) {
      var item = document.createElement('span');
      var color = FAIRSHARE_COLORS[cat] || '#888';
      item.innerHTML = '<span style="color:' + color + '">\u25CF</span> ' + (FAIRSHARE_LABELS[cat] || cat);
      item.dataset.cat = cat;
      item.style.opacity = '1';
      item.addEventListener('click', function() {
        if (soloMode === cat) {
          soloMode = null;
          rebuildChart(buildStack(null));
          legendDiv.querySelectorAll('span[data-cat]').forEach(function(s) { s.style.opacity = '1'; });
        } else {
          soloMode = cat;
          rebuildChart(buildStack(new Set([cat])));
          legendDiv.querySelectorAll('span[data-cat]').forEach(function(s) {
            s.style.opacity = s.dataset.cat === cat ? '1' : '0.3';
          });
        }
      });
      legendDiv.appendChild(item);
    });
    el.style.height = 'auto';
    el.style.overflow = 'visible';
    el.appendChild(legendDiv);
  }

  function renderCharts() {
    var charts = document.querySelectorAll('.chart');
    if (!charts.length) return;

    // Separate chart types
    var simpleCharts = [];
    var dualCharts = [];
    var histogramCharts = [];
    var stackedCharts = [];
    charts.forEach(function(el) {
      el.innerHTML = '<div class="chart-loading">Loading...</div>';
      if (el.dataset.chartType === 'simple') {
        simpleCharts.push(el);
      } else if (el.dataset.chartType === 'histogram' ||
                 el.dataset.chartType === 'efficiency') {
        histogramCharts.push(el);
      } else if (el.dataset.chartType === 'site-eff') {
        simpleCharts.push(el); // fetched with the site-monitor data
      } else if (el.dataset.chartType === 'stacked') {
        stackedCharts.push(el);
      } else if (el.dataset.chartType === 'site-monitor') {
        simpleCharts.push(el); // group for fetching, render differently
      } else if (el.dataset.chartType === 'status-metric') {
        // handled separately — uses rawData
      } else if (el.dataset.chartType === 'fairshare-stacked') {
        // handled separately — uses rawData
      } else {
        dualCharts.push(el);
      }
    });

    // Group by data-src for single fetch
    var groups = {};
    charts.forEach(function(el) {
      var src = el.dataset.src;
      if (!groups[src]) groups[src] = [];
      groups[src].push(el);
    });

    // Fetch all data, then render
    var pending = Object.keys(groups).length;
    var allData = {};
    var rawData = {};

    Object.keys(groups).forEach(function(src) {
      fetch(src)
        .then(function(r) { return r.ok ? r.json() : null; })
        .then(function(data) {
          if (!data) return;
          if (data.series) {
            allData[src] = data.series;
          } else {
            rawData[src] = data;
          }
        })
        .catch(function() {})
        .finally(function() {
          pending--;
          if (pending === 0) {
            // Compute shared scales for dual-panel charts
            var pageMaxRatio = 0;
            var sharedCpusYMax = {};
            var dualFrom = shownFrom(dualCharts);
            if (dualCharts.length) {
              Object.keys(allData).forEach(function(s) {
                var hasDual = groups[s].some(function(el) {
                  return !el.dataset.chartType;
                });
                if (!hasDual) return;
                var mr = globalMaxRatio(allData[s], dualFrom);
                if (mr > pageMaxRatio) pageMaxRatio = mr;
              });
              PANELS.forEach(function(panel) {
                var maxV = 0;
                Object.keys(allData).forEach(function(s) {
                  var hasDual = groups[s].some(function(el) {
                    return !el.dataset.chartType;
                  });
                  if (!hasDual) return;
                  var _cp = allData[s][panel.cpusKey] || {t:[],v:[]};
                  for (var _i = 0; _i < _cp.v.length; _i++) {
                    if (_cp.t[_i] >= dualFrom && _cp.v[_i] > maxV) maxV = _cp.v[_i];
                  }
                });
                sharedCpusYMax[panel.cpusKey] = alignedCpusMax(maxV);
              });
            }
            var sharedRatioYMax = alignedRatioMax(pageMaxRatio);

            // Compute shared y-max for simple charts
            var simpleMaxV = 0;
            var simpleFrom = shownFrom(simpleCharts);
            if (simpleCharts.length) {
              Object.keys(allData).forEach(function(s) {
                var hasSimple = groups[s].some(function(el) {
                  return el.dataset.chartType === 'simple';
                });
                if (!hasSimple) return;
                var series = allData[s];
                Object.keys(series).forEach(function(k) {
                  var _sp = series[k] || {t:[],v:[]};
                  for (var _i = 0; _i < _sp.v.length; _i++) {
                    if (_sp.t[_i] >= simpleFrom && _sp.v[_i] > simpleMaxV) simpleMaxV = _sp.v[_i];
                  }
                });
              });
            }
            var sharedSimpleYMax = alignedCpusMax(simpleMaxV);

            // Render all charts
            Object.keys(groups).forEach(function(s) {
              groups[s].forEach(function(el) {
                if (el.dataset.chartType === 'histogram') {
                  if (rawData[s]) renderHistogramChart(el, rawData[s]);
                } else if (el.dataset.chartType === 'efficiency') {
                  if (rawData[s]) renderEfficiencyChart(el, rawData[s]);
                } else if (el.dataset.chartType === 'site-monitor' ||
                           el.dataset.chartType === 'site-eff') {
                  var siteData = rawData[s] && el.dataset.entity ? rawData[s][el.dataset.entity] : allData[s];
                  if (siteData && el.dataset.chartType === 'site-eff') renderSiteEffChart(el, siteData);
                  else if (siteData) renderSiteMonitorChart(el, siteData);
                } else if (el.dataset.chartType === 'simple') {
                  if (allData[s]) renderSimpleChart(el, allData[s], sharedSimpleYMax);
                } else if (el.dataset.chartType === 'stacked') {
                  if (rawData[s]) renderStackedChart(el, rawData[s], el.dataset.stackedMetric, el.dataset.stackedLabel || '');
                } else if (el.dataset.chartType === 'status-metric') {
                  if (rawData[s]) renderStatusMetricChart(el, rawData[s]);
                } else if (el.dataset.chartType === 'fairshare-stacked') {
                  if (rawData[s]) renderFairshareChart(el, rawData[s]);
                } else {
                  if (allData[s]) renderChartWithSharedScale(el, allData[s], sharedRatioYMax, sharedCpusYMax);
                }
              });
            });
            // Hide charts that got no data
            charts.forEach(function(el) {
              if (el.querySelector('.chart-loading')) el.style.display = 'none';
            });
          }
        });
    });
  }

  function renderChartWithSharedScale(el, series, sharedRatioYMax, sharedCpusYMax) {
    var interval = INTERVALS[el.dataset.interval] || INTERVALS.hourly;

    var loader = el.querySelector('.chart-loading');
    if (loader) loader.remove();

    var label = document.createElement('div');
    label.style.cssText = 'text-align:center;font-size:11px;font-weight:600;color:' + AXIS_LABEL_STROKE + ';padding:2px 0 0';
    label.textContent = {hourly:'3 Hours', daily:'24 Hours', weekly:'7 Days', monthly:'1 Month'}[el.dataset.interval] || el.dataset.interval;
    el.appendChild(label);

    // Fixed x-range: right edge = now, left edge = now - interval
    var xMax = Math.floor(Date.now() / 1000);
    var xMin = xMax - interval;
    var xFmt = interval > 2*86400 ? fmtDateSplits : fmtTimeSplits;

    PANELS.forEach(function(panel, panelIdx) {
      var isBottom = (panelIdx === PANELS.length - 1);

      // Gap between top and bottom panels
      if (panelIdx > 0) {
        var spacer = document.createElement('div');
        spacer.style.height = GAP_H + 'px';
        el.appendChild(spacer);
      }

      var keys = [panel.cpusKey, panel.jobsKey];
      var aligned = buildAligned(series, keys, xMin);
      if (!aligned) { el.style.display = 'none'; return; }
      if (interval >= 24*3600 && interval < 7*86400) {
        densifyZeros(aligned, 1800, xMin, xMax);
        aligned = downsampleAligned(aligned, 1800);
      }
      extendToEdges(aligned, xMin, xMax);

      var timestamps = aligned.data[0];
      var cpusArr = aligned.data[1];
      var jobsArr = aligned.data[2];
      var ratioArr = computeRatio(cpusArr, jobsArr);
      if (interval >= 7*86400) ratioArr = emaSmooth(ratioArr, 0.15);

      var cpusYMax = sharedCpusYMax[panel.cpusKey];

      var opts = {
        height: isBottom ? PANEL_BOT_H : PANEL_TOP_H,
        cursor: { show: true },
        legend: { show: false },
        padding: [10, 4, isBottom ? 2 : 0, LEFT_PAD],
        plugins: [tooltipPlugin(), rightLabelPlugin('cores/job', RATIO_COLOR)],
        scales: {
          x: { min: xMin, max: xMax },
          cpus: { min: 0, max: cpusYMax, auto: false },
          ratio: { min: 0, max: sharedRatioYMax, auto: false },
        },
        axes: [
          isBottom
            ? { size: XAXIS_H, font: '10px sans-serif', values: xFmt, stroke: AXIS_STROKE }
            : { size: 2, values: function() { return []; }, ticks: { show: false } },
          {
            scale: 'cpus',
            size: 50,
            font: '10px sans-serif',
            stroke: CPUS_COLOR,
            ticks: { size: 0 },
            splits: gridSplits,
            values: function(self, ticks) { return ticks.map(fmtCount); },
            label: panel.label,
            labelSize: 14,
            labelFont: '10px sans-serif',
            labelGap: 4,
          },
          {
            scale: 'ratio',
            side: 1,
            size: RIGHT_AXIS_SIZE,
            font: '10px sans-serif',
            stroke: RATIO_COLOR,
            ticks: { size: 0 },
            splits: gridSplits,
            values: function(self, ticks) { return ticks.map(function(v) { return v == null ? '' : String(Math.round(v)); }); },
            grid: { show: false },
          },
        ],
        series: [
          {},
          {
            scale: 'cpus',
            stroke: CPUS_COLOR,
            width: 2,
            label: panel.cpusKey,
            points: { show: false },
          },
          {
            scale: 'ratio',
            stroke: RATIO_COLOR,
            width: 1.5,
            dash: [6, 3],
            label: 'cores/job',
            points: { show: false },
          },
        ],
      };

      mkPlot(opts, [timestamps, cpusArr, ratioArr], el);
    });
  }

  renderCharts();
})();

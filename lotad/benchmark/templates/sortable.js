// Shared by the self-contained explorer, detailed metrics and case-review pages.
(() => {
  const states = new WeakMap();
  const collator = new Intl.Collator(undefined, {numeric: true, sensitivity: 'base'});
  const style = document.createElement('style');
  style.textContent = `
    th button.table-sort{display:inline-flex;align-items:baseline;gap:6px;margin:0;
      padding:2px 0;border:0;background:none;border-radius:2px;color:inherit;
      font:inherit;text-transform:inherit;letter-spacing:inherit;text-align:inherit;cursor:pointer}
    th button.table-sort:hover{color:var(--blue,#1262b4)}
    th button.table-sort:focus-visible{outline:2px solid var(--blue,#1262b4);outline-offset:3px}
    .sort-arrow{white-space:nowrap;opacity:.6}
    th[aria-sort]:not([aria-sort="none"]) .sort-arrow{opacity:1;color:var(--blue,#1262b4)}
  `;
  document.head.append(style);

  function value(cell) {
    if (!cell) return null;
    if (cell.hasAttribute('data-sort-value')) return JSON.parse(cell.dataset.sortValue);
    const text = cell.textContent.trim();
    if (!text || text === '—') return null;
    return /^-?\d+(\.\d+)?$/.test(text) ? Number(text) : text;
  }
  function compare(a, b, direction) {
    // Unknown values stay last in either direction; don't turn missing usage into zero.
    if (a == null || b == null) return a == null ? (b == null ? 0 : 1) : -1;
    const aNumber = typeof a === 'number' || typeof a === 'boolean';
    const bNumber = typeof b === 'number' || typeof b === 'boolean';
    const text = v => typeof v === 'object' ? JSON.stringify(v) : String(v);
    const result = aNumber && bNumber ? Number(a) - Number(b)
      : aNumber !== bNumber ? (aNumber ? -1 : 1) : collator.compare(text(a), text(b));
    return direction === 'ascending' ? result : -result;
  }
  function apply(table, state) {
    const headers = table.tHead.rows[0].cells;
    Array.from(headers).forEach((th, column) => {
      const active = state.column === column;
      const button = th.querySelector('.table-sort');
      th.setAttribute('aria-sort', active ? state.direction : 'none');
      button.querySelector('.sort-arrow').textContent = active
        ? state.direction === 'ascending' ? '↑' : '↓' : '↕';
      const next = active && state.clicked === column && state.direction === 'descending'
        ? 'ascending' : 'descending';
      button.setAttribute('aria-label', `${button.dataset.label}: sort ${next}`);
      button.title = `Sort ${next}`;
    });
    for (const body of table.tBodies) {
      const rows = Array.from(body.rows);
      for (const row of rows) if (!state.order.has(row)) state.order.set(row, state.next++);
      if (state.column == null) continue;
      rows.sort((a, b) => compare(value(a.cells[state.column]), value(b.cells[state.column]), state.direction)
        || state.order.get(a) - state.order.get(b));
      body.append(...rows);
    }
  }
  function refresh(root = document) {
    const tables = root.matches?.('table') ? [root] : root.querySelectorAll('table');
    for (const table of tables) {
      if (!table.tHead?.rows.length) continue;
      if (!states.has(table)) states.set(table, {
        column: table.hasAttribute('data-sort-column') ? Number(table.dataset.sortColumn) : null,
        direction: table.dataset.sortDirection || 'descending', clicked: null,
        order: new WeakMap(), next: 0,
      });
      const state = states.get(table);
      Array.from(table.tHead.rows[0].cells).forEach((th, column) => {
        if (th.querySelector('.table-sort')) return;
        // Preserve the separate Inspect button in each configuration header.
        const labelNodes = Array.from(th.childNodes).filter(n => !(n.nodeType === Node.ELEMENT_NODE
          && n.matches('button, a, input, select')));
        const label = labelNodes.map(n => n.textContent).join(' ').trim();
        labelNodes.forEach(n => n.remove());
        const button = document.createElement('button');
        button.type = 'button'; button.className = 'table-sort'; button.dataset.label = label;
        const text = document.createElement('span'); text.textContent = label;
        const arrow = document.createElement('span'); arrow.className = 'sort-arrow';
        arrow.setAttribute('aria-hidden', 'true'); button.append(text, arrow); th.prepend(button);
        button.addEventListener('click', () => {
          state.direction = state.column === column && state.clicked === column
            && state.direction === 'descending' ? 'ascending' : 'descending';
          state.column = column; state.clicked = column; apply(table, state);
        });
      });
      apply(table, state);
    }
  }
  window.LotadTableSort = {refresh};
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', () => refresh());
  else refresh();
})();

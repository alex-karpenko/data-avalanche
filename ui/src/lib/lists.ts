// A list's rows as links (Admin_Console §4): a click anywhere on a row opens its object's page;
// ↑ and ↓ move between rows, Enter opens one. Each row's link is its `a.open`.

/**
 * The attachment that makes a table's rows act as links: `{@attach rowsNav((to) => router.go(to))}`.
 * A click on a row's own link, button, field or label is left to it.
 */
export function rowsNav(go: (to: string) => void): (table: HTMLTableElement) => () => void {
  return (table) => {
    const link = (tr: Element | null | undefined) => tr?.querySelector<HTMLAnchorElement>('a.open') ?? null;
    const click = (e: MouseEvent) => {
      const t = e.target as Element;
      if (t.closest('a, button, input, label, select, textarea') !== null) return;
      const a = link(t.closest('tbody tr'));
      if (a !== null) go(a.pathname + a.search);
    };
    const keys = (e: KeyboardEvent) => {
      if (e.key !== 'ArrowDown' && e.key !== 'ArrowUp') return;
      const tr = (document.activeElement as Element | null)?.closest('tbody tr');
      const next =
        tr === null || tr === undefined
          ? table.querySelector('tbody tr')
          : e.key === 'ArrowDown'
            ? tr.nextElementSibling
            : tr.previousElementSibling;
      const a = link(next);
      if (a === null) return;
      e.preventDefault();
      a.focus();
    };
    table.addEventListener('click', click);
    table.addEventListener('keydown', keys);
    return () => {
      table.removeEventListener('click', click);
      table.removeEventListener('keydown', keys);
    };
  };
}

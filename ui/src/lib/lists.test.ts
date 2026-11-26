import { describe, expect, it } from 'vitest';
import { rowsNav } from './lists';

/** A list of `ids`, each row's link its first cell's, a button in its last. */
function list(ids: string[]): HTMLTableElement {
  const table = document.createElement('table');
  table.innerHTML = `<tbody>${ids
    .map((id) => `<tr><td><a class="open" href="/ui/tables/${id}">${id}</a></td><td>text</td><td><button type="button">act</button></td></tr>`)
    .join('')}</tbody>`;
  document.body.replaceChildren(table);
  return table;
}

describe("a list's rows", () => {
  it('open from a click anywhere on them but their links, buttons and fields', () => {
    const table = list(['orders-pg/public.orders', 'crm-pg/crm.contacts']);
    const went: string[] = [];
    const stop = rowsNav((to) => went.push(to))(table);
    (table.querySelectorAll('tbody tr')[1].querySelector('td:nth-child(2)') as HTMLElement).click();
    (table.querySelector('button') as HTMLButtonElement).click();
    expect(went).toEqual(['/ui/tables/crm-pg/crm.contacts']);
    stop();
    (table.querySelector('td:nth-child(2)') as HTMLElement).click();
    expect(went).toHaveLength(1);
  });

  it('move with ↑ and ↓, from the first row when none has the focus', () => {
    const table = list(['a', 'b', 'c']);
    rowsNav(() => {})(table);
    const links = table.querySelectorAll<HTMLAnchorElement>('a.open');
    table.dispatchEvent(new KeyboardEvent('keydown', { key: 'ArrowDown', bubbles: true }));
    expect(document.activeElement).toBe(links[0]);
    links[0].dispatchEvent(new KeyboardEvent('keydown', { key: 'ArrowDown', bubbles: true }));
    links[1].dispatchEvent(new KeyboardEvent('keydown', { key: 'ArrowDown', bubbles: true }));
    expect(document.activeElement).toBe(links[2]);
    links[2].dispatchEvent(new KeyboardEvent('keydown', { key: 'ArrowDown', bubbles: true }));
    expect(document.activeElement).toBe(links[2]);
    links[2].dispatchEvent(new KeyboardEvent('keydown', { key: 'ArrowUp', bubbles: true }));
    expect(document.activeElement).toBe(links[1]);
  });
});

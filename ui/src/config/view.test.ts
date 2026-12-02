import { describe, expect, it } from 'vitest';
import { stamp } from '../lib/format';
import { facts, NOW } from '../model/fixtures';
import { diff4142, generations } from './fixtures';
import { diffTitle, generationLines, nodeRows, pair, pick, sections, tabOf } from './view';

const HOUR = 3_600_000;
const q = (s = '') => new URLSearchParams(s);

describe('the Config section', () => {
  it('has four tabs at their own addresses, and no others', () => {
    expect([[], ['generations'], ['nodes'], ['validate']].map(tabOf)).toEqual(['running', 'generations', 'nodes', 'validate']);
    expect([['running'], ['generations', '42'], ['other']].map(tabOf)).toEqual([null, null, null]);
  });

  it('compares the two newest by default, or the two the address names, older first', () => {
    expect(pair(q(), generations())).toEqual({ from: 41, to: 42 });
    expect(pair(q('from=42&to=39'), generations())).toEqual({ from: 39, to: 42 });
    expect(pair(q('to=40'), generations())).toEqual({ from: 39, to: 40 });
    expect(pair(q('to=39'), generations())).toBeNull();
    expect(pair(q('from=x&to=-1'), generations())).toEqual({ from: 41, to: 42 });
    // A click compares one with the one before it; a shift-click keeps the other end.
    expect(pick({ from: 41, to: 42 }, 40, false, generations())).toBe('/ui/config/generations?from=39&to=40');
    expect(pick({ from: 41, to: 42 }, 39, true, generations())).toBe('/ui/config/generations?from=39&to=42');
    expect(pick({ from: 39, to: 40 }, 42, true, generations())).toBe('/ui/config/generations?from=40&to=42');
    expect(pick(null, 39, false, generations())).toBe('/ui/config/generations?to=39');
  });

  it('writes each generation with when, who and why, and the file it came from', () => {
    const [g42, g41, g40, g39] = generations();
    expect(generationLines(g42, NOW)).toEqual({
      title: `42 · ${stamp(NOW - 4 * HOUR, NOW)} · Oleksii`,
      from: "from n1's file · 2 pipelines changed · 1 restart pending",
    });
    expect(generationLines(g41, NOW).from).toBe("from n2's file · crm-pg added");
    expect(generationLines(g40, NOW).title).toMatch(/ · Oleksii "rotate PG password"$/);
    expect(generationLines(g39, NOW)).toEqual({ title: `39 · ${stamp(Date.parse(g39.at!), NOW)} · bootstrap`, from: "from n1's file" });
    expect(generationLines({ generation: 7, hash: null, current: false }, NOW)).toEqual({ title: '7', from: 'nothing recorded of it' });
    // A bootstrap as the server sends it: no one asked, no note.
    const bootstrap = { ...g39, by: null, note: null };
    expect(generationLines(bootstrap, NOW)).toEqual(generationLines(g39, NOW));
  });

  it('lists a diff a section a pipeline, each change with what a reload of it did', () => {
    const to = generations()[0];
    const s = sections(diff4142(), to, facts().config, NOW);
    expect(s.map((x) => x.title)).toEqual(['globals', 'pipelines.billing-my', 'pipelines.orders-pg']);
    const when = stamp(NOW - 4 * HOUR, NOW);
    expect(s.flatMap((x) => x.rows.map((r) => [r.path, r.before, r.after, r.did.label, r.did.tone]))).toEqual([
      ['api.address', '0.0.0.0:8080', '0.0.0.0:9090', 'restart pending on n2', 'red'],
      ['source.password', '•••••• blake3:3f9a', '•••••• blake3:b71c', `restarted the pipeline ${when}`, 'orange'],
      ['sink.flush.seconds', null, '30', 'applied in place', 'green'],
      ['tables.include[1]', null, 'public.refunds_archive', `restarted the pipeline: its tables changed ${when}`, 'orange'],
    ]);
    expect(diffTitle(diff4142())).toBe('41 → 42 · 4 changes · highest class: node restart');
    // An older generation's restart-only change: taken at each node's next start then.
    const older = sections(diff4142(), generations()[1], facts().config, NOW);
    expect(older[0].rows[0].did).toEqual({ label: "taken at each node's next start", tone: 'orange' });
    // A pipeline added or removed is said once.
    const added = { from: 40, to: 41, pipelines: { added: ['crm-pg'], removed: [] }, changes: [] };
    expect(sections(added, generations()[1], null, NOW)).toEqual([
      { title: 'pipelines.crm-pg', whole: { label: 'added: started', tone: 'green' }, rows: [] },
    ]);
    expect(diffTitle(added)).toBe('40 → 41 · 1 change · highest class: pipeline start or stop');
  });

  it("says which generation each node runs, whether its file is the cluster's, and what waits for its restart", () => {
    const c = facts().config!;
    expect(nodeRows({ ...c, nodes: [...c.nodes, { node: 'n4', generation: null, file: 'unknown', restart_pending: null, error: 'n4 gossips no API address' }] })).toEqual([
      { node: 'n1', runs: '42', behind: false, file: { text: 'same as 42', tone: 'green', check: null }, pending: '—' },
      { node: 'n2', runs: '42', behind: false, file: { text: 'same as 42', tone: 'green', check: null }, pending: 'globals.api.address' },
      { node: 'n3', runs: '41', behind: true, file: { text: 'differs from 42', tone: 'orange', check: '/ui/config/validate?node=n3' }, pending: '—' },
      { node: 'n4', runs: 'unknown', behind: false, file: { text: 'unknown: it gossips no file', tone: 'grey', check: null }, pending: 'n4 gossips no API address' },
    ]);
  });
});

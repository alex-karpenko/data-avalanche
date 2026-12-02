// The Config section's view (Admin_Console §4; mockup 10): its tabs, the generations compared and
// how a click picks them, each change of a diff with what a reload of it did, and each node's
// generation and file. The console never edits config: it shows it, and checks and reloads a
// node's own file.

import { stamp } from '../lib/format';
import { at } from '../model/facts';
import type { ChangeClass, ConfigDiff, ConfigNodes, Generation } from '../model/types';

export const TABS = [
  { id: 'running', label: 'Running config', path: '/ui/config' },
  { id: 'generations', label: 'Generations', path: '/ui/config/generations' },
  { id: 'nodes', label: 'Nodes', path: '/ui/config/nodes' },
  { id: 'validate', label: 'Validate & reload', path: '/ui/config/validate' },
] as const;
export type Tab = (typeof TABS)[number]['id'];

/** The tab `rest` (the names after `/ui/config`) names; `null` for none of them. */
export function tabOf(rest: string[]): Tab | null {
  if (rest.length === 0) return 'running';
  if (rest.length > 1) return null;
  return TABS.find((t) => t.id === rest[0] && t.id !== 'running')?.id ?? null;
}

/** The generations compared: `from` before `to`, as the address names them or the newest two. */
export function pair(q: URLSearchParams, gens: Generation[]): { from: number; to: number } | null {
  const n = (k: string) => {
    const v = Number(q.get(k));
    return Number.isInteger(v) && v > 0 ? v : null;
  };
  const to = n('to') ?? gens.find((g) => g.current)?.generation ?? gens[0]?.generation ?? null;
  if (to === null) return null;
  const from = n('from') ?? gens.find((g) => g.generation < to)?.generation ?? null;
  if (from === null || from === to) return null;
  return from < to ? { from, to } : { from: to, to: from };
}

/** The address after a click on generation `n`: compared with the one before it; a shift-click keeps `to`. */
export function pick(shown: { from: number; to: number } | null, n: number, shift: boolean, gens: Generation[]): string {
  if (shift && shown !== null && n !== shown.to) {
    const [from, to] = n < shown.to ? [n, shown.to] : [shown.to, n];
    return `/ui/config/generations?from=${from}&to=${to}`;
  }
  const before = gens.find((g) => g.generation < n)?.generation;
  return before === undefined ? `/ui/config/generations?to=${n}` : `/ui/config/generations?from=${before}&to=${n}`;
}

/** A generation as the list writes it: `42 · today 10:02 · Oleksii "rotate PG password"`, then where from. */
export function generationLines(g: Generation, now: number): { title: string; from: string } {
  const when = at(g.at);
  const title = [
    String(g.generation),
    when === null ? null : stamp(when, now),
    g.by == null ? (g.summary === 'bootstrap' ? 'bootstrap' : null) : g.by.name,
  ]
    .filter((p) => p !== null)
    .join(' · ');
  const from = [g.node === undefined ? null : `from ${g.node}'s file`, g.summary === 'bootstrap' ? null : (g.summary ?? null)]
    .filter((p) => p !== null)
    .join(' · ');
  return { title: g.note == null ? title : `${title} "${g.note}"`, from: from === '' ? 'nothing recorded of it' : from };
}

export type Tone = 'green' | 'orange' | 'red' | 'grey';

/** One line of a diff: the path within its section, the value before and after, and what it did. */
export interface ChangeRow {
  path: string;
  before: string | null;
  after: string | null;
  did: { label: string; tone: Tone };
}

/** A diff's lines a section: each pipeline by its id, then `globals` and the rest. */
export interface Section {
  title: string;
  /** A pipeline added or removed: said once, without its fields. */
  whole: { label: string; tone: Tone } | null;
  rows: ChangeRow[];
}

const RANK: Record<ChangeClass, number> = { in_place: 0, tables: 1, pipeline_restart: 2, node_restart: 3, fixed: 4 };
const HIGHEST: Record<ChangeClass, string> = {
  in_place: 'applied in place',
  tables: 'pipeline restart',
  pipeline_restart: 'pipeline restart',
  node_restart: 'node restart',
  fixed: 'never applied',
};

/** What a change of `cls` did, for the generation `to` (`pending`: the nodes still waiting on `path`). */
function did(cls: ChangeClass, when: string, pending: string[], current: boolean): { label: string; tone: Tone } {
  switch (cls) {
    case 'in_place':
      return { label: 'applied in place', tone: 'green' };
    case 'tables':
      return { label: `restarted the pipeline: its tables changed${when}`, tone: 'orange' };
    case 'pipeline_restart':
      return { label: `restarted the pipeline${when}`, tone: 'orange' };
    case 'node_restart':
      if (!current) return { label: 'taken at each node\'s next start', tone: 'orange' };
      return pending.length > 0
        ? { label: `restart pending on ${pending.join(', ')}`, tone: 'red' }
        : { label: 'taken by every node at its restart', tone: 'green' };
    case 'fixed':
      return { label: 'never applied: fixed for a running cluster', tone: 'red' };
  }
}

/** `diff`'s changes a section each, with what each did; `to` is its generation, `nodes` who waits. */
export function sections(diff: ConfigDiff, to: Generation | undefined, nodes: ConfigNodes | null, now: number): Section[] {
  const current = to?.current ?? false;
  const t = at(to?.at);
  const when = t === null ? '' : ` ${stamp(t, now)}`;
  const pendingOn = (path: string) =>
    (nodes?.nodes ?? []).filter((n) => n.restart_pending?.includes(path)).map((n) => n.node);
  const out = new Map<string, Section>();
  const section = (title: string) => {
    let s = out.get(title);
    if (s === undefined) out.set(title, (s = { title, whole: null, rows: [] }));
    return s;
  };
  for (const id of diff.pipelines.added) section(`pipelines.${id}`).whole = { label: 'added: started', tone: 'green' };
  for (const id of diff.pipelines.removed) section(`pipelines.${id}`).whole = { label: 'removed: stopped and torn down', tone: 'orange' };
  for (const c of diff.changes) {
    // A pipeline's section is `pipelines.<id>`; the rest are by their first name (`globals`).
    const p = c.path.split('.');
    const cut = p[0] === 'pipelines' && p.length > 1 ? 2 : 1;
    const title = p.slice(0, cut).join('.');
    const rest = p.slice(cut).join('.');
    section(title).rows.push({ path: rest === '' ? title : rest, before: c.before, after: c.after, did: did(c.class, when, pendingOn(c.path), current) });
  }
  return [...out.values()];
}

/** A diff's header: `41 → 42 · 3 changes · highest class: pipeline restart`. */
export function diffTitle(diff: ConfigDiff): string {
  const n = diff.changes.length + diff.pipelines.added.length + diff.pipelines.removed.length;
  const top = diff.changes.reduce<ChangeClass | null>((a, c) => (a === null || RANK[c.class] > RANK[a] ? c.class : a), null);
  const whole = diff.pipelines.added.length + diff.pipelines.removed.length > 0;
  // A pipeline added or removed starts or stops it: above a change in place or a restart.
  const highest = top !== null && RANK[top] > RANK.pipeline_restart ? HIGHEST[top] : whole ? 'pipeline start or stop' : top === null ? null : HIGHEST[top];
  return [`${diff.from} → ${diff.to}`, `${n} ${n === 1 ? 'change' : 'changes'}`, highest === null ? null : `highest class: ${highest}`]
    .filter((p) => p !== null)
    .join(' · ');
}

/** A node's line on the Nodes tab. */
export interface NodeRow {
  node: string;
  runs: string;
  /** Behind the cluster's generation. */
  behind: boolean;
  file: { text: string; tone: Tone; check: string | null };
  pending: string;
}

export function nodeRows(c: ConfigNodes): NodeRow[] {
  return c.nodes.map((n) => ({
    node: n.node,
    runs: n.generation === null ? 'unknown' : String(n.generation),
    behind: n.generation !== null && n.generation < c.generation,
    file:
      n.file === 'same'
        ? { text: `same as ${c.generation}`, tone: 'green', check: null }
        : n.file === 'differs'
          ? { text: `differs from ${c.generation}`, tone: 'orange', check: `/ui/config/validate?node=${encodeURIComponent(n.node)}` }
          : { text: 'unknown: it gossips no file', tone: 'grey', check: null },
    pending: n.restart_pending === null ? (n.error ?? 'not answered') : n.restart_pending.length === 0 ? '—' : n.restart_pending.join(', '),
  }));
}

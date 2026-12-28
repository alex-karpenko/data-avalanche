// Every source type and every sink type, on every page that shows or offers one: a type added to
// `SourceAt` or `SinkAt` needs its fixture (`model/fixtures.ts`, by the type check) and is then
// held to the same rules as the others.

import { flushSync, mount, unmount, type Component } from 'svelte';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { Client } from './lib/api';
import { Router } from './lib/router.svelte';
import type { Session } from './lib/session';
import { SINK_NAMES, SOURCE_NAMES } from './model/facts';
import { ADDRESS, facts, kinds, NOW } from './model/fixtures';
import { Model } from './model/model.svelte';
import Overview from './overview/Overview.svelte';
import { liveFigures } from './pipelines/fixtures';
import { LagHistory } from './pipelines/lag.svelte';
import List from './pipelines/List.svelte';
import { PipelinePage } from './pipelines/page.svelte';
import Pipeline from './pipelines/Pipeline.svelte';

vi.mock('./lib/Chart.svelte', () => ({ default: () => {} }));

let mounted: ReturnType<typeof mount> | undefined;
afterEach(() => {
  if (mounted !== undefined) unmount(mounted);
  mounted = undefined;
});

const api: Client = { get: async <T,>() => ({ series: [] }) as T, send: async <T,>() => ({}) as T };
const session: Session = { name: 'Oleksii', role: 'viewer', auth: 'basic', expires: null, signed_in: null, csrf: 't' };

function model(): Model {
  const m = new Model(api);
  m.facts = { ...facts(), pipelines: kinds(), figures: {}, tables: [], jobs: [] };
  return m;
}

function show<P extends Record<string, unknown>>(page: Component<P>, props: P): HTMLElement {
  const target = document.createElement('div');
  document.body.replaceChildren(target);
  mounted = mount(page, { target, props });
  flushSync();
  return target;
}

function list(path = '/ui/pipelines') {
  history.replaceState(null, '', path);
  const router = new Router();
  const t = show(List, { model: model(), lag: new LagHistory(api, null, () => NOW), session, api, router, now: NOW, stale: false, last: NOW, offline: false });
  return { t, router };
}

const listed = (t: HTMLElement) => [...t.querySelectorAll('a.open')].map((a) => a.textContent);

describe('every source and sink type', () => {
  it('is offered by the pipeline list\'s filters, by its name, and filters the list', () => {
    const { t, router } = list();
    for (const [filter, names] of [['source', SOURCE_NAMES], ['sink', SINK_NAMES]] as const) {
      const select = () => t.querySelector<HTMLSelectElement>(`select[name="${filter}"]`)!;
      expect([...select().options].map((o) => [o.value, o.textContent])).toEqual([['', 'any'], ...Object.entries(names)]);
      for (const type of Object.keys(names)) {
        select().value = type;
        select().dispatchEvent(new Event('change', { bubbles: true }));
        flushSync();
        expect(router.path).toBe(`/ui/pipelines?${filter}=${type}`);
        expect(listed(t).sort()).toEqual(kinds().filter((p) => p[filter].type === type).map((p) => p.id).sort());
      }
      router.replace('/ui/pipelines');
      flushSync();
    }
  });

  it('is named in every list, and its address in none', () => {
    const overview = () => show(Overview, { model: model(), now: NOW, stale: false, last: NOW });
    for (const render of [() => list().t, overview]) {
      const t = render();
      const rows = [...t.querySelectorAll('tbody tr')];
      for (const p of kinds()) {
        const row = rows.find((r) => r.querySelector(`a[href="/ui/pipelines/${p.id}"]`))!;
        expect(row.textContent, p.id).toContain(SOURCE_NAMES[p.source.type]);
        expect(row.textContent, p.id).toContain(SINK_NAMES[p.sink.type]);
      }
      expect(t.innerHTML).not.toContain(ADDRESS);
      // Nor any URL: a sink's location is one.
      expect(t.innerHTML).not.toContain('://');
      unmount(mounted!);
      mounted = undefined;
    }
  });

  it("is in its panels' titles on a pipeline's page, its address in the panel alone, whether or not a worker runs it", () => {
    const states = [
      { figures: () => null, note: 'Not read yet' },
      { figures: () => ({ ...liveFigures(), source: null, worker: null }), note: 'No worker runs it now' },
    ];
    for (const p of kinds()) {
      for (const state of states) {
        const why = `${p.id}, ${state.note}`;
        const page = new PipelinePage(api, p.id, state.figures(), () => NOW);
        const t = show(Pipeline, { page, model: model(), session, api, now: NOW, stale: false, last: NOW, offline: false });
        const [source, sink] = t.querySelectorAll('aside section');
        expect(source.querySelector('h3')?.textContent).toBe(`Source · ${SOURCE_NAMES[p.source.type]}`);
        expect(sink.querySelector('h3')?.textContent).toBe(`Sink · ${SINK_NAMES[p.sink.type]}`);
        expect(source.textContent, why).toContain(state.note);
        const ends = [
          // What has the panel's width: a cluster's brokers, or a database's name and address.
          { panel: source, brokers: p.source.detail?.brokers, address: p.source.host, wide: p.source.detail?.brokers ?? [`${p.source.db} at ${p.source.host}:${p.source.port}`] },
          { panel: sink, brokers: p.sink.detail?.brokers, address: p.sink.detail?.location, wide: p.sink.detail?.brokers },
        ];
        for (const { panel, brokers, address, wide } of ends) {
          const text = panel.textContent!;
          // The panel's note, when it has one, is under the address, not in its place.
          const note = text.indexOf(state.note);
          for (const a of brokers ?? [address!]) {
            expect(text, why).toContain(a);
            if (note >= 0) expect(text.indexOf(a), why).toBeLessThan(note);
          }
          // A broker has a line of its own.
          expect(panel.querySelector('dd.wide')?.textContent?.split('\n'), why).toEqual(wide);
        }
        expect(t.querySelector('.where')?.textContent).not.toContain(ADDRESS);
        unmount(mounted!);
        mounted = undefined;
      }
    }
  });
});

/** A filter's choice written out: an `<option>` with a literal value, or an `{#each}` over a
 * literal list of strings. */
const WRITTEN = /<option\s+value=(?:"[^"{]+"|'[^'{]+')|\{#each\s+\[\s*["'`]/g;
const writtenOut = (text: string) => [...text.matchAll(WRITTEN)].map((m) => m[0]);

it("no page writes a filter's choices out: they come from what is listed, or from a table of names", () => {
  // The forms the scan must see, and the page's own that it mustn't.
  for (const text of ['<option value="postgres">', "<option value='postgres'>", "{#each ['postgres', 'mysql'] as t}", '{#each ["postgres"] as const as t}']) {
    expect(writtenOut(text), text).toHaveLength(1);
  }
  expect(writtenOut('<option value="">any</option><option value={t}>{#each nodes as node}')).toEqual([]);
  const pages = import.meta.glob<string>('./**/*.svelte', { query: '?raw', import: 'default', eager: true });
  expect(Object.keys(pages).length).toBeGreaterThan(10);
  expect(Object.entries(pages).flatMap(([f, text]) => writtenOut(text).map((m) => `${f}: ${m}`))).toEqual([]);
});

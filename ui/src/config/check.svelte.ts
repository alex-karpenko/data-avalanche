// Validate & reload (Admin_Console §4, §5; mockup 10): a node's own file, or pasted YAML, checked
// against the running generation, with what a reload would change; then the node's file reloaded
// as the next generation, an operator's, with a note. A reload publishes the node's file as it is
// then: it is checked again first, and a file that changed since is shown again, not published.

import { HttpError, type Client } from '../lib/api';
import { noteBody } from '../lib/actions';
import type { Session } from '../lib/session';
import type { Checked, FieldChange, Refused } from '../model/types';
import type { Tone } from './view';

/** What was checked: a node's own file, or YAML pasted (checked, never reloaded). */
export type Source = { node: string } | { pasted: string };

/** A check's answer: the file loads (with what a reload would change), or it is refused. */
export type Result = { source: Source; checked: Checked } | { source: Source; refused: Refused };

/** What a reload did: the generation published, or that the file is the one running already. */
export interface Published {
  generation: number;
  /** The file is the generation running already: nothing was published (200, not 202). */
  unchanged?: boolean;
  restart_pending: string[];
}

/** A line of what a reload would change. */
export interface WouldChange {
  what: string;
  how: string;
  tone: Tone;
}

/** What a reload of a field of `cls` does. */
function how(cls: FieldChange['class']): { how: string; tone: Tone } {
  switch (cls) {
    case 'r':
      return { how: 'applied in place', tone: 'green' };
    case 'pr':
      return { how: 'the pipeline restarts: lag rises for about 30 s', tone: 'orange' };
    case 'pr_if_table_set_changes':
      return { how: 'the pipeline restarts if its tables change', tone: 'orange' };
    case 'proc':
      return { how: 'needs a node restart: refused unless accepted below', tone: 'red' };
  }
}

/** A check's changes a line each: a pipeline by its id and the field within it. */
export function wouldChange(c: Checked): WouldChange[] {
  const out: WouldChange[] = c.changes.globals.map((f) => ({ what: f.path, ...how(f.class) }));
  for (const p of c.changes.pipelines) {
    if (p.change === 'added') out.push({ what: `${p.id} · added`, how: 'starts', tone: 'green' });
    else if (p.change === 'removed') out.push({ what: `${p.id} · removed`, how: 'stops, and its state is torn down as its auto_cleanup says', tone: 'orange' });
    else {
      if (p.renamed_from !== null) out.push({ what: `${p.id} · renamed from ${p.renamed_from}`, how: 'applied in place', tone: 'green' });
      for (const f of p.fields) out.push({ what: `${p.id} · ${f.path.replace(`pipelines.${p.id}.`, '')}`, ...how(f.class) });
    }
  }
  return out;
}

/** Whether a reload of `c` needs its restart-only changes accepted. */
export function needsAccept(c: Checked): boolean {
  return c.changes.globals.some((f) => f.class === 'proc') || c.changes.pipelines.some((p) => p.change === 'modified' && p.fields.some((f) => f.class === 'proc'));
}

/** Whether two checks of a file say the same: a file that changed in between, by a byte, says otherwise. */
export function sameCheck(a: Checked, b: Checked): boolean {
  const key = (c: Checked) => JSON.stringify([c.hash, c.against_generation, c.warnings, c.changes]);
  return key(a) === key(b);
}

/** What a later check says changed since `shown`: only the running generation moved, or the file's text did. */
function changeOf(shown: Checked, again: Result): 'file' | 'generation' {
  return 'checked' in again && again.checked.hash === shown.hash && again.checked.against_generation !== shown.against_generation ? 'generation' : 'file';
}

/** The line a reload will be recorded as. */
export function recordedAs(s: Pick<Session, 'name' | 'role'>, next: number, node: string): string {
  return `generation ${next} published by ${s.name} (${s.role}), from ${node}'s file`;
}

const enc = encodeURIComponent;

export class Check {
  /** The last check's answer. */
  result = $state<Result | null>(null);
  /** Why the last call failed outright (not a refusal: a refusal is a result). */
  error = $state<string | null>(null);
  /** A call under way. */
  busy = $state<'check' | 'reload' | null>(null);
  /**
   * The reload checked the file again and found what was checked changed: the new check is shown
   * instead. `file`: the file's text changed; `generation`: only the running generation moved.
   */
  changed = $state<'file' | 'generation' | null>(null);
  published = $state<Published | null>(null);

  #api: Client;

  constructor(api: Client) {
    this.#api = api;
  }

  /** Checks `source`: a node's file through that node, or the text pasted through the node asked. */
  async check(source: Source): Promise<void> {
    this.busy = 'check';
    this.changed = null;
    this.published = null;
    try {
      this.result = await this.#checked(source);
      this.error = null;
    } catch (e) {
      this.error = e instanceof Error ? e.message : String(e);
    } finally {
      this.busy = null;
    }
  }

  /** Whether `node`'s file may be reloaded: its check, of that node's file, passed, and what it needs accepted is. */
  canReload(node: string | null, accept: boolean): boolean {
    const r = this.result;
    return (
      this.busy === null &&
      this.published === null &&
      node !== null &&
      r !== null &&
      'checked' in r &&
      'node' in r.source &&
      r.source.node === node &&
      typeof r.checked.hash === 'string' &&
      (accept || !needsAccept(r.checked))
    );
  }

  /**
   * Reloads `node`'s file, once a check of it again says what the shown one does. The reload
   * names the checked text's hash: a file that changed after the check again is refused (412),
   * and its check is shown instead.
   */
  async reload(node: string, accept: boolean, note: string): Promise<void> {
    if (!this.canReload(node, accept)) return;
    const shown = this.result;
    if (shown === null || !('checked' in shown) || typeof shown.checked.hash !== 'string') return;
    this.busy = 'reload';
    this.error = null;
    this.changed = null;
    try {
      const again = await this.#checked({ node });
      if (!('checked' in again) || !sameCheck(shown.checked, again.checked)) {
        this.result = again;
        this.changed = changeOf(shown.checked, again);
        return;
      }
      const query = new URLSearchParams({ hash: shown.checked.hash, against: String(shown.checked.against_generation) });
      if (accept && needsAccept(again.checked)) query.set('restart', 'accept');
      try {
        this.published = await this.#api.send<Published>('POST', `/v1/nodes/${enc(node)}/config/reload?${query}`, noteBody(note));
        this.error = null;
      } catch (e) {
        if (e instanceof HttpError && e.status === 422 && e.body !== null) {
          this.result = { source: { node }, refused: e.body as Refused };
        } else if (e instanceof HttpError && e.status === 412) {
          this.result = await this.#checked({ node });
          this.changed = changeOf(shown.checked, this.result);
        } else {
          throw e;
        }
      }
    } catch (e) {
      this.error = e instanceof Error ? e.message : String(e);
    } finally {
      this.busy = null;
    }
  }

  async #checked(source: Source): Promise<Result> {
    try {
      const checked =
        'node' in source
          ? await this.#api.send<Checked>('POST', `/v1/nodes/${enc(source.node)}/config/validate`)
          : await this.#api.send<Checked>('POST', '/v1/config/validate', source.pasted, 'application/yaml');
      return { source, checked };
    } catch (e) {
      if (e instanceof HttpError && e.status === 422 && e.body !== null) return { source, refused: e.body as Refused };
      throw e;
    }
  }
}

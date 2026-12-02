import { describe, expect, it } from 'vitest';
import { HttpError, type Client } from '../lib/api';
import { Check, needsAccept, recordedAs, sameCheck, wouldChange } from './check.svelte';
import { checked } from './fixtures';

/** A `Client` whose calls answer in turn from `answers`: a value, or an error thrown. */
function api(answers: unknown[]): Client & { sent: [string, string, unknown, string | undefined][] } {
  const sent: [string, string, unknown, string | undefined][] = [];
  return {
    sent,
    get: async () => {
      throw new Error('nothing is read');
    },
    send: async <T,>(method: string, path: string, body?: unknown, type?: string) => {
      sent.push([method, path, body, type]);
      const a = answers.shift();
      if (a instanceof Error) throw a;
      return a as T;
    },
  };
}

const refused = {
  error: 'the config is invalid',
  report: { valid: false, errors: [{ path: 'globals.cluster.tokens', rule: 'V-061', severity: 'error', message: 'a fixed field changed' }], warnings: [] },
};

describe('Validate & reload', () => {
  it('says what a reload would change, a line a field, and whether it needs a restart accepted', () => {
    expect(wouldChange(checked())).toEqual([
      { what: 'globals.cluster.lease_renewal_interval', how: 'needs a node restart: refused unless accepted below', tone: 'red' },
      { what: 'payments-pg · sink.flush.seconds', how: 'applied in place', tone: 'green' },
      { what: 'crm-pg · source.host', how: 'the pipeline restarts: lag rises for about 30 s', tone: 'orange' },
    ]);
    expect(needsAccept(checked())).toBe(true);
    const inPlace = { ...checked(), changes: { globals: [], pipelines: [checked().changes.pipelines[0]] } };
    expect(needsAccept(inPlace)).toBe(false);
    expect(sameCheck(checked(), checked())).toBe(true);
    expect(sameCheck(checked(), inPlace)).toBe(false);
    // The same changes from another text: a value edited in a field the check listed already.
    expect(sameCheck(checked(), { ...checked(), hash: 'blake3:77aa' })).toBe(false);
    expect(recordedAs({ name: 'Oleksii', role: 'operator' }, 43, 'n2')).toBe("generation 43 published by Oleksii (operator), from n2's file");
  });

  it("checks a node's file through that node, and pasted YAML as it is; a refusal is its report", async () => {
    const client = api([checked(), new HttpError(422, refused.error, refused), new HttpError(429, 'too many posted configs validated: try again in 1 s')]);
    const c = new Check(client);
    await c.check({ node: 'n2' });
    expect(c.result).toEqual({ source: { node: 'n2' }, checked: checked() });
    await c.check({ pasted: 'globals: {}\n' });
    expect(c.result).toEqual({ source: { pasted: 'globals: {}\n' }, refused });
    await c.check({ pasted: 'globals: {}\n' });
    expect(c.error).toBe('too many posted configs validated: try again in 1 s');
    expect(c.result).toEqual({ source: { pasted: 'globals: {}\n' }, refused });
    expect(client.sent).toEqual([
      ['POST', '/v1/nodes/n2/config/validate', undefined, undefined],
      ['POST', '/v1/config/validate', 'globals: {}\n', 'application/yaml'],
      ['POST', '/v1/config/validate', 'globals: {}\n', 'application/yaml'],
    ]);
  });

  it("reloads only the node's file whose check passed, its restart-only change only accepted", async () => {
    const c = new Check(api([checked()]));
    expect(c.canReload('n2', true)).toBe(false);
    await c.check({ node: 'n2' });
    expect(c.canReload('n2', false)).toBe(false);
    expect(c.canReload('n2', true)).toBe(true);
    expect(c.canReload('n1', true)).toBe(false);
    const pasted = new Check(api([checked()]));
    await pasted.check({ pasted: 'x: 1\n' });
    expect(pasted.canReload('n2', true)).toBe(false);
  });

  it('checks the file again before it reloads it, with the note and the restart accepted', async () => {
    const client = api([checked(), checked(), { generation: 43, restart_pending: ['globals.cluster.lease_renewal_interval'] }]);
    const c = new Check(client);
    await c.check({ node: 'n2' });
    await c.reload('n2', true, '  faster flush  ');
    expect(c.published).toEqual({ generation: 43, restart_pending: ['globals.cluster.lease_renewal_interval'] });
    expect(client.sent.slice(1)).toEqual([
      ['POST', '/v1/nodes/n2/config/validate', undefined, undefined],
      ['POST', '/v1/nodes/n2/config/reload?hash=blake3%3A5e0c&against=42&restart=accept', { note: 'faster flush' }, undefined],
    ]);
  });

  it('sends nothing for a reload of a node check that names no hash', async () => {
    const unhashed = api([{ ...checked(), hash: null }]);
    const c = new Check(unhashed);
    await c.check({ node: 'n2' });
    await c.reload('n2', true, '');
    expect(unhashed.sent.map(([, path]) => path)).toEqual(['/v1/nodes/n2/config/validate']);
  });

  it('publishes nothing when the file changed since its check, and shows the new check', async () => {
    const changed = { ...checked(), changes: { globals: [], pipelines: [] } };
    const client = api([checked(), changed]);
    const c = new Check(client);
    await c.check({ node: 'n2' });
    await c.reload('n2', true, '');
    expect(c.changed).toBe('file');
    expect(c.result).toEqual({ source: { node: 'n2' }, checked: changed });
    expect(c.published).toBeNull();
    expect(client.sent.map(([, path]) => path)).toEqual(['/v1/nodes/n2/config/validate', '/v1/nodes/n2/config/validate']);
  });

  it('publishes nothing when the file changed after its check again: the reload names the hash, and its 412 shows the check now', async () => {
    const edited = { ...checked(), hash: 'blake3:77aa' };
    const client = api([checked(), checked(), new HttpError(412, "the node's file changed since it was checked: nothing was published"), edited]);
    const c = new Check(client);
    await c.check({ node: 'n2' });
    await c.reload('n2', true, '');
    expect(c.changed).toBe('file');
    expect(c.result).toEqual({ source: { node: 'n2' }, checked: edited });
    expect(c.published).toBeNull();
    expect(c.error).toBeNull();
    expect(client.sent.map(([, path]) => path)).toEqual([
      '/v1/nodes/n2/config/validate',
      '/v1/nodes/n2/config/validate',
      '/v1/nodes/n2/config/reload?hash=blake3%3A5e0c&against=42&restart=accept',
      '/v1/nodes/n2/config/validate',
    ]);
  });

  it("shows a refused reload's report, and says why a reload failed outright", async () => {
    const c = new Check(api([checked(), checked(), new HttpError(422, refused.error, refused)]));
    await c.check({ node: 'n2' });
    await c.reload('n2', true, '');
    expect(c.result).toEqual({ source: { node: 'n2' }, refused });
    const contended = new Check(api([checked(), checked(), new HttpError(409, 'other nodes published first, every time')]));
    await contended.check({ node: 'n2' });
    await contended.reload('n2', true, '');
    expect(contended.error).toBe('other nodes published first, every time');
    expect(contended.busy).toBeNull();
  });

  it('sends nothing for a reload of pasted YAML, of another node than the one shown, or unaccepted', async () => {
    const pasted = api([checked()]);
    const p = new Check(pasted);
    await p.check({ pasted: 'globals: {}\n' });
    await p.reload('n2', true, '');
    expect(pasted.sent.map(([, path]) => path)).toEqual(['/v1/config/validate']);

    const other = api([checked()]);
    const o = new Check(other);
    await o.check({ node: 'n2' });
    await o.reload('n1', true, '');
    expect(other.sent.map(([, path]) => path)).toEqual(['/v1/nodes/n2/config/validate']);

    const unaccepted = api([checked()]);
    const u = new Check(unaccepted);
    await u.check({ node: 'n2' });
    await u.reload('n2', false, '');
    expect(unaccepted.sent.map(([, path]) => path)).toEqual(['/v1/nodes/n2/config/validate']);
    expect(u.published).toBeNull();
  });

  it('offers no second reload once a generation is published: a new check is needed', async () => {
    const client = api([checked(), checked(), { generation: 43, restart_pending: [] }]);
    const c = new Check(client);
    await c.check({ node: 'n2' });
    await c.reload('n2', true, '');
    expect(c.published).not.toBeNull();
    expect(c.canReload('n2', true)).toBe(false);
    await c.reload('n2', true, '');
    expect(client.sent).toHaveLength(3);
    expect(c.changed).toBeNull();
  });

  it('clears an earlier failure when a reload starts', async () => {
    const client = api([checked(), checked(), new HttpError(409, 'other nodes published first, every time'), checked(), { generation: 43, restart_pending: [] }]);
    const c = new Check(client);
    await c.check({ node: 'n2' });
    await c.reload('n2', true, '');
    expect(c.error).toBe('other nodes published first, every time');
    const mid = c.reload('n2', true, '');
    expect(c.error).toBeNull();
    await mid;
    expect(c.published).not.toBeNull();
  });

  it('says a generation published since the check changed it, when the file is the same', async () => {
    const later = { ...checked(), against_generation: 43 };
    const c = new Check(api([checked(), later]));
    await c.check({ node: 'n2' });
    await c.reload('n2', true, '');
    expect(c.changed).toBe('generation');
    expect(c.result).toEqual({ source: { node: 'n2' }, checked: later });
  });

  it("sends no reload for an older node's check with no hash field at all", async () => {
    const { hash: _, ...old } = checked();
    const client = api([old]);
    const c = new Check(client);
    await c.check({ node: 'n2' });
    expect(c.canReload('n2', true)).toBe(false);
    await c.reload('n2', true, '');
    expect(client.sent).toHaveLength(1);
  });

  it('names the generation its check was against, after the hash and before the restart', async () => {
    const plain = { ...checked(), against_generation: 7, changes: { globals: [], pipelines: [] } };
    const client = api([plain, plain, { generation: 8, restart_pending: [] }]);
    const c = new Check(client);
    await c.check({ node: 'n2' });
    await c.reload('n2', false, '');
    expect(client.sent[2][1]).toBe('/v1/nodes/n2/config/reload?hash=blake3%3A5e0c&against=7');
  });

  it("says a generation published after the second check changed it, when the 412's check differs only there", async () => {
    const later = { ...checked(), against_generation: 43 };
    const client = api([checked(), checked(), new HttpError(412, 'generation 43 was published since the check: nothing was published'), later]);
    const c = new Check(client);
    await c.check({ node: 'n2' });
    await c.reload('n2', true, '');
    expect(c.changed).toBe('generation');
    expect(c.result).toEqual({ source: { node: 'n2' }, checked: later });
    expect(c.published).toBeNull();
  });

  it('forgets an earlier change notice when the next reload starts, and publishes', async () => {
    const later = { ...checked(), against_generation: 43 };
    const client = api([checked(), later, later, { generation: 44, restart_pending: [] }]);
    const c = new Check(client);
    await c.check({ node: 'n2' });
    await c.reload('n2', true, '');
    expect(c.changed).toBe('generation');
    await c.reload('n2', true, '');
    expect(c.published).not.toBeNull();
    expect(c.changed).toBeNull();
  });
});

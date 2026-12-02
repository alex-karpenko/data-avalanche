---
updated: 2026-12-02
domain: Architecture
tags: [v1.1, implementation-plan, m16d, console, web-ui, svelte, events, histogram, export, config, generations, diff, validate, reload, playwright]
---

# M16d — The Console's Events and Config Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The console's last two sections (Admin_Console §4, §5, §6, §8; mockups 09 and 10). The
Events page is the cluster's timeline: filters, a histogram to drag across, an event opened with
what happened around it, and an export as CSV or JSON. The Config section has the running config,
the generations and the diff between any two, which generation each node runs, and a node's file
validated and reloaded. The Overview's "who paused it" reads on past the events' scan limit. And
M16c's carried minor: an address that names no page says so.

**Architecture:**

- **The client and the model** (Task 1, `ui/src/lib/api.ts`, `ui/src/model/`):
  - `send` posts a text as it is, with its type (pasted YAML).
  - A refusal keeps the server's whole answer (a 422's report).
  - The Overview's actions read on, page after page, while a paused or stopped pipeline has no
    action found, at most 20 pages.
  - The types of the events' detail, the generations, the diff and the check.
- **The Events page's view and reads** (Task 2, `ui/src/events/{view.ts,page.svelte.ts}`):
  - The view in the address: range, chip, filters, a narrowed span, the opened event.
  - What the server filters and what the page does.
  - The chips' counts, the histogram's bars, the days, the related events.
  - The page's events, read page after page from the newest and held up to 5 000. Those the
    stream brings wait above the list until asked.
- **The Events page** (Task 3, `ui/src/events/{Events.svelte,Histogram.svelte}`): range, chips,
  filters and search, the histogram (SVG, a drag narrows), the list by day, an event opened.
- **The export** (Task 4, `ui/src/events/export.ts`):
  - CSV or JSON of what the page lists, built in the browser.
  - When the page's read stopped at its 5 000, the range is read again in full, at most 100 000.
- **The Config section** (Task 5, `ui/src/config/{view.ts,page.svelte.ts,Config.svelte}`):
  - Four tabs at their own addresses.
  - The running generation's text.
  - The generations, a page at a time, and the diff between any two, each change with what a
    reload of it did.
  - The nodes.
  - An address that names no page says "Not found".
- **Validate & reload** (Task 6, `ui/src/config/check.svelte.ts`, `Config.svelte`, an operator's):
  - A node's file checked through that node, or pasted YAML checked as it is.
  - The report and what a reload would change.
  - Restart-only changes accepted, a note, the line it will be recorded as.
  - The reload checks the file again first and publishes nothing if the check changed.
- **Only the text checked is published** (Task 6b, `crates/data-avalanche-api/src/config.rs`,
  added 2026-12-02): the check names its text's hash, and the reload names it back; a node whose
  file has another refuses it (412).
- **In a browser** (Task 7): the timeline and the config flows on one node, two more budget moves,
  and the site's console page.

**Tech Stack:** Svelte 5.59.1, TypeScript 6.0.3, Vite 8.3.8, Vitest 5.1.1 with jsdom 31.0.1,
svelte-check 4.7.8, `@playwright/test` 1.65.1 (Chromium), all as M16c left them. Rust 1.100.0,
no new crate. No new package anywhere. One server change, Task 6b's: the validate's answer gains
`hash`, and the reload takes `?hash=` (D-M16d.11).

**Spec:**
- `doc/research/Admin_Console.md`:
  - §4, the Events and Config rows: the timeline filterable by kind, object, actor and time. The
    Config section's four tabs: the running config with its secrets masked; the generations with
    a diff between any two, each change tagged with its class and what it did; Nodes; Validate &
    reload, reloading only after the same file validated.
  - §5: Config validate and reload (`?restart=accept`), an operator's. Every action is one dialog
    with a note and the line it is recorded as.
  - §6: the Events page filters by time, kind, object, actor and node, narrows by dragging
    across a histogram, and exports CSV or JSON.
  - §8: now first, age shown, the 300 ms budget.
- The approved mockups `doc/v1.1/mockups/09-events.html` and `10-config.html`.
- `doc/specs/System-Overview.md`, the Management API endpoints. No patch: every read and action
  this plan uses is there.
  - `GET /v1/events`: its filters and `limit`, at most 5 000 objects scanned a page, with `next`
    to pass back as `after`.
  - `GET /v1/config/generations[/{generation}]`, `GET /v1/config/diff`, `GET /v1/config/nodes`.
  - `POST /v1/config/validate`, `POST /v1/nodes/{node}/config/validate|reload`.
- `doc/v1.1/M13a-console-events.md` (the events: their layout, fields and kinds).
  `M13b-console-nodes.md` (a node's config through any node, the file hash in the gossip).
  `M16a-console-pipelines.md` (the model, lists, the dialog's parts).
  `M16c-console-tables.md` (the carried minor: addresses of an unknown shape).

## Global Constraints

- Toolchain `1.100.0`, edition `2024`. `unsafe_code = "forbid"`. Before every commit these pass:
  - `cargo fmt --all --check`;
  - `cargo clippy --workspace --all-targets -- -D warnings`;
  - `cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings`;
  - `cargo test --workspace`;
  - in `ui/`: `npm run check` (svelte-check, warnings fail it), `npm test`, `npm run build`.
- **Validate and reload are an operator's** (Admin_Console §5; System-Overview: `operator`).
  - A viewer sees the other tabs, not Validate & reload.
  - The server checks the role again and records the reload (`action.config.reload`, with its
    note).
  - Every call that changes something goes through M15's client (`X-CSRF-Token`).
- **Reload only after the same file validated** (§4). The reload checks that node's file again.
  When the check says anything else, nothing is published and the new check is shown. The
  reload names the check's hash (`?hash=`), and the node publishes no other text (412; Task 6b).
- **A reload is one dialog's parts** (§5): what it does, to what, its effect (the changes a line
  each, the restart-only ones refused unless accepted), an optional note (at most 500 characters)
  and the line it will be recorded as.
- **Secrets stay masked** (§4): the page shows the generation's text and the diff as the server
  masks them, and never shows a file's text the server didn't send.
- **Now first, history second; age always shown** (§8):
  - A page draws what the console knows at once.
  - Each part is read on its own and keeps what it had when a read fails, saying which and how
    old.
  - While the stream is stale every panel says how old it is; while offline, actions wait.
- **Page budgets** (§8), with 50 pipelines on three nodes: the first page within 1 s, moving
  between pages within **300 ms**. The moves to the Events and to the Config are among them
  (Task 7).
- **Under the console's Content-Security-Policy**: no inline script, no `style` attribute, no
  `{@html}` (the histogram draws with SVG attributes).
- **No two files whose names differ only by case** (macOS): a component's pure logic lives in a
  file of another name (`events/view.ts` beside `Events.svelte`, `config/view.ts` and
  `config/check.svelte.ts` beside `Config.svelte`).
- **A Svelte effect reads only what it follows**: a call that reads and writes state of its own
  runs under `untrack`.
- **Times in tests are zone-free**: expectations write times with `stamp(at, NOW)` or build
  them in local time. The UI's tests pass in UTC and in `TZ=Australia/Brisbane` (UTC+10).
- **Test gates:**
  - Plain `cargo test` and `npm test` stay hermetic.
  - The browser flows need `DATA_AVALANCHE_IT=1`, `DATA_AVALANCHE_BROWSER=1`, the app built
    into the binary and Playwright's Chromium.
  - They run in the E2E suite (`--features e2e-hooks`) with `--test-threads=1`.
- **The site follows the behaviour in the same milestone** (`doc/v1.0/README.md`).
- **Code blocks:**
  - They are the verified content, already formatted (`rustfmt`; the TypeScript and Svelte as
    written, checked by svelte-check).
  - Every block is a `git apply`-ready diff, one per file.
  - A step's diffs apply in the order given, after the earlier steps'.
- One commit per task, with the message given. Every commit ends with the session's attribution
  trailer, if one is configured.

## Review Focus

These are the inputs most likely to hurt someone running 1.1.0 in production. Each is pinned by a
test in the task after the arrow.

1. **A reload that publishes a file other than the one checked.** A node's file can change
   between its check and the click (an editor, a ConfigMap update). A reload must not publish what
   nobody saw. The reload checks the file again, publishes nothing when the answer differs, and
   shows the new check.
   - Task 6: `publishes nothing when the file changed since its check, and shows the new check`;
     `checks the file again before it reloads it, with the note and the restart accepted`.
   - Task 6b: `a_reload_publishes_only_the_text_its_check_hashed`; `publishes nothing when the
     file changed after its check again: the reload names the hash, and its 412 shows the check
     now`.
   - Task 7: the config flow rewrites a value the check listed, between the check and the reload.
2. **A busy cluster's events cut short without saying so.** The server stops a page at 5 000
   objects scanned, and the page holds at most 5 000 events. A range past either must say where
   the list stops. The export must read the range in full rather than export the part held.
   - Task 2: `holds at most 5000 events, and says the range goes on past them`.
   - Task 3: `holds new events above the list until asked, and says where a capped read stopped`.
   - Task 4: `reads the range again in full when the page's read stopped, and stops at its most`.
3. **An exported CSV that runs a formula.** Events carry people's notes and source names. A
   field that starts with `=`, `+`, `-`, `@`, a tab or a carriage return runs as a formula in a
   spreadsheet. Each such field is prefixed with `'`, and every field is quoted as RFC 4180 says.
   - Task 4: `writes CSV a line an event, quoting what needs it, and no formula a spreadsheet would run`.
4. **"Who paused it" missing on a busy cluster.** A pause older than the first 5 000 events
   scanned left the Overview's paused row without its actor. The model reads on, page after page,
   while a paused or stopped pipeline has no action. It stops at 20 pages, keeping what it found.
   - Task 1: `reads the pipelines' actions on past the server's scan limit until a paused one's is found`;
     `reads at most 20 pages of actions, and keeps what it found`.
5. **A bootstrap generation, or one published without a note, breaking the Config page.** The
   server sends `by: null` and `note: null` for them. The page must write them as "bootstrap" and
   without a note, not stop drawing.
   - Task 5: `writes each generation with when, who and why, and the file it came from`, the
     bootstrap as the server sends it.

## Decisions and rulings

Settled with Oleksii before this plan (2026-12-01):
- M16d is the Events and Config sections and the Overview's actions past the scan limit, per the
  index row. It carries M16c's minors that touch these pages.
- **The Events page's data lives in the page** (no server change): it reads `GET /v1/events`
  page by page and holds at most 5 000 events. The histogram and the chips' counts come from
  those, and the export reads the range again, at most 100 000.
- **"Who paused it" follows the pages**: the model reads on with `next` while a paused or stopped
  pipeline has no action found, at most 20 pages.

The rest are Claude's calls.

- **D-M16d.1 The client and the Overview's actions** (Task 1).
  - `Client.send(method, path, body?, type?)`: with a `type`, the body goes as it is (pasted YAML
    as `application/yaml`); without one, as JSON, as before.
  - `HttpError` keeps the answer's body (`body: unknown`), so a 422 from validate or reload shows
    its report.
  - The model's `actions` part reads its first page as before; once the pipelines are read, it
    reads on with `&after=` while a paused or stopped pipeline has no accepted action. It reads
    at most `ACTIONS_PAGES` = 20 pages (100 000 objects scanned).
  - A page or the stream keeps an action only when it is newer than the one held (`keepNewest`).
- **D-M16d.2 The Events page's view** (Task 2, mockup 09).
  - The address holds the view: `range` (`1h`, `24h` by default, `7d`, `30d`) or a custom
    `since`/`until`, a narrowed `from`/`to`, the chip `show`, `object`, `actor`, `node`, the
    search `q`, the opened `event`.
  - The server filters the span, `object`, `actor`, `node` and `q`; a change of them reads
    again. The chips filter in the page, so their counts show what each would list: Everything,
    Problems (severity not info), People's actions (an actor), Cluster (lease, member, pipeline),
    Config, Snapshots (job, `action.snapshot.*`), Schema (schema, table).
  - The histogram has a bar every minute (1 h), 15 min (24 h), 2 h (7 d) or 6 h (30 d). Each bar
    is split by tone: red error, orange warning, blue a person's action, grey the rest. It shows
    the chip's events only.
  - The list groups by day: Today, Yesterday, then `MM-DD`.
  - An opened event shows what was recorded, links to its objects (pipeline, job, node, table)
    and the events around it (within 15 min, the same pipeline or object, at most 8).
- **D-M16d.3 The Events page's reads** (Task 2).
  - `EventsPage.load` reads the span page after page (`limit=1000`, `after=next`), newest first,
    each page shown as it comes. It stops at 5 000 held (`capped`) or when the server says there
    are no more.
  - On a new read the known events the span and filters take are shown at once (the model's
    newest 100; §8, now first).
  - A read the address replaced is dropped. A failed read keeps what was shown and says why.
  - While the range ends now, the stream's events the filters take wait above the list ("↑ 3 new
    events") until asked, so the list doesn't move under the reader. A resync reads the range
    again.
- **D-M16d.4 The export** (Task 4).
  - The page writes CSV or JSON of the range in the browser (a `Blob` and a download link).
  - The columns are `at, kind, severity, node, pipeline, object, actor, role, note, outcome,
    text, detail`, the detail as JSON, lines ending CRLF.
  - Each field is quoted as RFC 4180 says, and one starting with `= + - @`, a tab or a carriage
    return is prefixed with `'` (the formula guard).
  - Not capped: the events held are written, nothing read. Capped: the range is read again in
    full, page after page, with a count and a Stop, at most `EXPORT_MOST` = 100 000 (the page
    says the export holds the newest 100 000: narrow the view for the rest).
  - The file is named for its span: `events-YYYYMMDDTHHMMZ-YYYYMMDDTHHMMZ.csv`.
  - The chip filters the export too, as it filters the list.
- **D-M16d.5 The Config section** (Task 5, mockup 10).
  - Tabs: Running (`/ui/config`), Generations (`/ui/config/generations`), Nodes
    (`/ui/config/nodes`), Validate & reload (`/ui/config/validate`, an operator's).
  - Running: the current generation's header (number, when, who, why, from which node's file)
    and its text as the server masks it.
  - Generations:
    - Newest first, 20 at a time ("Older generations").
    - The newest two compared by default. A click compares one with the one before it; a
      shift-click keeps the other end. The pair goes in the address (`from`, `to`).
    - The diff a section a pipeline, each change with its class and what a reload of it did:
      - `in_place`: "applied in place" (green).
      - `tables`: "restarted the pipeline: its tables changed" (orange).
      - `pipeline_restart`: "restarted the pipeline" (orange).
      - `node_restart` on the current generation: "restart pending on n2" (red), or "taken by
        every node at its restart" (green). On an older generation: "taken at each node's next
        start" (orange).
      - `fixed`: red.
      - A pipeline added or removed is said once.
  - Nodes: each node's generation (behind marked), whether its own file is the cluster's ("same
    as 42", "differs from 42" with a link to check it, "unknown"), and its restart-pending
    fields. It is read again on each visit (the gossip's file hash changes with no event).
  - Each part (generations, a text, a diff) is read once and kept; a `config.published` event or
    a resync reads the generations again.
- **D-M16d.6 Validate & reload** (Task 6, mockup 10; the tab is the dialog of §5).
  - Pick a node (`?node=`): its file is checked through that node (`POST
    /v1/nodes/{node}/config/validate`). Or paste YAML: it is checked as it is (`POST
    /v1/config/validate`, `application/yaml`) and can't be reloaded: a reload publishes a node's
    file.
  - The report: the heading ("n2's file against generation 42 · 0 errors · 1 warning"), each
    error and warning with its rule, and what a reload would change, a line a field:
    - `r`: applied in place.
    - `pr`: the pipeline restarts.
    - `pr_if_table_set_changes`: restarts if its tables change.
    - `proc`: needs a node restart, refused unless accepted.
  - "Accept restart-only changes" (sends `?restart=accept`), a note (500), the line it will be
    recorded as ("generation 43 published by Oleksii (operator), from n2's file"), then "Reload
    as generation 43".
  - The reload checks the file again. When the check says otherwise (generation, warnings or
    changes) it shows the new one ("changed since it was checked") and publishes nothing.
  - Once published: "Published generation 43. See what changed", linking the diff. A 200
    `unchanged` says the file is the running generation.
- **D-M16d.7 An address that names no page** (Task 5; M16c's carried minor). `/ui/nothing`,
  `/ui/tables/x`, `/ui/config/running` and the like show "Not found" with a link to the
  Overview. Before, they showed the Overview or "not in this build yet". `Later.svelte` goes:
  every section is built.
- **D-M16d.8 Where the mockups and the server differ** (rulings):
  - *"Reload only after the same file validated"*: the page can't read a node's file, only its
    check. The second check is compared with the first: the text's hash, the generation checked
    against, warnings and changes. Superseded 2026-12-02 by D-M16d.11: a value already changing,
    edited again, left the check the same and was published; the hash closes that.
  - *A side-by-side diff* (mockup 10): the diff is one list; the server sends changes, not the
    two texts' lines.
  - *How long a node has been behind, and "ConfigMap updated"* (mockup 10's Nodes): the server
    says neither. A node is marked behind, and its file's state is as the gossip says.
  - *The histogram's bars and the chips' counts over the whole range*: they count the events
    held (5 000 at most); a capped range says so above the list.
- **D-M16d.9 The navigation budget** (Task 7). Two more moves on the budget's cluster: the
  Snapshots to the Events (its first row) and the Events to the Config (the running generation's
  header), each under 300 ms.
- **D-M16d.10 Rollback.** Nothing is stored. The validate's answer gains a field and the reload an
  optional query parameters (D-M16d.11): a caller that names no hash and no generation reloads as before. The UI's
  pages go with the binary.
- **D-M16d.11 The reload publishes only the text its check hashed** (Task 6b; added 2026-12-02,
  on Oleksii's "close it" after Task 6's review).
  - What a reload publishes is the node file's text; each node resolves its secrets itself
    (Configuration §12.1). So the check of a node's file names that text: `hash`, its
    fingerprint under the cluster's key (`blake3:<64 hex>`, as the generations list names a
    text), never its plain hash, which beside the masked text would let a reader check a guessed
    secret offline. A body's check names none: the hash of a text the caller chose would tell
    whether a guessed secret is the running one. (Corrected after Task 6b's review: the task's
    code used `config_hash` and hashed a body too; see Deviations.)
  - The reload takes `?hash=`. The node reads its file, hashes it, and refuses another text: 412
    Precondition Failed, its hash now, nothing published. 409 stays "other nodes published
    first". The node route passes the query on, so the node that reads the file compares.
  - Without `?hash=` the reload is as before (the CLI, scripts).
  - The console's reload checks the file again (a generation published since shows), then names
    the shown check's hash; a 412 (a change between the two calls) reads as a second check that
    differs: the new check shown, nothing published.
  - A `credentials_file` or `${VAR}` that changes in between isn't in the text: the reload
    resolves secrets when it runs, as §12.1 says, and the check shows them masked only.
  - **And it publishes only over the generation its check was against** (Task 6c; added
    2026-12-02 on Oleksii's "yes, in this pr" after the whole-branch review's M5). The reload
    also takes `?against=<generation>`, the check's `against_generation`. Inside its publish loop
    the coordinator adopts a newer generation first, as before, then refuses when the generation
    running isn't `against`: `ReloadError::Moved { generation }`, 412 `{"error": "generation N
    was published since the check: nothing was published", "generation": N}`, recorded as a
    refused action. The publish is a conditional write, so a node that publishes in the last
    moment sends the loop round again, and the loop refuses: the window closes, not only
    narrows. A node that lagged adopts and refuses; checked again, the reload goes through.
    Without `?against=` the reload is as before.

## File Structure

| File | Responsibility |
|---|---|
| `ui/src/lib/api.ts`, `ui/src/model/{types,model.svelte}.ts` | `send`'s type, a refusal's body, the actions past the scan limit, the new types (Task 1) |
| `ui/src/events/{view.ts,page.svelte.ts,fixtures.ts}` (new) | The Events page's view and reads (Task 2) |
| `ui/src/events/{Events.svelte,Histogram.svelte}` (new), `ui/src/events/view.ts`, `ui/src/App.svelte` | The Events page (Task 3) |
| `ui/src/events/export.ts` (new), `ui/src/events/Events.svelte`, `ui/src/App.svelte` | The export (Task 4) |
| `ui/src/config/{view.ts,page.svelte.ts,Config.svelte,fixtures.ts}` (new), `ui/src/NotFound.svelte` (new), `ui/src/Later.svelte` (gone), `ui/src/App.svelte` | The Config section; Not found (Task 5) |
| `ui/src/config/check.svelte.ts` (new), `ui/src/config/Config.svelte`, `ui/src/App.svelte` | Validate & reload (Task 6) |
| `crates/data-avalanche-api/src/{config,lib}.rs`, `crates/data-avalanche-api/openapi.json`, `docs/public/openapi.json`, `docs/…/reference/api.md`, `docs/…/runbooks/config-changes.md`, `ui/src/model/types.ts`, `ui/src/config/check.svelte.ts` | The reload publishes only the text its check hashed (Task 6b) |
| `ui/e2e/{events.spec.ts (new),budget.spec.ts}`, `crates/data-avalanche/tests/e2e/{console_app,harness}.rs`, `docs/…/deployment/console.md` | In a browser; the site (Task 7) |

The plan's commit also carries `doc/v1.1/README.md` (M16c merged, #38; this plan's row). Two
more commits go with it: `research: Admin_Console — §4.6 the Events and Config as M16d builds
them` and `gap: v1 §73 — M16c merged; 1.1.0 M16d's plan`.

---

### Task 1: The client's text and refusals; the Overview's actions past the scan limit (`ui/src/lib/api.ts`, `ui/src/model`)

**Files:**
- Modify: `ui/src/lib/api.test.ts`
- Modify: `ui/src/lib/api.ts`
- Modify: `ui/src/model/model.svelte.ts`
- Modify: `ui/src/model/model.test.ts`
- Modify: `ui/src/model/types.ts`

**Interfaces:**
- Consumes: M15's `client`, `HttpError`; M16a's `Model` (its `actions` part, `#pipelines`);
  M13a's `GET /v1/events` (`next`, `after`).
- Produces (D-M16d.1):
  - `HttpError(status, message, body: unknown = null)`.
  - `Client.send<T>(method, path, body?, type?: string)`.
  - `ACTIONS_PAGES` = 20.
  - `types.ts`: `EventItem.detail?: Record<string, string>`, `Generation`, `GenerationText`,
    `ChangeClass`, `ConfigDiff`, `FieldChange`, `PipelineChange` (added, removed, modified),
    `Diagnostic`, `Checked`, `Refused`.

- [ ] **Step 1: Write the failing tests**

The client sends a text as it is and keeps a refusal's whole answer. The model reads the actions
on while a paused pipeline's isn't found, at most 20 pages, keeping the newest.

`ui/src/lib/api.test.ts`:

````diff
diff --git a/ui/src/lib/api.test.ts b/ui/src/lib/api.test.ts
index 95dabf2d05b290f3258800ab1a82d1d68f1da65d..92bc5eaa47a3bc8b87f1511ce23abc5dc7105e96 100644
--- a/ui/src/lib/api.test.ts
+++ b/ui/src/lib/api.test.ts
@@ -40,10 +40,21 @@ describe('the calls to /v1', () => {
       .mockResolvedValueOnce(json(401, { error: 'the session ended' }))
       .mockResolvedValueOnce(json(403, { error: 'operator or above' }));
     const api = client({ fetch, csrf: () => null, ended });
-    await expect(api.get('/v1/pipelines')).rejects.toEqual(new HttpError(401, 'the session ended'));
+    await expect(api.get('/v1/pipelines')).rejects.toEqual(new HttpError(401, 'the session ended', { error: 'the session ended' }));
     expect(ended).toHaveBeenCalledOnce();
     const refused = api.send('POST', '/v1/pipelines/orders/pause');
     await expect(refused).rejects.toMatchObject({ status: 403, message: 'operator or above' });
     expect(ended).toHaveBeenCalledOnce();
   });
+
+  it("send a text as is with its type, and keep a refusal's whole answer", async () => {
+    const report = { valid: false, errors: [{ rule: 'V-061', path: 'globals.cluster.tokens', message: 'fixed' }], warnings: [] };
+    const fetch = vi.fn().mockResolvedValue(json(422, { error: 'the config is invalid', report }));
+    const api = client({ fetch, csrf: () => 'token', ended: vi.fn() });
+    const checked = api.send('POST', '/v1/nodes/n2/config/validate', 'pipelines: {}\n', 'application/yaml');
+    await expect(checked).rejects.toMatchObject({ status: 422, message: 'the config is invalid', body: { report } });
+    const [, init] = fetch.mock.calls[0];
+    expect(init.body).toBe('pipelines: {}\n');
+    expect(init.headers['Content-Type']).toBe('application/yaml');
+  });
 });
````

`ui/src/model/model.test.ts`:

````diff
diff --git a/ui/src/model/model.test.ts b/ui/src/model/model.test.ts
index f1b1aa8119fd05e308565664a55927c36942eb33..cc739f7ab95c1c5439b164b2bd86c10946af4255 100644
--- a/ui/src/model/model.test.ts
+++ b/ui/src/model/model.test.ts
@@ -2,7 +2,7 @@ import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
 import { HttpError, type Client } from '../lib/api';
 import { event, facts, figures, iso, nodeFigures, NOW } from './fixtures';
 import type { Live } from '../lib/live.svelte';
-import { Model, PART_NAMES, REMOVALS_REREAD_MS, REREAD_AFTER_MS } from './model.svelte';
+import { ACTIONS_PAGES, Model, PART_NAMES, REMOVALS_REREAD_MS, REREAD_AFTER_MS } from './model.svelte';
 
 /** A `Client` answering each path from `answers`; a path not there fails. */
 function api(answers: Record<string, unknown>): Client & { asked: string[] } {
@@ -201,6 +201,49 @@ describe("the console's model", () => {
     expect(o.facts.unheld).toEqual({ inventory: NOW + 20_000 });
   });
 
+  it("reads the pipelines' actions on past the server's scan limit until a paused one's is found", async () => {
+    const read = '/v1/events?kind=action.pipeline.pause,action.pipeline.stop,action.pipeline.resume&limit=1000';
+    const pause = facts().actions.inventory;
+    const client = api({
+      '/v1/pipelines': { pipelines: facts().pipelines },
+      // The first page stopped at the scan limit with none of inventory's.
+      [read]: { events: [], next: 'events/2026-11-20/k1' },
+      [`${read}&after=${encodeURIComponent('events/2026-11-20/k1')}`]: { events: [pause], next: 'events/2026-11-19/k2' },
+    });
+    const o = new Model(client);
+    await o.load(['pipelines', 'actions']);
+    expect(o.facts.actions.inventory).toEqual(pause);
+    // Found: the page after isn't read.
+    expect(client.asked.filter((p) => p.startsWith('/v1/events'))).toHaveLength(2);
+    expect(o.read.actions.error).toBeNull();
+  });
+
+  it(`reads at most ${ACTIONS_PAGES} pages of actions, and keeps what it found`, async () => {
+    const read = '/v1/events?kind=action.pipeline.pause,action.pipeline.stop,action.pipeline.resume&limit=1000';
+    const resumed = event({ kind: 'action.pipeline.resume', at: iso(NOW - 60_000), pipeline: 'customers', outcome: 'accepted' });
+    const answers: Record<string, unknown> = {
+      '/v1/pipelines': { pipelines: facts().pipelines },
+      [read]: { events: [resumed], next: 'k0' },
+    };
+    for (let i = 0; i < 30; i++) answers[`${read}&after=k${i}`] = { events: [], next: `k${i + 1}` };
+    const client = api(answers);
+    const o = new Model(client);
+    await o.load(['pipelines', 'actions']);
+    expect(client.asked.filter((p) => p.startsWith('/v1/events'))).toHaveLength(ACTIONS_PAGES);
+    expect(o.facts.actions.customers).toEqual(resumed);
+    expect(o.facts.actions.inventory).toBeUndefined();
+  });
+
+  it('keeps the newest action a page or the stream brought, whichever came first', async () => {
+    const read = '/v1/events?kind=action.pipeline.pause,action.pipeline.stop,action.pipeline.resume&limit=1000';
+    const older = event({ kind: 'action.pipeline.pause', at: iso(NOW - 3_600_000), pipeline: 'inventory', outcome: 'accepted' });
+    const o = new Model(api({ '/v1/pipelines': { pipelines: facts().pipelines }, [read]: { events: [older] } }));
+    const newer = event({ kind: 'action.pipeline.stop', at: iso(NOW), pipeline: 'inventory', outcome: 'accepted' });
+    o.event(newer);
+    await o.load(['pipelines', 'actions']);
+    expect(o.facts.actions.inventory).toEqual(newer);
+  });
+
   it('lists an event once, and reads again what it changed, a burst at once', async () => {
     const client = api(READS);
     const o = new Model(client);
````

- [ ] **Step 2: Run them to see them fail**

Run: `(cd ui && npm test)`
Expected: 4 failed, 287 passed.
- `api.test.ts`: `send a text as is with its type, and keep a refusal's whole answer`.
- `model.test.ts`:
  - `reads the pipelines' actions on past the server's scan limit until a paused one's is found`.
  - `reads at most undefined pages of actions, and keeps what it found`: its title names
    `ACTIONS_PAGES`, not exported yet.
  - `keeps the newest action a page or the stream brought, whichever came first`.

- [ ] **Step 3: Implement**

`send`'s `type`; `HttpError`'s body (a 401 keeps it too). The new types. `keepNewest` for a page
and the stream alike. `load` records the pipelines' read, and the `actions` part waits for it
before reading on.

`ui/src/lib/api.ts`:

````diff
diff --git a/ui/src/lib/api.ts b/ui/src/lib/api.ts
index fb104c1379f226db0f1b461a9e00df07be5a28af..e518403363ac8bdaf25a54a85bf4179e385d3f43 100644
--- a/ui/src/lib/api.ts
+++ b/ui/src/lib/api.ts
@@ -5,11 +5,13 @@
 /** How long one section of a page waits for its read (Admin_Console §8: each has its own). */
 export const READ_WITHIN_MS = 5_000;
 
-/** A `/v1` answer that isn't a success: its status and the server's `error`. */
+/** A `/v1` answer that isn't a success: its status, the server's `error`, and its whole body. */
 export class HttpError extends Error {
   constructor(
     readonly status: number,
     message: string,
+    /** The answer's JSON (a refused check's report), `null` when it had none. */
+    readonly body: unknown = null,
   ) {
     super(message);
   }
@@ -25,8 +27,11 @@ export interface Deps {
 export interface Client {
   /** `GET path`, within `READ_WITHIN_MS`. */
   get<T>(path: string): Promise<T>;
-  /** A call that changes something, with its JSON body. */
-  send<T>(method: 'POST' | 'PUT' | 'DELETE', path: string, body?: unknown): Promise<T>;
+  /**
+   * A call that changes something, with its JSON body; with `type`, `body` is a text sent as is
+   * (a config to check, `application/yaml`).
+   */
+  send<T>(method: 'POST' | 'PUT' | 'DELETE', path: string, body?: unknown, type?: string): Promise<T>;
 }
 
 export function client(deps: Deps): Client {
@@ -34,8 +39,8 @@ export function client(deps: Deps): Client {
     const r = await deps.fetch(path, init);
     if (r.status === 401) deps.ended();
     if (!r.ok) {
-      const body = (await r.json().catch(() => ({}))) as { error?: string };
-      throw new HttpError(r.status, body.error ?? r.statusText);
+      const body = (await r.json().catch(() => null)) as { error?: string } | null;
+      throw new HttpError(r.status, body?.error ?? r.statusText, body);
     }
     return (await r.json()) as T;
   };
@@ -45,17 +50,17 @@ export function client(deps: Deps): Client {
         headers: { Accept: 'application/json' },
         signal: AbortSignal.timeout(READ_WITHIN_MS),
       }),
-    send: (method, path, body) => {
+    send: (method, path, body, type) => {
       const headers: Record<string, string> = {
         Accept: 'application/json',
-        'Content-Type': 'application/json',
+        'Content-Type': type ?? 'application/json',
       };
       const csrf = deps.csrf();
       if (csrf !== null) headers['X-CSRF-Token'] = csrf;
       return call(path, {
         method,
         headers,
-        body: body === undefined ? undefined : JSON.stringify(body),
+        body: body === undefined ? undefined : type === undefined ? JSON.stringify(body) : String(body),
       });
     },
   };
````

`ui/src/model/model.svelte.ts`:

````diff
diff --git a/ui/src/model/model.svelte.ts b/ui/src/model/model.svelte.ts
index 5ad959834290130eb2f441d4ad4dd3efcdeddb6e..06b8bc53eed7e02b1dd7ef7b76625bce8ec89656 100644
--- a/ui/src/model/model.svelte.ts
+++ b/ui/src/model/model.svelte.ts
@@ -39,6 +39,11 @@ export const CLUSTER_REREAD_MS = 5_000;
  * cadence): one the next generation undoes is marked done by the sweep, with no event.
  */
 export const REMOVALS_REREAD_MS = 30_000;
+/**
+ * The pages of the pipelines' actions read at most, each up to the server's scan limit, while a
+ * paused or stopped pipeline's newest action isn't found yet (who paused it, and when).
+ */
+export const ACTIONS_PAGES = 20;
 
 export type Part =
   | 'pipelines'
@@ -90,6 +95,13 @@ const LEASES = 'lease.lost,lease.takeover';
 /** An action that was carried out: a refused one is recorded under the same kind. */
 const accepted = (e: EventItem) => ACTIONS.split(',').includes(e.kind) && e.outcome === 'accepted';
 
+/** Keeps `e` as its pipeline's action when it is newer than the one kept. */
+function keepNewest(actions: Record<string, EventItem>, e: EventItem): void {
+  if (!accepted(e) || e.pipeline === undefined) return;
+  const had = actions[e.pipeline];
+  if (had === undefined || (at(had.at) ?? 0) < (at(e.at) ?? 0)) actions[e.pipeline] = e;
+}
+
 /** `r` with only the keys in `keep`. */
 function only<T>(r: Record<string, T>, keep: Set<string>): Record<string, T> {
   return Object.fromEntries(Object.entries(r).filter(([k]) => keep.has(k)));
@@ -118,6 +130,8 @@ export class Model {
   #api: Client;
   #pending = new Set<Part>();
   #timer: ReturnType<typeof setTimeout> | undefined;
+  /** The pipelines' read under way, which the actions' read waits for before reading on. */
+  #pipelines: Promise<void> | null = null;
 
   constructor(api: Client) {
     this.#api = api;
@@ -125,7 +139,13 @@ export class Model {
 
   /** Reads `parts` (every part by default), each on its own. */
   async load(parts: Part[] = PARTS): Promise<void> {
-    await Promise.all(parts.map((p) => this.#loadPart(p)));
+    await Promise.all(
+      parts.map((p) => {
+        const read = this.#loadPart(p);
+        if (p === 'pipelines') this.#pipelines = read;
+        return read;
+      }),
+    );
   }
 
   /** Follows `live`; returns the way to stop. */
@@ -194,9 +214,7 @@ export class Model {
     }
     if (this.facts.events.some((x) => x.key === e.key)) return;
     this.facts.events = [e, ...this.facts.events].slice(0, EVENTS_READ);
-    if (accepted(e) && e.pipeline !== undefined) {
-      this.facts.actions[e.pipeline] = e;
-    }
+    keepNewest(this.facts.actions, e);
     this.#reread(partsOf(e.kind));
   }
 
@@ -270,12 +288,20 @@ export class Model {
           ).events;
           break;
         case 'actions': {
-          const { events } = await this.#api.get<{ events: EventItem[] }>(
-            `/v1/events?kind=${ACTIONS}&limit=1000`,
-          );
-          const newest: Record<string, EventItem> = {};
-          for (const e of events) if (accepted(e) && e.pipeline !== undefined) newest[e.pipeline] ??= e;
-          f.actions = newest;
+          // A page stops at the server's scan limit and names where to go on: read on while a
+          // paused or stopped pipeline's action isn't found, the first page drawn already.
+          const read = `/v1/events?kind=${ACTIONS}&limit=1000`;
+          let page = await this.#api.get<{ events: EventItem[]; next?: string | null }>(read);
+          for (const e of page.events) keepNewest(f.actions, e);
+          await this.#pipelines;
+          const missing = () =>
+            f.pipelines.some(
+              (p) => (p.desired_state === 'paused' || p.desired_state === 'stopped') && f.actions[p.id] === undefined,
+            );
+          for (let pages = 1; pages < ACTIONS_PAGES && page.next != null && missing(); pages++) {
+            page = await this.#api.get(`${read}&after=${encodeURIComponent(page.next)}`);
+            for (const e of page.events) keepNewest(f.actions, e);
+          }
           break;
         }
         case 'leases': {
````

`ui/src/model/types.ts`:

````diff
diff --git a/ui/src/model/types.ts b/ui/src/model/types.ts
index 160c62cbf5f8ec179c858a7224f175021e63bf6c..1110f3595d6bf251b4f1a32c3091e7e1af32e1fa 100644
--- a/ui/src/model/types.ts
+++ b/ui/src/model/types.ts
@@ -226,6 +226,79 @@ export interface EventItem {
   note?: string;
   /** How an action ended: `accepted`, `unchanged`, `refused`, `denied`. */
   outcome?: string;
+  /** What else was recorded of it, by name (`why`, `lease`, `resumed from`). */
+  detail?: Record<string, string>;
+}
+
+/** `GET /v1/config/generations`' generation: who published it, from which node's file, and why. */
+export interface Generation {
+  generation: number;
+  /** Its text's fingerprint under the cluster's key; `null` when which text it is can't be said. */
+  hash: string | null;
+  /** The generation the cluster runs. */
+  current: boolean;
+  /** The node whose file it is; none of these for a generation nothing recorded. */
+  node?: string;
+  at?: string;
+  /** Who asked for it; `null` for a bootstrap. */
+  by?: { name: string; role: string } | null;
+  note?: string | null;
+  /** What it changed (`2 pipelines changed · 1 restart pending`), or `bootstrap`. */
+  summary?: string | null;
+}
+
+/** `GET /v1/config/generations/{generation}`: one generation and its text, secrets masked. */
+export interface GenerationText extends Generation {
+  text: string;
+}
+
+/** What a reload of a change does (`GET /v1/config/diff`). */
+export type ChangeClass = 'in_place' | 'tables' | 'pipeline_restart' | 'node_restart' | 'fixed';
+
+/** `GET /v1/config/diff`: what differs between two generations as written, secrets masked. */
+export interface ConfigDiff {
+  from: number;
+  to: number;
+  pipelines: { added: string[]; removed: string[] };
+  /** Outside the pipelines added and removed; a path names a pipeline by its id. */
+  changes: { path: string; class: ChangeClass; before: string | null; after: string | null }[];
+}
+
+/** A changed field as a check reports it: `r` in place, `pr` a pipeline restart, `proc` a node's. */
+export interface FieldChange {
+  path: string;
+  class: 'r' | 'pr_if_table_set_changes' | 'pr' | 'proc';
+}
+
+/** A pipeline a reload adds, removes or changes. */
+export type PipelineChange =
+  | { change: 'added'; id: string; name: string }
+  | { change: 'removed'; id: string; name: string }
+  | { change: 'modified'; id: string; name: string; renamed_from: string | null; restart: boolean; fields: FieldChange[] };
+
+/** One problem a check found: its rule (`V-052`), where, and why. */
+export interface Diagnostic {
+  path: string;
+  rule: string;
+  severity: 'error' | 'warning';
+  loc?: { line: number; column: number };
+  message: string;
+}
+
+/** `POST /v1/…/config/validate`'s 200: the file loads; what a reload of it would change. */
+export interface Checked {
+  valid: true;
+  against_generation: number;
+  warnings: Diagnostic[];
+  /** Whether its secrets were compared with the running ones (a node's file), or not (a body). */
+  secrets_compared: boolean;
+  changes: { globals: FieldChange[]; pipelines: PipelineChange[] };
+}
+
+/** A refused check or reload's body (422): why, and the report. */
+export interface Refused {
+  error: string;
+  report?: { valid: false; errors: Diagnostic[]; warnings: Diagnostic[] };
 }
 
 /** `GET /v1/history`'s series: points `[unix seconds, value]`, oldest first. */
````

- [ ] **Step 4: Run the tests and the gates**

Run `(cd ui && npm test)`: 291 passed. Then

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
(cd ui && npm run check && npm test && npm run build)
```

Expected: no output from the first three; every test passes; svelte-check reports 0 errors and
0 warnings.

- [ ] **Step 5: Commit**

```bash
git add -A ui/src/lib/api.test.ts ui/src/lib/api.ts ui/src/model/model.svelte.ts ui/src/model/model.test.ts ui/src/model/types.ts
git commit -m "feat(ui): a text sent as it is, a refusal's whole answer; the Overview's actions read past the events' scan limit"
```

---

### Task 2: The Events page's view and reads (`ui/src/events/{view.ts,page.svelte.ts}`)

**Files:**
- Create: `ui/src/events/fixtures.ts`
- Create: `ui/src/events/page.svelte.ts`
- Create: `ui/src/events/page.test.ts`
- Create: `ui/src/events/view.test.ts`
- Create: `ui/src/events/view.ts`

**Interfaces:**
- Consumes: Task 1's `EventItem`, `Client`; `lib/format.ts`'s `iso`, `at`, `stamp`; M13f's
  `Live` (`on`, `onResync`).
- Produces (D-M16d.2, D-M16d.3):
  - `view.ts`:
    - The view: `RANGES`, `RangeId`, `DEFAULT_RANGE`, `SHOWS`, `Show`, `EventsQuery`,
      `parseQuery(p)`, `queryString(q)`.
    - The span and the server's part: `spanOf(q, now)`, `serverFilter(q, span)`,
      `serverKey(q)`.
    - The chips and the list: `shows(e, show)`, `counts(events)`, `view(events, q)`,
      `tagOf(kind)`, `Tone`, `toneOf(e)`, `TONES`.
    - The histogram: `Bar`, `Histogram`, `histogram(events, q, span)`, `timeAt(h, x)`.
    - An event opened: `days(events, now)`, `RELATED_WITHIN_MS`, `RELATED_SHOWN`,
      `related(e, events)`, `details(e)`.
  - `page.svelte.ts`:
    - `EVENTS_PAGE` = 1000, `EVENTS_HELD` = 5000.
    - `EventsPage`, with `events`, `capped`, `reading`, `fresh` and `read`, and
      `load(q, known?)`, `follow(live)`, `arrived(e)`, `showFresh()`.
    - `takes(q, e)`, `oldest(events)`.
  - `fixtures.ts`: `timeline()` (mockup 09's eight events).

- [ ] **Step 1: Write the failing tests**

The view in the address; the server asked for the span and its filters only. Each chip counts and
the histogram draws the chip's events; days, related events. The reads page after page and the
cap; the stream's events held; a read replaced; the known events first.

`ui/src/events/fixtures.ts`:

````diff
diff --git a/ui/src/events/fixtures.ts b/ui/src/events/fixtures.ts
new file mode 100644
index 0000000000000000000000000000000000000000..0ece365258300acf767e2f6274a8285800e206d5
--- /dev/null
+++ b/ui/src/events/fixtures.ts
@@ -0,0 +1,31 @@
+// Mockup 09's timeline, newest first: a person's actions, a takeover, a halt, a refusal, a
+// generation, and yesterday's failed job.
+
+import { event, iso, NOW } from '../model/fixtures';
+import type { EventItem } from '../model/types';
+
+const MIN = 60_000;
+const oleksii = { name: 'Oleksii', role: 'operator' };
+const bot = { name: 'ci-bot', role: 'operator' };
+
+export function timeline(): EventItem[] {
+  return [
+    event({ key: 'e1', kind: 'action.snapshot.start', at: iso(NOW - MIN), pipeline: 'crm-pg', object: 'crm.contacts', text: 'started job 5e2f0a1b on crm-pg · crm.contacts', actor: oleksii, outcome: 'accepted' }),
+    event({
+      key: 'e2',
+      kind: 'lease.takeover',
+      at: iso(NOW - 7 * MIN),
+      pipeline: 'orders-pg',
+      node: 'node-b',
+      severity: 'warning',
+      text: 'orders-pg taken over by node-b from node-a · epoch 6 → 7',
+      detail: { why: 'node-a missed 3 lease renewals', lease: 'expired 13:54:49 · taken 13:55:30 · epoch 7' },
+    }),
+    event({ key: 'e3', kind: 'member.suspect', at: iso(NOW - 8 * MIN), object: 'node-a', node: 'node-c', severity: 'warning', text: 'node-a suspected (by node-c)' }),
+    event({ key: 'e4', kind: 'table.halted', at: iso(NOW - 21 * MIN), pipeline: 'orders-pg', object: 'public.refunds', severity: 'error', text: 'public.refunds in orders-pg · UNSAFE_DDL: amount int → text' }),
+    event({ key: 'e5', kind: 'action.snapshot.start', at: iso(NOW - 32 * MIN), pipeline: 'ledger-my', text: 'started job 7c3a9d5e on ledger-my · 3 tables · truncate', actor: bot, outcome: 'accepted' }),
+    event({ key: 'e6', kind: 'action.denied', at: iso(NOW - 64 * MIN), object: 'node-c', severity: 'warning', text: 'shut down node-c — refused: needs admin', actor: bot, outcome: 'denied' }),
+    event({ key: 'e7', kind: 'config.published', at: iso(NOW - 240 * MIN), text: 'generation 42 published · 2 pipelines changed, 1 restart pending', actor: oleksii, note: 'apply sink.prefix' }),
+    event({ key: 'e8', kind: 'job.failed', at: iso(NOW - 14 * 60 * MIN - 22 * MIN), pipeline: 'crm-pg', object: 'crm-pg~a41c2b10', severity: 'error', text: 'snapshot job a41c2b10 of crm-pg failed: SNAPSHOT_TIMEOUT' }),
+  ];
+}
````

`ui/src/events/page.test.ts`:

````diff
diff --git a/ui/src/events/page.test.ts b/ui/src/events/page.test.ts
new file mode 100644
index 0000000000000000000000000000000000000000..9839e66f1870ba4216856b9c54a4227d8c86aa60
--- /dev/null
+++ b/ui/src/events/page.test.ts
@@ -0,0 +1,145 @@
+import { describe, expect, it } from 'vitest';
+import { HttpError, type Client } from '../lib/api';
+import type { Live } from '../lib/live.svelte';
+import { event, iso, NOW } from '../model/fixtures';
+import type { EventItem } from '../model/types';
+import { timeline } from './fixtures';
+import { EVENTS_HELD, EVENTS_PAGE, EventsPage } from './page.svelte';
+import { parseQuery } from './view';
+
+const DAY = 86_400_000;
+const q = (s = '') => parseQuery(new URLSearchParams(s));
+const READ = `/v1/events?since=${encodeURIComponent(iso(NOW - DAY))}&limit=${EVENTS_PAGE}`;
+
+function api(answers: Record<string, unknown | (() => Promise<unknown>)>): Client & { asked: string[] } {
+  const asked: string[] = [];
+  return {
+    asked,
+    get: async <T,>(path: string) => {
+      asked.push(path);
+      const a = answers[path];
+      if (typeof a === 'function') return (await a()) as T;
+      if (a instanceof HttpError) throw a;
+      if (a === undefined) throw new HttpError(503, `${path} is unavailable`);
+      return a as T;
+    },
+    send: async () => {
+      throw new Error('nothing is sent');
+    },
+  };
+}
+
+const live = () => {
+  const handlers: Record<string, ((d: unknown) => void)[]> = {};
+  const resyncs: (() => void)[] = [];
+  return {
+    on: (kind: string, f: (d: unknown) => void) => ((handlers[kind] ??= []).push(f), () => {}),
+    onResync: (f: () => void) => (resyncs.push(f), () => {}),
+    emit: (kind: string, d: unknown) => handlers[kind]?.forEach((f) => f(d)),
+    resync: () => resyncs.forEach((f) => f()),
+  };
+};
+
+const many = (n: number, from: number): EventItem[] =>
+  Array.from({ length: n }, (_, i) => event({ key: `k${from + i}`, kind: 'member.alive', at: iso(NOW - (from + i) * 1000) }));
+
+describe("the events page's events", () => {
+  it('reads the range page after page from the newest, each page shown as it comes', async () => {
+    const p = new EventsPage(
+      api({
+        [READ]: { events: timeline().slice(0, 4), next: 'events/2026-11-25/k4' },
+        [`${READ}&after=${encodeURIComponent('events/2026-11-25/k4')}`]: { events: timeline().slice(4), next: null },
+      }),
+      () => NOW,
+    );
+    await p.load(q());
+    expect(p.events.map((e) => e.key)).toEqual(['e1', 'e2', 'e3', 'e4', 'e5', 'e6', 'e7', 'e8']);
+    expect(p).toMatchObject({ capped: false, reading: false, read: { at: NOW, error: null } });
+  });
+
+  it(`holds at most ${EVENTS_HELD} events, and says the range goes on past them`, async () => {
+    const answers: Record<string, unknown> = { [READ]: { events: many(1000, 0), next: 'n1' } };
+    for (let i = 1; i < 8; i++) answers[`${READ}&after=n${i}`] = { events: many(1000, i * 1000), next: `n${i + 1}` };
+    const client = api(answers);
+    const p = new EventsPage(client, () => NOW);
+    await p.load(q());
+    expect(p.events).toHaveLength(EVENTS_HELD);
+    expect(p.capped).toBe(true);
+    expect(client.asked).toHaveLength(5);
+  });
+
+  it('drops a read the address replaced, and keeps what it had when a read fails', async () => {
+    let release: () => void = () => {};
+    const slow = new Promise<void>((r) => (release = r));
+    const people = `/v1/events?since=${encodeURIComponent(iso(NOW - DAY))}&actor=ci-bot&limit=${EVENTS_PAGE}`;
+    const client = api({
+      [READ]: async () => (await slow, { events: timeline() }),
+      [people]: { events: [timeline()[4]] },
+    });
+    const p = new EventsPage(client, () => NOW);
+    const first = p.load(q());
+    await p.load(q('actor=ci-bot'));
+    release();
+    await first;
+    expect(p.events.map((e) => e.key)).toEqual(['e5']);
+    const failing = new EventsPage(api({}), () => NOW);
+    await failing.load(q(), timeline());
+    expect(failing.events).toHaveLength(8);
+    expect(failing.read.error).toBe(`${READ} is unavailable`);
+  });
+
+  it("holds the events that arrive above the list, once each, when the range ends now and its filters take them", async () => {
+    const p = new EventsPage(api({ [READ]: { events: timeline() } }), () => NOW);
+    const l = live();
+    p.follow(l as unknown as Live);
+    await p.load(q());
+    const next = event({ key: 'new', kind: 'job.completed', at: iso(NOW + 1000), pipeline: 'crm-pg' });
+    l.emit('event', next);
+    l.emit('event', next);
+    l.emit('event', timeline()[0]);
+    expect(p.fresh.map((e) => e.key)).toEqual(['new']);
+    expect(p.events).toHaveLength(8);
+    p.showFresh();
+    expect(p.events.map((e) => e.key).slice(0, 2)).toEqual(['new', 'e1']);
+    expect(p.fresh).toEqual([]);
+    // Another actor's, or a past range's: not this page's.
+    const mine = new EventsPage(api({ [`/v1/events?since=${encodeURIComponent(iso(NOW - DAY))}&actor=ci-bot&limit=${EVENTS_PAGE}`]: { events: [] } }), () => NOW);
+    mine.follow(l as unknown as Live);
+    await mine.load(q('actor=ci-bot'));
+    l.emit('event', event({ key: 'other', kind: 'action.pipeline.pause', at: iso(NOW), actor: { name: 'Oleksii', role: 'operator' } }));
+    expect(mine.fresh).toEqual([]);
+    const past = new EventsPage(api({}), () => NOW);
+    past.follow(l as unknown as Live);
+    await past.load(q('since=2026-11-20T00:00:00Z&until=2026-11-21T00:00:00Z'));
+    l.emit('event', event({ key: 'late', kind: 'member.alive', at: iso(NOW) }));
+    expect(past.fresh).toEqual([]);
+  });
+
+  it('reads its range again after the stream resyncs', async () => {
+    const client = api({ [READ]: { events: timeline() } });
+    const p = new EventsPage(client, () => NOW);
+    const l = live();
+    p.follow(l as unknown as Live);
+    await p.load(q());
+    l.resync();
+    await Promise.resolve();
+    expect(client.asked).toEqual([READ, READ]);
+  });
+
+  it('shows at once the known events its span and filters take, then what it reads', async () => {
+    let release: () => void = () => {};
+    const slow = new Promise<void>((r) => (release = r));
+    const people = `/v1/events?since=${encodeURIComponent(iso(NOW - DAY))}&actor=ci-bot&limit=${EVENTS_PAGE}`;
+    const p = new EventsPage(api({ [people]: async () => (await slow, { events: [timeline()[4], timeline()[5]] }) }), () => NOW);
+    const old = event({ key: 'old', kind: 'member.alive', at: iso(NOW - 2 * DAY), actor: { name: 'ci-bot', role: 'operator' } });
+    const reading = p.load(q('actor=ci-bot'), [...timeline(), old]);
+    expect(p.events.map((e) => e.key)).toEqual(['e5', 'e6']);
+    release();
+    await reading;
+    expect(p.events.map((e) => e.key)).toEqual(['e5', 'e6']);
+    // The same query again keeps what it holds while it reads.
+    const again = p.load(q('actor=ci-bot'), []);
+    expect(p.events).toHaveLength(2);
+    await again;
+  });
+});
````

`ui/src/events/view.test.ts`:

````diff
diff --git a/ui/src/events/view.test.ts b/ui/src/events/view.test.ts
new file mode 100644
index 0000000000000000000000000000000000000000..555729ad3be816749b7c3764eb7aafb02e888456
--- /dev/null
+++ b/ui/src/events/view.test.ts
@@ -0,0 +1,112 @@
+import { describe, expect, it } from 'vitest';
+import { event, iso, NOW } from '../model/fixtures';
+import { timeline } from './fixtures';
+import {
+  counts,
+  days,
+  details,
+  histogram,
+  parseQuery,
+  queryString,
+  related,
+  serverFilter,
+  spanOf,
+  tagOf,
+  timeAt,
+  toneOf,
+  view,
+} from './view';
+
+const MIN = 60_000;
+const HOUR = 60 * MIN;
+const q = (s = '') => parseQuery(new URLSearchParams(s));
+
+describe('the events page', () => {
+  it('keeps its view in the address, the last 24 hours by default', () => {
+    expect(q()).toMatchObject({ range: '24h', since: null, until: null, show: 'all', object: null, event: null });
+    expect(queryString(q())).toBe('');
+    const custom = q('since=2026-11-20T00:00:00Z&until=2026-11-21T00:00:00Z&show=people&actor=ci-bot&q=pause&event=e7');
+    expect(custom).toMatchObject({ range: null, since: Date.UTC(2026, 10, 20), until: Date.UTC(2026, 10, 21), show: 'people', actor: 'ci-bot' });
+    expect(queryString(custom)).toBe(
+      '?since=2026-11-20T00%3A00%3A00.000Z&until=2026-11-21T00%3A00%3A00.000Z&show=people&actor=ci-bot&q=pause&event=e7',
+    );
+    expect(queryString(q('since=7d&from=2026-11-25T11:00:00Z&to=2026-11-25T14:20:00Z'))).toBe(
+      '?since=7d&from=2026-11-25T11%3A00%3A00.000Z&to=2026-11-25T14%3A20%3A00.000Z',
+    );
+    // What isn't a view is left out: an unknown chip shows everything, a bad time no range.
+    expect(q('show=nothing&since=yesterday')).toMatchObject({ show: 'all', range: '24h', since: null });
+  });
+
+  it('asks the server for its span and the filters the server applies, not the chips', () => {
+    const view = q('since=1h&show=problems&object=orders-pg&node=node-b&q=lease');
+    expect(spanOf(view, NOW)).toEqual({ since: NOW - HOUR, until: NOW });
+    expect(serverFilter(view, spanOf(view, NOW))).toBe(`since=${encodeURIComponent(iso(NOW - HOUR))}&object=orders-pg&node=node-b&q=lease`);
+    const custom = q('since=2026-11-20T00:00:00Z&until=2026-11-21T00:00:00Z');
+    expect(serverFilter(custom, spanOf(custom, NOW))).toBe(
+      `since=${encodeURIComponent('2026-11-20T00:00:00.000Z')}&until=${encodeURIComponent('2026-11-21T00:00:00.000Z')}`,
+    );
+  });
+
+  it("counts what each chip shows: problems, people's actions, the cluster, config, snapshots, schema", () => {
+    expect(counts(timeline())).toEqual({ all: 8, problems: 5, people: 4, cluster: 2, config: 1, snapshots: 3, schema: 1 });
+    expect(view(timeline(), q('show=people')).map((e) => e.key)).toEqual(['e1', 'e5', 'e6', 'e7']);
+    expect(view(timeline(), q(`from=${iso(NOW - 30 * MIN)}&to=${iso(NOW - 5 * MIN)}`)).map((e) => e.key)).toEqual(['e2', 'e3', 'e4']);
+  });
+
+  it("tags each event by what it is, as mockup 09 does, and colours it by how serious it is or who did it", () => {
+    expect(timeline().map((e) => tagOf(e.kind))).toEqual([
+      'action · snapshot',
+      'cluster · takeover',
+      'cluster · suspect',
+      'table · halted',
+      'action · snapshot',
+      'action · denied',
+      'config · generation',
+      'snapshot · failed',
+    ]);
+    expect(timeline().map(toneOf)).toEqual(['blue', 'orange', 'orange', 'red', 'blue', 'orange', 'blue', 'red']);
+  });
+
+  it("draws the day a bar every 15 min, each bar's events by colour, the chip's only", () => {
+    const h = histogram(timeline(), q(), spanOf(q(), NOW));
+    expect(h.bucket).toBe(15 * MIN);
+    expect(h.bars.length).toBe(97);
+    expect(h.bars.reduce((n, b) => n + b.total, 0)).toBe(8);
+    const last = h.bars.at(-1)!;
+    expect(last).toMatchObject({ start: Date.UTC(2026, 10, 25, 14, 0), total: 1, n: { blue: 1, red: 0, orange: 0, neutral: 0 } });
+    expect(histogram(timeline(), q('show=problems'), spanOf(q(), NOW)).bars.reduce((n, b) => n + b.total, 0)).toBe(5);
+    expect(h.max).toBe(2);
+    // A drag across it names times: its first bar's start to its last bar's end.
+    expect(timeAt(h, 0)).toBe(h.bars[0].start);
+    expect(timeAt(h, 1)).toBe(last.end);
+    expect(histogram(timeline(), q('since=30d'), spanOf(q('since=30d'), NOW)).bucket).toBe(6 * HOUR);
+  });
+
+  it('lists the events by day, today first', () => {
+    // Local times: the day a person sees.
+    const now = new Date(2026, 10, 25, 14, 2).getTime();
+    const at = (d: number, h: number) => event({ key: `${d}-${h}`, kind: 'member.alive', at: iso(new Date(2026, 10, d, h).getTime()) });
+    const grouped = days([at(25, 13), at(25, 0), at(24, 23), at(22, 9)], now);
+    expect(grouped.map((d) => [d.day, d.events.length])).toEqual([
+      ['Today', 2],
+      ['Yesterday', 1],
+      ['11-22', 1],
+    ]);
+  });
+
+  it('opens an event: what was recorded of it, then the events around it that name the same thing', () => {
+    const [, takeover, , halted] = timeline();
+    expect(details(takeover)).toEqual([
+      ['Why', 'node-a missed 3 lease renewals'],
+      ['Lease', 'expired 13:54:49 · taken 13:55:30 · epoch 7'],
+      ['Recorded by', 'node-b'],
+    ]);
+    expect(related(takeover, timeline()).map((e) => e.key)).toEqual(['e4']);
+    expect(details(timeline()[6])).toEqual([
+      ['By', 'Oleksii (operator)'],
+      ['Note', 'apply sink.prefix'],
+      ['Recorded by', 'n1'],
+    ]);
+    expect(related(halted, timeline()).map((e) => e.key)).toEqual(['e2']);
+  });
+});
````

- [ ] **Step 2: Run them to see them fail**

Run: `(cd ui && npm test)`
Expected: 291 passed, and two files can't load: `events/view.test.ts` (`./view` isn't there) and
`events/page.test.ts` (`./page.svelte`).

- [ ] **Step 3: Implement**

`ui/src/events/page.svelte.ts`:

````diff
diff --git a/ui/src/events/page.svelte.ts b/ui/src/events/page.svelte.ts
new file mode 100644
index 0000000000000000000000000000000000000000..18d32e0cc2d0a5f9725a49dc1fa367d898fbe8e4
--- /dev/null
+++ b/ui/src/events/page.svelte.ts
@@ -0,0 +1,128 @@
+// The Events page's events (Admin_Console §6): the range's, read page after page from the
+// newest, each page drawn as it comes; at most `EVENTS_HELD`, and it says so. The server
+// filters; the chips and the histogram's narrowing are drawn from what was read. Events that
+// arrive live wait above the list until asked for: the list doesn't move while it is read.
+
+import type { Client } from '../lib/api';
+import type { Live } from '../lib/live.svelte';
+import type { PartRead } from '../lib/notices';
+import { at } from '../model/facts';
+import type { EventItem } from '../model/types';
+import { serverFilter, serverKey, spanOf, type EventsQuery } from './view';
+
+/** The events one read asks for: the server's most. */
+export const EVENTS_PAGE = 1000;
+/** The most events the page holds: past them it says where it stopped. */
+export const EVENTS_HELD = 5000;
+
+type Page = { events: EventItem[]; next?: string | null };
+
+export class EventsPage {
+  /** The range's events read, newest first. */
+  events = $state<EventItem[]>([]);
+  /** Read past `EVENTS_HELD`: the range goes on before the oldest held. */
+  capped = $state(false);
+  /** Pages are still being read. */
+  reading = $state(false);
+  /** Events that arrived live, newest first, held until asked for. */
+  fresh = $state<EventItem[]>([]);
+  read = $state<PartRead>({ at: null, error: null });
+
+  #api: Client;
+  #now: () => number;
+  #query: EventsQuery | null = null;
+  /** The server's part of the last query read: another drops the events held. */
+  #key: string | null = null;
+  /** Counts the reads: a read the address replaced stops. */
+  #reads = 0;
+
+  constructor(api: Client, now: () => number = Date.now) {
+    this.#api = api;
+    this.#now = now;
+  }
+
+  /**
+   * Reads `q`'s events from the newest, page after page; a new query's read replaces it. A query
+   * the server reads otherwise shows at once those of `known` (the console's newest events) its
+   * span and filters take (Admin_Console §8: now first).
+   */
+  async load(q: EventsQuery, known: EventItem[] = []): Promise<void> {
+    const n = ++this.#reads;
+    this.#query = q;
+    const span = spanOf(q, this.#now());
+    if (serverKey(q) !== this.#key) {
+      this.#key = serverKey(q);
+      this.events = known.filter((e) => {
+        const t = at(e.at) ?? 0;
+        return t >= span.since && t < span.until && takes(q, e);
+      });
+      this.capped = false;
+    }
+    const base = `/v1/events?${serverFilter(q, span)}&limit=${EVENTS_PAGE}`;
+    this.reading = true;
+    this.fresh = [];
+    let held: EventItem[] = [];
+    let after: string | null = null;
+    try {
+      do {
+        const path: string = after === null ? base : `${base}&after=${encodeURIComponent(after)}`;
+        const page: Page = await this.#api.get<Page>(path);
+        if (n !== this.#reads) return;
+        held = [...held, ...page.events].slice(0, EVENTS_HELD);
+        after = page.next ?? null;
+        this.events = held;
+        this.capped = after !== null && held.length >= EVENTS_HELD;
+      } while (after !== null && !this.capped);
+      this.read = { at: this.#now(), error: null };
+    } catch (e) {
+      if (n !== this.#reads) return;
+      this.read = { at: this.read.at, error: e instanceof Error ? e.message : String(e) };
+    } finally {
+      if (n === this.#reads) this.reading = false;
+    }
+  }
+
+  /** Follows `live`: an event the page's read would take waits in `fresh`. Returns the way to stop. */
+  follow(live: Live): () => void {
+    const stops = [
+      live.on('event', (d) => this.arrived(d as EventItem)),
+      live.onResync(() => {
+        if (this.#query !== null) void this.load(this.#query);
+      }),
+    ];
+    return () => {
+      for (const stop of stops) stop();
+    };
+  }
+
+  /** An event from the stream: kept once, when the page's range ends now and its filters take it. */
+  arrived(e: EventItem): void {
+    const q = this.#query;
+    if (q === null || q.range === null || !takes(q, e)) return;
+    if (this.fresh.some((x) => x.key === e.key) || this.events.some((x) => x.key === e.key)) return;
+    this.fresh = [e, ...this.fresh];
+  }
+
+  /** The events that arrived join the list, at its top. */
+  showFresh(): void {
+    this.events = [...this.fresh, ...this.events].slice(0, EVENTS_HELD);
+    this.fresh = [];
+  }
+}
+
+/** Whether the server's filters of `q` take `e`: object, actor, node, text. */
+export function takes(q: EventsQuery, e: EventItem): boolean {
+  const lower = q.q?.toLowerCase() ?? null;
+  return (
+    (q.object === null || e.pipeline === q.object || e.object === q.object) &&
+    (q.actor === null || e.actor?.name === q.actor) &&
+    (q.node === null || e.node === q.node) &&
+    (lower === null || e.text.toLowerCase().includes(lower) || (e.note?.toLowerCase().includes(lower) ?? false))
+  );
+}
+
+/** The time of the oldest event held, `null` with none. */
+export function oldest(events: EventItem[]): number | null {
+  const last = events.at(-1);
+  return last === undefined ? null : at(last.at);
+}
````

`ui/src/events/view.ts`:

````diff
diff --git a/ui/src/events/view.ts b/ui/src/events/view.ts
new file mode 100644
index 0000000000000000000000000000000000000000..2302a864e5c1c6aefe3bf6d18796e874812df31f
--- /dev/null
+++ b/ui/src/events/view.ts
@@ -0,0 +1,291 @@
+// The Events page's view (Admin_Console §4, §6; mockup 09): the range and the filters in the
+// address, what each chip shows, each event's tag, the histogram's bars, the days, and the events
+// around one. The server filters by time, object, actor, node and text; the chips and the
+// histogram's narrowing are the page's own, over the events it read.
+
+import { at } from '../model/facts';
+import type { EventItem } from '../model/types';
+import { clock } from '../lib/format';
+
+const MIN = 60_000;
+const HOUR = 60 * MIN;
+const DAY = 24 * HOUR;
+
+/** The ranges a click picks, ending now; `custom` is `since` (and `until`) as times. */
+export const RANGES = [
+  { id: '1h', label: '1 h', ms: HOUR, bucket: MIN },
+  { id: '24h', label: '24 h', ms: DAY, bucket: 15 * MIN },
+  { id: '7d', label: '7 d', ms: 7 * DAY, bucket: 2 * HOUR },
+  { id: '30d', label: '30 d', ms: 30 * DAY, bucket: 6 * HOUR },
+] as const;
+export type RangeId = (typeof RANGES)[number]['id'];
+export const DEFAULT_RANGE: RangeId = '24h';
+
+export const SHOWS = [
+  { id: 'all', label: 'Everything' },
+  { id: 'problems', label: 'Problems' },
+  { id: 'people', label: "People's actions" },
+  { id: 'cluster', label: 'Cluster' },
+  { id: 'config', label: 'Config' },
+  { id: 'snapshots', label: 'Snapshots' },
+  { id: 'schema', label: 'Schema' },
+] as const;
+export type Show = (typeof SHOWS)[number]['id'];
+
+/** The page's view, as its address says it. Times are ms. */
+export interface EventsQuery {
+  /** A range ending now, or `null` for `since` and `until` as times. */
+  range: RangeId | null;
+  since: number | null;
+  until: number | null;
+  /** The histogram's narrowing: only the events in `[from, to)`. */
+  from: number | null;
+  to: number | null;
+  show: Show;
+  object: string | null;
+  actor: string | null;
+  node: string | null;
+  q: string | null;
+  /** The event opened, by its key. */
+  event: string | null;
+}
+
+const time = (v: string | null): number | null => {
+  if (v === null || v === '') return null;
+  const t = Date.parse(v);
+  return Number.isNaN(t) ? null : t;
+};
+const text = (v: string | null): string | null => (v === null || v.trim() === '' ? null : v);
+
+export function parseQuery(p: URLSearchParams): EventsQuery {
+  const since = p.get('since');
+  const range = RANGES.find((r) => r.id === since)?.id ?? null;
+  const show = SHOWS.find((s) => s.id === p.get('show'))?.id ?? 'all';
+  const custom = range === null ? time(since) : null;
+  return {
+    range: range ?? (custom === null ? DEFAULT_RANGE : null),
+    since: custom,
+    until: custom === null ? null : time(p.get('until')),
+    from: time(p.get('from')),
+    to: time(p.get('to')),
+    show,
+    object: text(p.get('object')),
+    actor: text(p.get('actor')),
+    node: text(p.get('node')),
+    q: text(p.get('q')),
+    event: text(p.get('event')),
+  };
+}
+
+const iso = (ms: number) => new Date(ms).toISOString();
+
+/** The query part of the page's address: what differs from the default view. */
+export function queryString(q: EventsQuery): string {
+  const p = new URLSearchParams();
+  if (q.range !== null && q.range !== DEFAULT_RANGE) p.set('since', q.range);
+  if (q.range === null && q.since !== null) p.set('since', iso(q.since));
+  if (q.range === null && q.until !== null) p.set('until', iso(q.until));
+  if (q.from !== null && q.to !== null) {
+    p.set('from', iso(q.from));
+    p.set('to', iso(q.to));
+  }
+  if (q.show !== 'all') p.set('show', q.show);
+  for (const k of ['object', 'actor', 'node', 'q', 'event'] as const) {
+    const v = q[k];
+    if (v !== null) p.set(k, v);
+  }
+  const s = p.toString();
+  return s === '' ? '' : `?${s}`;
+}
+
+/** The span the page reads: `[since, until)`, ending now for a range. */
+export function spanOf(q: EventsQuery, now: number): { since: number; until: number } {
+  if (q.range !== null) return { since: now - RANGES.find((r) => r.id === q.range)!.ms, until: now };
+  const until = q.until ?? now;
+  return { since: q.since ?? until - DAY, until };
+}
+
+/** What the server reads: the span and the filters it applies (`limit` and `after` are added). */
+export function serverFilter(q: EventsQuery, span: { since: number; until: number }): string {
+  const p = new URLSearchParams();
+  p.set('since', iso(span.since));
+  if (q.range === null) p.set('until', iso(span.until));
+  for (const k of ['object', 'actor', 'node', 'q'] as const) {
+    const v = q[k];
+    if (v !== null) p.set(k, v);
+  }
+  return p.toString();
+}
+
+/** The read the address asks of the server: the page reads again when it changes. */
+export function serverKey(q: EventsQuery): string {
+  return JSON.stringify([q.range, q.since, q.until, q.object, q.actor, q.node, q.q]);
+}
+
+const family = (kind: string) => kind.split('.')[0];
+
+/** Whether `e` is one chip `show` shows. */
+export function shows(e: EventItem, show: Show): boolean {
+  const f = family(e.kind);
+  switch (show) {
+    case 'all':
+      return true;
+    case 'problems':
+      return e.severity !== 'info';
+    case 'people':
+      return e.actor !== undefined;
+    case 'cluster':
+      return f === 'lease' || f === 'member' || f === 'pipeline';
+    case 'config':
+      return f === 'config';
+    case 'snapshots':
+      return f === 'job' || e.kind.startsWith('action.snapshot.');
+    case 'schema':
+      return f === 'schema' || f === 'table';
+  }
+}
+
+/** How many of `events` each chip shows. */
+export function counts(events: EventItem[]): Record<Show, number> {
+  return Object.fromEntries(SHOWS.map((s) => [s.id, events.filter((e) => shows(e, s.id)).length])) as Record<Show, number>;
+}
+
+/** The events the page lists: the chip's, inside the histogram's narrowing; newest first. */
+export function view(events: EventItem[], q: EventsQuery): EventItem[] {
+  return events.filter((e) => {
+    const t = at(e.at) ?? 0;
+    return shows(e, q.show) && (q.from === null || q.to === null || (t >= q.from && t < q.to));
+  });
+}
+
+/** An event's tag, its family then what happened: `cluster · takeover`, `action · snapshot`. */
+export function tagOf(kind: string): string {
+  const [first, second, ...rest] = kind.split('.');
+  const last = rest.at(-1) ?? second ?? '';
+  if (first === 'action') return `action · ${second ?? ''}`;
+  if (first === 'lease' || first === 'member') return `cluster · ${second ?? ''}`;
+  if (first === 'job') return `snapshot · ${second ?? ''}`;
+  if (kind === 'config.published') return 'config · generation';
+  return `${first} · ${last}`;
+}
+
+/** An event's colour on the histogram and in its row: red, orange, a person's blue, or none. */
+export type Tone = 'red' | 'orange' | 'blue' | 'neutral';
+export function toneOf(e: EventItem): Tone {
+  if (e.severity === 'error') return 'red';
+  if (e.severity === 'warning') return 'orange';
+  return e.actor === undefined ? 'neutral' : 'blue';
+}
+
+export const TONES: Tone[] = ['red', 'orange', 'blue', 'neutral'];
+
+export interface Bar {
+  /** Its bucket, `[start, end)` in ms. */
+  start: number;
+  end: number;
+  /** Each tone's count. */
+  n: Record<Tone, number>;
+  total: number;
+}
+
+export interface Histogram {
+  bars: Bar[];
+  bucket: number;
+  /** The tallest bar's count, at least 1. */
+  max: number;
+  /** A label every few bars: `x` is the share of the span from its start. */
+  ticks: { x: number; label: string }[];
+}
+
+/** A custom span's bucket: about 96 bars, on a whole minute, quarter hour, hour or day. */
+function bucketOf(span: number): number {
+  const steps = [MIN, 5 * MIN, 15 * MIN, HOUR, 2 * HOUR, 6 * HOUR, DAY];
+  return steps.find((s) => span / s <= 120) ?? DAY;
+}
+
+/** The events of `span` a bucket a bar, each bar's count by tone. */
+export function histogram(events: EventItem[], q: EventsQuery, span: { since: number; until: number }): Histogram {
+  const bucket = RANGES.find((r) => r.id === q.range)?.bucket ?? bucketOf(span.until - span.since);
+  const first = Math.floor(span.since / bucket) * bucket;
+  const bars: Bar[] = [];
+  for (let s = first; s < span.until; s += bucket) {
+    bars.push({ start: s, end: s + bucket, n: { red: 0, orange: 0, blue: 0, neutral: 0 }, total: 0 });
+  }
+  for (const e of events) {
+    if (!shows(e, q.show)) continue;
+    const t = at(e.at);
+    if (t === null || t < first || t >= span.until) continue;
+    const b = bars[Math.floor((t - first) / bucket)];
+    b.n[toneOf(e)] += 1;
+    b.total += 1;
+  }
+  const max = Math.max(1, ...bars.map((b) => b.total));
+  const whole = span.until - first;
+  const every = Math.max(1, Math.round(bars.length / 5));
+  const ticks = bars
+    .filter((_, i) => i % every === 0)
+    .map((b) => ({ x: (b.start - first) / whole, label: tick(b.start, span.until - span.since) }));
+  return { bars, bucket, max, ticks };
+}
+
+function tick(t: number, span: number): string {
+  if (span <= 2 * DAY) return clock(t);
+  const d = new Date(t);
+  return `${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
+}
+
+/** The time at a share `x` (0–1) of the histogram's width. */
+export function timeAt(h: Histogram, x: number): number {
+  const first = h.bars[0]?.start ?? 0;
+  const last = h.bars.at(-1)?.end ?? first;
+  return Math.round(first + Math.min(1, Math.max(0, x)) * (last - first));
+}
+
+/** `events` under each day's heading, newest first: `Today`, `Yesterday`, then `11-24`. */
+export function days(events: EventItem[], now: number): { day: string; events: EventItem[] }[] {
+  const out: { day: string; events: EventItem[] }[] = [];
+  const today = new Date(now).toDateString();
+  const yesterday = new Date(now - DAY).toDateString();
+  for (const e of events) {
+    const d = new Date(at(e.at) ?? 0);
+    const s = d.toDateString();
+    const day =
+      s === today
+        ? 'Today'
+        : s === yesterday
+          ? 'Yesterday'
+          : `${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
+    const last = out.at(-1);
+    if (last?.day === day) last.events.push(e);
+    else out.push({ day, events: [e] });
+  }
+  return out;
+}
+
+/** How near in time an event is to another to be listed beside it. */
+export const RELATED_WITHIN_MS = 15 * MIN;
+/** The most events listed beside one. */
+export const RELATED_SHOWN = 8;
+
+/** What an event names: its pipeline and its object. */
+const names = (e: EventItem) => [e.pipeline, e.object].filter((n): n is string => n !== undefined);
+
+/** The events within 15 min of `e` that name what it names, oldest first. */
+export function related(e: EventItem, events: EventItem[]): EventItem[] {
+  const t = at(e.at) ?? 0;
+  const mine = new Set(names(e));
+  return events
+    .filter((x) => x.key !== e.key && Math.abs((at(x.at) ?? 0) - t) <= RELATED_WITHIN_MS)
+    .filter((x) => names(x).some((n) => mine.has(n)))
+    .sort((a, b) => (at(a.at) ?? 0) - (at(b.at) ?? 0))
+    .slice(0, RELATED_SHOWN);
+}
+
+/** An opened event's lines: what was recorded of it, then who recorded it. */
+export function details(e: EventItem): [string, string][] {
+  const out: [string, string][] = Object.entries(e.detail ?? {}).map(([k, v]) => [k.charAt(0).toUpperCase() + k.slice(1), v]);
+  if (e.actor !== undefined) out.push(['By', `${e.actor.name} (${e.actor.role})`]);
+  if (e.note !== undefined) out.push(['Note', e.note]);
+  out.push(['Recorded by', e.node]);
+  return out;
+}
````

- [ ] **Step 4: Run the tests and the gates**

Run `(cd ui && npm test)`: 304 passed. Then the gates of Task 1's Step 4.

- [ ] **Step 5: Commit**

```bash
git add -A ui/src/events/fixtures.ts ui/src/events/page.svelte.ts ui/src/events/page.test.ts ui/src/events/view.test.ts ui/src/events/view.ts
git commit -m "feat(ui): the Events page's view in the address, its chips, histogram and related events; its reads page after page, held to 5 000"
```

---

### Task 3: The Events page (`ui/src/events/{Events.svelte,Histogram.svelte}`)

**Files:**
- Modify: `ui/src/App.svelte`
- Modify: `ui/src/App.test.ts`
- Create: `ui/src/events/Events.svelte`
- Create: `ui/src/events/Events.test.ts`
- Create: `ui/src/events/Histogram.svelte`
- Modify: `ui/src/events/view.test.ts`
- Modify: `ui/src/events/view.ts`

**Interfaces:**
- Consumes: Task 2's view and `EventsPage`; M16a's `Model` (`facts.events`, `facts.cluster`,
  `facts.nodes`), `router`'s `query` and `go`; `lib/format.ts`'s `stamp`, `duration`.
- Produces: `view.ts`'s `links(e, nodes)` (its pipeline, job, node, table pages);
  `Events.svelte` (`{ page, model, router, now, stale, last }`); `Histogram.svelte` (`{ h, from, to,
  onPick }`);
  App's `/ui/events`, read once as it opens and again only when the server's filters change.

- [ ] **Step 1: Write the failing tests**

The page lists by day with the chips counting; the address changes in place; a drag narrows; an
event opens with its links and the events around it. New events wait, and a capped read says
where it stopped. A failed read says why, and the retention is named. App reads the range once.

`ui/src/App.test.ts`:

````diff
diff --git a/ui/src/App.test.ts b/ui/src/App.test.ts
index 1d0a8416c23461029b9aef0975f33b0543dd5d0a..cf592dede1ec6c4b7f30195153d3a650c2ad4d64 100644
--- a/ui/src/App.test.ts
+++ b/ui/src/App.test.ts
@@ -193,6 +193,21 @@ describe('the app', () => {
     expect(asked.filter((p) => p.startsWith('/v1/events?object=a&q=public.refunds&'))).toHaveLength(1);
   });
 
+  it("reads the Events page's range once as it opens, and again only for the server's filters", async () => {
+    const asked = serve(operator);
+    const t = await open('/ui/events');
+    expect(t.querySelector('h2')?.textContent).toBe('Events');
+    const ranges = () => asked.filter((p) => p.startsWith('/v1/events?since='));
+    expect(ranges()).toHaveLength(1);
+    (t.querySelectorAll('.chips a')[1] as HTMLAnchorElement).click();
+    await settle();
+    expect(ranges()).toHaveLength(1);
+    (t.querySelector('.ranges a') as HTMLAnchorElement).click();
+    await settle();
+    expect(ranges()).toHaveLength(2);
+    expect(ranges()[1]).toMatch(/^\/v1\/events\?since=[^&]+&limit=1000$/);
+  });
+
   it('shows the Snapshots page from the jobs the console read', async () => {
     serve(operator);
     const t = await open('/ui/snapshots');
````

`ui/src/events/Events.test.ts`:

````diff
diff --git a/ui/src/events/Events.test.ts b/ui/src/events/Events.test.ts
new file mode 100644
index 0000000000000000000000000000000000000000..c87922f9898343bcdc589cafea33c03041e07a60
--- /dev/null
+++ b/ui/src/events/Events.test.ts
@@ -0,0 +1,140 @@
+import { flushSync, mount, unmount } from 'svelte';
+import { afterEach, describe, expect, it } from 'vitest';
+import type { Client } from '../lib/api';
+import { Router } from '../lib/router.svelte';
+import { event, facts, iso, NOW } from '../model/fixtures';
+import { Model } from '../model/model.svelte';
+import Events from './Events.svelte';
+import { timeline } from './fixtures';
+import { EventsPage } from './page.svelte';
+
+let mounted: ReturnType<typeof mount> | undefined;
+afterEach(() => {
+  if (mounted !== undefined) unmount(mounted);
+  mounted = undefined;
+});
+
+const client: Client = {
+  get: async <T,>() => ({ events: [] }) as T,
+  send: async <T,>() => ({}) as T,
+};
+
+function render(over: { path?: string; capped?: boolean; error?: string } = {}) {
+  history.replaceState(null, '', over.path ?? '/ui/events');
+  const router = new Router();
+  const model = new Model(client);
+  model.facts = facts();
+  const page = new EventsPage(client, () => NOW);
+  page.events = timeline();
+  page.read = { at: NOW, error: over.error ?? null };
+  page.capped = over.capped ?? false;
+  const target = document.createElement('div');
+  document.body.replaceChildren(target);
+  mounted = mount(Events, { target, props: { page, model, router, now: NOW, stale: false, last: NOW } });
+  flushSync();
+  return { t: target, router, page };
+}
+
+const text = (e: Element | null | undefined) => e?.textContent?.replace(/\s+/g, ' ').trim();
+const rows = (t: HTMLElement) => [...t.querySelectorAll('button.row')].map((r) => text(r.querySelector('.text')));
+
+describe('the Events page', () => {
+  it('lists the range by day, each event with its tag, who did it and how it ended, the chips counting', () => {
+    const { t } = render();
+    expect([...t.querySelectorAll('.events h3')].map(text)).toEqual(
+      [...new Set(timeline().map((e) => (new Date(Date.parse(e.at)).toDateString() === new Date(NOW).toDateString() ? 'Today' : 'Yesterday')))],
+    );
+    const first = t.querySelector('button.row')!;
+    expect(text(first.querySelector('.chip'))).toBe('action · snapshot');
+    expect(first.querySelector('.chip')!.classList.contains('blue')).toBe(true);
+    expect(text(first.querySelector('.actor'))).toBe('Oleksii (operator)');
+    expect(text(first.querySelector('.outcome'))).toBe('accepted');
+    expect([...t.querySelectorAll('.chips a')].map(text)).toEqual([
+      'Everything 8',
+      'Problems 5',
+      "People's actions 4",
+      'Cluster 2',
+      'Config 1',
+      'Snapshots 3',
+      'Schema 1',
+    ]);
+    expect(t.querySelectorAll('svg.histogram g')).toHaveLength(97);
+  });
+
+  it('keeps its chip, filters and range in the address, changed in place', () => {
+    const { t, router } = render({ path: '/ui/events?show=problems' });
+    expect(rows(t)).toHaveLength(5);
+    (t.querySelector('.chips a') as HTMLAnchorElement).click();
+    expect(router.path).toBe('/ui/events');
+    const actor = t.querySelector<HTMLSelectElement>('select[name="actor"]')!;
+    expect([...actor.options].map((o) => o.value)).toEqual(['', 'ci-bot', 'Oleksii']);
+    actor.value = 'ci-bot';
+    actor.dispatchEvent(new Event('change', { bubbles: true }));
+    expect(router.path).toBe('/ui/events?actor=ci-bot');
+    (t.querySelector('.ranges a') as HTMLAnchorElement).click();
+    expect(router.path).toBe('/ui/events?since=1h&actor=ci-bot');
+    // An actor the events read don't name stays chosen, not blank.
+    const { t: other } = render({ path: '/ui/events?actor=nobody' });
+    expect(other.querySelector<HTMLSelectElement>('select[name="actor"]')!.value).toBe('nobody');
+  });
+
+  it('narrows the list to a drag across the histogram, and says so until it is cleared', () => {
+    const { t, router } = render();
+    const svg = t.querySelector('svg.histogram') as SVGSVGElement;
+    svg.getBoundingClientRect = () => ({ left: 0, width: 970, top: 0, height: 64, right: 970, bottom: 64, x: 0, y: 0, toJSON: () => ({}) });
+    const at = (x: number) => new PointerEvent('pointerdown', { clientX: x, button: 0, pointerId: 1, bubbles: true });
+    svg.dispatchEvent(at(940));
+    svg.dispatchEvent(new PointerEvent('pointermove', { clientX: 960, pointerId: 1, bubbles: true }));
+    svg.dispatchEvent(new PointerEvent('pointerup', { clientX: 960, pointerId: 1, bubbles: true }));
+    flushSync();
+    expect(router.query.get('from')).not.toBeNull();
+    expect(rows(t).length).toBeLessThan(8);
+    const clear = [...t.querySelectorAll('button')].find((b) => text(b) === 'Show the whole range')!;
+    clear.click();
+    flushSync();
+    expect(router.path).toBe('/ui/events');
+    // A click isn't a drag.
+    svg.dispatchEvent(at(500));
+    svg.dispatchEvent(new PointerEvent('pointerup', { clientX: 501, pointerId: 1, bubbles: true }));
+    expect(router.path).toBe('/ui/events');
+  });
+
+  it('opens an event: what was recorded of it, its objects and the events around it', () => {
+    const { t, router } = render();
+    const takeover = [...t.querySelectorAll('button.row')][1] as HTMLButtonElement;
+    takeover.click();
+    flushSync();
+    expect(router.path).toBe('/ui/events?event=e2');
+    expect(takeover.getAttribute('aria-expanded')).toBe('true');
+    const detail = t.querySelector('.detail')!;
+    expect([...detail.querySelectorAll('dt')].map(text)).toEqual(['Why', 'Lease', 'Recorded by']);
+    expect([...detail.querySelectorAll('p a')].map((a) => a.getAttribute('href'))).toEqual(['/ui/pipelines/orders-pg']);
+    const around = detail.querySelector('.related button') as HTMLButtonElement;
+    expect(text(around)).toContain('public.refunds in orders-pg');
+    around.click();
+    flushSync();
+    expect(router.path).toBe('/ui/events?event=e4');
+  });
+
+  it('holds new events above the list until asked, and says where a capped read stopped', () => {
+    const { t, page } = render({ capped: true });
+    page.fresh = [event({ key: 'new', kind: 'member.alive', at: iso(NOW) })];
+    flushSync();
+    const fresh = t.querySelector('button.fresh') as HTMLButtonElement;
+    expect(text(fresh)).toBe('↑ 1 new event');
+    expect(rows(t)).toHaveLength(8);
+    fresh.click();
+    flushSync();
+    expect(rows(t)).toHaveLength(9);
+    expect(t.querySelector('button.fresh')).toBeNull();
+    expect(text(t.querySelector('.events .notice'))).toContain('Showing the newest 5,000 events of the range, back to');
+  });
+
+  it("says why the events couldn't be read, and how long they are kept", () => {
+    const { t } = render({ error: 'HTTP 503' });
+    expect(text(t.querySelector('.notice.failing'))).toBe(
+      "Couldn't be read; showing what was last read: the events (HTTP 503), last read 0 s ago",
+    );
+    expect(text(t.querySelector('.foot'))).toContain('Kept 30d 0h (globals.console.events.retention).');
+  });
+});
````

`ui/src/events/view.test.ts`:

````diff
diff --git a/ui/src/events/view.test.ts b/ui/src/events/view.test.ts
index 555729ad3be816749b7c3764eb7aafb02e888456..e1192f016acdba8c4d160f38c85c29f9c1a1dd55 100644
--- a/ui/src/events/view.test.ts
+++ b/ui/src/events/view.test.ts
@@ -6,6 +6,7 @@ import {
   days,
   details,
   histogram,
+  links,
   parseQuery,
   queryString,
   related,
@@ -109,4 +110,16 @@ describe('the events page', () => {
     ]);
     expect(related(halted, timeline()).map((e) => e.key)).toEqual(['e2']);
   });
+
+  it("links an event to its objects' pages: its pipeline, its job, its node, its table", () => {
+    const [started, , suspected, halted, , , , failed] = timeline();
+    const nodes = ['node-a', 'node-b', 'node-c'];
+    expect(links(halted, nodes)).toEqual([
+      { label: 'orders-pg', href: '/ui/pipelines/orders-pg' },
+      { label: 'public.refunds', href: '/ui/tables/orders-pg/public.refunds' },
+    ]);
+    expect(links(suspected, nodes)).toEqual([{ label: 'node-a', href: '/ui/cluster/nodes/node-a' }]);
+    expect(links(failed, nodes)[1]).toEqual({ label: 'job a41c2b10', href: '/ui/snapshots/crm-pg~a41c2b10' });
+    expect(links(started, nodes)[1].href).toBe('/ui/tables/crm-pg/crm.contacts');
+  });
 });
````

- [ ] **Step 2: Run them to see them fail**

Run: `(cd ui && npm test)`
Expected: 2 failed, 304 passed, and `events/Events.test.ts` can't load (`./Events.svelte` isn't
there):
- `view.test.ts`: `links an event to its objects' pages: its pipeline, its job, its node, its table`.
- `App.test.ts`: `reads the Events page's range once as it opens, and again only for the server's filters`.

- [ ] **Step 3: Implement**

A leading space inside `{#if}` is dropped by Svelte: write `{' '}`. The custom range's
`datetime-local` fields are read as local time.

`ui/src/App.svelte`:

````diff
diff --git a/ui/src/App.svelte b/ui/src/App.svelte
index 01519f0f9ac88f31da65b3699660209487778cb5..d9df48b27472489e18f533ca27b43bef96762cd8 100644
--- a/ui/src/App.svelte
+++ b/ui/src/App.svelte
@@ -3,6 +3,9 @@
   import { onMount, untrack } from 'svelte';
   import Cluster from './cluster/Cluster.svelte';
   import { Renewals } from './cluster/renewals.svelte';
+  import Events from './events/Events.svelte';
+  import { EventsPage } from './events/page.svelte';
+  import { parseQuery as eventsQuery, serverKey } from './events/view';
   import Frame from './Frame.svelte';
   import Later from './Later.svelte';
   import { client } from './lib/api';
@@ -58,6 +61,19 @@
     // The read follows the members, not the renewals it writes.
     untrack(() => void renewals.load(names));
   });
+  /** The Events page's events: read again each time it is shown, and when its address asks the server for others. */
+  const eventsPage = new EventsPage(api);
+  const onEvents = $derived(router.section === 'events' && router.rest.length === 0);
+  const eventsKey = $derived(onEvents ? serverKey(eventsQuery(router.query)) : null);
+  $effect(() => {
+    if (eventsKey === null || !signedIn) return;
+    // The read follows the address's server part, not the events it writes.
+    untrack(() => void eventsPage.load(eventsQuery(router.query), model.facts.events));
+  });
+  $effect(() => {
+    if (!onEvents || !signedIn) return;
+    return eventsPage.follow(live);
+  });
   /** The pipeline whose page is shown; its page reads and follows it while shown. */
   const pageId = $derived(router.section === 'pipelines' && router.rest.length === 1 ? router.rest[0] : null);
   /** Signed in or not: a token refresh swaps the session's object, not who is signed in. */
@@ -250,6 +266,8 @@
       {/key}
     {:else if router.section === 'snapshots' && router.rest.length === 0}
       <Snapshots {model} {router} {now} stale={live.stale(now)} last={live.last} />
+    {:else if onEvents}
+      <Events page={eventsPage} {model} {router} {now} stale={live.stale(now)} last={live.last} />
     {:else if router.section === 'tables' && router.rest.length === 0}
       <Tables {model} lines={tableLines} {router} {now} stale={live.stale(now)} last={live.last} />
     {:else}
````

`ui/src/events/Events.svelte`:

````diff
diff --git a/ui/src/events/Events.svelte b/ui/src/events/Events.svelte
new file mode 100644
index 0000000000000000000000000000000000000000..c0829fbf787f28c21444b2c0c675fad4bb34169c
--- /dev/null
+++ b/ui/src/events/Events.svelte
@@ -0,0 +1,316 @@
+<script lang="ts">
+  // The Events section (Admin_Console §4, §6; mockup 09): the cluster's timeline and audit trail.
+  // The range and the filters are in the address; the chips count what each shows; a drag across
+  // the histogram narrows the list; an event opens for what was recorded of it, its objects and
+  // the events around it. Events that arrive wait above the list until asked for.
+  import { clock, duration, stamp } from '../lib/format';
+  import { failingNotice, failures, staleNotice } from '../lib/notices';
+  import type { Router } from '../lib/router.svelte';
+  import { at } from '../model/facts';
+  import type { Model } from '../model/model.svelte';
+  import Histogram from './Histogram.svelte';
+  import { EVENTS_HELD, oldest, type EventsPage } from './page.svelte';
+  import {
+    counts,
+    days,
+    details,
+    histogram,
+    links,
+    parseQuery,
+    queryString,
+    RANGES,
+    related,
+    SHOWS,
+    spanOf,
+    tagOf,
+    toneOf,
+    view,
+    type EventsQuery,
+  } from './view';
+
+  interface Props {
+    page: EventsPage;
+    model: Model;
+    router: Router;
+    now: number;
+    stale: boolean;
+    last: number | null;
+  }
+  let { page, model, router, now, stale, last }: Props = $props();
+
+  const q = $derived(parseQuery(router.query));
+  /** The span drawn: as of the last read, so the bars don't move each second. */
+  const span = $derived(spanOf(q, page.read.at ?? now));
+  const shown = $derived(view(page.events, q));
+  const n = $derived(counts(page.events));
+  const h = $derived(histogram(page.events, q, span));
+  const grouped = $derived(days(shown, now));
+  const opened = $derived(q.event === null ? null : (page.events.find((e) => e.key === q.event) ?? null));
+  const members = $derived((model.facts.cluster?.members ?? []).map((m) => m.node));
+  const objects = $derived(
+    [...new Set([...page.events.flatMap((e) => [e.pipeline, e.object]), q.object])].filter((o): o is string => o != null).sort(),
+  );
+  const actors = $derived(
+    [...new Set([...page.events.map((e) => e.actor?.name), q.actor])].filter((a): a is string => a != null).sort((a, b) => a.localeCompare(b)),
+  );
+  const nodes = $derived([...new Set([...members, ...page.events.map((e) => e.node), q.node])].filter((x): x is string => x != null).sort());
+  const failing = $derived(failingNotice(failures([['the events', page.read]], now)));
+  const kept = $derived(model.facts.cluster?.settings?.events_retention_seconds ?? null);
+  /** A time as a `datetime-local` field writes it: the browser's local time, to the minute. */
+  const local = (ms: number) => {
+    const d = new Date(ms);
+    const two = (v: number) => String(v).padStart(2, '0');
+    return `${d.getFullYear()}-${two(d.getMonth() + 1)}-${two(d.getDate())}T${two(d.getHours())}:${two(d.getMinutes())}`;
+  };
+  let custom = $state(false);
+
+  const href = (l: EventsQuery) => `/ui/events${queryString(l)}`;
+  const set = (change: Partial<EventsQuery>) => router.replace(href({ ...q, ...change }));
+  const toggle = (key: string) => set({ event: q.event === key ? null : key });
+  function applyCustom(e: SubmitEvent) {
+    e.preventDefault();
+    const f = new FormData(e.currentTarget as HTMLFormElement);
+    // A `datetime-local` value has no zone: read as the browser's local time.
+    const since = new Date(String(f.get('since') ?? '')).getTime();
+    const until = new Date(String(f.get('until') ?? '')).getTime();
+    if (Number.isNaN(since)) return;
+    set({ range: null, since, until: Number.isNaN(until) ? null : until, from: null, to: null });
+    custom = false;
+  }
+</script>
+
+<h2>Events</h2>
+{#if stale}
+  <p class="notice" role="status">{staleNotice(last, now)}</p>
+{/if}
+{#if failing !== null}
+  <p class="notice failing" role="alert">{failing}</p>
+{/if}
+
+<section class="panel">
+  <div class="ranges" role="group" aria-label="Range">
+    {#each RANGES as r (r.id)}
+      <a
+        href={href({ ...q, range: r.id, since: null, until: null, from: null, to: null })}
+        aria-current={q.range === r.id ? 'true' : undefined}
+        onclick={(e) => (e.preventDefault(), set({ range: r.id, since: null, until: null, from: null, to: null }))}>{r.label}</a
+      >
+    {/each}
+    <button type="button" aria-expanded={custom} aria-current={q.range === null ? 'true' : undefined} onclick={() => (custom = !custom)}>
+      {q.range === null ? `${stamp(span.since, now)} – ${stamp(span.until, now)}` : 'custom…'}
+    </button>
+  </div>
+  {#if custom}
+    <form class="custom" onsubmit={applyCustom}>
+      <label>From <input type="datetime-local" name="since" required value={local(span.since)} /></label>
+      <label>to <input type="datetime-local" name="until" value={q.range === null && q.until !== null ? local(q.until) : ''} /></label>
+      <button type="submit">Show</button>
+      <span class="muted">An empty "to" is now.</span>
+    </form>
+  {/if}
+
+  <nav class="chips" aria-label="Show">
+    {#each SHOWS as s (s.id)}
+      <a href={href({ ...q, show: s.id })} aria-current={q.show === s.id ? 'true' : undefined} onclick={(e) => (e.preventDefault(), set({ show: s.id }))}>
+        {s.label} <b>{n[s.id]}</b>
+      </a>
+    {/each}
+  </nav>
+  <div class="filters">
+    <label>
+      Object
+      <select name="object" value={q.object ?? ''} onchange={(e) => set({ object: e.currentTarget.value || null })}>
+        <option value="">any</option>
+        {#each objects as o (o)}<option value={o}>{o}</option>{/each}
+      </select>
+    </label>
+    <label>
+      Actor
+      <select name="actor" value={q.actor ?? ''} onchange={(e) => set({ actor: e.currentTarget.value || null })}>
+        <option value="">anyone</option>
+        {#each actors as a (a)}<option value={a}>{a}</option>{/each}
+      </select>
+    </label>
+    <label>
+      Node
+      <select name="node" value={q.node ?? ''} onchange={(e) => set({ node: e.currentTarget.value || null })}>
+        <option value="">any</option>
+        {#each nodes as x (x)}<option value={x}>{x}</option>{/each}
+      </select>
+    </label>
+    <input
+      type="search"
+      name="q"
+      placeholder="text in the event or note…"
+      aria-label="Text in the event or note"
+      value={q.q ?? ''}
+      onchange={(e) => set({ q: e.currentTarget.value.trim() || null })}
+    />
+  </div>
+
+  <Histogram {h} from={q.from} to={q.to} onPick={(from, to) => set({ from, to })} />
+  <p class="muted legend">
+    Events a bar every {duration(h.bucket / 1000)}: red errors, orange warnings, blue people's actions, grey the rest.
+    {#if q.from !== null && q.to !== null}
+      Narrowed to {stamp(q.from, now)}–{stamp(q.to, now)}.
+      <button type="button" onclick={() => set({ from: null, to: null })}>Show the whole range</button>
+    {:else}
+      Drag across it to narrow the list.
+    {/if}
+  </p>
+</section>
+
+<section class="panel events" class:stale>
+  {#if page.fresh.length > 0}
+    <button type="button" class="fresh" onclick={() => page.showFresh()}>
+      ↑ {page.fresh.length} new {page.fresh.length === 1 ? 'event' : 'events'}
+    </button>
+  {/if}
+  {#if page.capped}
+    <p class="notice" role="status">
+      Showing the newest {EVENTS_HELD.toLocaleString('en')} events of the range, back to {stamp(oldest(page.events) ?? span.since, now)}:
+      narrow the range or the filters to see older ones.
+    </p>
+  {/if}
+  {#each grouped as d (d.day)}
+    <h3>{d.day}</h3>
+    <ul>
+      {#each d.events as e (e.key)}
+        <li class:open={opened?.key === e.key}>
+          <button type="button" class="row" aria-expanded={opened?.key === e.key} onclick={() => toggle(e.key)}>
+            <span class="time">{clock(at(e.at) ?? 0)}</span>
+            <span class="chip {toneOf(e) === 'neutral' ? '' : toneOf(e)}">{tagOf(e.kind)}</span>
+            <span class="text">{e.text}{#if e.note !== undefined}{' '}<span class="muted">"{e.note}"</span>{/if}</span>
+            <span class="actor">{e.actor === undefined ? 'system' : `${e.actor.name} (${e.actor.role})`}</span>
+            <span class="outcome muted">{e.outcome ?? '—'}</span>
+          </button>
+          {#if opened?.key === e.key}
+            <div class="detail">
+              <dl>
+                {#each details(e) as [k, v] (k)}<dt>{k}</dt><dd>{v}</dd>{/each}
+              </dl>
+              {#if links(e, members).length > 0}
+                <p>{#each links(e, members) as l, i (l.href)}{i > 0 ? ' · ' : ''}<a href={l.href}>{l.label}</a>{/each}</p>
+              {/if}
+              {#if related(e, page.events).length > 0}
+                <h4>Around it</h4>
+                <ul class="related">
+                  {#each related(e, page.events) as r (r.key)}
+                    <li><button type="button" class="link" onclick={() => set({ event: r.key })}>{stamp(at(r.at) ?? 0, now)} {r.text}</button></li>
+                  {/each}
+                </ul>
+              {/if}
+            </div>
+          {/if}
+        </li>
+      {/each}
+    </ul>
+  {:else}
+    <p class="muted">{page.reading ? 'Reading the events…' : 'No event in this range matches.'}</p>
+  {/each}
+  {#if page.reading && page.events.length > 0}
+    <p class="muted">Reading older events…</p>
+  {/if}
+</section>
+<p class="muted foot">
+  {#if kept !== null}Kept {duration(kept)} (globals.console.events.retention).{/if}
+  Refused actions are recorded too, so the trail shows attempts, not only successes. A pipeline's,
+  a table's and a job's page show their own events; this page is the whole cluster's.
+</p>
+
+<style>
+  .ranges {
+    display: flex;
+    gap: 6px;
+    align-items: center;
+    margin-bottom: 8px;
+  }
+  .ranges a {
+    padding: 2px 10px;
+    border: 1px solid var(--border);
+    border-radius: 6px;
+    color: var(--text-2);
+    text-decoration: none;
+  }
+  .ranges a[aria-current='true'],
+  .ranges button[aria-current='true'] {
+    color: var(--text);
+    border-color: var(--accent);
+    font-weight: 600;
+  }
+  .custom {
+    display: flex;
+    gap: 8px;
+    align-items: center;
+    margin-bottom: 8px;
+  }
+  .legend {
+    margin: 4px 0 0;
+  }
+  .events h3 {
+    font-size: 12px;
+    color: var(--text-2);
+    margin: 10px 0 4px;
+  }
+  ul {
+    list-style: none;
+    margin: 0;
+    padding: 0;
+  }
+  .row {
+    display: grid;
+    grid-template-columns: 48px 150px 1fr 170px 90px;
+    gap: 8px;
+    width: 100%;
+    text-align: left;
+    border: 0;
+    border-bottom: 1px solid var(--border);
+    border-radius: 0;
+    background: none;
+    padding: 4px 0;
+  }
+  .row:hover,
+  li.open > .row {
+    background: var(--bg-bar);
+  }
+  .time {
+    color: var(--text-2);
+    font-variant-numeric: tabular-nums;
+  }
+  .detail {
+    padding: 6px 12px 10px 56px;
+    border-bottom: 1px solid var(--border);
+  }
+  dl {
+    display: grid;
+    grid-template-columns: max-content 1fr;
+    gap: 2px 12px;
+    margin: 0 0 6px;
+  }
+  dt {
+    color: var(--text-2);
+  }
+  dd {
+    margin: 0;
+  }
+  h4 {
+    margin: 6px 0 2px;
+    font-size: 12px;
+  }
+  .link {
+    border: 0;
+    padding: 0;
+    background: none;
+    color: var(--accent);
+    text-align: left;
+  }
+  .fresh {
+    width: 100%;
+    margin-bottom: 6px;
+    border-color: var(--accent);
+    color: var(--accent);
+  }
+  .foot {
+    margin-top: 4px;
+  }
+</style>
````

`ui/src/events/Histogram.svelte`:

````diff
diff --git a/ui/src/events/Histogram.svelte b/ui/src/events/Histogram.svelte
new file mode 100644
index 0000000000000000000000000000000000000000..b25e12e4263f8aeeab2d31c686906c6bd5bc3f19
--- /dev/null
+++ b/ui/src/events/Histogram.svelte
@@ -0,0 +1,126 @@
+<script lang="ts">
+  // The range's events a bar a bucket (mockup 09), each bar red, orange, a person's blue, then the
+  // rest; a drag across it narrows the list to its times. SVG attributes only: the console's
+  // Content-Security-Policy takes no `style` attribute.
+  import { TONES, timeAt, type Histogram } from './view';
+
+  interface Props {
+    h: Histogram;
+    /** The narrowing shown, in ms, or `null`s. */
+    from: number | null;
+    to: number | null;
+    /** A drag ended across at least one bar: its times. */
+    onPick: (from: number, to: number) => void;
+  }
+  let { h, from, to, onPick }: Props = $props();
+
+  const WIDTH = 720;
+  const HEIGHT = 64;
+  const AXIS = 14;
+  const span = $derived((h.bars.at(-1)?.end ?? 0) - (h.bars[0]?.start ?? 0));
+  const barWidth = $derived(h.bars.length === 0 ? 0 : WIDTH / h.bars.length);
+  const xOf = (t: number) => (span === 0 ? 0 : ((t - (h.bars[0]?.start ?? 0)) / span) * WIDTH);
+
+  /** Each bar's tones stacked from the bottom: `[tone, y, height]`. */
+  const stacks = $derived(
+    h.bars.map((b) => {
+      let y = HEIGHT - AXIS;
+      return TONES.filter((t) => b.n[t] > 0).map((t) => {
+        const height = (b.n[t] / h.max) * (HEIGHT - AXIS - 4);
+        y -= height;
+        return { tone: t, y, height };
+      });
+    }),
+  );
+
+  let svg: SVGSVGElement | undefined = $state();
+  /** A drag under way: where it began and where it is, as shares of the width. */
+  let drag = $state<{ a: number; b: number } | null>(null);
+
+  const share = (e: PointerEvent) => {
+    const r = svg!.getBoundingClientRect();
+    return r.width === 0 ? 0 : Math.min(1, Math.max(0, (e.clientX - r.left) / r.width));
+  };
+  function down(e: PointerEvent) {
+    if (e.button !== 0) return;
+    const s = share(e);
+    drag = { a: s, b: s };
+    svg?.setPointerCapture?.(e.pointerId);
+  }
+  function move(e: PointerEvent) {
+    if (drag !== null) drag = { a: drag.a, b: share(e) };
+  }
+  function up(e: PointerEvent) {
+    if (drag === null) return;
+    const a = Math.min(drag.a, share(e));
+    const b = Math.max(drag.a, share(e));
+    drag = null;
+    // Less than a bar is a click, not a narrowing.
+    if ((b - a) * h.bars.length < 1) return;
+    onPick(timeAt(h, a), timeAt(h, b));
+  }
+  const picked = $derived(
+    drag !== null
+      ? { x: Math.min(drag.a, drag.b) * WIDTH, w: Math.abs(drag.b - drag.a) * WIDTH }
+      : from !== null && to !== null
+        ? { x: xOf(from), w: xOf(to) - xOf(from) }
+        : null,
+  );
+</script>
+
+<svg
+  bind:this={svg}
+  class="histogram"
+  viewBox="0 0 {WIDTH} {HEIGHT}"
+  role="img"
+  aria-label="Events a bar every {Math.round(h.bucket / 60_000)} min; drag across it to narrow the list"
+  onpointerdown={down}
+  onpointermove={move}
+  onpointerup={up}
+>
+  {#each h.bars as b, i (b.start)}
+    <g>
+      <title>{b.total} {b.total === 1 ? 'event' : 'events'}</title>
+      {#each stacks[i] as s (s.tone)}
+        <rect class={s.tone} x={i * barWidth + 0.5} y={s.y} width={Math.max(1, barWidth - 1)} height={s.height} />
+      {/each}
+    </g>
+  {/each}
+  {#if picked !== null}
+    <rect class="picked" x={picked.x} y="0" width={Math.max(1, picked.w)} height={HEIGHT - AXIS} />
+  {/if}
+  {#each h.ticks as k (k.x)}
+    <text class="tick" x={k.x * WIDTH} y={HEIGHT - 2}>{k.label}</text>
+  {/each}
+</svg>
+
+<style>
+  svg {
+    width: 100%;
+    height: auto;
+    cursor: crosshair;
+    touch-action: none;
+    user-select: none;
+  }
+  rect {
+    fill: var(--grey);
+  }
+  rect.red {
+    fill: var(--red);
+  }
+  rect.orange {
+    fill: var(--orange);
+  }
+  rect.blue {
+    fill: var(--accent);
+  }
+  rect.picked {
+    fill: var(--accent);
+    fill-opacity: 0.12;
+    stroke: var(--accent);
+  }
+  text {
+    fill: var(--text-2);
+    font-size: 10px;
+  }
+</style>
````

`ui/src/events/view.ts`:

````diff
diff --git a/ui/src/events/view.ts b/ui/src/events/view.ts
index 2302a864e5c1c6aefe3bf6d18796e874812df31f..be67c7cac56dc99561a548e15cfb509a8acddb2b 100644
--- a/ui/src/events/view.ts
+++ b/ui/src/events/view.ts
@@ -289,3 +289,16 @@ export function details(e: EventItem): [string, string][] {
   out.push(['Recorded by', e.node]);
   return out;
 }
+
+/** Where an event's objects are shown: its pipeline's page, its job's, its node's, its table's. */
+export function links(e: EventItem, nodes: string[]): { label: string; href: string }[] {
+  const out: { label: string; href: string }[] = [];
+  const enc = encodeURIComponent;
+  if (e.pipeline !== undefined) out.push({ label: e.pipeline, href: `/ui/pipelines/${enc(e.pipeline)}` });
+  const o = e.object;
+  if (o === undefined || o === e.pipeline) return out;
+  if (o.includes('~')) out.push({ label: `job ${o.slice(o.lastIndexOf('~') + 1).slice(-8)}`, href: `/ui/snapshots/${enc(o)}` });
+  else if (nodes.includes(o)) out.push({ label: o, href: `/ui/cluster/nodes/${enc(o)}` });
+  else if (e.pipeline !== undefined) out.push({ label: o, href: `/ui/tables/${enc(e.pipeline)}/${enc(o)}` });
+  return out;
+}
````

- [ ] **Step 4: Run the tests and the gates**

Run `(cd ui && npm test)`: 312 passed. Then the gates of Task 1's Step 4.

- [ ] **Step 5: Commit**

```bash
git add -A ui/src/App.svelte ui/src/App.test.ts ui/src/events/Events.svelte ui/src/events/Events.test.ts ui/src/events/Histogram.svelte ui/src/events/view.test.ts ui/src/events/view.ts
git commit -m "feat(ui): the Events page: range, chips, filters, the histogram to drag across, the list by day, an event opened with what happened around it"
```

---

### Task 4: The export (`ui/src/events/export.ts`)

**Files:**
- Modify: `ui/src/App.svelte`
- Modify: `ui/src/events/Events.svelte`
- Modify: `ui/src/events/Events.test.ts`
- Create: `ui/src/events/export.test.ts`
- Create: `ui/src/events/export.ts`

**Interfaces:**
- Consumes: Task 2's `serverFilter`, `view`, `EVENTS_PAGE`; Task 3's `Events.svelte`.
- Produces (D-M16d.4):
  - `EXPORT_MOST` = 100 000, `Format`, `CSV_COLUMNS`.
  - `field(v)`, `csvOf(events)`, `jsonOf(events)`, `fileName(span, format)`.
  - `Exported` (`events`, `stopped`), `exportEvents(api, q, span, held, read?, signal?, most?)`,
    `save(text, name, format)`.
  - `Events.svelte` takes `api`.

- [ ] **Step 1: Write the failing tests**

CSV quoted and guarded. The held events written when the range is whole; the range read again
when capped, up to its most. The page's buttons download what it lists.

`ui/src/events/Events.test.ts`:

````diff
diff --git a/ui/src/events/Events.test.ts b/ui/src/events/Events.test.ts
index c87922f9898343bcdc589cafea33c03041e07a60..48c5c9649e0c0661217488c2d057dcf993582ac6 100644
--- a/ui/src/events/Events.test.ts
+++ b/ui/src/events/Events.test.ts
@@ -1,5 +1,5 @@
 import { flushSync, mount, unmount } from 'svelte';
-import { afterEach, describe, expect, it } from 'vitest';
+import { afterEach, describe, expect, it, onTestFinished, vi } from 'vitest';
 import type { Client } from '../lib/api';
 import { Router } from '../lib/router.svelte';
 import { event, facts, iso, NOW } from '../model/fixtures';
@@ -30,7 +30,7 @@ function render(over: { path?: string; capped?: boolean; error?: string } = {})
   page.capped = over.capped ?? false;
   const target = document.createElement('div');
   document.body.replaceChildren(target);
-  mounted = mount(Events, { target, props: { page, model, router, now: NOW, stale: false, last: NOW } });
+  mounted = mount(Events, { target, props: { page, model, api: client, router, now: NOW, stale: false, last: NOW } });
   flushSync();
   return { t: target, router, page };
 }
@@ -137,4 +137,30 @@ describe('the Events page', () => {
     );
     expect(text(t.querySelector('.foot'))).toContain('Kept 30d 0h (globals.console.events.retention).');
   });
+
+  it('exports what it lists as a file, CSV or JSON, named for its span', async () => {
+    const files: { name: string; blob: Blob }[] = [];
+    let blob: Blob | null = null;
+    // jsdom has no object URLs: the page's are stood in for, and taken away after.
+    Object.assign(URL, { createObjectURL: (b: Blob) => ((blob = b), 'blob:events'), revokeObjectURL: () => {} });
+    onTestFinished(() => {
+      Reflect.deleteProperty(URL, 'createObjectURL');
+      Reflect.deleteProperty(URL, 'revokeObjectURL');
+    });
+    const click = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(function (this: HTMLAnchorElement) {
+      files.push({ name: this.download, blob: blob! });
+    });
+    const { t } = render({ path: '/ui/events?show=problems' });
+    [...t.querySelectorAll('button')].find((b) => text(b) === 'Export CSV')!.click();
+    await vi.waitFor(() => expect(files).toHaveLength(1));
+    flushSync();
+    expect(files[0].name).toBe('events-20261124T1402Z-20261125T1402Z.csv');
+    expect(files[0].blob.type).toBe('text/csv;charset=utf-8');
+    expect((await files[0].blob.text()).trim().split('\r\n')).toHaveLength(6);
+    expect(text(t.querySelector('.exported'))).toBe('Exported 5 events.');
+    [...t.querySelectorAll('button')].find((b) => text(b) === 'Export JSON')!.click();
+    await vi.waitFor(() => expect(files).toHaveLength(2));
+    expect(JSON.parse(await files[1].blob.text())).toHaveLength(5);
+    click.mockRestore();
+  });
 });
````

`ui/src/events/export.test.ts`:

````diff
diff --git a/ui/src/events/export.test.ts b/ui/src/events/export.test.ts
new file mode 100644
index 0000000000000000000000000000000000000000..18273e2ee5eb5e003f102d9863c1c2f7263a416e
--- /dev/null
+++ b/ui/src/events/export.test.ts
@@ -0,0 +1,74 @@
+import { describe, expect, it } from 'vitest';
+import { HttpError, type Client } from '../lib/api';
+import { event, iso, NOW } from '../model/fixtures';
+import { timeline } from './fixtures';
+import { csvOf, exportEvents, field, fileName, jsonOf } from './export';
+import { EVENTS_PAGE } from './page.svelte';
+import { parseQuery, spanOf } from './view';
+
+const DAY = 86_400_000;
+const q = (s = '') => parseQuery(new URLSearchParams(s));
+const READ = `/v1/events?since=${encodeURIComponent(iso(NOW - DAY))}&limit=${EVENTS_PAGE}`;
+
+function api(answers: Record<string, unknown>): Client & { asked: string[] } {
+  const asked: string[] = [];
+  return {
+    asked,
+    get: async <T,>(path: string) => {
+      asked.push(path);
+      if (!(path in answers)) throw new HttpError(503, `${path} is unavailable`);
+      return answers[path] as T;
+    },
+    send: async () => {
+      throw new Error('nothing is sent');
+    },
+  };
+}
+
+describe("the events' export", () => {
+  it('writes CSV a line an event, quoting what needs it, and no formula a spreadsheet would run', () => {
+    expect(field('plain')).toBe('plain');
+    expect(field('a, "b"')).toBe('"a, ""b"""');
+    expect(field('two\nlines')).toBe('"two\nlines"');
+    expect(field('=HYPERLINK("x")')).toBe(`"'=HYPERLINK(""x"")"`);
+    for (const f of ['+1', '-1', '@sum', '\tx']) expect(field(f)).toBe(`'${f}`);
+    const [, takeover, , , , , published] = timeline();
+    expect(csvOf([takeover, published]).split('\r\n')).toEqual([
+      'at,kind,severity,node,pipeline,object,actor,role,note,outcome,text,detail',
+      `${takeover.at},lease.takeover,warning,node-b,orders-pg,,,,,,orders-pg taken over by node-b from node-a · epoch 6 → 7,` +
+        `"{""why"":""node-a missed 3 lease renewals"",""lease"":""expired 13:54:49 · taken 13:55:30 · epoch 7""}"`,
+      `${published.at},config.published,info,n1,,,Oleksii,operator,apply sink.prefix,,"generation 42 published · 2 pipelines changed, 1 restart pending",`,
+      '',
+    ]);
+    expect(JSON.parse(jsonOf([takeover]))).toEqual([takeover]);
+    expect(fileName({ since: NOW - DAY, until: NOW }, 'csv')).toBe('events-20261124T1402Z-20261125T1402Z.csv');
+  });
+
+  it('writes the events the page lists when it holds the whole range, reading nothing', async () => {
+    const client = api({});
+    const r = await exportEvents(client, q('show=people'), spanOf(q(), NOW), { events: timeline(), capped: false });
+    expect(r.events.map((e) => e.key)).toEqual(['e1', 'e5', 'e6', 'e7']);
+    expect(r.stopped).toBe(false);
+    expect(client.asked).toEqual([]);
+  });
+
+  it("reads the range again in full when the page's read stopped, and stops at its most", async () => {
+    const page = (from: number) => Array.from({ length: 3 }, (_, i) => event({ key: `k${from + i}`, kind: 'member.alive', at: iso(NOW - (from + i) * 1000) }));
+    const client = api({
+      [READ]: { events: page(0), next: 'n1' },
+      [`${READ}&after=n1`]: { events: page(3), next: 'n2' },
+      [`${READ}&after=n2`]: { events: page(6), next: null },
+    });
+    const read: number[] = [];
+    const all = await exportEvents(client, q(), spanOf(q(), NOW), { events: [], capped: true }, (n) => read.push(n));
+    expect(all.events).toHaveLength(9);
+    expect(all.stopped).toBe(false);
+    expect(read).toEqual([3, 6, 9]);
+    const most = await exportEvents(client, q(), spanOf(q(), NOW), { events: [], capped: true }, () => {}, undefined, 4);
+    expect(most.events.map((e) => e.key)).toEqual(['k0', 'k1', 'k2', 'k3']);
+    expect(most.stopped).toBe(true);
+    const stop = new AbortController();
+    stop.abort();
+    await expect(exportEvents(client, q(), spanOf(q(), NOW), { events: [], capped: true }, () => {}, stop.signal)).rejects.toThrow();
+  });
+});
````

- [ ] **Step 2: Run them to see them fail**

Run: `(cd ui && npm test)`
Expected: 1 failed, 312 passed, and `events/export.test.ts` can't load (`./export` isn't there):
`Events.test.ts`'s `exports what it lists as a file, CSV or JSON, named for its span`.

- [ ] **Step 3: Implement**

The object URL is revoked a second after the click (a download started from it needs it until
then).

`ui/src/App.svelte`:

````diff
diff --git a/ui/src/App.svelte b/ui/src/App.svelte
index d9df48b27472489e18f533ca27b43bef96762cd8..0714d549f2fe920026b9dbba35c13b7f9c922bb7 100644
--- a/ui/src/App.svelte
+++ b/ui/src/App.svelte
@@ -267,7 +267,7 @@
     {:else if router.section === 'snapshots' && router.rest.length === 0}
       <Snapshots {model} {router} {now} stale={live.stale(now)} last={live.last} />
     {:else if onEvents}
-      <Events page={eventsPage} {model} {router} {now} stale={live.stale(now)} last={live.last} />
+      <Events page={eventsPage} {model} {api} {router} {now} stale={live.stale(now)} last={live.last} />
     {:else if router.section === 'tables' && router.rest.length === 0}
       <Tables {model} lines={tableLines} {router} {now} stale={live.stale(now)} last={live.last} />
     {:else}
````

`ui/src/events/Events.svelte`:

````diff
diff --git a/ui/src/events/Events.svelte b/ui/src/events/Events.svelte
index c0829fbf787f28c21444b2c0c675fad4bb34169c..2dbb787a00ed871e19fe233ade4e964d588e9092 100644
--- a/ui/src/events/Events.svelte
+++ b/ui/src/events/Events.svelte
@@ -3,11 +3,13 @@
   // The range and the filters are in the address; the chips count what each shows; a drag across
   // the histogram narrows the list; an event opens for what was recorded of it, its objects and
   // the events around it. Events that arrive wait above the list until asked for.
+  import type { Client } from '../lib/api';
   import { clock, duration, stamp } from '../lib/format';
   import { failingNotice, failures, staleNotice } from '../lib/notices';
   import type { Router } from '../lib/router.svelte';
   import { at } from '../model/facts';
   import type { Model } from '../model/model.svelte';
+  import { csvOf, EXPORT_MOST, exportEvents, fileName, jsonOf, save, type Format } from './export';
   import Histogram from './Histogram.svelte';
   import { EVENTS_HELD, oldest, type EventsPage } from './page.svelte';
   import {
@@ -31,12 +33,13 @@
   interface Props {
     page: EventsPage;
     model: Model;
+    api: Client;
     router: Router;
     now: number;
     stale: boolean;
     last: number | null;
   }
-  let { page, model, router, now, stale, last }: Props = $props();
+  let { page, model, api, router, now, stale, last }: Props = $props();
 
   const q = $derived(parseQuery(router.query));
   /** The span drawn: as of the last read, so the bars don't move each second. */
@@ -63,6 +66,29 @@
     return `${d.getFullYear()}-${two(d.getMonth() + 1)}-${two(d.getDate())}T${two(d.getHours())}:${two(d.getMinutes())}`;
   };
   let custom = $state(false);
+  /** An export under way: how many events it has read, and the way to stop it. */
+  let exporting = $state<{ read: number; stop: AbortController } | null>(null);
+  /** How the last export ended. */
+  let exported = $state<string | null>(null);
+
+  async function exportAs(format: Format) {
+    const stop = new AbortController();
+    exporting = { read: 0, stop };
+    exported = null;
+    try {
+      const r = await exportEvents(api, q, span, { events: page.events, capped: page.capped }, (n) => {
+        if (exporting !== null) exporting.read = n;
+      }, stop.signal);
+      save(format === 'csv' ? csvOf(r.events) : jsonOf(r.events), fileName(span, format), format);
+      exported = r.stopped
+        ? `Exported the newest ${EXPORT_MOST.toLocaleString('en')} events of the view: narrow it for the rest.`
+        : `Exported ${r.events.length} ${r.events.length === 1 ? 'event' : 'events'}.`;
+    } catch (e) {
+      exported = stop.signal.aborted ? 'The export was stopped.' : `The export failed: ${e instanceof Error ? e.message : String(e)}`;
+    } finally {
+      exporting = null;
+    }
+  }
 
   const href = (l: EventsQuery) => `/ui/events${queryString(l)}`;
   const set = (change: Partial<EventsQuery>) => router.replace(href({ ...q, ...change }));
@@ -146,7 +172,17 @@
       value={q.q ?? ''}
       onchange={(e) => set({ q: e.currentTarget.value.trim() || null })}
     />
+    <span class="export">
+      {#if exporting === null}
+        <button type="button" onclick={() => exportAs('csv')}>Export CSV</button>
+        <button type="button" onclick={() => exportAs('json')}>Export JSON</button>
+      {:else}
+        <span role="status">Exporting… {exporting.read.toLocaleString('en')} read</span>
+        <button type="button" onclick={() => exporting?.stop.abort()}>Stop</button>
+      {/if}
+    </span>
   </div>
+  {#if exported !== null}<p class="muted exported" role="status">{exported}</p>{/if}
 
   <Histogram {h} from={q.from} to={q.to} onPick={(from, to) => set({ from, to })} />
   <p class="muted legend">
@@ -244,6 +280,12 @@
     align-items: center;
     margin-bottom: 8px;
   }
+  .export {
+    margin-left: auto;
+    display: flex;
+    gap: 6px;
+    align-items: center;
+  }
   .legend {
     margin: 4px 0 0;
   }
````

`ui/src/events/export.ts`:

````diff
diff --git a/ui/src/events/export.ts b/ui/src/events/export.ts
new file mode 100644
index 0000000000000000000000000000000000000000..18e0ec3faee008726951873054db19fc74022451
--- /dev/null
+++ b/ui/src/events/export.ts
@@ -0,0 +1,105 @@
+// The Events page's export (Admin_Console §6): the events the page lists, as CSV or JSON, built
+// in the browser. When the page holds the whole range they are written at once; when its read
+// stopped at what it holds, the range is read again in full, up to `EXPORT_MOST`.
+
+import type { Client } from '../lib/api';
+import type { EventItem } from '../model/types';
+import { EVENTS_PAGE } from './page.svelte';
+import { serverFilter, view, type EventsQuery } from './view';
+
+/** The most events one export writes. */
+export const EXPORT_MOST = 100_000;
+
+export type Format = 'csv' | 'json';
+
+/** The CSV's columns, in order: `detail` is its fields as JSON. */
+export const CSV_COLUMNS = ['at', 'kind', 'severity', 'node', 'pipeline', 'object', 'actor', 'role', 'note', 'outcome', 'text', 'detail'] as const;
+
+/**
+ * A CSV field: quoted when it holds a quote, a comma or a line break; a field a spreadsheet would
+ * take for a formula (`=`, `+`, `-`, `@`, a tab or a carriage return first) starts with `'`.
+ */
+export function field(v: string): string {
+  const safe = /^[=+\-@\t\r]/.test(v) ? `'${v}` : v;
+  return /[",\r\n]/.test(safe) ? `"${safe.replaceAll('"', '""')}"` : safe;
+}
+
+/** `events` as CSV, a header line first, lines ending CRLF (RFC 4180). */
+export function csvOf(events: EventItem[]): string {
+  const row = (e: EventItem): string[] => [
+    e.at,
+    e.kind,
+    e.severity,
+    e.node,
+    e.pipeline ?? '',
+    e.object ?? '',
+    e.actor?.name ?? '',
+    e.actor?.role ?? '',
+    e.note ?? '',
+    e.outcome ?? '',
+    e.text,
+    e.detail === undefined || Object.keys(e.detail).length === 0 ? '' : JSON.stringify(e.detail),
+  ];
+  return [CSV_COLUMNS.join(','), ...events.map((e) => row(e).map(field).join(','))].join('\r\n') + '\r\n';
+}
+
+/** `events` as the API lists them, a JSON array. */
+export function jsonOf(events: EventItem[]): string {
+  return `${JSON.stringify(events, null, 2)}\n`;
+}
+
+/** The file's name: `events-20261124T1402Z-20261125T1402Z.csv`, its span in UTC. */
+export function fileName(span: { since: number; until: number }, format: Format): string {
+  const t = (ms: number) => new Date(ms).toISOString().slice(0, 16).replaceAll('-', '').replace(':', '') + 'Z';
+  return `events-${t(span.since)}-${t(span.until)}.${format}`;
+}
+
+export interface Exported {
+  events: EventItem[];
+  /** The view went on past `EXPORT_MOST`: the export holds its newest. */
+  stopped: boolean;
+}
+
+/**
+ * The events of the view `q` lists over `span`: `held` when it is the whole range, else the range
+ * read again from the newest. `read` is told how many events were read so far; `signal` stops it.
+ */
+export async function exportEvents(
+  api: Client,
+  q: EventsQuery,
+  span: { since: number; until: number },
+  held: { events: EventItem[]; capped: boolean },
+  read: (n: number) => void = () => {},
+  signal?: AbortSignal,
+  most = EXPORT_MOST,
+): Promise<Exported> {
+  if (!held.capped) return { events: view(held.events, q), stopped: false };
+  const base = `/v1/events?${serverFilter(q, span)}&limit=${EVENTS_PAGE}`;
+  let out: EventItem[] = [];
+  let n = 0;
+  let after: string | null = null;
+  do {
+    signal?.throwIfAborted();
+    const path: string = after === null ? base : `${base}&after=${encodeURIComponent(after)}`;
+    const page: { events: EventItem[]; next?: string | null } = await api.get(path);
+    n += page.events.length;
+    read(n);
+    out = [...out, ...view(page.events, q)];
+    after = page.next ?? null;
+  } while (after !== null && out.length < most);
+  return { events: out.slice(0, most), stopped: after !== null || out.length > most };
+}
+
+/** Saves `text` as the file `name`: a link to it, clicked. */
+export function save(text: string, name: string, format: Format): void {
+  const blob = new Blob([text], { type: format === 'csv' ? 'text/csv;charset=utf-8' : 'application/json' });
+  const url = URL.createObjectURL(blob);
+  const a = document.createElement('a');
+  a.href = url;
+  a.download = name;
+  document.body.append(a);
+  a.click();
+  a.remove();
+  // The download has its own hold on the file; the link's is let go once it has started.
+  setTimeout(() => URL.revokeObjectURL(url), 1000);
+}
````

- [ ] **Step 4: Run the tests and the gates**

Run `(cd ui && npm test)`: 316 passed. Then the gates of Task 1's Step 4.

- [ ] **Step 5: Commit**

```bash
git add -A ui/src/App.svelte ui/src/events/Events.svelte ui/src/events/Events.test.ts ui/src/events/export.test.ts ui/src/events/export.ts
git commit -m "feat(ui): the events exported as CSV or JSON, the range read again in full when the page's read stopped; no formula in a cell"
```

---

### Task 5: The Config section; an address that names no page (`ui/src/config/{view.ts,page.svelte.ts,Config.svelte}`)

**Files:**
- Modify: `ui/src/App.svelte`
- Modify: `ui/src/App.test.ts`
- Delete: `ui/src/Later.svelte`
- Create: `ui/src/NotFound.svelte`
- Create: `ui/src/config/Config.svelte`
- Create: `ui/src/config/Config.test.ts`
- Create: `ui/src/config/fixtures.ts`
- Create: `ui/src/config/page.svelte.ts`
- Create: `ui/src/config/page.test.ts`
- Create: `ui/src/config/view.test.ts`
- Create: `ui/src/config/view.ts`

**Interfaces:**
- Consumes: Task 1's `Generation`, `GenerationText`, `ConfigDiff`; M16a's `Model`
  (`facts.config`, `load(['config'])`, the session's role); `lib/format.ts`'s `stamp`.
- Produces (D-M16d.5, D-M16d.7):
  - `view.ts`:
    - The tabs: `TABS`, `Tab`, `tabOf(rest)`.
    - The generations: `pair(q, gens)`, `pick(shown, n, shift, gens)`, `generationLines(g, now)`.
    - The diff: `Tone`, `ChangeRow`, `Section`, `sections(diff, to, nodes, now)`,
      `diffTitle(diff)`.
    - The nodes: `NodeRow`, `nodeRows(c)`.
  - `page.svelte.ts`:
    - `ConfigPart`, `CONFIG_PART_NAMES`, `GENERATIONS_PAGE` = 20.
    - `ConfigPage`, with `generations`, `next`, `texts`, `diffs`, `read` and `current`, and
      `loadGenerations()`, `more()`, `loadText(n)`, `loadDiff(from, to)`, `follow(live)`.
  - `fixtures.ts`: `generations()`, `text42()`, `diff4142()`, `checked()` (Task 6's).
  - `Config.svelte` (`{ page, model, session, router, tab, now, stale, last, offline }`);
    `NotFound.svelte` (`{ path }`).

- [ ] **Step 1: Write the failing tests**

Four tabs at their own addresses. A pair from the address or the newest two; a click and a
shift-click. Each generation's lines, the bootstrap as the server sends it. The diff's sections,
each change with what it did. The nodes. The reads once each, kept when one fails; a published
generation reads them again. The page's tabs. App: Not found, and the Config read once.

`ui/src/App.test.ts`:

````diff
diff --git a/ui/src/App.test.ts b/ui/src/App.test.ts
index cf592dede1ec6c4b7f30195153d3a650c2ad4d64..047926c3a69c3c75f0536cf205ebdee5b4735288 100644
--- a/ui/src/App.test.ts
+++ b/ui/src/App.test.ts
@@ -208,6 +208,25 @@ describe('the app', () => {
     expect(ranges()[1]).toMatch(/^\/v1\/events\?since=[^&]+&limit=1000$/);
   });
 
+  it('shows the Config section, reading its generations once as it opens', async () => {
+    const asked = serve(operator);
+    const t = await open('/ui/config/nodes');
+    expect(t.querySelector('h2')?.textContent).toBe('Config');
+    expect(asked.filter((p) => p.startsWith('/v1/config/generations'))).toEqual(['/v1/config/generations?limit=20']);
+    expect(t.querySelectorAll('.nodes tbody tr')).toHaveLength(3);
+  });
+
+  it('says an address names no page, rather than showing another', async () => {
+    serve(operator);
+    for (const path of ['/ui/nothing', '/ui/tables/orders-pg', '/ui/snapshots/a/b', '/ui/config/running', '/ui/cluster/n2']) {
+      const t = await open(path);
+      expect(t.querySelector('h2')?.textContent, path).toBe('Not found');
+      expect(t.querySelector('code')?.textContent, path).toBe(path);
+      if (mounted) unmount(mounted);
+      mounted = undefined;
+    }
+  });
+
   it('shows the Snapshots page from the jobs the console read', async () => {
     serve(operator);
     const t = await open('/ui/snapshots');
````

`ui/src/config/Config.test.ts`:

````diff
diff --git a/ui/src/config/Config.test.ts b/ui/src/config/Config.test.ts
new file mode 100644
index 0000000000000000000000000000000000000000..60365a8b9b9973a84bee85aa59f170879fd0b395
--- /dev/null
+++ b/ui/src/config/Config.test.ts
@@ -0,0 +1,86 @@
+import { flushSync, mount, unmount } from 'svelte';
+import { afterEach, describe, expect, it } from 'vitest';
+import type { Client } from '../lib/api';
+import { Router } from '../lib/router.svelte';
+import { facts, NOW } from '../model/fixtures';
+import { Model } from '../model/model.svelte';
+import Config from './Config.svelte';
+import { diff4142, generations, text42 } from './fixtures';
+import { ConfigPage } from './page.svelte';
+import { tabOf } from './view';
+
+let mounted: ReturnType<typeof mount> | undefined;
+afterEach(() => {
+  if (mounted !== undefined) unmount(mounted);
+  mounted = undefined;
+});
+
+const asked: string[] = [];
+const client: Client = {
+  get: async <T,>(path: string) => {
+    asked.push(path);
+    if (path === '/v1/config/generations/42') return text42() as T;
+    if (path.startsWith('/v1/config/diff')) return diff4142() as T;
+    return {} as T;
+  },
+  send: async <T,>() => ({}) as T,
+};
+
+function render(path: string) {
+  history.replaceState(null, '', path);
+  const router = new Router();
+  const model = new Model(client);
+  model.facts = facts();
+  model.read.config = { at: NOW, error: null };
+  const page = new ConfigPage(client, () => NOW);
+  page.generations = generations();
+  page.read.generations = { at: NOW, error: null };
+  const target = document.createElement('div');
+  document.body.replaceChildren(target);
+  mounted = mount(Config, { target, props: { page, model, router, tab: tabOf(router.rest)!, now: NOW, stale: false, last: NOW } });
+  flushSync();
+  return { t: target, router, page };
+}
+
+const text = (e: Element | null | undefined) => e?.textContent?.replace(/\s+/g, ' ').trim();
+const settle = async () => {
+  for (let i = 0; i < 3; i++) await Promise.resolve();
+  flushSync();
+};
+
+describe('the Config section', () => {
+  it('shows the running generation, who published it, and its text with its secrets masked', async () => {
+    const { t } = render('/ui/config');
+    expect(text(t.querySelector('.tabs a[aria-current="page"]'))).toBe('Running config');
+    await settle();
+    expect(text(t.querySelector('h3'))).toMatch(/^Generation 42 · .* · Oleksii$/);
+    expect(t.querySelector('pre.text')?.textContent).toContain('password: "•••••• ${ORDERS_PW}"');
+  });
+
+  it("compares two generations, each change with what it did; a shift-click keeps the other end", async () => {
+    const { t, router } = render('/ui/config/generations');
+    await settle();
+    expect(text(t.querySelector('.diff h3'))).toBe('41 → 42 · 4 changes · highest class: node restart');
+    expect([...t.querySelectorAll('.diff h4')].map(text)).toEqual(['globals', 'pipelines.billing-my', 'pipelines.orders-pg']);
+    expect(text(t.querySelector('.change'))).toBe('api.address - 0.0.0.0:8080 + 0.0.0.0:9090 restart pending on n2');
+    expect([...t.querySelectorAll('li.picked b')].map(text)).toHaveLength(2);
+    const g39 = [...t.querySelectorAll<HTMLAnchorElement>('.list li a')][3];
+    g39.dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true, shiftKey: true }));
+    expect(router.path).toBe('/ui/config/generations?from=39&to=42');
+    g39.dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true }));
+    expect(router.path).toBe('/ui/config/generations?to=39');
+  });
+
+  it("lists which generation each node runs and whether its file is the cluster's, linking a check of one that differs", () => {
+    const { t } = render('/ui/config/nodes');
+    const rows = [...t.querySelectorAll('.nodes tbody tr')].map((r) => [...r.querySelectorAll('td')].map(text));
+    expect(rows).toEqual([
+      ['n1', '42', 'same as 42', '—'],
+      ['n2', '42', 'same as 42', 'globals.api.address'],
+      ['n3', '41 behind', 'differs from 42 check it', '—'],
+    ]);
+    expect(t.querySelector('.nodes a[href="/ui/config/validate?node=n3"]')).not.toBeNull();
+    // A file changes with no event: the tab reads the nodes again as it opens.
+    expect(asked).toContain('/v1/config/nodes');
+  });
+});
````

`ui/src/config/fixtures.ts`:

````diff
diff --git a/ui/src/config/fixtures.ts b/ui/src/config/fixtures.ts
new file mode 100644
index 0000000000000000000000000000000000000000..914196beddd6389431832440abd23775d3c9eab4
--- /dev/null
+++ b/ui/src/config/fixtures.ts
@@ -0,0 +1,56 @@
+// Mockup 10's generations and the diff from 41 to 42: a sink prefix waiting for a node restart, a
+// table added (the pipeline restarted), a rotated password (a changed fingerprint).
+
+import { iso, NOW } from '../model/fixtures';
+import type { Checked, ConfigDiff, Generation, GenerationText } from '../model/types';
+
+const HOUR = 3_600_000;
+const DAY = 24 * HOUR;
+const oleksii = { name: 'Oleksii', role: 'operator' };
+
+export function generations(): Generation[] {
+  return [
+    { generation: 42, hash: 'blake3:9a1c', current: true, node: 'n1', at: iso(NOW - 4 * HOUR), by: oleksii, summary: '2 pipelines changed · 1 restart pending' },
+    { generation: 41, hash: 'blake3:77d0', current: false, node: 'n2', at: iso(NOW - 13 * DAY), by: { name: 'ci-bot', role: 'operator' }, summary: 'crm-pg added' },
+    { generation: 40, hash: 'blake3:51e2', current: false, node: 'n1', at: iso(NOW - 15 * DAY), by: oleksii, note: 'rotate PG password', summary: 'no pipeline changed' },
+    { generation: 39, hash: 'blake3:03b8', current: false, node: 'n1', at: iso(NOW - 22 * DAY), summary: 'bootstrap' },
+  ];
+}
+
+export function text42(): GenerationText {
+  return {
+    ...generations()[0],
+    text: 'config_version: 1\npipelines:\n  orders:\n    id: orders-pg\n    source:\n      password: "•••••• ${ORDERS_PW}"\n',
+  };
+}
+
+export function diff4142(): ConfigDiff {
+  return {
+    from: 41,
+    to: 42,
+    pipelines: { added: [], removed: [] },
+    changes: [
+      { path: 'globals.api.address', class: 'node_restart', before: '0.0.0.0:8080', after: '0.0.0.0:9090' },
+      { path: 'pipelines.billing-my.source.password', class: 'pipeline_restart', before: '•••••• blake3:3f9a', after: '•••••• blake3:b71c' },
+      { path: 'pipelines.orders-pg.sink.flush.seconds', class: 'in_place', before: null, after: '30' },
+      { path: 'pipelines.orders-pg.tables.include[1]', class: 'tables', before: null, after: 'public.refunds_archive' },
+    ],
+  };
+}
+
+/** n2's file checked against 42: a warning, a change in place, a pipeline restart, a node restart. */
+export function checked(): Checked {
+  return {
+    valid: true,
+    against_generation: 42,
+    warnings: [{ path: 'globals.api', rule: 'V-052', severity: 'warning', message: 'authentication without TLS: credentials in cleartext unless TLS ends upstream' }],
+    secrets_compared: true,
+    changes: {
+      globals: [{ path: 'globals.cluster.lease_renewal_interval', class: 'proc' }],
+      pipelines: [
+        { change: 'modified', id: 'payments-pg', name: 'payments', renamed_from: null, restart: false, fields: [{ path: 'pipelines.payments-pg.sink.flush.seconds', class: 'r' }] },
+        { change: 'modified', id: 'crm-pg', name: 'crm', renamed_from: null, restart: true, fields: [{ path: 'pipelines.crm-pg.source.host', class: 'pr' }] },
+      ],
+    },
+  };
+}
````

`ui/src/config/page.test.ts`:

````diff
diff --git a/ui/src/config/page.test.ts b/ui/src/config/page.test.ts
new file mode 100644
index 0000000000000000000000000000000000000000..de2dfc90946923b6606f4942b8639225e4812230
--- /dev/null
+++ b/ui/src/config/page.test.ts
@@ -0,0 +1,78 @@
+import { describe, expect, it } from 'vitest';
+import { HttpError, type Client } from '../lib/api';
+import type { Live } from '../lib/live.svelte';
+import { event, iso, NOW } from '../model/fixtures';
+import { diff4142, generations, text42 } from './fixtures';
+import { ConfigPage } from './page.svelte';
+
+function api(answers: Record<string, unknown>): Client & { asked: string[] } {
+  const asked: string[] = [];
+  return {
+    asked,
+    get: async <T,>(path: string) => {
+      asked.push(path);
+      if (!(path in answers)) throw new HttpError(503, `${path} is unavailable`);
+      return answers[path] as T;
+    },
+    send: async () => {
+      throw new Error('nothing is sent');
+    },
+  };
+}
+
+const ANSWERS = {
+  '/v1/config/generations?limit=20': { generations: generations().slice(0, 2), next: 41 },
+  '/v1/config/generations?limit=20&before=41': { generations: generations().slice(2), next: null },
+  '/v1/config/generations/42': text42(),
+  '/v1/config/diff?from=41&to=42': diff4142(),
+};
+
+describe("the Config section's reads", () => {
+  it('reads the generations a page at a time, a text and a diff once each', async () => {
+    const client = api(ANSWERS);
+    const p = new ConfigPage(client, () => NOW);
+    await p.loadGenerations();
+    expect(p.current?.generation).toBe(42);
+    expect(p.next).toBe(41);
+    await p.more();
+    expect(p.generations.map((g) => g.generation)).toEqual([42, 41, 40, 39]);
+    expect(p.next).toBeNull();
+    await p.more();
+    await p.loadText(42);
+    await p.loadText(42);
+    await p.loadDiff(41, 42);
+    await p.loadDiff(41, 42);
+    expect(p.texts[42].text).toContain('${ORDERS_PW}');
+    expect(p.diffs['41-42'].changes).toHaveLength(4);
+    expect(client.asked).toEqual([
+      '/v1/config/generations?limit=20',
+      '/v1/config/generations?limit=20&before=41',
+      '/v1/config/generations/42',
+      '/v1/config/diff?from=41&to=42',
+    ]);
+  });
+
+  it('keeps what it read when a read fails, and says why', async () => {
+    const p = new ConfigPage(api(ANSWERS), () => NOW);
+    await p.loadGenerations();
+    await p.loadDiff(40, 42);
+    expect(p.read.diff).toEqual({ at: null, error: '/v1/config/diff?from=40&to=42 is unavailable' });
+    const failing = new ConfigPage(api({}), () => NOW);
+    failing.generations = generations();
+    await failing.loadGenerations();
+    expect(failing.generations).toHaveLength(4);
+    expect(failing.read.generations.error).toBe('/v1/config/generations?limit=20 is unavailable');
+  });
+
+  it('reads the generations again once one is published', async () => {
+    const client = api(ANSWERS);
+    const p = new ConfigPage(client, () => NOW);
+    const handlers: ((d: unknown) => void)[] = [];
+    const live = { on: (_: string, f: (d: unknown) => void) => (handlers.push(f), () => {}), onResync: () => () => {} };
+    p.follow(live as unknown as Live);
+    for (const f of handlers) f(event({ kind: 'member.alive', at: iso(NOW) }));
+    for (const f of handlers) f(event({ kind: 'config.published', at: iso(NOW) }));
+    await Promise.resolve();
+    expect(client.asked).toEqual(['/v1/config/generations?limit=20']);
+  });
+});
````

`ui/src/config/view.test.ts`:

````diff
diff --git a/ui/src/config/view.test.ts b/ui/src/config/view.test.ts
new file mode 100644
index 0000000000000000000000000000000000000000..d10e89a1a40fb121f76293343f78fcdfa723912c
--- /dev/null
+++ b/ui/src/config/view.test.ts
@@ -0,0 +1,76 @@
+import { describe, expect, it } from 'vitest';
+import { stamp } from '../lib/format';
+import { facts, NOW } from '../model/fixtures';
+import { diff4142, generations } from './fixtures';
+import { diffTitle, generationLines, nodeRows, pair, pick, sections, tabOf } from './view';
+
+const HOUR = 3_600_000;
+const q = (s = '') => new URLSearchParams(s);
+
+describe('the Config section', () => {
+  it('has four tabs at their own addresses, and no others', () => {
+    expect([[], ['generations'], ['nodes'], ['validate']].map(tabOf)).toEqual(['running', 'generations', 'nodes', 'validate']);
+    expect([['running'], ['generations', '42'], ['other']].map(tabOf)).toEqual([null, null, null]);
+  });
+
+  it('compares the two newest by default, or the two the address names, older first', () => {
+    expect(pair(q(), generations())).toEqual({ from: 41, to: 42 });
+    expect(pair(q('from=42&to=39'), generations())).toEqual({ from: 39, to: 42 });
+    expect(pair(q('to=40'), generations())).toEqual({ from: 39, to: 40 });
+    expect(pair(q('to=39'), generations())).toBeNull();
+    expect(pair(q('from=x&to=-1'), generations())).toEqual({ from: 41, to: 42 });
+    // A click compares one with the one before it; a shift-click keeps the other end.
+    expect(pick({ from: 41, to: 42 }, 40, false, generations())).toBe('/ui/config/generations?from=39&to=40');
+    expect(pick({ from: 41, to: 42 }, 39, true, generations())).toBe('/ui/config/generations?from=39&to=42');
+    expect(pick({ from: 39, to: 40 }, 42, true, generations())).toBe('/ui/config/generations?from=40&to=42');
+    expect(pick(null, 39, false, generations())).toBe('/ui/config/generations?to=39');
+  });
+
+  it('writes each generation with when, who and why, and the file it came from', () => {
+    const [g42, g41, g40, g39] = generations();
+    expect(generationLines(g42, NOW)).toEqual({
+      title: `42 · ${stamp(NOW - 4 * HOUR, NOW)} · Oleksii`,
+      from: "from n1's file · 2 pipelines changed · 1 restart pending",
+    });
+    expect(generationLines(g41, NOW).from).toBe("from n2's file · crm-pg added");
+    expect(generationLines(g40, NOW).title).toMatch(/ · Oleksii "rotate PG password"$/);
+    expect(generationLines(g39, NOW)).toEqual({ title: `39 · ${stamp(Date.parse(g39.at!), NOW)} · bootstrap`, from: "from n1's file" });
+    expect(generationLines({ generation: 7, hash: null, current: false }, NOW)).toEqual({ title: '7', from: 'nothing recorded of it' });
+    // A bootstrap as the server sends it: no one asked, no note.
+    const bootstrap = { ...g39, by: null, note: null };
+    expect(generationLines(bootstrap, NOW)).toEqual(generationLines(g39, NOW));
+  });
+
+  it('lists a diff a section a pipeline, each change with what a reload of it did', () => {
+    const to = generations()[0];
+    const s = sections(diff4142(), to, facts().config, NOW);
+    expect(s.map((x) => x.title)).toEqual(['globals', 'pipelines.billing-my', 'pipelines.orders-pg']);
+    const when = stamp(NOW - 4 * HOUR, NOW);
+    expect(s.flatMap((x) => x.rows.map((r) => [r.path, r.before, r.after, r.did.label, r.did.tone]))).toEqual([
+      ['api.address', '0.0.0.0:8080', '0.0.0.0:9090', 'restart pending on n2', 'red'],
+      ['source.password', '•••••• blake3:3f9a', '•••••• blake3:b71c', `restarted the pipeline ${when}`, 'orange'],
+      ['sink.flush.seconds', null, '30', 'applied in place', 'green'],
+      ['tables.include[1]', null, 'public.refunds_archive', `restarted the pipeline: its tables changed ${when}`, 'orange'],
+    ]);
+    expect(diffTitle(diff4142())).toBe('41 → 42 · 4 changes · highest class: node restart');
+    // An older generation's restart-only change: taken at each node's next start then.
+    const older = sections(diff4142(), generations()[1], facts().config, NOW);
+    expect(older[0].rows[0].did).toEqual({ label: "taken at each node's next start", tone: 'orange' });
+    // A pipeline added or removed is said once.
+    const added = { from: 40, to: 41, pipelines: { added: ['crm-pg'], removed: [] }, changes: [] };
+    expect(sections(added, generations()[1], null, NOW)).toEqual([
+      { title: 'pipelines.crm-pg', whole: { label: 'added: started', tone: 'green' }, rows: [] },
+    ]);
+    expect(diffTitle(added)).toBe('40 → 41 · 1 change · highest class: pipeline start or stop');
+  });
+
+  it("says which generation each node runs, whether its file is the cluster's, and what waits for its restart", () => {
+    const c = facts().config!;
+    expect(nodeRows({ ...c, nodes: [...c.nodes, { node: 'n4', generation: null, file: 'unknown', restart_pending: null, error: 'n4 gossips no API address' }] })).toEqual([
+      { node: 'n1', runs: '42', behind: false, file: { text: 'same as 42', tone: 'green', check: null }, pending: '—' },
+      { node: 'n2', runs: '42', behind: false, file: { text: 'same as 42', tone: 'green', check: null }, pending: 'globals.api.address' },
+      { node: 'n3', runs: '41', behind: true, file: { text: 'differs from 42', tone: 'orange', check: '/ui/config/validate?node=n3' }, pending: '—' },
+      { node: 'n4', runs: 'unknown', behind: false, file: { text: 'unknown: it gossips no file', tone: 'grey', check: null }, pending: 'n4 gossips no API address' },
+    ]);
+  });
+});
````

- [ ] **Step 2: Run them to see them fail**

Run: `(cd ui && npm test)`
Expected: 2 failed, 316 passed, and three files can't load: `config/Config.test.ts`
(`./Config.svelte` isn't there), `config/page.test.ts` (`./page.svelte`) and
`config/view.test.ts` (`./view`):
- `App.test.ts`: `says an address names no page, rather than showing another`.
- `App.test.ts`: `shows the Config section, reading its generations once as it opens`.

- [ ] **Step 3: Implement**

App tells the Overview (`/ui/` exactly) from an address that names nothing. A bootstrap's `by`
and `note` are `null`, tested with `== null`.

`ui/src/App.svelte`:

````diff
diff --git a/ui/src/App.svelte b/ui/src/App.svelte
index 0714d549f2fe920026b9dbba35c13b7f9c922bb7..d56ac0e74d6976d6f6b71d58b186c465f2894bda 100644
--- a/ui/src/App.svelte
+++ b/ui/src/App.svelte
@@ -3,11 +3,14 @@
   import { onMount, untrack } from 'svelte';
   import Cluster from './cluster/Cluster.svelte';
   import { Renewals } from './cluster/renewals.svelte';
+  import Config from './config/Config.svelte';
+  import { ConfigPage } from './config/page.svelte';
+  import { tabOf } from './config/view';
   import Events from './events/Events.svelte';
   import { EventsPage } from './events/page.svelte';
   import { parseQuery as eventsQuery, serverKey } from './events/view';
   import Frame from './Frame.svelte';
-  import Later from './Later.svelte';
+  import NotFound from './NotFound.svelte';
   import { client } from './lib/api';
   import { Live } from './lib/live.svelte';
   import { Router } from './lib/router.svelte';
@@ -74,6 +77,17 @@
     if (!onEvents || !signedIn) return;
     return eventsPage.follow(live);
   });
+  /** The Overview is `/ui/` itself: another first name that is no section is no page. */
+  const onOverview = $derived(router.section === 'overview' && /^\/ui\/?$/.test(router.path.split(/[?#]/)[0]));
+  /** The Config section's tab, `null` off it (or at an address it doesn't have). */
+  const configTab = $derived(router.section === 'config' ? tabOf(router.rest) : null);
+  const configPage = new ConfigPage(api);
+  const onConfig = $derived(configTab !== null);
+  $effect(() => {
+    if (!onConfig || !signedIn) return;
+    untrack(() => void configPage.loadGenerations());
+    return configPage.follow(live);
+  });
   /** The pipeline whose page is shown; its page reads and follows it while shown. */
   const pageId = $derived(router.section === 'pipelines' && router.rest.length === 1 ? router.rest[0] : null);
   /** Signed in or not: a token refresh swaps the session's object, not who is signed in. */
@@ -190,7 +204,7 @@
     status={consoleStatus({ state: live.state, via: live.via, last: live.last, facts: model.facts, read: model.read }, now)}
     onStatus={() => void model.load(['lag', 'events'])}
   >
-    {#if router.section === 'overview'}
+    {#if onOverview}
       <Overview {model} {now} stale={live.stale(now)} last={live.last} />
     {:else if onCluster}
       <Cluster {model} {renewals} {now} stale={live.stale(now)} last={live.last} />
@@ -270,8 +284,10 @@
       <Events page={eventsPage} {model} {api} {router} {now} stale={live.stale(now)} last={live.last} />
     {:else if router.section === 'tables' && router.rest.length === 0}
       <Tables {model} lines={tableLines} {router} {now} stale={live.stale(now)} last={live.last} />
+    {:else if configTab !== null}
+      <Config page={configPage} {model} {router} tab={configTab} {now} stale={live.stale(now)} last={live.last} />
     {:else}
-      <Later section={router.section} />
+      <NotFound path={router.path} />
     {/if}
   </Frame>
 {:else if unread !== null}
````

`ui/src/Later.svelte`:

````diff
diff --git a/ui/src/Later.svelte b/ui/src/Later.svelte
deleted file mode 100644
index d390ac6294d5482ff8fd76e82aa528b2d8452b23..0000000000000000000000000000000000000000
--- a/ui/src/Later.svelte
+++ /dev/null
@@ -1,10 +0,0 @@
-<script lang="ts">
-  // A section whose page isn't built yet (M16 builds them).
-  import { SECTIONS, type Section } from './lib/router.svelte';
-
-  let { section }: { section: Section } = $props();
-  const label = $derived(SECTIONS.find((s) => s.id === section)?.label ?? '');
-</script>
-
-<h2>{label}</h2>
-<p class="muted">This page isn't in this build yet.</p>
````

`ui/src/NotFound.svelte`:

````diff
diff --git a/ui/src/NotFound.svelte b/ui/src/NotFound.svelte
new file mode 100644
index 0000000000000000000000000000000000000000..b0d6e494b17c9edc0f980779eb9a669e4867f6da
--- /dev/null
+++ b/ui/src/NotFound.svelte
@@ -0,0 +1,7 @@
+<script lang="ts">
+  // An address under `/ui/` that names no page: a mistyped or old link.
+  let { path }: { path: string } = $props();
+</script>
+
+<h2>Not found</h2>
+<p class="muted">There's no page at <code>{path.split('?')[0]}</code>. <a href="/ui/">Go to the Overview</a>.</p>
````

`ui/src/config/Config.svelte`:

````diff
diff --git a/ui/src/config/Config.svelte b/ui/src/config/Config.svelte
new file mode 100644
index 0000000000000000000000000000000000000000..10a104ee82326f75f4b25422ce290c3640749fd0
--- /dev/null
+++ b/ui/src/config/Config.svelte
@@ -0,0 +1,251 @@
+<script lang="ts">
+  // The Config section (Admin_Console §4; mockup 10): the running config with its secrets masked,
+  // the generations with a diff between any two, and which generation each node runs. The
+  // console never edits config.
+  import { untrack } from 'svelte';
+  import { stamp } from '../lib/format';
+  import { failingNotice, failures, staleNotice } from '../lib/notices';
+  import type { Router } from '../lib/router.svelte';
+  import { at } from '../model/facts';
+  import { PART_NAMES, type Model } from '../model/model.svelte';
+  import { CONFIG_PART_NAMES, type ConfigPage } from './page.svelte';
+  import { diffTitle, generationLines, nodeRows, pair, pick, sections, TABS, type Tab } from './view';
+
+  interface Props {
+    page: ConfigPage;
+    model: Model;
+    router: Router;
+    tab: Tab;
+    now: number;
+    stale: boolean;
+    last: number | null;
+  }
+  let { page, model, router, tab, now, stale, last }: Props = $props();
+
+  const current = $derived(page.current);
+  const running = $derived(current === undefined ? null : (page.texts[current.generation] ?? null));
+  const shown = $derived(pair(router.query, page.generations));
+  const diff = $derived(shown === null ? null : (page.diffs[`${shown.from}-${shown.to}`] ?? null));
+  const to = $derived(shown === null ? undefined : page.generations.find((g) => g.generation === shown.to));
+  const nodes = $derived(model.facts.config === null ? [] : nodeRows(model.facts.config));
+  const failing = $derived(
+    failingNotice(
+      failures(
+        [
+          [CONFIG_PART_NAMES.generations, page.read.generations],
+          ...(tab === 'running' ? [[CONFIG_PART_NAMES.text, page.read.text] as [string, typeof page.read.text]] : []),
+          ...(tab === 'generations' ? [[CONFIG_PART_NAMES.diff, page.read.diff] as [string, typeof page.read.diff]] : []),
+          ...(tab === 'nodes' ? [[PART_NAMES.config, model.read.config] as [string, typeof model.read.config]] : []),
+        ],
+        now,
+      ),
+    ),
+  );
+
+  $effect(() => {
+    if (tab !== 'running' || current === undefined) return;
+    const n = current.generation;
+    untrack(() => void page.loadText(n));
+  });
+  $effect(() => {
+    // A node's file changes with no event (its hash is gossiped within 15 s): read on each visit.
+    if (tab !== 'nodes') return;
+    untrack(() => void model.load(['config']));
+  });
+  $effect(() => {
+    if (tab !== 'generations' || shown === null) return;
+    const { from, to } = shown;
+    untrack(() => void page.loadDiff(from, to));
+  });
+
+  function choose(e: MouseEvent, n: number) {
+    e.preventDefault();
+    router.replace(pick(shown, n, e.shiftKey, page.generations));
+  }
+</script>
+
+<h2>Config</h2>
+{#if stale}
+  <p class="notice" role="status">{staleNotice(last, now)}</p>
+{/if}
+{#if failing !== null}
+  <p class="notice failing" role="alert">{failing}</p>
+{/if}
+<nav class="tabs" aria-label="Config">
+  {#each TABS.filter((t) => t.id !== 'validate') as t (t.id)}
+    <a href={t.path} aria-current={tab === t.id ? 'page' : undefined}>{t.label}</a>
+  {/each}
+</nav>
+
+{#if tab === 'running'}
+  <section class="panel" class:stale>
+    {#if current === undefined}
+      <p class="muted">{page.read.generations.error === null ? 'Reading the generations…' : 'No generation could be read.'}</p>
+    {:else}
+      {@const l = generationLines(current, now)}
+      <h3>Generation {l.title}</h3>
+      <p class="muted">{l.from}. Secrets are masked: a <code>${'{VAR}'}</code> as written, a literal as the start of its fingerprint.</p>
+      {#if running === null}
+        <p class="muted">Reading its text…</p>
+      {:else}
+        <pre class="text">{running.text}</pre>
+      {/if}
+    {/if}
+  </section>
+{:else if tab === 'generations'}
+  <div class="split">
+    <section class="panel list" class:stale>
+      <p class="muted">Click one, then shift-click another to compare.</p>
+      <ul>
+        {#each page.generations as g (g.generation)}
+          {@const l = generationLines(g, now)}
+          <li class:picked={shown !== null && (g.generation === shown.from || g.generation === shown.to)}>
+            <a href="/ui/config/generations?to={g.generation}" onclick={(e) => choose(e, g.generation)}>
+              <b>{l.title}</b>{#if g.current}{' '}<span class="chip green">running</span>{/if}
+              <span class="muted">{l.from}</span>
+            </a>
+          </li>
+        {/each}
+      </ul>
+      {#if page.next !== null}
+        <button type="button" onclick={() => void page.more()}>Older generations</button>
+      {/if}
+    </section>
+    <section class="panel diff" class:stale>
+      {#if shown === null}
+        <p class="muted">Pick two generations to compare.</p>
+      {:else if diff === null}
+        <p class="muted">Reading the diff from {shown.from} to {shown.to}…</p>
+      {:else}
+        <h3>{diffTitle(diff)}</h3>
+        {#each sections(diff, to, model.facts.config, now) as s (s.title)}
+          <div class="section">
+            <h4>{s.title}{#if s.whole !== null}{' '}<span class="chip {s.whole.tone}">{s.whole.label}</span>{/if}</h4>
+            {#each s.rows as r (r.path)}
+              <div class="change">
+                <code class="path">{r.path}</code>
+                {#if r.before !== null}<code class="before">- {r.before}</code>{/if}
+                {#if r.after !== null}<code class="after">+ {r.after}</code>{/if}
+                <span class="chip {r.did.tone}">{r.did.label}</span>
+              </div>
+            {/each}
+          </div>
+        {:else}
+          <p class="muted">The two generations are the same as written: a <code>${'{VAR}'}</code> whose value changed isn't a change here.</p>
+        {/each}
+        <p class="muted">
+          Each change says what a reload of it did: applied in place, restarted the pipeline, or waits for each node's restart
+          (listed under Nodes as restart pending). A changed secret shows as a changed fingerprint.
+        </p>
+      {/if}
+    </section>
+  </div>
+{:else if tab === 'nodes'}
+  <section class="panel" class:stale>
+    <table class="nodes">
+      <thead><tr><th>Node</th><th>Runs</th><th>Its file</th><th>Restart pending</th></tr></thead>
+      <tbody>
+        {#each nodes as n (n.node)}
+          <tr>
+            <td><a href="/ui/cluster/nodes/{encodeURIComponent(n.node)}">{n.node}</a></td>
+            <td>{n.runs}{#if n.behind}{' '}<span class="chip orange">behind</span>{/if}</td>
+            <td>
+              <span class="chip {n.file.tone}">{n.file.text}</span>
+              {#if n.file.check !== null}{' '}<a href={n.file.check}>check it</a>{/if}
+            </td>
+            <td>{n.pending}</td>
+          </tr>
+        {:else}
+          <tr><td colspan="4" class="muted">{model.read.config.at === null ? "Reading the nodes' config…" : 'No node answered.'}</td></tr>
+        {/each}
+      </tbody>
+    </table>
+    <p class="muted">
+      A node's file is compared with the generation the cluster runs by its fingerprint. A reload publishes one node's own file:
+      check the file of the node you changed.
+      {#if model.read.config.at !== null}As of {stamp(model.read.config.at, now)}.{/if}
+    </p>
+  </section>
+{/if}
+
+<style>
+  .tabs {
+    display: flex;
+    gap: 4px;
+    margin-bottom: 10px;
+    border-bottom: 1px solid var(--border);
+  }
+  .tabs a {
+    padding: 4px 12px;
+    color: var(--text-2);
+    text-decoration: none;
+    border-bottom: 2px solid transparent;
+  }
+  .tabs a[aria-current='page'] {
+    color: var(--text);
+    border-bottom-color: var(--accent);
+    font-weight: 600;
+  }
+  .text {
+    margin: 0;
+    padding: 8px;
+    overflow-x: auto;
+    background: var(--bg);
+    border-radius: 6px;
+    font-size: 12px;
+  }
+  .split {
+    display: grid;
+    grid-template-columns: minmax(220px, 1fr) 2fr;
+    gap: 12px;
+    align-items: start;
+  }
+  ul {
+    list-style: none;
+    margin: 0 0 8px;
+    padding: 0;
+  }
+  li a {
+    display: block;
+    padding: 5px 6px;
+    border-radius: 6px;
+    color: var(--text);
+    text-decoration: none;
+  }
+  li a .muted {
+    display: block;
+  }
+  li.picked a {
+    background: var(--blue-bg);
+  }
+  .section {
+    margin-bottom: 8px;
+  }
+  h4 {
+    margin: 6px 0 2px;
+    font-size: 13px;
+  }
+  .change {
+    display: flex;
+    flex-wrap: wrap;
+    gap: 8px;
+    align-items: baseline;
+    padding: 2px 0 2px 12px;
+  }
+  .before {
+    color: var(--red);
+  }
+  .after {
+    color: var(--green);
+  }
+  .nodes {
+    width: 100%;
+    border-collapse: collapse;
+  }
+  .nodes th,
+  .nodes td {
+    text-align: left;
+    padding: 4px 8px;
+    border-bottom: 1px solid var(--border);
+  }
+</style>
````

`ui/src/config/page.svelte.ts`:

````diff
diff --git a/ui/src/config/page.svelte.ts b/ui/src/config/page.svelte.ts
new file mode 100644
index 0000000000000000000000000000000000000000..e227c6415ed558d265dea723068a6b9728cc5d3c
--- /dev/null
+++ b/ui/src/config/page.svelte.ts
@@ -0,0 +1,110 @@
+// The Config section's reads (Admin_Console §4): the generations, newest first, a page at a time;
+// a generation's text, secrets masked; the diff between two. Each read on its own, kept when the
+// next fails; a generation published (`config.published`) reads the list again.
+
+import type { Client } from '../lib/api';
+import type { Live } from '../lib/live.svelte';
+import type { PartRead } from '../lib/notices';
+import type { ConfigDiff, EventItem, Generation, GenerationText } from '../model/types';
+
+export type ConfigPart = 'generations' | 'text' | 'diff';
+export const CONFIG_PART_NAMES: Record<ConfigPart, string> = {
+  generations: 'the generations',
+  text: "the generation's text",
+  diff: 'the diff',
+};
+/** The generations a page of the list holds. */
+export const GENERATIONS_PAGE = 20;
+
+export class ConfigPage {
+  /** The generations read, newest first. */
+  generations = $state<Generation[]>([]);
+  /** The generation before which the list goes on, `null` at its end. */
+  next = $state<number | null>(null);
+  /** Each generation's text read, by number. */
+  texts = $state<Record<number, GenerationText>>({});
+  /** Each diff read, by `from-to`. */
+  diffs = $state<Record<string, ConfigDiff>>({});
+  read = $state<Record<ConfigPart, PartRead>>({
+    generations: { at: null, error: null },
+    text: { at: null, error: null },
+    diff: { at: null, error: null },
+  });
+
+  #api: Client;
+  #now: () => number;
+
+  constructor(api: Client, now: () => number = Date.now) {
+    this.#api = api;
+    this.#now = now;
+  }
+
+  /** The generation the cluster runs, as the list says. */
+  get current(): Generation | undefined {
+    return this.generations.find((g) => g.current);
+  }
+
+  /** Reads the newest generations again (the list's first page). */
+  async loadGenerations(): Promise<void> {
+    await this.#part('generations', async () => {
+      const page = await this.#api.get<{ generations: Generation[]; next: number | null }>(
+        `/v1/config/generations?limit=${GENERATIONS_PAGE}`,
+      );
+      this.generations = page.generations;
+      this.next = page.next;
+    });
+  }
+
+  /** Reads the list's next page, after the oldest read. */
+  async more(): Promise<void> {
+    const before = this.next;
+    if (before === null) return;
+    await this.#part('generations', async () => {
+      const page = await this.#api.get<{ generations: Generation[]; next: number | null }>(
+        `/v1/config/generations?limit=${GENERATIONS_PAGE}&before=${before}`,
+      );
+      const had = new Set(this.generations.map((g) => g.generation));
+      this.generations = [...this.generations, ...page.generations.filter((g) => !had.has(g.generation))];
+      this.next = page.next;
+    });
+  }
+
+  /** Reads generation `n`'s text, once. */
+  async loadText(n: number): Promise<void> {
+    if (n in this.texts) return;
+    await this.#part('text', async () => {
+      this.texts[n] = await this.#api.get<GenerationText>(`/v1/config/generations/${n}`);
+    });
+  }
+
+  /** Reads the diff from `from` to `to`, once: two generations never change. */
+  async loadDiff(from: number, to: number): Promise<void> {
+    const key = `${from}-${to}`;
+    if (key in this.diffs) return;
+    await this.#part('diff', async () => {
+      this.diffs[key] = await this.#api.get<ConfigDiff>(`/v1/config/diff?from=${from}&to=${to}`);
+    });
+  }
+
+  /** Follows `live`: a generation published, or the stream back, reads the list again. */
+  follow(live: Live): () => void {
+    const stops = [
+      live.on('event', (d) => {
+        if ((d as EventItem).kind === 'config.published') void this.loadGenerations();
+      }),
+      live.onResync(() => void this.loadGenerations()),
+    ];
+    return () => {
+      for (const stop of stops) stop();
+    };
+  }
+
+  async #part(part: ConfigPart, read: () => Promise<void>): Promise<void> {
+    try {
+      await read();
+      this.read[part] = { at: this.#now(), error: null };
+    } catch (e) {
+      this.read[part] = { at: this.read[part].at, error: e instanceof Error ? e.message : String(e) };
+    }
+  }
+}
````

`ui/src/config/view.ts`:

````diff
diff --git a/ui/src/config/view.ts b/ui/src/config/view.ts
new file mode 100644
index 0000000000000000000000000000000000000000..105ddaecfdf35d6ba1d880f01390501ca2a832d9
--- /dev/null
+++ b/ui/src/config/view.ts
@@ -0,0 +1,171 @@
+// The Config section's view (Admin_Console §4; mockup 10): its tabs, the generations compared and
+// how a click picks them, each change of a diff with what a reload of it did, and each node's
+// generation and file. The console never edits config: it shows it, and checks and reloads a
+// node's own file.
+
+import { stamp } from '../lib/format';
+import { at } from '../model/facts';
+import type { ChangeClass, ConfigDiff, ConfigNodes, Generation } from '../model/types';
+
+export const TABS = [
+  { id: 'running', label: 'Running config', path: '/ui/config' },
+  { id: 'generations', label: 'Generations', path: '/ui/config/generations' },
+  { id: 'nodes', label: 'Nodes', path: '/ui/config/nodes' },
+  { id: 'validate', label: 'Validate & reload', path: '/ui/config/validate' },
+] as const;
+export type Tab = (typeof TABS)[number]['id'];
+
+/** The tab `rest` (the names after `/ui/config`) names; `null` for none of them. */
+export function tabOf(rest: string[]): Tab | null {
+  if (rest.length === 0) return 'running';
+  if (rest.length > 1) return null;
+  return TABS.find((t) => t.id === rest[0] && t.id !== 'running')?.id ?? null;
+}
+
+/** The generations compared: `from` before `to`, as the address names them or the newest two. */
+export function pair(q: URLSearchParams, gens: Generation[]): { from: number; to: number } | null {
+  const n = (k: string) => {
+    const v = Number(q.get(k));
+    return Number.isInteger(v) && v > 0 ? v : null;
+  };
+  const to = n('to') ?? gens.find((g) => g.current)?.generation ?? gens[0]?.generation ?? null;
+  if (to === null) return null;
+  const from = n('from') ?? gens.find((g) => g.generation < to)?.generation ?? null;
+  if (from === null || from === to) return null;
+  return from < to ? { from, to } : { from: to, to: from };
+}
+
+/** The address after a click on generation `n`: compared with the one before it; a shift-click keeps `to`. */
+export function pick(shown: { from: number; to: number } | null, n: number, shift: boolean, gens: Generation[]): string {
+  if (shift && shown !== null && n !== shown.to) {
+    const [from, to] = n < shown.to ? [n, shown.to] : [shown.to, n];
+    return `/ui/config/generations?from=${from}&to=${to}`;
+  }
+  const before = gens.find((g) => g.generation < n)?.generation;
+  return before === undefined ? `/ui/config/generations?to=${n}` : `/ui/config/generations?from=${before}&to=${n}`;
+}
+
+/** A generation as the list writes it: `42 · today 10:02 · Oleksii "rotate PG password"`, then where from. */
+export function generationLines(g: Generation, now: number): { title: string; from: string } {
+  const when = at(g.at);
+  const title = [
+    String(g.generation),
+    when === null ? null : stamp(when, now),
+    g.by == null ? (g.summary === 'bootstrap' ? 'bootstrap' : null) : g.by.name,
+  ]
+    .filter((p) => p !== null)
+    .join(' · ');
+  const from = [g.node === undefined ? null : `from ${g.node}'s file`, g.summary === 'bootstrap' ? null : (g.summary ?? null)]
+    .filter((p) => p !== null)
+    .join(' · ');
+  return { title: g.note == null ? title : `${title} "${g.note}"`, from: from === '' ? 'nothing recorded of it' : from };
+}
+
+export type Tone = 'green' | 'orange' | 'red' | 'grey';
+
+/** One line of a diff: the path within its section, the value before and after, and what it did. */
+export interface ChangeRow {
+  path: string;
+  before: string | null;
+  after: string | null;
+  did: { label: string; tone: Tone };
+}
+
+/** A diff's lines a section: each pipeline by its id, then `globals` and the rest. */
+export interface Section {
+  title: string;
+  /** A pipeline added or removed: said once, without its fields. */
+  whole: { label: string; tone: Tone } | null;
+  rows: ChangeRow[];
+}
+
+const RANK: Record<ChangeClass, number> = { in_place: 0, tables: 1, pipeline_restart: 2, node_restart: 3, fixed: 4 };
+const HIGHEST: Record<ChangeClass, string> = {
+  in_place: 'applied in place',
+  tables: 'pipeline restart',
+  pipeline_restart: 'pipeline restart',
+  node_restart: 'node restart',
+  fixed: 'never applied',
+};
+
+/** What a change of `cls` did, for the generation `to` (`pending`: the nodes still waiting on `path`). */
+function did(cls: ChangeClass, when: string, pending: string[], current: boolean): { label: string; tone: Tone } {
+  switch (cls) {
+    case 'in_place':
+      return { label: 'applied in place', tone: 'green' };
+    case 'tables':
+      return { label: `restarted the pipeline: its tables changed${when}`, tone: 'orange' };
+    case 'pipeline_restart':
+      return { label: `restarted the pipeline${when}`, tone: 'orange' };
+    case 'node_restart':
+      if (!current) return { label: 'taken at each node\'s next start', tone: 'orange' };
+      return pending.length > 0
+        ? { label: `restart pending on ${pending.join(', ')}`, tone: 'red' }
+        : { label: 'taken by every node at its restart', tone: 'green' };
+    case 'fixed':
+      return { label: 'never applied: fixed for a running cluster', tone: 'red' };
+  }
+}
+
+/** `diff`'s changes a section each, with what each did; `to` is its generation, `nodes` who waits. */
+export function sections(diff: ConfigDiff, to: Generation | undefined, nodes: ConfigNodes | null, now: number): Section[] {
+  const current = to?.current ?? false;
+  const t = at(to?.at);
+  const when = t === null ? '' : ` ${stamp(t, now)}`;
+  const pendingOn = (path: string) =>
+    (nodes?.nodes ?? []).filter((n) => n.restart_pending?.includes(path)).map((n) => n.node);
+  const out = new Map<string, Section>();
+  const section = (title: string) => {
+    let s = out.get(title);
+    if (s === undefined) out.set(title, (s = { title, whole: null, rows: [] }));
+    return s;
+  };
+  for (const id of diff.pipelines.added) section(`pipelines.${id}`).whole = { label: 'added: started', tone: 'green' };
+  for (const id of diff.pipelines.removed) section(`pipelines.${id}`).whole = { label: 'removed: stopped and torn down', tone: 'orange' };
+  for (const c of diff.changes) {
+    // A pipeline's section is `pipelines.<id>`; the rest are by their first name (`globals`).
+    const p = c.path.split('.');
+    const cut = p[0] === 'pipelines' && p.length > 1 ? 2 : 1;
+    const title = p.slice(0, cut).join('.');
+    const rest = p.slice(cut).join('.');
+    section(title).rows.push({ path: rest === '' ? title : rest, before: c.before, after: c.after, did: did(c.class, when, pendingOn(c.path), current) });
+  }
+  return [...out.values()];
+}
+
+/** A diff's header: `41 → 42 · 3 changes · highest class: pipeline restart`. */
+export function diffTitle(diff: ConfigDiff): string {
+  const n = diff.changes.length + diff.pipelines.added.length + diff.pipelines.removed.length;
+  const top = diff.changes.reduce<ChangeClass | null>((a, c) => (a === null || RANK[c.class] > RANK[a] ? c.class : a), null);
+  const whole = diff.pipelines.added.length + diff.pipelines.removed.length > 0;
+  // A pipeline added or removed starts or stops it: above a change in place or a restart.
+  const highest = top !== null && RANK[top] > RANK.pipeline_restart ? HIGHEST[top] : whole ? 'pipeline start or stop' : top === null ? null : HIGHEST[top];
+  return [`${diff.from} → ${diff.to}`, `${n} ${n === 1 ? 'change' : 'changes'}`, highest === null ? null : `highest class: ${highest}`]
+    .filter((p) => p !== null)
+    .join(' · ');
+}
+
+/** A node's line on the Nodes tab. */
+export interface NodeRow {
+  node: string;
+  runs: string;
+  /** Behind the cluster's generation. */
+  behind: boolean;
+  file: { text: string; tone: Tone; check: string | null };
+  pending: string;
+}
+
+export function nodeRows(c: ConfigNodes): NodeRow[] {
+  return c.nodes.map((n) => ({
+    node: n.node,
+    runs: n.generation === null ? 'unknown' : String(n.generation),
+    behind: n.generation !== null && n.generation < c.generation,
+    file:
+      n.file === 'same'
+        ? { text: `same as ${c.generation}`, tone: 'green', check: null }
+        : n.file === 'differs'
+          ? { text: `differs from ${c.generation}`, tone: 'orange', check: `/ui/config/validate?node=${encodeURIComponent(n.node)}` }
+          : { text: 'unknown: it gossips no file', tone: 'grey', check: null },
+    pending: n.restart_pending === null ? (n.error ?? 'not answered') : n.restart_pending.length === 0 ? '—' : n.restart_pending.join(', '),
+  }));
+}
````

- [ ] **Step 4: Run the tests and the gates**

Run `(cd ui && npm test)`: 329 passed. Then the gates of Task 1's Step 4.

- [ ] **Step 5: Commit**

```bash
git add -A ui/src/App.svelte ui/src/App.test.ts ui/src/Later.svelte ui/src/NotFound.svelte ui/src/config/Config.svelte ui/src/config/Config.test.ts ui/src/config/fixtures.ts ui/src/config/page.svelte.ts ui/src/config/page.test.ts ui/src/config/view.test.ts ui/src/config/view.ts
git commit -m "feat(ui): the Config section: the running generation, the generations and their diff, which generation each node runs; Not found for an address that names no page"
```

---

### Task 6: Validate & reload (`ui/src/config/check.svelte.ts`)

**Files:**
- Modify: `ui/src/App.svelte`
- Modify: `ui/src/config/Config.svelte`
- Modify: `ui/src/config/Config.test.ts`
- Create: `ui/src/config/check.svelte.ts`
- Create: `ui/src/config/check.test.ts`

**Interfaces:**
- Consumes: Task 1's `send` (its `type`), `HttpError.body`, `Checked`, `Refused`; Task 5's
  `Config.svelte`, `fixtures.ts`' `checked()`; M16a's dialog parts (`lib/actions.ts`' `NOTE_MAX`, `noteBody`).
- Produces (D-M16d.6):
  - Types: `Source`, `Result`, `Published`, `WouldChange`.
  - Functions: `wouldChange(c)`, `needsAccept(c)`, `sameCheck(a, b)`, `recordedAs(s, next, node)`.
  - `Check`, with `result`, `error`, `busy`, `changed` and `published`, and `check(source)`,
    `canReload(node, accept)`, `reload(node, accept, note)`.
  - `Config.svelte` takes `check`; App creates one `Check` (a component's prop captured at
    creation would warn).

- [ ] **Step 1: Write the failing tests**

What a reload would change and whether it needs accepting. A node's file checked through it, and
pasted YAML as it is. Only the checked node's file reloaded. The check again before the reload,
nothing published when it changed. A refused reload's report. The tab: a node's file checked and
reloaded, pasted YAML never reloaded, a viewer offered neither.

`ui/src/config/Config.test.ts`:

````diff
diff --git a/ui/src/config/Config.test.ts b/ui/src/config/Config.test.ts
index 60365a8b9b9973a84bee85aa59f170879fd0b395..c0555d9b38342db6453fdba15c977d271c5308da 100644
--- a/ui/src/config/Config.test.ts
+++ b/ui/src/config/Config.test.ts
@@ -1,11 +1,13 @@
 import { flushSync, mount, unmount } from 'svelte';
 import { afterEach, describe, expect, it } from 'vitest';
 import type { Client } from '../lib/api';
+import type { Role, Session } from '../lib/session';
 import { Router } from '../lib/router.svelte';
 import { facts, NOW } from '../model/fixtures';
 import { Model } from '../model/model.svelte';
+import { Check } from './check.svelte';
 import Config from './Config.svelte';
-import { diff4142, generations, text42 } from './fixtures';
+import { checked, diff4142, generations, text42 } from './fixtures';
 import { ConfigPage } from './page.svelte';
 import { tabOf } from './view';
 
@@ -26,7 +28,9 @@ const client: Client = {
   send: async <T,>() => ({}) as T,
 };
 
-function render(path: string) {
+const session = (role: Role): Session => ({ name: 'Oleksii', role, auth: 'basic', expires: null, signed_in: null, csrf: 't' });
+
+function render(path: string, role: Role = 'operator', api: Client = client) {
   history.replaceState(null, '', path);
   const router = new Router();
   const model = new Model(client);
@@ -37,14 +41,17 @@ function render(path: string) {
   page.read.generations = { at: NOW, error: null };
   const target = document.createElement('div');
   document.body.replaceChildren(target);
-  mounted = mount(Config, { target, props: { page, model, router, tab: tabOf(router.rest)!, now: NOW, stale: false, last: NOW } });
+  mounted = mount(Config, {
+    target,
+    props: { page, check: new Check(api), model, session: session(role), router, tab: tabOf(router.rest)!, now: NOW, stale: false, last: NOW, offline: false },
+  });
   flushSync();
   return { t: target, router, page };
 }
 
 const text = (e: Element | null | undefined) => e?.textContent?.replace(/\s+/g, ' ').trim();
 const settle = async () => {
-  for (let i = 0; i < 3; i++) await Promise.resolve();
+  for (let i = 0; i < 3; i++) await new Promise((r) => setTimeout(r, 0));
   flushSync();
 };
 
@@ -83,4 +90,56 @@ describe('the Config section', () => {
     // A file changes with no event: the tab reads the nodes again as it opens.
     expect(asked).toContain('/v1/config/nodes');
   });
+
+  it("checks the chosen node's file and reloads it as the next generation, its restart accepted, with a note", async () => {
+    const sent: [string, unknown][] = [];
+    const answers: unknown[] = [checked(), checked(), { generation: 43, restart_pending: [] }];
+    const api: Client = { ...client, send: async <T,>(_: string, path: string, body?: unknown) => (sent.push([path, body]), answers.shift() as T) };
+    const { t } = render('/ui/config/validate?node=n2', 'operator', api);
+    expect(t.querySelector<HTMLSelectElement>('select[name="node"]')!.value).toBe('n2');
+    const button = (label: string) => [...t.querySelectorAll('button')].find((b) => text(b)?.startsWith(label)) as HTMLButtonElement;
+    button('Validate').click();
+    await settle();
+    expect(text(t.querySelector('.validate h3'))).toBe("n2's file against generation 42 · 0 errors · 1 warning");
+    expect([...t.querySelectorAll('.report td')].map(text)).toContain('V-052');
+    expect([...t.querySelectorAll('.would tbody tr')].map((r) => [...r.querySelectorAll('td')].map(text))).toEqual([
+      ['globals.cluster.lease_renewal_interval', 'needs a node restart: refused unless accepted below'],
+      ['payments-pg · sink.flush.seconds', 'applied in place'],
+      ['crm-pg · source.host', 'the pipeline restarts: lag rises for about 30 s'],
+    ]);
+    expect(text(t.querySelector('.recorded'))).toBe("Recorded as: generation 43 published by Oleksii (operator), from n2's file");
+    expect(button('Reload as generation 43').disabled).toBe(true);
+    t.querySelector<HTMLInputElement>('.accept input')!.click();
+    const note = t.querySelector<HTMLTextAreaElement>('.note textarea')!;
+    note.value = 'faster flush';
+    note.dispatchEvent(new Event('input', { bubbles: true }));
+    flushSync();
+    expect(button('Reload as generation 43').disabled).toBe(false);
+    button('Reload as generation 43').click();
+    await settle();
+    expect(sent).toEqual([
+      ['/v1/nodes/n2/config/validate', undefined],
+      ['/v1/nodes/n2/config/validate', undefined],
+      ['/v1/nodes/n2/config/reload?restart=accept', { note: 'faster flush' }],
+    ]);
+    expect(text(t.querySelector('.validate .notice[role="status"]'))).toBe('Published generation 43. See what changed');
+  });
+
+  it('checks pasted YAML but never reloads it, and offers a viewer neither', async () => {
+    const api: Client = { ...client, send: async <T,>() => checked() as T };
+    const { t } = render('/ui/config/validate', 'operator', api);
+    [...t.querySelectorAll('button')].find((b) => text(b) === 'paste YAML…')!.click();
+    flushSync();
+    const area = t.querySelector<HTMLTextAreaElement>('textarea.pasted')!;
+    area.value = 'globals: {}\n';
+    area.dispatchEvent(new Event('input', { bubbles: true }));
+    flushSync();
+    [...t.querySelectorAll('button')].find((b) => text(b) === 'Validate')!.click();
+    await settle();
+    expect(text(t.querySelector('.validate h3'))).toBe('The YAML pasted against generation 42 · 0 errors · 1 warning');
+    expect([...t.querySelectorAll('button')].some((b) => text(b)?.startsWith('Reload'))).toBe(false);
+    const { t: viewer } = render('/ui/config/validate', 'viewer');
+    expect([...viewer.querySelectorAll('.tabs a')].map(text)).toEqual(['Running config', 'Generations', 'Nodes']);
+    expect(text(viewer.querySelector('.panel'))).toBe("Checking and reloading the config is an operator's.");
+  });
 });
````

`ui/src/config/check.test.ts`:

````diff
diff --git a/ui/src/config/check.test.ts b/ui/src/config/check.test.ts
new file mode 100644
index 0000000000000000000000000000000000000000..a109833bdb9310e2d032ec19e894918eadbfd0d7
--- /dev/null
+++ b/ui/src/config/check.test.ts
@@ -0,0 +1,107 @@
+import { describe, expect, it } from 'vitest';
+import { HttpError, type Client } from '../lib/api';
+import { Check, needsAccept, recordedAs, sameCheck, wouldChange } from './check.svelte';
+import { checked } from './fixtures';
+
+/** A `Client` whose calls answer in turn from `answers`: a value, or an error thrown. */
+function api(answers: unknown[]): Client & { sent: [string, string, unknown, string | undefined][] } {
+  const sent: [string, string, unknown, string | undefined][] = [];
+  return {
+    sent,
+    get: async () => {
+      throw new Error('nothing is read');
+    },
+    send: async <T,>(method: string, path: string, body?: unknown, type?: string) => {
+      sent.push([method, path, body, type]);
+      const a = answers.shift();
+      if (a instanceof Error) throw a;
+      return a as T;
+    },
+  };
+}
+
+const refused = {
+  error: 'the config is invalid',
+  report: { valid: false, errors: [{ path: 'globals.cluster.tokens', rule: 'V-061', severity: 'error', message: 'a fixed field changed' }], warnings: [] },
+};
+
+describe('Validate & reload', () => {
+  it('says what a reload would change, a line a field, and whether it needs a restart accepted', () => {
+    expect(wouldChange(checked())).toEqual([
+      { what: 'globals.cluster.lease_renewal_interval', how: 'needs a node restart: refused unless accepted below', tone: 'red' },
+      { what: 'payments-pg · sink.flush.seconds', how: 'applied in place', tone: 'green' },
+      { what: 'crm-pg · source.host', how: 'the pipeline restarts: lag rises for about 30 s', tone: 'orange' },
+    ]);
+    expect(needsAccept(checked())).toBe(true);
+    const inPlace = { ...checked(), changes: { globals: [], pipelines: [checked().changes.pipelines[0]] } };
+    expect(needsAccept(inPlace)).toBe(false);
+    expect(sameCheck(checked(), checked())).toBe(true);
+    expect(sameCheck(checked(), inPlace)).toBe(false);
+    expect(recordedAs({ name: 'Oleksii', role: 'operator' }, 43, 'n2')).toBe("generation 43 published by Oleksii (operator), from n2's file");
+  });
+
+  it("checks a node's file through that node, and pasted YAML as it is; a refusal is its report", async () => {
+    const client = api([checked(), new HttpError(422, refused.error, refused), new HttpError(429, 'too many posted configs validated: try again in 1 s')]);
+    const c = new Check(client);
+    await c.check({ node: 'n2' });
+    expect(c.result).toEqual({ source: { node: 'n2' }, checked: checked() });
+    await c.check({ pasted: 'globals: {}\n' });
+    expect(c.result).toEqual({ source: { pasted: 'globals: {}\n' }, refused });
+    await c.check({ pasted: 'globals: {}\n' });
+    expect(c.error).toBe('too many posted configs validated: try again in 1 s');
+    expect(c.result).toEqual({ source: { pasted: 'globals: {}\n' }, refused });
+    expect(client.sent).toEqual([
+      ['POST', '/v1/nodes/n2/config/validate', undefined, undefined],
+      ['POST', '/v1/config/validate', 'globals: {}\n', 'application/yaml'],
+      ['POST', '/v1/config/validate', 'globals: {}\n', 'application/yaml'],
+    ]);
+  });
+
+  it("reloads only the node's file whose check passed, its restart-only change only accepted", async () => {
+    const c = new Check(api([checked()]));
+    expect(c.canReload('n2', true)).toBe(false);
+    await c.check({ node: 'n2' });
+    expect(c.canReload('n2', false)).toBe(false);
+    expect(c.canReload('n2', true)).toBe(true);
+    expect(c.canReload('n1', true)).toBe(false);
+    const pasted = new Check(api([checked()]));
+    await pasted.check({ pasted: 'x: 1\n' });
+    expect(pasted.canReload('n2', true)).toBe(false);
+  });
+
+  it('checks the file again before it reloads it, with the note and the restart accepted', async () => {
+    const client = api([checked(), checked(), { generation: 43, restart_pending: ['globals.cluster.lease_renewal_interval'] }]);
+    const c = new Check(client);
+    await c.check({ node: 'n2' });
+    await c.reload('n2', true, '  faster flush  ');
+    expect(c.published).toEqual({ generation: 43, restart_pending: ['globals.cluster.lease_renewal_interval'] });
+    expect(client.sent.slice(1)).toEqual([
+      ['POST', '/v1/nodes/n2/config/validate', undefined, undefined],
+      ['POST', '/v1/nodes/n2/config/reload?restart=accept', { note: 'faster flush' }, undefined],
+    ]);
+  });
+
+  it('publishes nothing when the file changed since its check, and shows the new check', async () => {
+    const changed = { ...checked(), changes: { globals: [], pipelines: [] } };
+    const client = api([checked(), changed]);
+    const c = new Check(client);
+    await c.check({ node: 'n2' });
+    await c.reload('n2', true, '');
+    expect(c.changed).toBe(true);
+    expect(c.result).toEqual({ source: { node: 'n2' }, checked: changed });
+    expect(c.published).toBeNull();
+    expect(client.sent.map(([, path]) => path)).toEqual(['/v1/nodes/n2/config/validate', '/v1/nodes/n2/config/validate']);
+  });
+
+  it("shows a refused reload's report, and says why a reload failed outright", async () => {
+    const c = new Check(api([checked(), checked(), new HttpError(422, refused.error, refused)]));
+    await c.check({ node: 'n2' });
+    await c.reload('n2', true, '');
+    expect(c.result).toEqual({ source: { node: 'n2' }, refused });
+    const contended = new Check(api([checked(), checked(), new HttpError(409, 'other nodes published first, every time')]));
+    await contended.check({ node: 'n2' });
+    await contended.reload('n2', true, '');
+    expect(contended.error).toBe('other nodes published first, every time');
+    expect(contended.busy).toBeNull();
+  });
+});
````

- [ ] **Step 2: Run them to see them fail**

Run: `(cd ui && npm test)`
Expected: 326 passed, and two files can't load (`./check.svelte` isn't there):
`config/check.test.ts` and `config/Config.test.ts`.

- [ ] **Step 3: Implement**

The report's heading is built as one string (a test or a reader matches it whole).

`ui/src/App.svelte`:

````diff
diff --git a/ui/src/App.svelte b/ui/src/App.svelte
index d56ac0e74d6976d6f6b71d58b186c465f2894bda..e6c20f38c22366e4e0ea7c6e82f3cfd3ff27841a 100644
--- a/ui/src/App.svelte
+++ b/ui/src/App.svelte
@@ -4,6 +4,7 @@
   import Cluster from './cluster/Cluster.svelte';
   import { Renewals } from './cluster/renewals.svelte';
   import Config from './config/Config.svelte';
+  import { Check } from './config/check.svelte';
   import { ConfigPage } from './config/page.svelte';
   import { tabOf } from './config/view';
   import Events from './events/Events.svelte';
@@ -82,6 +83,7 @@
   /** The Config section's tab, `null` off it (or at an address it doesn't have). */
   const configTab = $derived(router.section === 'config' ? tabOf(router.rest) : null);
   const configPage = new ConfigPage(api);
+  const configCheck = new Check(api);
   const onConfig = $derived(configTab !== null);
   $effect(() => {
     if (!onConfig || !signedIn) return;
@@ -285,7 +287,18 @@
     {:else if router.section === 'tables' && router.rest.length === 0}
       <Tables {model} lines={tableLines} {router} {now} stale={live.stale(now)} last={live.last} />
     {:else if configTab !== null}
-      <Config page={configPage} {model} {router} tab={configTab} {now} stale={live.stale(now)} last={live.last} />
+      <Config
+        page={configPage}
+        check={configCheck}
+        {model}
+        {session}
+        {router}
+        tab={configTab}
+        {now}
+        stale={live.stale(now)}
+        last={live.last}
+        offline={live.state === 'offline'}
+      />
     {:else}
       <NotFound path={router.path} />
     {/if}
````

`ui/src/config/Config.svelte`:

````diff
diff --git a/ui/src/config/Config.svelte b/ui/src/config/Config.svelte
index 10a104ee82326f75f4b25422ce290c3640749fd0..a5429c79a3b11a4d9201f5b8f82fc023bbfa20e3 100644
--- a/ui/src/config/Config.svelte
+++ b/ui/src/config/Config.svelte
@@ -3,24 +3,59 @@
   // the generations with a diff between any two, and which generation each node runs. The
   // console never edits config.
   import { untrack } from 'svelte';
+  import { mayAct, NOTE_MAX } from '../lib/actions';
   import { stamp } from '../lib/format';
   import { failingNotice, failures, staleNotice } from '../lib/notices';
   import type { Router } from '../lib/router.svelte';
+  import type { Session } from '../lib/session';
   import { at } from '../model/facts';
   import { PART_NAMES, type Model } from '../model/model.svelte';
+  import { needsAccept, recordedAs, wouldChange, type Check } from './check.svelte';
   import { CONFIG_PART_NAMES, type ConfigPage } from './page.svelte';
   import { diffTitle, generationLines, nodeRows, pair, pick, sections, TABS, type Tab } from './view';
 
   interface Props {
     page: ConfigPage;
+    /** Validate & reload's check: kept while the console is open. */
+    check: Check;
     model: Model;
+    session: Session;
     router: Router;
     tab: Tab;
     now: number;
     stale: boolean;
     last: number | null;
+    /** No connection: a reload waits. */
+    offline: boolean;
   }
-  let { page, model, router, tab, now, stale, last }: Props = $props();
+  let { page, check, model, session, router, tab, now, stale, last, offline }: Props = $props();
+
+  const operator = $derived(mayAct(session.role));
+  /** The nodes whose file can be checked: those the cluster's config read names. */
+  const checkable = $derived((model.facts.config?.nodes ?? []).map((n) => n.node));
+  /** The node whose file is checked, as the address says, else the first. */
+  const node = $derived(router.query.get('node') ?? checkable[0] ?? null);
+  let pasting = $state(false);
+  let pasted = $state('');
+  let accept = $state(false);
+  let note = $state('');
+  const result = $derived(check.result);
+  const errors = $derived(result === null || !('refused' in result) ? [] : (result.refused.report?.errors ?? []));
+  const warnings = $derived(
+    result === null ? [] : 'checked' in result ? result.checked.warnings : (result.refused.report?.warnings ?? []),
+  );
+  const fromNode = $derived(result !== null && 'node' in result.source ? result.source.node : null);
+  const plural = (n: number, one: string) => `${n} ${one}${n === 1 ? '' : 's'}`;
+  /** `n2's file against generation 42 · 0 errors · 1 warning`. */
+  const heading = $derived(
+    result === null
+      ? ''
+      : [
+          `${'node' in result.source ? `${result.source.node}'s file` : 'The YAML pasted'}${'checked' in result ? ` against generation ${result.checked.against_generation}` : ''}`,
+          plural(errors.length, 'error'),
+          plural(warnings.length, 'warning'),
+        ].join(' · '),
+  );
 
   const current = $derived(page.current);
   const running = $derived(current === undefined ? null : (page.texts[current.generation] ?? null));
@@ -72,7 +107,7 @@
   <p class="notice failing" role="alert">{failing}</p>
 {/if}
 <nav class="tabs" aria-label="Config">
-  {#each TABS.filter((t) => t.id !== 'validate') as t (t.id)}
+  {#each TABS.filter((t) => t.id !== 'validate' || operator) as t (t.id)}
     <a href={t.path} aria-current={tab === t.id ? 'page' : undefined}>{t.label}</a>
   {/each}
 </nav>
@@ -166,6 +201,117 @@
       {#if model.read.config.at !== null}As of {stamp(model.read.config.at, now)}.{/if}
     </p>
   </section>
+{:else if tab === 'validate' && !operator}
+  <section class="panel">
+    <p class="muted">Checking and reloading the config is an operator's.</p>
+  </section>
+{:else if tab === 'validate'}
+  <section class="panel validate">
+    <form
+      class="source"
+      onsubmit={(e) => {
+        e.preventDefault();
+        void check.check(pasting ? { pasted } : { node: node ?? '' });
+      }}
+    >
+      <label>
+        Check the file of
+        <select
+          name="node"
+          value={node ?? ''}
+          disabled={pasting}
+          onchange={(e) => router.replace(`/ui/config/validate?node=${encodeURIComponent(e.currentTarget.value)}`)}
+        >
+          {#each [...new Set([...checkable, ...(node === null ? [] : [node])])] as n (n)}<option value={n}>{n}</option>{/each}
+        </select>
+      </label>
+      or
+      <button type="button" aria-pressed={pasting} onclick={() => (pasting = !pasting)}>{pasting ? 'check a node\'s file' : 'paste YAML…'}</button>
+      <button type="submit" class="primary" disabled={check.busy !== null || (pasting ? pasted.trim() === '' : node === null)}>
+        {check.busy === 'check' ? 'Validating…' : 'Validate'}
+      </button>
+    </form>
+    {#if pasting}
+      <textarea class="pasted" aria-label="The YAML to check" rows="10" bind:value={pasted}></textarea>
+    {/if}
+    <p class="muted">A reload publishes the chosen node's own file, so pick the node whose file you changed. Pasted YAML can be validated, not reloaded.</p>
+
+    {#if check.error !== null}
+      <p class="notice failing" role="alert">{check.error}</p>
+    {/if}
+    {#if check.changed && fromNode !== null}
+      <p class="notice failing" role="alert">{fromNode}'s file changed since it was checked: this is its check now. Nothing was published.</p>
+    {/if}
+    {#if result !== null}
+      <h3>{heading}</h3>
+      {#if 'refused' in result}<p class="notice failing">{result.refused.error}</p>{/if}
+      {#if errors.length + warnings.length > 0}
+        <table class="report">
+          <tbody>
+            {#each [...errors, ...warnings] as d, i (i)}
+              <tr class={d.severity}>
+                <td><span class="chip {d.severity === 'error' ? 'red' : 'orange'}">{d.rule}</span></td>
+                <td><code>{d.path || '(the file)'}</code>{#if d.loc !== undefined}{' '}<span class="muted">line {d.loc.line}</span>{/if}</td>
+                <td>{d.message}</td>
+              </tr>
+            {/each}
+          </tbody>
+        </table>
+      {/if}
+      {#if 'checked' in result}
+        {@const lines = wouldChange(result.checked)}
+        {#if !result.checked.secrets_compared}
+          <p class="muted">Its secrets weren't compared with the running ones: a pasted text's never are.</p>
+        {/if}
+        <table class="would">
+          <thead><tr><th>Would change</th><th>How</th></tr></thead>
+          <tbody>
+            {#each lines as l (l.what)}
+              <tr><td><code>{l.what}</code></td><td><span class="chip {l.tone}">{l.how}</span></td></tr>
+            {:else}
+              <tr><td colspan="2" class="muted">Nothing: it is generation {result.checked.against_generation} as written.</td></tr>
+            {/each}
+          </tbody>
+        </table>
+        {#if fromNode !== null}
+          {@const next = result.checked.against_generation + 1}
+          {#if needsAccept(result.checked)}
+            <label class="accept">
+              <input type="checkbox" bind:checked={accept} />
+              Accept the restart-only change: publish it now; each node takes it at its next start
+            </label>
+          {/if}
+          <label class="note">
+            Note (optional, kept with the generation)
+            <textarea bind:value={note} maxlength={NOTE_MAX} rows="2"></textarea>
+          </label>
+          <p class="recorded">Recorded as: {recordedAs(session, next, fromNode)}</p>
+          <button
+            type="button"
+            class="primary"
+            disabled={offline || !check.canReload(node, accept)}
+            onclick={() => void check.reload(fromNode, accept, note)}
+          >
+            {check.busy === 'reload' ? 'Reloading…' : `Reload as generation ${next}`}
+          </button>
+        {/if}
+      {/if}
+    {/if}
+    {#if check.published !== null}
+      <p class="notice" role="status">
+        {#if check.published.unchanged}
+          That file is generation {check.published.generation} already: nothing was published.
+        {:else}
+          Published generation {check.published.generation}.
+          <a href="/ui/config/generations?to={check.published.generation}">See what changed</a>
+        {/if}
+      </p>
+    {/if}
+    <p class="muted">
+      Reload stays off until a check of that same node's file passes, and checks it again on click: a file that changed in between
+      is shown again before anything is published.
+    </p>
+  </section>
 {/if}
 
 <style>
@@ -238,6 +384,48 @@
   .after {
     color: var(--green);
   }
+  .source {
+    display: flex;
+    gap: 8px;
+    align-items: center;
+    flex-wrap: wrap;
+  }
+  .pasted {
+    width: 100%;
+    margin-top: 8px;
+    font-family: ui-monospace, monospace;
+  }
+  .report,
+  .would {
+    width: 100%;
+    border-collapse: collapse;
+    margin-bottom: 8px;
+  }
+  .report td,
+  .would td,
+  .would th {
+    text-align: left;
+    padding: 3px 8px;
+    border-bottom: 1px solid var(--border);
+  }
+  .accept,
+  .note {
+    display: block;
+    margin: 8px 0;
+  }
+  .note textarea {
+    display: block;
+    width: 100%;
+  }
+  .primary {
+    background: var(--accent);
+    border-color: var(--accent);
+    color: #fff;
+  }
+  .primary:disabled {
+    opacity: 0.5;
+    cursor: default;
+  }
   .nodes {
     width: 100%;
     border-collapse: collapse;
````

`ui/src/config/check.svelte.ts`:

````diff
diff --git a/ui/src/config/check.svelte.ts b/ui/src/config/check.svelte.ts
new file mode 100644
index 0000000000000000000000000000000000000000..a4120a65a7db4825bb558cf21d2c5bce013a5e45
--- /dev/null
+++ b/ui/src/config/check.svelte.ts
@@ -0,0 +1,167 @@
+// Validate & reload (Admin_Console §4, §5; mockup 10): a node's own file, or pasted YAML, checked
+// against the running generation, with what a reload would change; then the node's file reloaded
+// as the next generation, an operator's, with a note. A reload publishes the node's file as it is
+// then: it is checked again first, and a file that changed since is shown again, not published.
+
+import { HttpError, type Client } from '../lib/api';
+import { noteBody } from '../lib/actions';
+import type { Session } from '../lib/session';
+import type { Checked, FieldChange, Refused } from '../model/types';
+import type { Tone } from './view';
+
+/** What was checked: a node's own file, or YAML pasted (checked, never reloaded). */
+export type Source = { node: string } | { pasted: string };
+
+/** A check's answer: the file loads (with what a reload would change), or it is refused. */
+export type Result = { source: Source; checked: Checked } | { source: Source; refused: Refused };
+
+/** What a reload did: the generation published, or that the file is the one running already. */
+export interface Published {
+  generation: number;
+  /** The file is the generation running already: nothing was published (200, not 202). */
+  unchanged?: boolean;
+  restart_pending: string[];
+}
+
+/** A line of what a reload would change. */
+export interface WouldChange {
+  what: string;
+  how: string;
+  tone: Tone;
+}
+
+/** What a reload of a field of `cls` does. */
+function how(cls: FieldChange['class']): { how: string; tone: Tone } {
+  switch (cls) {
+    case 'r':
+      return { how: 'applied in place', tone: 'green' };
+    case 'pr':
+      return { how: 'the pipeline restarts: lag rises for about 30 s', tone: 'orange' };
+    case 'pr_if_table_set_changes':
+      return { how: 'the pipeline restarts if its tables change', tone: 'orange' };
+    case 'proc':
+      return { how: 'needs a node restart: refused unless accepted below', tone: 'red' };
+  }
+}
+
+/** A check's changes a line each: a pipeline by its id and the field within it. */
+export function wouldChange(c: Checked): WouldChange[] {
+  const out: WouldChange[] = c.changes.globals.map((f) => ({ what: f.path, ...how(f.class) }));
+  for (const p of c.changes.pipelines) {
+    if (p.change === 'added') out.push({ what: `${p.id} · added`, how: 'starts', tone: 'green' });
+    else if (p.change === 'removed') out.push({ what: `${p.id} · removed`, how: 'stops, and its state is torn down as its auto_cleanup says', tone: 'orange' });
+    else {
+      if (p.renamed_from !== null) out.push({ what: `${p.id} · renamed from ${p.renamed_from}`, how: 'applied in place', tone: 'green' });
+      for (const f of p.fields) out.push({ what: `${p.id} · ${f.path.replace(`pipelines.${p.id}.`, '')}`, ...how(f.class) });
+    }
+  }
+  return out;
+}
+
+/** Whether a reload of `c` needs its restart-only changes accepted. */
+export function needsAccept(c: Checked): boolean {
+  return c.changes.globals.some((f) => f.class === 'proc') || c.changes.pipelines.some((p) => p.change === 'modified' && p.fields.some((f) => f.class === 'proc'));
+}
+
+/** Whether two checks of a file say the same: a file that changed in between says otherwise. */
+export function sameCheck(a: Checked, b: Checked): boolean {
+  const key = (c: Checked) => JSON.stringify([c.against_generation, c.warnings, c.changes]);
+  return key(a) === key(b);
+}
+
+/** The line a reload will be recorded as. */
+export function recordedAs(s: Pick<Session, 'name' | 'role'>, next: number, node: string): string {
+  return `generation ${next} published by ${s.name} (${s.role}), from ${node}'s file`;
+}
+
+const enc = encodeURIComponent;
+
+export class Check {
+  /** The last check's answer. */
+  result = $state<Result | null>(null);
+  /** Why the last call failed outright (not a refusal: a refusal is a result). */
+  error = $state<string | null>(null);
+  /** A call under way. */
+  busy = $state<'check' | 'reload' | null>(null);
+  /** The reload checked the file again and found it changed: the new check is shown instead. */
+  changed = $state(false);
+  published = $state<Published | null>(null);
+
+  #api: Client;
+
+  constructor(api: Client) {
+    this.#api = api;
+  }
+
+  /** Checks `source`: a node's file through that node, or the text pasted through the node asked. */
+  async check(source: Source): Promise<void> {
+    this.busy = 'check';
+    this.changed = false;
+    this.published = null;
+    try {
+      this.result = await this.#checked(source);
+      this.error = null;
+    } catch (e) {
+      this.error = e instanceof Error ? e.message : String(e);
+    } finally {
+      this.busy = null;
+    }
+  }
+
+  /** Whether `node`'s file may be reloaded: its check, of that node's file, passed, and what it needs accepted is. */
+  canReload(node: string | null, accept: boolean): boolean {
+    const r = this.result;
+    return (
+      this.busy === null &&
+      node !== null &&
+      r !== null &&
+      'checked' in r &&
+      'node' in r.source &&
+      r.source.node === node &&
+      (accept || !needsAccept(r.checked))
+    );
+  }
+
+  /** Reloads `node`'s file, once a check of it again says what the shown one does. */
+  async reload(node: string, accept: boolean, note: string): Promise<void> {
+    const shown = this.result;
+    if (shown === null || !('checked' in shown)) return;
+    this.busy = 'reload';
+    try {
+      const again = await this.#checked({ node });
+      if (!('checked' in again) || !sameCheck(shown.checked, again.checked)) {
+        this.result = again;
+        this.changed = true;
+        return;
+      }
+      const query = accept && needsAccept(again.checked) ? '?restart=accept' : '';
+      try {
+        this.published = await this.#api.send<Published>('POST', `/v1/nodes/${enc(node)}/config/reload${query}`, noteBody(note));
+        this.error = null;
+      } catch (e) {
+        if (e instanceof HttpError && e.status === 422 && e.body !== null) {
+          this.result = { source: { node }, refused: e.body as Refused };
+        } else {
+          throw e;
+        }
+      }
+    } catch (e) {
+      this.error = e instanceof Error ? e.message : String(e);
+    } finally {
+      this.busy = null;
+    }
+  }
+
+  async #checked(source: Source): Promise<Result> {
+    try {
+      const checked =
+        'node' in source
+          ? await this.#api.send<Checked>('POST', `/v1/nodes/${enc(source.node)}/config/validate`)
+          : await this.#api.send<Checked>('POST', '/v1/config/validate', source.pasted, 'application/yaml');
+      return { source, checked };
+    } catch (e) {
+      if (e instanceof HttpError && e.status === 422 && e.body !== null) return { source, refused: e.body as Refused };
+      throw e;
+    }
+  }
+}
````

- [ ] **Step 4: Run the tests and the gates**

Run `(cd ui && npm test)`: 337 passed. Then the gates of Task 1's Step 4.

- [ ] **Step 5: Commit**

```bash
git add -A ui/src/App.svelte ui/src/config/Config.svelte ui/src/config/Config.test.ts ui/src/config/check.svelte.ts ui/src/config/check.test.ts
git commit -m "feat(ui): validate and reload a node's file: what it would change, restart-only changes accepted, a note; checked again before it publishes"
```

---

### Task 6b: The reload publishes only the text its check hashed (`crates/data-avalanche-api/src/config.rs`, `ui/src/config/check.svelte.ts`)

Added 2026-12-02 (D-M16d.11), after Task 6's review: the second check can't see a value edited in
a field the first check listed already, so the server names the checked text, and the reload
publishes only that text.

**Files:**
- Modify: `crates/data-avalanche-api/src/config.rs`
- Modify: `crates/data-avalanche-api/src/lib.rs`
- Modify: `crates/data-avalanche-api/openapi.json` (generated)
- Modify: `docs/public/openapi.json`, `docs/src/content/docs/reference/api.md` (generated)
- Modify: `docs/src/content/docs/runbooks/config-changes.md`
- Modify: `ui/src/model/types.ts`
- Modify: `ui/src/config/check.svelte.ts`
- Modify: `ui/src/config/check.test.ts`
- Modify: `ui/src/config/Config.test.ts`
- Modify: `ui/src/config/fixtures.ts`

**Interfaces:**
- Consumes: `data_avalanche_state::config_hash` (`blake3:<64 hex>`, the generations' and the
  gossip's file hash); Task 6's `Check`, `sameCheck`, `canReload`.
- Produces (D-M16d.11):
  - `POST /v1/config/validate` (and the node route): the 200 gains `hash`, the checked text's
    `config_hash` (the node's file, or the body).
  - `POST /v1/config/reload` (and the node route, which passes the query on): `?hash=<a check's
    hash>`, beside or without `restart=accept`, in any order, each once. A file whose hash isn't
    it: `412` `{"error": "the node's file changed since it was checked: nothing was published",
    "hash": <its hash now>}`, nothing published. Any other query: 400, as before.
  - `Checked.hash: string`. `sameCheck` compares it too. `reload` sends `?hash=` (URL-encoded,
    then `&restart=accept` when accepted and needed); its 412 checks the file again, shows that
    check and sets `changed`, as a second check that differs does.

- [ ] **Step 1: Write the failing tests**

The check names its text's hash. A reload naming a hash its file no longer has is refused, 412
with the hash now, nothing published; checked again, it publishes, the hash percent-encoded beside
`restart=accept`; a hash twice, `restart=accept` twice or an empty hash is a 400. In the UI: two
checks of different texts differ though their changes don't; the reload names the hash; its 412
shows the file checked again.

`crates/data-avalanche-api/src/config.rs`:

````diff
diff --git a/crates/data-avalanche-api/src/config.rs b/crates/data-avalanche-api/src/config.rs
index d0d9cd1896245f57c0a928a8a5d47decee5b917a..e5af50f0f9810f25d73f549f624b330f1b9696b3 100644
--- a/crates/data-avalanche-api/src/config.rs
+++ b/crates/data-avalanche-api/src/config.rs
@@ -240,7 +240,8 @@ mod tests {
             v,
             json!({ "valid": true, "against_generation": 1, "warnings": [],
                     "secrets_compared": true,
-                    "changes": { "globals": [], "pipelines": [] } }),
+                    "changes": { "globals": [], "pipelines": [] },
+                    "hash": config_hash(CONFIG) }),
             "the node's file, unchanged"
         );
         let (code, v) = check(CONFIG.replace("prefix: shop", "prefix: shop2")).await;
@@ -475,4 +476,66 @@ mod tests {
         assert_eq!(code, 503, "{v}");
         assert_eq!(coordinator.latest().await.unwrap(), Some(3));
     }
+
+    /// Review Focus #1 (M16d): a reload names the text its check hashed, and publishes only
+    /// that. A file that changed since is refused, 412 with its hash now, and nothing is
+    /// published; the hash travels percent-encoded or not, beside `restart=accept`.
+    #[tokio::test]
+    async fn a_reload_publishes_only_the_text_its_check_hashed() {
+        let dir = tempfile::tempdir().unwrap();
+        let file = dir.path().join("config.yaml");
+        std::fs::write(&file, CONFIG).unwrap();
+        let lone = lone(file.clone()).await;
+        let coordinator = Arc::clone(&lone.node.coordinator);
+        let a = api(open());
+        a.node.set(lone.node.clone()).unwrap();
+        let addr = serve(a).await;
+        let check = || async move {
+            let (code, _, body) = request(addr, "POST", "/v1/config/validate", &[], "").await;
+            assert_eq!(code, 200, "{body}");
+            serde_json::from_str::<Value>(&body).unwrap()["hash"]
+                .as_str()
+                .unwrap()
+                .to_owned()
+        };
+
+        let faster = CONFIG.replace("drain_timeout: 45s", "drain_timeout: 40s");
+        std::fs::write(&file, &faster).unwrap();
+        let checked = check().await;
+        assert_eq!(checked, config_hash(&faster));
+
+        // Changed after its check: refused, its hash now said, nothing published.
+        let fastest = CONFIG.replace("drain_timeout: 45s", "drain_timeout: 35s");
+        std::fs::write(&file, &fastest).unwrap();
+        let (code, v) = json_of(addr, "POST", &format!("/v1/config/reload?hash={checked}")).await;
+        assert_eq!(
+            (code, v),
+            (
+                412,
+                json!({ "error": "the node's file changed since it was checked: nothing was published",
+                        "hash": config_hash(&fastest) })
+            )
+        );
+        assert_eq!(coordinator.latest().await.unwrap(), Some(1));
+
+        // Checked again: published, the hash percent-encoded beside restart=accept.
+        let checked = check().await;
+        let encoded = checked.replace(':', "%3A");
+        let (code, v) = json_of(
+            addr,
+            "POST",
+            &format!("/v1/config/reload?restart=accept&hash={encoded}"),
+        )
+        .await;
+        assert_eq!(
+            (code, v),
+            (202, json!({ "generation": 2, "restart_pending": [] }))
+        );
+
+        for query in ["hash=a&hash=b", "restart=accept&restart=accept", "hash"] {
+            let (code, v) = json_of(addr, "POST", &format!("/v1/config/reload?{query}")).await;
+            assert_eq!(code, 400, "{query}: {v}");
+        }
+        assert_eq!(coordinator.latest().await.unwrap(), Some(2));
+    }
 }
````

`ui/src/config/fixtures.ts`:

````diff
diff --git a/ui/src/config/fixtures.ts b/ui/src/config/fixtures.ts
index 914196beddd6389431832440abd23775d3c9eab4..9c4b8722e27b9c32c51763641b1d64dfcfcc6cbe 100644
--- a/ui/src/config/fixtures.ts
+++ b/ui/src/config/fixtures.ts
@@ -52,5 +52,6 @@ export function checked(): Checked {
         { change: 'modified', id: 'crm-pg', name: 'crm', renamed_from: null, restart: true, fields: [{ path: 'pipelines.crm-pg.source.host', class: 'pr' }] },
       ],
     },
+    hash: 'blake3:5e0c',
   };
 }
````

`ui/src/config/check.test.ts`:

````diff
diff --git a/ui/src/config/check.test.ts b/ui/src/config/check.test.ts
index 0d9ca0723132bdc2c57ae2b94b1eab6ec5ef7dcb..1df1dee139ff943915805afb7163f288fe3822f6 100644
--- a/ui/src/config/check.test.ts
+++ b/ui/src/config/check.test.ts
@@ -37,6 +37,8 @@ describe('Validate & reload', () => {
     expect(needsAccept(inPlace)).toBe(false);
     expect(sameCheck(checked(), checked())).toBe(true);
     expect(sameCheck(checked(), inPlace)).toBe(false);
+    // The same changes from another text: a value edited in a field the check listed already.
+    expect(sameCheck(checked(), { ...checked(), hash: 'blake3:77aa' })).toBe(false);
     expect(recordedAs({ name: 'Oleksii', role: 'operator' }, 43, 'n2')).toBe("generation 43 published by Oleksii (operator), from n2's file");
   });
 
@@ -77,7 +79,7 @@ describe('Validate & reload', () => {
     expect(c.published).toEqual({ generation: 43, restart_pending: ['globals.cluster.lease_renewal_interval'] });
     expect(client.sent.slice(1)).toEqual([
       ['POST', '/v1/nodes/n2/config/validate', undefined, undefined],
-      ['POST', '/v1/nodes/n2/config/reload?restart=accept', { note: 'faster flush' }, undefined],
+      ['POST', '/v1/nodes/n2/config/reload?hash=blake3%3A5e0c&restart=accept', { note: 'faster flush' }, undefined],
     ]);
   });
 
@@ -93,6 +95,24 @@ describe('Validate & reload', () => {
     expect(client.sent.map(([, path]) => path)).toEqual(['/v1/nodes/n2/config/validate', '/v1/nodes/n2/config/validate']);
   });
 
+  it('publishes nothing when the file changed after its check again: the reload names the hash, and its 412 shows the check now', async () => {
+    const edited = { ...checked(), hash: 'blake3:77aa' };
+    const client = api([checked(), checked(), new HttpError(412, "the node's file changed since it was checked: nothing was published"), edited]);
+    const c = new Check(client);
+    await c.check({ node: 'n2' });
+    await c.reload('n2', true, '');
+    expect(c.changed).toBe(true);
+    expect(c.result).toEqual({ source: { node: 'n2' }, checked: edited });
+    expect(c.published).toBeNull();
+    expect(c.error).toBeNull();
+    expect(client.sent.map(([, path]) => path)).toEqual([
+      '/v1/nodes/n2/config/validate',
+      '/v1/nodes/n2/config/validate',
+      '/v1/nodes/n2/config/reload?hash=blake3%3A5e0c&restart=accept',
+      '/v1/nodes/n2/config/validate',
+    ]);
+  });
+
   it("shows a refused reload's report, and says why a reload failed outright", async () => {
     const c = new Check(api([checked(), checked(), new HttpError(422, refused.error, refused)]));
     await c.check({ node: 'n2' });
````

`ui/src/config/Config.test.ts`:

````diff
diff --git a/ui/src/config/Config.test.ts b/ui/src/config/Config.test.ts
index c893e5c62dcebbc50909bb4a6d2d441106252663..8bb7a0a2daa1c8f3156dd2fba3c8370b043acb36 100644
--- a/ui/src/config/Config.test.ts
+++ b/ui/src/config/Config.test.ts
@@ -121,7 +121,7 @@ describe('the Config section', () => {
     expect(sent).toEqual([
       ['/v1/nodes/n2/config/validate', undefined],
       ['/v1/nodes/n2/config/validate', undefined],
-      ['/v1/nodes/n2/config/reload?restart=accept', { note: 'faster flush' }],
+      ['/v1/nodes/n2/config/reload?hash=blake3%3A5e0c&restart=accept', { note: 'faster flush' }],
     ]);
     expect(text(t.querySelector('.validate .notice[role="status"]'))).toBe('Published generation 43. See what changed');
   });
````

- [ ] **Step 2: Run them to see them fail**

Run: `cargo test -p data-avalanche-api --lib config::`
Expected: it doesn't compile: `config_hash` isn't in scope (`error[E0425]`, three times, in the
tests).

Run: `(cd ui && npm test)`
Expected: 4 failed, 339 passed: `says what a reload would change…` (`sameCheck` ignores the
hash), `checks the file again before it reloads it…` and the Config tab's `checks the chosen
node's file and reloads it…` (no `hash` in the address), `publishes nothing when the file changed
after its check again…` (the 412 is an error, not a check).

- [ ] **Step 3: Implement**

The validate names the hash, the reload's query takes it and refuses another file; the OpenAPI
answers say so. In the UI the type carries it, `sameCheck` compares it, the reload names it and
reads a 412 as a changed file. The runbook says how to use it.

`crates/data-avalanche-api/src/config.rs`:

````diff
diff --git a/crates/data-avalanche-api/src/config.rs b/crates/data-avalanche-api/src/config.rs
index e5af50f0f9810f25d73f549f624b330f1b9696b3..57767c8f859bbece6d3171e744402750f40d575a 100644
--- a/crates/data-avalanche-api/src/config.rs
+++ b/crates/data-avalanche-api/src/config.rs
@@ -8,7 +8,7 @@ use axum::http::{HeaderValue, StatusCode, header};
 use axum::response::Response;
 use data_avalanche_cluster::{Attribution, Checked, ReloadError, Reloaded, RestartFields};
 use data_avalanche_config::Fingerprints;
-use data_avalanche_state::Actor;
+use data_avalanche_state::{Actor, config_hash};
 use serde_json::json;
 
 use crate::actions::Noted;
@@ -42,8 +42,9 @@ async fn node_file(node: &Node) -> Result<String, Failure> {
 /// Checks a config and publishes nothing (D-M9a.7): the request's body, or the node's file when
 /// the body is empty, loaded in this node's environment and diffed against the generation it
 /// runs. 200 with the warnings and what a reload would change; 422 with the report when it is
-/// invalid or changes a field only a process restart applies. The resolved config, secrets
-/// and all, is not echoed. A body's secrets aren't compared with the running ones
+/// invalid or changes a field only a process restart applies. The 200 names the checked text's
+/// `hash`, the one a reload's `?hash=` takes. The resolved config, secrets and all, is not
+/// echoed. A body's secrets aren't compared with the running ones
 /// (`secrets_compared: false`): whether a guess is the running secret isn't told. Every validate
 /// is logged at info with its caller, its source, the body's size and the answer's status
 /// (DA-API-20). A node takes posted bodies at [`crate::VALIDATE_PER_SECOND`] after a burst of
@@ -69,14 +70,19 @@ pub(crate) async fn validate(
                 .insert(header::RETRY_AFTER, HeaderValue::from(secs));
             break 'checked r;
         }
-        let (checked, fingerprints) = if posted {
+        let (checked, fingerprints, hash) = if posted {
             (
                 node.coordinator.check_posted(&text).await,
                 Fingerprints::Ignored,
+                config_hash(&text),
             )
         } else {
             match node_file(node).await {
-                Ok(file) => (node.coordinator.check(&file).await, Fingerprints::Compared),
+                Ok(file) => (
+                    node.coordinator.check(&file).await,
+                    Fingerprints::Compared,
+                    config_hash(&file),
+                ),
                 Err(failed) => break 'checked failed.into(),
             }
         };
@@ -93,6 +99,7 @@ pub(crate) async fn validate(
                     "warnings": warnings.to_json()["warnings"],
                     "secrets_compared": fingerprints == Fingerprints::Compared,
                     "changes": { "globals": changes.globals, "pipelines": changes.pipelines },
+                    "hash": hash,
                 }),
             ),
             Err(e) => refused(&e),
@@ -113,22 +120,31 @@ pub(crate) async fn validate(
 /// changes a field only a process restart applies. With `?restart=accept` such a field is
 /// published, and each node applies it at its next start (DA-OPS-12); a field the cluster keeps
 /// for good is refused all the same. Both answers name the fields this node has pending.
+/// With `?hash=<a check's hash>` only that text is published: a file that changed since is
+/// refused (412, with its hash now), so a reload publishes what its check showed.
 pub(crate) async fn reload(
     State(api): State<Api>,
     Extension(by): Extension<Principal>,
     noted: Option<Extension<Noted>>,
     RawQuery(query): RawQuery,
 ) -> Response {
-    let restart = match query.as_deref() {
-        None | Some("") => RestartFields::Refuse,
-        Some("restart=accept") => RestartFields::Accept,
-        Some(other) => {
-            return body(
-                StatusCode::BAD_REQUEST,
-                &json!({ "error": format!("unknown query {other:?}: the reload takes ?restart=accept only") }),
-            );
+    let raw = query.unwrap_or_default();
+    let mut restart = RestartFields::Refuse;
+    let mut checked: Option<String> = None;
+    for (name, value) in url::form_urlencoded::parse(raw.as_bytes()) {
+        match (&*name, value) {
+            ("restart", v) if v == "accept" && restart == RestartFields::Refuse => {
+                restart = RestartFields::Accept;
+            }
+            ("hash", v) if checked.is_none() && !v.is_empty() => checked = Some(v.into_owned()),
+            _ => {
+                return body(
+                    StatusCode::BAD_REQUEST,
+                    &json!({ "error": format!("unknown query {raw:?}: the reload takes ?restart=accept and ?hash=<a check's hash> only") }),
+                );
+            }
         }
-    };
+    }
     let Some(node) = api.node.get() else {
         return starting();
     };
@@ -136,6 +152,15 @@ pub(crate) async fn reload(
         Ok(text) => text,
         Err(failed) => return failed.into(),
     };
+    if let Some(checked) = checked {
+        let hash = config_hash(&text);
+        if hash != checked {
+            return body(
+                StatusCode::PRECONDITION_FAILED,
+                &json!({ "error": "the node's file changed since it was checked: nothing was published", "hash": hash }),
+            );
+        }
+    }
     let asked = Attribution {
         by: Some(Actor {
             name: by.name,
````

`crates/data-avalanche-api/src/lib.rs`:

````diff
diff --git a/crates/data-avalanche-api/src/lib.rs b/crates/data-avalanche-api/src/lib.rs
index 3d93d5bca94417fa47ad0930e0eaee68a4350f40..97e4f365b76aceb11fb0a77a2bdd96bf2be5e8cb 100644
--- a/crates/data-avalanche-api/src/lib.rs
+++ b/crates/data-avalanche-api/src/lib.rs
@@ -234,7 +234,10 @@ fn v1() -> Vec<(Route, MethodRouter<Api>)> {
                     Operator,
                     "Check a config, the body or else the node's file: what a reload of it would change. Nothing is published",
                     &[
-                        (200, "it loads: its warnings and the changes"),
+                        (
+                            200,
+                            "it loads: its warnings, the changes and the text's hash",
+                        ),
                         (
                             422,
                             "invalid, or it changes a restart-only field: the report",
@@ -256,15 +259,19 @@ fn v1() -> Vec<(Route, MethodRouter<Api>)> {
                     "POST",
                     "/v1/config/reload",
                     Operator,
-                    "Publish the node's file as the next config generation; `?restart=accept` publishes a restart-only field, applied at each node's next start",
+                    "Publish the node's file as the next config generation; `?restart=accept` publishes a restart-only field, applied at each node's next start; `?hash=` publishes only the text a check hashed",
                     &[
                         (200, "the file is the generation the cluster runs"),
                         (
                             202,
                             "published: the generation, and this node's fields pending a restart",
                         ),
-                        (400, "a query other than restart=accept"),
+                        (400, "a query other than restart=accept and hash"),
                         (409, "other nodes published first, every time"),
+                        (
+                            412,
+                            "the file changed since the check `?hash=` names: nothing published, its hash now",
+                        ),
                         (
                             422,
                             "invalid, or it changes a restart-only field without restart=accept, or a field the cluster keeps for good: the report",
@@ -764,7 +771,10 @@ fn v1() -> Vec<(Route, MethodRouter<Api>)> {
                     Operator,
                     "Check a node's own file (an empty body), or the body, on that node: its own `POST /v1/config/validate`",
                     &[
-                        (200, "it loads: its warnings and the changes"),
+                        (
+                            200,
+                            "it loads: its warnings, the changes and the text's hash",
+                        ),
                         (
                             422,
                             "invalid, or it changes a restart-only field: the report",
@@ -793,6 +803,10 @@ fn v1() -> Vec<(Route, MethodRouter<Api>)> {
                         (200, "the file is the generation the cluster runs"),
                         (202, "published"),
                         (409, "other nodes published first, every time"),
+                        (
+                            412,
+                            "the file changed since the check `?hash=` names: nothing published",
+                        ),
                         (
                             422,
                             "invalid, or a restart-only field without restart=accept",
````

`ui/src/model/types.ts`:

````diff
diff --git a/ui/src/model/types.ts b/ui/src/model/types.ts
index 1110f3595d6bf251b4f1a32c3091e7e1af32e1fa..c5c2072ad92ffa7060410199424fc2aa6c9e5a4c 100644
--- a/ui/src/model/types.ts
+++ b/ui/src/model/types.ts
@@ -293,6 +293,8 @@ export interface Checked {
   /** Whether its secrets were compared with the running ones (a node's file), or not (a body). */
   secrets_compared: boolean;
   changes: { globals: FieldChange[]; pipelines: PipelineChange[] };
+  /** The checked text's hash (`blake3:…`): a reload that names it publishes only that text. */
+  hash: string;
 }
 
 /** A refused check or reload's body (422): why, and the report. */
````

`ui/src/config/check.svelte.ts`:

````diff
diff --git a/ui/src/config/check.svelte.ts b/ui/src/config/check.svelte.ts
index f980185611431a4c292f3379a4e04904446f0f6f..871b8c766021acd6541220b5875a290334bc0912 100644
--- a/ui/src/config/check.svelte.ts
+++ b/ui/src/config/check.svelte.ts
@@ -63,9 +63,9 @@ export function needsAccept(c: Checked): boolean {
   return c.changes.globals.some((f) => f.class === 'proc') || c.changes.pipelines.some((p) => p.change === 'modified' && p.fields.some((f) => f.class === 'proc'));
 }
 
-/** Whether two checks of a file say the same: a file that changed in between says otherwise. */
+/** Whether two checks of a file say the same: a file that changed in between, by a byte, says otherwise. */
 export function sameCheck(a: Checked, b: Checked): boolean {
-  const key = (c: Checked) => JSON.stringify([c.against_generation, c.warnings, c.changes]);
+  const key = (c: Checked) => JSON.stringify([c.hash, c.against_generation, c.warnings, c.changes]);
   return key(a) === key(b);
 }
 
@@ -122,7 +122,11 @@ export class Check {
     );
   }
 
-  /** Reloads `node`'s file, once a check of it again says what the shown one does. */
+  /**
+   * Reloads `node`'s file, once a check of it again says what the shown one does. The reload
+   * names the checked text's hash: a file that changed after the check again is refused (412),
+   * and its check is shown instead.
+   */
   async reload(node: string, accept: boolean, note: string): Promise<void> {
     if (!this.canReload(node, accept)) return;
     const shown = this.result;
@@ -135,13 +139,17 @@ export class Check {
         this.changed = true;
         return;
       }
-      const query = accept && needsAccept(again.checked) ? '?restart=accept' : '';
+      const query = new URLSearchParams({ hash: shown.checked.hash });
+      if (accept && needsAccept(again.checked)) query.set('restart', 'accept');
       try {
-        this.published = await this.#api.send<Published>('POST', `/v1/nodes/${enc(node)}/config/reload${query}`, noteBody(note));
+        this.published = await this.#api.send<Published>('POST', `/v1/nodes/${enc(node)}/config/reload?${query}`, noteBody(note));
         this.error = null;
       } catch (e) {
         if (e instanceof HttpError && e.status === 422 && e.body !== null) {
           this.result = { source: { node }, refused: e.body as Refused };
+        } else if (e instanceof HttpError && e.status === 412) {
+          this.result = await this.#checked({ node });
+          this.changed = true;
         } else {
           throw e;
         }
````

`docs/src/content/docs/runbooks/config-changes.md`:

````diff
diff --git a/docs/src/content/docs/runbooks/config-changes.md b/docs/src/content/docs/runbooks/config-changes.md
index b8a3505e5cf3876c3cbd1ac8bced64e2322c9d8f..95e11024b84a47cd21907b5dcb89c84a3f3f4edf 100644
--- a/docs/src/content/docs/runbooks/config-changes.md
+++ b/docs/src/content/docs/runbooks/config-changes.md
@@ -16,17 +16,19 @@ sidebar:
    ```
 
    With no body it checks the node's file; with a YAML body, that text. The answer is the report
-   (each error and warning with its rule and key) and what a reload would change: which pipelines
-   are added, removed, restarted, or changed in place. Nothing is applied.
-3. Apply it:
+   (each error and warning with its rule and key), what a reload would change (which pipelines
+   are added, removed, restarted, or changed in place) and the text's `hash`. Nothing is applied.
+3. Apply it, naming the hash the check gave:
 
    ```sh
-   curl -s -X POST https://cdc-0.example.internal/v1/config/reload
+   curl -s -X POST 'https://cdc-0.example.internal/v1/config/reload?hash=blake3:…'
    ```
 
    The node validates its file again and publishes it as the cluster's next config generation;
    every node adopts it within seconds. A file with any error is refused whole, and the running
-   config stays.
+   config stays. With `hash`, a file that changed since its check (an editor, a ConfigMap
+   update) is refused with `412` and its hash now, and nothing is published: check it again.
+   Without `hash`, the reload publishes the file as it is when the reload reads it.
 4. Check that every node runs it: `GET /v1/config/status` lists the generation and each member's.
 
 A reload whose change to a pipeline is of class *pipeline restart* restarts it, which clears
````

Then regenerate the documents: `DATA_AVALANCHE_BLESS=1 cargo test -p data-avalanche-api --lib
openapi` rewrites `crates/data-avalanche-api/openapi.json` (check its diff is the validate's 200,
the reload's summary, its 400 and the two 412s), and `cargo xtask docs` rewrites
`docs/public/openapi.json` and `docs/src/content/docs/reference/api.md`.

- [ ] **Step 4: Run the tests and the gates**

Run `cargo test -p data-avalanche-api --lib config::`: 6 passed. `(cd ui && npm test)`: 343
passed. Then the gates of Task 1's Step 4, `cargo xtask docs --check`, and `(cd docs && npm run
build)`. `cargo test --workspace`: 1 857 passed.

- [ ] **Step 5: Commit**

```bash
git add crates/data-avalanche-api/openapi.json crates/data-avalanche-api/src/config.rs crates/data-avalanche-api/src/lib.rs docs/public/openapi.json docs/src/content/docs/reference/api.md docs/src/content/docs/runbooks/config-changes.md ui/src/model/types.ts ui/src/config/check.svelte.ts ui/src/config/check.test.ts ui/src/config/Config.test.ts ui/src/config/fixtures.ts
git commit -m "feat(api): a reload publishes only the text its check hashed: the check names the hash, ?hash= refuses a file changed since (412); the console names it"
```

---

### Task 7: In a browser: the timeline and a node's file reloaded; two more moves (`ui/e2e`, the E2E suite, the site)

**Files:**
- Modify: `crates/data-avalanche/tests/e2e/console_app.rs`
- Modify: `crates/data-avalanche/tests/e2e/harness.rs`
- Modify: `docs/src/content/docs/deployment/console.md`
- Modify: `ui/e2e/budget.spec.ts`
- Create: `ui/e2e/events.spec.ts`

**Interfaces:**
- Consumes:
  - Tasks 3 to 6's pages.
  - `console_app.rs`'s `playwright`, `node`, `require_browser!`.
  - The harness's `E2e` (`config()`, `write_config()`), with `config_path()` made `pub`.
  - `ui/e2e/common.ts`'s `act`, `env`, `signIn`.
- Produces:
  - `the_events_and_config_pages_in_a_browser` (`events.spec.ts`'s two flows).
  - The budget's moves to the Events and to the Config (D-M16d.9).

- [ ] **Step 1: Write the failing tests**

The timeline flow:
1. A pause through the API arrives live and waits above the list.
2. It is shown, filtered by its chip and opened.
3. The list is exported as CSV.
4. A drag across the histogram narrows the list, and "Show the whole range" clears it.

The config flow:
1. The node's file changes after it started (flush 1 s → 2 s). The Nodes tab says it differs
   and links its check.
2. The check shows the one change "applied in place", with a note.
3. The spec rewrites the file before the reload: the reload shows the new check and publishes
   nothing.
4. A second reload publishes generation 2, its diff a click away.

The Rust test then checks the generation and the event recorded the person and the note.

`crates/data-avalanche/tests/e2e/console_app.rs`:

````diff
diff --git a/crates/data-avalanche/tests/e2e/console_app.rs b/crates/data-avalanche/tests/e2e/console_app.rs
index d4f2bf3dce7958d2c018aef4602901c4df367b0b..5fd0463673ffada86be6d289b4db2388d7104dfb 100644
--- a/crates/data-avalanche/tests/e2e/console_app.rs
+++ b/crates/data-avalanche/tests/e2e/console_app.rs
@@ -1,8 +1,8 @@
-//! The console's app in a browser (Admin_Console §10; M15, M16a, M16b, M16c): Playwright's flows
-//! (`ui/e2e`) against a node under each `globals.api.auth` mode, the console switched off, the
-//! pipelines' pages and their actions, the Cluster pages and a node's actions, the Tables and
-//! Snapshots pages and a job's actions, and the page budgets (§8) with 50 pipelines on three
-//! nodes. Needs
+//! The console's app in a browser (Admin_Console §10; M15, M16a–d): Playwright's flows (`ui/e2e`)
+//! against a node under each `globals.api.auth` mode, the console switched off, the pipelines'
+//! pages and their actions, the Cluster pages and a node's actions, the Tables and Snapshots pages
+//! and a job's actions, the Events and Config pages and a reload, and the page budgets (§8) with
+//! 50 pipelines on three nodes. Needs
 //! `DATA_AVALANCHE_BROWSER=1`, the app built into the binary (`npm ci && npm run build` in `ui/`,
 //! then the binary) and Playwright's Chromium (`npx playwright install chromium` in `ui/`);
 //! without the variable each skips itself.
@@ -309,6 +309,70 @@ async fn the_tables_and_snapshots_pages_and_a_job_s_actions_in_a_browser() {
     e.cleanup().await;
 }
 
+/// The Events and Config pages under `basic` (mockups 09, 10): a pause arriving live, opened,
+/// filtered, narrowed and exported as CSV; the running generation, the node's changed file checked,
+/// changed again after its check (shown again, nothing published), then reloaded with a note.
+#[tokio::test]
+async fn the_events_and_config_pages_in_a_browser() {
+    require_it!();
+    require_browser!();
+    let (e, p) = node(
+        "console_app_events",
+        ", auth: basic, user: ops, password: s3cret",
+        &console(""),
+    )
+    .await;
+    // The file changed under the running node: its check says what a reload would change.
+    let file = e.config();
+    let changed = file.replace("flush: { seconds: 1 }", "flush: { seconds: 2 }");
+    assert_ne!(file, changed, "the pipeline's flush is in its file");
+    e.write_config(&changed);
+    eventually(
+        "the node gossips its changed file",
+        Duration::from_secs(60),
+        async || {
+            let (_, _, body) = p.exchange_ok("GET", "/v1/config/nodes", &[OPS], "").await;
+            serde_json::from_str::<serde_json::Value>(&body)
+                .is_ok_and(|v| v["nodes"][0]["file"] == "differs")
+        },
+    )
+    .await;
+    let path = e.config_path();
+    let env = [
+        ("DA_USER", "ops"),
+        ("DA_PASSWORD", "s3cret"),
+        ("DA_PIPELINE", e.test.as_str()),
+        ("DA_CONFIG_FILE", path.to_str().expect("a UTF-8 path")),
+    ];
+    playwright("events.spec.ts", p.port(), &env).await;
+
+    // The server published generation 2 by ops with the note, and recorded the reload.
+    let (_, _, body) = p
+        .exchange_ok("GET", "/v1/config/generations", &[OPS], "")
+        .await;
+    let v: serde_json::Value = serde_json::from_str(&body).unwrap_or_default();
+    let newest = &v["generations"][0];
+    assert_eq!(
+        (
+            &newest["generation"],
+            &newest["by"]["name"],
+            &newest["note"]
+        ),
+        (
+            &serde_json::json!(2),
+            &serde_json::json!("ops"),
+            &serde_json::json!("faster flush")
+        ),
+        "{body}"
+    );
+    let (_, _, body) = p
+        .exchange_ok("GET", "/v1/events?kind=action.config.reload", &[OPS], "")
+        .await;
+    assert!(body.contains("\"faster flush\""), "{body}");
+    assert!(p.terminate().await.success());
+    e.cleanup().await;
+}
+
 /// Admin_Console §8: the Overview drawn under 1 s, and moving between pages under 300 ms, with 50
 /// pipelines on three nodes.
 #[tokio::test]
````

`crates/data-avalanche/tests/e2e/harness.rs`:

````diff
diff --git a/crates/data-avalanche/tests/e2e/harness.rs b/crates/data-avalanche/tests/e2e/harness.rs
index a6c951a37d492e98524d6ecc01a1294ac2110205..21675ab689fa60809b119e2d5fa004a2f7c5aa1e 100644
--- a/crates/data-avalanche/tests/e2e/harness.rs
+++ b/crates/data-avalanche/tests/e2e/harness.rs
@@ -201,7 +201,8 @@ impl E2e {
         e
     }
 
-    fn config_path(&self) -> PathBuf {
+    /// The config file every node reads.
+    pub fn config_path(&self) -> PathBuf {
         self.dir.path().join("config.yaml")
     }
 
````

`ui/e2e/budget.spec.ts`:

````diff
diff --git a/ui/e2e/budget.spec.ts b/ui/e2e/budget.spec.ts
index 9e5c07b88ff682619f0cc1a409bdb97150922ef9..788680aca96e65aeeac427949e49dfa942b46ac8 100644
--- a/ui/e2e/budget.spec.ts
+++ b/ui/e2e/budget.spec.ts
@@ -78,6 +78,9 @@ test(`moving between pages takes under ${MOVE_MS} ms`, async ({ page }) => {
     // The header, drawn from what the console knows; the columns come with the table's detail.
     ['the Tables to a table', await move(page, 'tbody a.open[href^="/ui/tables/p01/"]', 'h2 .chip', 1)],
     ['a table to the Snapshots', await move(page, 'nav a[href="/ui/snapshots"]', 'table.jobs tbody tr', 1)],
+    // The events the console holds, at once; the day's read replaces them.
+    ['the Snapshots to the Events', await move(page, 'nav a[href="/ui/events"]', '.events button.row', 1)],
+    ['the Events to the Config', await move(page, 'nav a[href="/ui/config"]', '.panel h3', 1)],
   ] as const;
   for (const [what, ms] of moves) console.log(`${what}: ${Math.round(ms)} ms`);
   for (const [what, ms] of moves) expect(ms, what).toBeLessThan(MOVE_MS);
````

`ui/e2e/events.spec.ts`:

````diff
diff --git a/ui/e2e/events.spec.ts b/ui/e2e/events.spec.ts
new file mode 100644
index 0000000000000000000000000000000000000000..5d7acf762a54ba2e9eeed6ec8da0664534b71900
--- /dev/null
+++ b/ui/e2e/events.spec.ts
@@ -0,0 +1,95 @@
+import { readFileSync, writeFileSync } from 'node:fs';
+import { expect, test } from '@playwright/test';
+import { act, env, signIn } from './common';
+
+const user = env('DA_USER');
+const password = env('DA_PASSWORD');
+const pipeline = env('DA_PIPELINE');
+/** The node's config file, its flush changed by the suite (1 s → 2 s) after the node started. */
+const file = env('DA_CONFIG_FILE');
+
+test('the timeline: a pause arrives live, is opened, filtered, narrowed and exported', async ({ page }) => {
+  await page.goto('/ui/events');
+  await signIn(page, user, password);
+  await expect(page.locator('.conn')).toHaveText('live', { timeout: 15_000 });
+  await expect(page.locator('h2')).toHaveText('Events');
+  await expect(page.locator('button.row').first()).toBeVisible({ timeout: 15_000 });
+
+  // A pause through the API: its event waits above the list, which doesn't move, until asked.
+  expect(await act(page, `/v1/pipelines/${encodeURIComponent(pipeline)}/pause`)).toBe(202);
+  const fresh = page.locator('button.fresh');
+  await expect(fresh).toHaveText(/^↑ \d+ new events?$/, { timeout: 15_000 });
+  const pause = page.locator('button.row', { hasText: `pause ${pipeline}` });
+  await expect(pause).toHaveCount(0);
+  await fresh.click();
+  await expect(pause.locator('.chip')).toHaveText('action · pipeline');
+  await expect(pause.locator('.actor')).toHaveText(`${user} (admin)`);
+
+  // People's actions: the chip in the address; the pause opened, its pipeline linked.
+  await page.click(".chips >> text=People's actions");
+  await expect(page).toHaveURL(/\/ui\/events\?show=people$/);
+  await pause.click();
+  await expect(page).toHaveURL(/[?&]event=/);
+  await expect(page.locator('.detail dt')).toContainText(['Recorded by']);
+  await expect(page.locator(`.detail a[href="/ui/pipelines/${pipeline}"]`)).toBeVisible();
+
+  // Exported as CSV: what the page lists, a line an event.
+  const [download] = await Promise.all([page.waitForEvent('download'), page.click('text=Export CSV')]);
+  expect(download.suggestedFilename()).toMatch(/^events-\d{8}T\d{4}Z-\d{8}T\d{4}Z\.csv$/);
+  const csv = readFileSync((await download.path())!, 'utf8').split('\r\n');
+  expect(csv[0]).toBe('at,kind,severity,node,pipeline,object,actor,role,note,outcome,text,detail');
+  expect(csv.some((l) => l.includes(',action.pipeline.pause,') && l.includes(`,${user},admin,`))).toBe(true);
+
+  // A drag across the histogram's last tenth narrows the list; the address keeps it until cleared.
+  const box = (await page.locator('svg.histogram').boundingBox())!;
+  await page.mouse.move(box.x + box.width * 0.9, box.y + box.height / 3);
+  await page.mouse.down();
+  await page.mouse.move(box.x + box.width * 0.999, box.y + box.height / 3, { steps: 5 });
+  await page.mouse.up();
+  await expect(page).toHaveURL(/[?&]from=.+&to=/);
+  await expect(pause).toBeVisible();
+  await page.click('text=Show the whole range');
+  await expect(page).not.toHaveURL(/from=/);
+  expect(await act(page, `/v1/pipelines/${encodeURIComponent(pipeline)}/resume`)).toBe(202);
+});
+
+test("the config: the running generation; a node's changed file checked and reloaded, one changed in between shown again", async ({
+  page,
+}) => {
+  await page.goto('/ui/config');
+  await signIn(page, user, password);
+  await expect(page.locator('h2')).toHaveText('Config');
+  await expect(page.locator('.panel h3')).toHaveText(/^Generation 1 · /, { timeout: 15_000 });
+  // The session key, a literal, is masked.
+  await expect(page.locator('pre.text')).toContainText('••••••');
+
+  // The node's file differs from the generation: its check is a click away.
+  await page.click('.tabs >> text=Nodes');
+  const node = page.locator('.nodes tbody tr').first();
+  await expect(node).toContainText('differs from 1', { timeout: 15_000 });
+  await node.locator('text=check it').click();
+  await expect(page).toHaveURL(/\/ui\/config\/validate\?node=/);
+  await page.click('button[type="submit"] >> text=Validate');
+  await expect(page.locator('.validate h3')).toHaveText(/'s file against generation 1 · 0 errors/);
+  const would = page.locator('.would tbody tr');
+  await expect(would).toHaveText([new RegExp(`${pipeline} · sink\\.flush\\.seconds\\s*applied in place`)]);
+  await page.fill('.note textarea', 'faster flush');
+  await expect(page.locator('.recorded')).toHaveText(`Recorded as: generation 2 published by ${user} (admin), from ${await page.locator('select[name="node"]').inputValue()}'s file`);
+
+  // A value the check listed changes after it: the reload checks it again, shows it, publishes nothing.
+  writeFileSync(file, readFileSync(file, 'utf8').replace('flush: { seconds: 2 }', 'flush: { seconds: 3 }'));
+  await page.click('text=Reload as generation 2');
+  await expect(page.locator('.validate .notice.failing')).toContainText('changed since it was checked');
+  await expect(would).toHaveCount(1);
+  await expect(page.locator('.validate .notice[role="status"]')).toHaveCount(0);
+
+  // Reloaded as checked now: generation 2, its diff a click away.
+  await page.click('text=Reload as generation 2');
+  await expect(page.locator('.validate .notice[role="status"]')).toHaveText('Published generation 2. See what changed');
+  await page.click('text=See what changed');
+  await expect(page).toHaveURL(/\/ui\/config\/generations\?to=2$/);
+  await expect(page.locator('.diff h3')).toHaveText('1 → 2 · 1 change · highest class: applied in place', { timeout: 15_000 });
+  await expect(page.locator('.list li.picked')).toHaveCount(2);
+  await expect(page.locator('.list li').first()).toContainText(`2 · `);
+  await expect(page.locator('.list li').first()).toContainText('"faster flush"');
+});
````

- [ ] **Step 2: Run them: they pass, on the pages Tasks 3 to 6 built**

Run (with the emulators up): `(cd ui && npm run build) && DATA_AVALANCHE_IT=1 DATA_AVALANCHE_BROWSER=1 DATA_AVALANCHE_UI=required cargo test -p data-avalanche --features e2e-hooks --test e2e console_app -- --test-threads=1`
Expected: PASS, nine tests. The two new flows check Tasks 3 to 6's pages, which are built. The
budget's moves: the Snapshots to the Events 26 ms, the Events to the Config 56 ms.

- [ ] **Step 3: Implement**

The site's console page: the Events page and its export, the Config section and its Validate &
reload.

`docs/src/content/docs/deployment/console.md`:

````diff
diff --git a/docs/src/content/docs/deployment/console.md b/docs/src/content/docs/deployment/console.md
index 6af2f9d172519946fab86ba47a4c46a71457ee8c..247414759e503ead5b8ba7262ca96bf35daaa9f2 100644
--- a/docs/src/content/docs/deployment/console.md
+++ b/docs/src/content/docs/deployment/console.md
@@ -29,9 +29,9 @@ cookies are `Secure`, which browsers send over plain HTTP only to `localhost`.
 ## What it shows
 
 Every page has the same top bar: the sections, the live connection's state, the cluster's config
-generation, and who is signed in, with their role and the sign-out. This build has the
-**Overview**, the **Cluster**, the **Pipelines**, the **Tables** and the **Snapshots**; the other
-sections say they aren't in this build yet.
+generation, and who is signed in, with their role and the sign-out. The sections are the
+**Overview**, the **Cluster**, the **Pipelines**, the **Tables**, the **Snapshots**, the **Events**
+and the **Config**. An address under `/ui/` that names no page says so.
 
 The page shows the cluster as it is when it opens, then follows the cluster's live updates
 (`GET /v1/stream`) through whichever node served it, so it changes as things happen without a
@@ -204,6 +204,50 @@ the rest stay as they were; the pipeline restarts on its node to end the job, an
 The retry copies the tables not copied (or all of them), truncated first or not, as a new job that
 names the one it retries; its page opens.
 
+### Events
+
+**Events** is the cluster's timeline and audit trail: what happened, to what, who did it and why,
+refused attempts included. It shows the last 24 hours by default, or the last hour, 7 days, 30 days,
+or a span you pick, filtered by object, actor, node and text in the event or its note; chips show
+everything, the problems (warnings and errors), people's actions, the cluster's own events
+(members, leases, pipelines), config, snapshot jobs and schema changes, each with its count. The
+view is kept in the address, so a link shows the same events.
+
+Above the list a histogram counts the span's events a bar a few minutes (a bar every 15 min over a
+day), red errors, orange warnings, blue people's actions; drag across it to narrow the list to
+those times. An event opens for what was recorded of it, links to its pipeline, table, job or node,
+and the events within 15 minutes that name the same thing. Events that happen while the page is
+open wait above the list until you show them, so the list doesn't move while you read it.
+
+The page reads at most 5 000 events of a span; past them it says how far back it got, and a
+narrower span or filter shows the rest. **Export CSV** and **Export JSON** save what the list shows
+(the chip and the narrowing included) as a file, read again in full when the page didn't hold all
+of it, up to 100 000 events. In the CSV a value a spreadsheet would take for a formula starts with
+`'`. Events are kept for `globals.console.events.retention` (30 days by default).
+
+### Config
+
+**Config** never edits the config; it shows it, and checks and reloads a node's own file.
+
+- **Running config**: the generation the cluster runs, who published it, when, why and from which
+  node's file, and its text with the secrets masked (a `${VAR}` as written, a literal as the start
+  of its fingerprint).
+- **Generations**: every generation, the newest first, with who published it and its note. Click
+  one to compare it with the one before, shift-click another to compare those two. Each change says
+  what a reload of it did: applied in place, restarted the pipeline, or a restart-only change taken
+  at each node's next start (with the nodes still waiting on it). A changed secret shows as a changed
+  fingerprint.
+- **Nodes**: the generation each node runs, whether its own file is the running generation (a link
+  checks one that differs), and the restart-only changes waiting on it. A node checks its file every
+  15 s, so a file changed under a running node shows here within that.
+- **Validate & reload** (an `operator`'s or an `admin`'s): pick the node whose file you changed, or
+  paste YAML, and **Validate**: the errors and warnings with their rule (`V-052`), and what a reload
+  would change and how (in place, a pipeline restart, a node restart). A node's file that passed can
+  be reloaded as the next generation, with a note kept with it; a restart-only change must be
+  accepted first, and each node takes it at its next start. Pasted YAML is checked only. **Reload**
+  checks the file again first and names the text its check hashed: a file changed since, by a byte,
+  is shown checked again, and nothing is published.
+
 ## Signing in
 
 | `globals.api.auth` | What a person sees |
````

- [ ] **Step 4: Run the tests and the gates**

Run the E2E command of Step 2, and `(cd ui && npm test)`: 337 passed. Then

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p data-avalanche --features e2e-hooks --all-targets -- -D warnings
cargo test --workspace
(cd ui && npm run check && npm test && npm run build)
```

and `cargo xtask docs --check`, `(cd docs && npm run build)`.

Expected: no output from the first three; every test passes; svelte-check reports 0 errors and
0 warnings.

- [ ] **Step 5: Commit**

```bash
git add -A crates/data-avalanche/tests/e2e/console_app.rs crates/data-avalanche/tests/e2e/harness.rs docs/src/content/docs/deployment/console.md ui/e2e/budget.spec.ts ui/e2e/events.spec.ts
git commit -m "test(e2e): the Events and Config pages in a browser, a node's file checked and reloaded, two more moves within 300 ms; the site"
```

---

### Task 6c: The reload publishes only over the generation its check was against (`crates/data-avalanche-cluster/src/coordinator.rs`, `crates/data-avalanche-api/src/config.rs`, `ui/src/config/check.svelte.ts`)

Added 2026-12-02 (D-M16d.11, its last bullet), after the whole-branch review (its M5): a generation
another node publishes between the console's second check and its reload was overwritten by the
file checked against the older one. It runs after Task 7 and the review's fix commits; its code is
written from this text (no replay), and its review is the task review.

**Files:**
- Modify: `crates/data-avalanche-cluster/src/coordinator.rs`
- Modify: `crates/data-avalanche-api/src/config.rs`, `crates/data-avalanche-api/src/lib.rs`
- Modify: `crates/data-avalanche-api/openapi.json`, `docs/public/openapi.json`,
  `docs/src/content/docs/reference/api.md` (generated)
- Modify: `docs/src/content/docs/runbooks/config-changes.md`,
  `docs/src/content/docs/deployment/console.md`
- Modify: `ui/src/config/check.svelte.ts`, `ui/src/config/check.test.ts`,
  `ui/src/config/Config.test.ts` (and `Config.svelte` only if a test needs it)

**Interfaces:**
- Consumes: Task 6b's `?hash=` parsing and 412; the fix wave's `changed: 'file' | 'generation' | null`.
- Produces:
  - `ConfigCoordinator::reload_as(&self, text: &str, restart: RestartFields, asked: Attribution,
    against: Option<u64>) -> Result<Reloaded, ReloadError>`; `reload` passes `None`.
  - `ReloadError::Moved { generation: u64 }`, message
    `"generation {generation} was published since the check"`.
  - `POST /v1/config/reload` (and the node route, which passes the query on): `?against=<u64>`,
    beside `hash` and `restart=accept`, in any order, each once. Empty, not a `u64`, or twice:
    400, as any other query. `Moved`: 412 `{"error": "generation N was published since the check:
    nothing was published", "generation": N}`; the 412 records a refused action (fix `a9b33af`).
  - The console's `reload` sends `against` = the shown check's `against_generation`, after
    `hash`. Its 412 checks again and sets `changed` by what differs (the fix wave's rule).
  - `reload()` sets `changed = null` when it starts (the fix wave's re-review: a changed-then-
    published reload kept the "changed… Nothing was published" notice beside the published one).

- [ ] **Step 1: Write the failing tests**
  - `coordinator.rs`, `a_reload_against_an_older_generation_publishes_nothing`
    (`#[tokio::test(start_paused = true)]`, `lone`, `publish_elsewhere`): with generation 2
    published elsewhere, `reload_as(text, Refuse, Attribution::default(), Some(1))` is
    `Err(ReloadError::Moved { generation: 2 })`; `latest()` stays `Some(2)` and `applied()` is 2
    (adopted); then `reload_as(text, Refuse, Attribution::default(), Some(2))` publishes 3.
  - `config.rs`, `a_reload_against_an_older_generation_is_refused`: check the file (its
    `against_generation` 1); publish generation 2 through the coordinator (another text); reload
    with `?hash=<the check's>&against=1` → `(412, {"error": "generation 2 was published since the
    check: nothing was published", "generation": 2})`, `latest()` still 2, one action event with
    outcome `refused`. Checked again, `?against=2&hash=<new>` in that order → 202, generation 3.
    `?against=`, `?against=x`, `?against=1&against=1` → 400 each.
  - `check.test.ts`: the reload's URL is
    `/v1/nodes/n2/config/reload?hash=<encoded>&against=<the check's against_generation>`
    (then `&restart=accept` when accepted and needed); a 412 whose re-check differs only in
    `against_generation` sets `changed` to `'generation'`; after a reload that set `changed`, a
    second reload that publishes leaves `changed` null.
  - Update every existing expectation of the reload's URL to carry `&against=`.

- [ ] **Step 2: Run the tests to see them fail**
  `cargo test -p data-avalanche-cluster --lib coordinator`, `cargo test -p data-avalanche-api
  --lib config::`: they don't compile (`reload_as` takes 3 arguments; no `Moved`). `(cd ui &&
  npm test)`: the new and updated reload tests fail on the URL and on `changed`.

- [ ] **Step 3: Implement**
  - The coordinator: the parameter, the variant, and the check inside the publish loop right
    after the adoption of a newer generation, before the diff (D-M16d.11).
  - The API: parse `against` like `hash`; pass it on; `refused()` maps `Moved` to 412 with
    `"generation"`. The OpenAPI texts of both reload routes name `against` and the 412's two
    causes; re-bless (`DATA_AVALANCHE_BLESS=1 cargo test -p data-avalanche-api --lib openapi`)
    and regenerate (`cargo xtask docs`).
  - The console as in Interfaces.
  - The runbook and the site's console page: a reload names the generation its check was
    against too, and a generation published since refuses it.

- [ ] **Step 4: Run the tests and the gates**
  The gates of Task 1's Step 4, `TZ=Australia/Brisbane npm test` in `ui/`, `cargo xtask docs
  --check`. Then, with the emulators up, the E2E suite's console flows (Task 7's command): nine
  pass, within the budget.

- [ ] **Step 5: Commit**

```bash
git add <the files above that changed>
git commit -m "feat(api): a reload publishes only over the generation its check was against: ?against= refuses a generation published since (412); the console names it"
```

---

## Exit

- Every task committed, one commit each, after the plan's commits. The gates pass on the last
  one: `cargo fmt --all --check`, both clippy runs, `cargo test --workspace`, and in `ui/`
  `npm run check`, `npm test`, `npm run build`.
- With the emulators up, the app built in and Chromium installed: the whole E2E suite on
  PostgreSQL 18 with `DATA_AVALANCHE_UI=required DATA_AVALANCHE_BROWSER=1`. The console's nine
  flows are among it, and the navigation budget's eleven moves each take under 300 ms.
- `cargo xtask docs --check` and `cd docs && npm run build` pass.
- `Admin_Console.md` §4.6 checked against what was built.
- At the plan's verification (the code above on `1b7c633`, each task's red and green commits
  apart, the diffs replayed to the same trees):
  - Every Step 2 failure is as stated, and each green is as stated: the UI's 291, 304, 312, 316,
    329 and 337.
  - At Task 7: `cargo test --workspace` passed (1 856). Both clippy runs and `cargo fmt --all
    --check` were clean, svelte-check reported 0 errors and 0 warnings, the build passed, and
    `cargo xtask docs --check` held. The UI's 337 tests passed in UTC and in UTC+10. The site
    wasn't built in the scratch workspace (Astro refuses its linked `node_modules`); Task 7's
    Step 4 builds it.
  - The two new browser flows passed. The first page was drawn in 395 ms; the moves to the
    Events and the Config took 26 and 56 ms.
  - Two faults the browser found, which the unit tests didn't, are fixed in the tasks above:
    - A bootstrap generation (`by: null`) stopped the Generations tab (Task 5, Review Focus #5).
    - The report's heading, written across lines, didn't read as one line (Task 6).
- Task 6b's verification (2026-12-02; the code above on `cbafa82`, red and green apart, the diffs
  replayed to the same trees, Task 7's after it):
  - Step 2 as stated: `config_hash` not in scope (three `E0425`); the UI's 4 failed, 339 passed.
  - Green: `config::` 6 passed; the UI's 343 (34 in UTC+10 for the Config and App tests);
    `cargo test --workspace` 1 857; both clippy runs, `cargo fmt --all --check`, svelte-check
    (0 errors, 0 warnings), the build and `cargo xtask docs --check` clean. The site built
    (32 pages; its `node_modules` copied, not linked).
  - The console's nine browser flows passed, Task 7's with the value-only edit: the first page
    drawn in 179 ms, the moves to the Events and the Config 44 and 40 ms.
- Then, on Oleksii's request: the whole-branch review and its fixes, the push, the PR.

## Deviations during execution

- **Task 2, `ui/src/events/{page.svelte.ts,page.test.ts}` (a fix commit after the task's own).**
  The task review found two faults in the reads:
  - The 5 000 held could leave events out without saying so. A last page that went past 5 000
    with no `next` (4 600 held, then 600) was cut, and `capped` stayed false; `showFresh` cut the
    same way. `capped` is now true whenever events were left out (Review Focus #2).
  - An event the stream brought while a page was being read, which the page then brought too,
    was listed twice after `showFresh` (a keyed list throws on that). A page now takes its
    events out of `fresh`, and `showFresh` adds only events not listed.

  Three tests pin them. The UI's counts from here run three higher than the steps state:
  - Task 3: 2 failed, 307 passed, then 315.
  - Task 4: 1 failed, 315 passed, then 319.
  - Task 5: 2 failed, 319 passed, then 332.
  - Task 6: 329 passed, then 340. Task 7: 340.

  D-M16d.2's address names a range with `since` (`since=7d`), as the code and tests do, not
  with `range`: one key says where the span starts, a range's id or a time.

- **Task 5, `ui/src/config/Config.test.ts` (in the task's own commit).** The test client answered
  `/v1/config/nodes` with `{}`. The Nodes tab reads it again, the model took `{}` as its config,
  and `nodeRows` threw outside any test: every test passed and `npm test` still exited 1. The
  client now answers it with the fixtures' three nodes, the ones the test asserts.
- **Task 6, `ui/src/config/{check.svelte.ts,Config.svelte}` (a fix commit after the task's own).**
  The task review found two ways round Review Focus #1's guard:
  - `reload()` trusted its caller: it sent a reload while another call was under way, for a node
    other than the one checked, or after a check of pasted YAML. It now sends nothing unless
    `canReload(node, accept)` holds.
  - "Accept the restart-only change" stayed ticked when a new check replaced the one it was ticked
    for, so the next click accepted changes nobody saw. A new check unticks it; the note stays.

  Two tests pin them. The UI's count for Task 7 is 342, not 340.

- **Amendment, 2026-12-02: Task 6b (D-M16d.11).** Task 6's review confirmed the case D-M16d.8 had
  left for a later release: a value edited again after its check leaves the second check the same,
  and the reload published it unseen. Oleksii chose to close it in M16d. The check names its
  text's hash and the reload names it back (a server change, System-Overview's Config rows).
  Task 7's config flow now edits a value the check listed (`seconds: 3`), the case the hash
  catches, and its site text says so. From Task 7 on: the UI 343, `cargo test --workspace`
  1 857.

- **Task 6b, a fix commit after the task's own (Oleksii approved, with the spec's wording).**
  The task review pointed at the hash's exposure, and it was a fault of D-M16d.11 as first
  written: the check returned the node file's plain `config_hash`, and a body's too. The API
  never shows a config text's plain hash (the generations list shows its fingerprint under the
  cluster's key; the gossip's `file_hash` is keyed for the same reason): beside the masked text it
  checks a guessed secret offline, and a body's hash, keyed or not, checks one online. The check
  of a node's file now names its fingerprint under the cluster's key, a body's names none
  (`null`), and the reload compares the fingerprint. The console's `Checked.hash` is
  `string | null`; a reload of a check with none sends nothing. System-Overview's Config
  validate row says so. One more UI test: from Task 7 on the UI's count is 344 (the workspace's
  stays 1 857).

- **Whole-branch review, 2026-12-02 (fix commits `a9b33af`, `ad3c61e`).** One Important and five
  Minor findings fixed in one wave:
  - The export read the range in full only when the page said `capped`; while a read was still
    paging, after a later page failed, or while a new query replaced the last, it wrote the part
    held as the whole (Review Focus #2). `EventsPage.complete` now says the last read ended; the
    export reads in full unless the page is complete and not capped.
  - The export's file name takes the span its content came from.
  - "No event in this range matches" no longer shows beside a failed read: `The events couldn't
    be read.`
  - A 412 refusal is recorded as a refused action, as 409 and 422 are.
  - The reload's notice says what differed (the file, or `Generation N was published since…`);
    Reload is off after a publish until a new check; a reload clears an earlier error.
  - A check with no hash (a node older than 1.1) offers no reload and says why.

  The UI's count is 357. The review's M5 (a generation published in the last moment) became
  Task 6c on Oleksii's request.
- **Amendment, 2026-12-02: Task 6c (D-M16d.11's last bullet).** System-Overview's Config reload
  row names `?against=`.
- **Task 6c, executed (commit `6da10d5`).** As written: `cargo test --workspace` 1 859, the UI's
  360 in UTC and in UTC+10, the gates and `cargo xtask docs --check` clean. The full E2E suite on
  PostgreSQL with the console required and Chromium: 67 passed, the console's nine flows among
  them (the first page drawn in 623 ms; the Snapshots to the Events 19 ms, the Events to the
  Config 80 ms). One failure, `streaming::a_large_transaction_lands_at_once` (two commits for the
  50 000 rows, never seen in part), is DA-X-13's flake: this branch touches no streaming or sink
  code, and alone it passed three times out of three.

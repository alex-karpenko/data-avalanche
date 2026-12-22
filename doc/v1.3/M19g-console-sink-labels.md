---
updated: 2026-12-22
domain: Sink
tags: [v1.3, implementation-plan, m19g, console, ui, object-store, delta]
resolves: [DA-API-23]
---

# M19g — The Console Shows Another Sink's Tables Without Delta's MERGE Cost — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** fix DA-API-23 in 1.3.0 (Oleksii, 2026-12-22). On the console, a table of a sink other
than Delta shows its version under "Version", and no MERGE cost: the pipeline's page leaves out the
"Files / MERGE" column, the Tables page leaves that row's cell empty, and the table's page leaves
out the "Files rewritten / MERGE, 24 h" chart.

**Architecture:**
- **The defect (DA-API-23, new; found 2026-12-22 while setting up M19e's manual test).**
  - The object-store sink adds files and rewrites none, so each append reports a zero cost and no
    file count (`sink-object/src/sink.rs`, `CommitCost::default()`). The pipeline keeps that cost
    from a stream commit with rows (`pipeline/src/status.rs`).
  - So the console shows `0` under "Files / MERGE" on the pipeline's page and under "Files
    rewritten / MERGE" on the Tables page, and a flat line on the table's chart. Its version (the
    marker's sequence) is headed "Delta v" / "Delta version".
- **The fix: the console only.** Each page already knows the pipeline's `sink.type`: the pipeline's
  detail and `GET /v1/pipelines` (`SinkAt`), and the table's detail (`sink_type`, 1.3.0). One
  helper says whether a sink reports a MERGE's cost, and the three pages hide what it doesn't.
- **Unchanged:** the API, its JSON and `openapi.json`; the server's figures and metrics; Delta's
  pages (changelog mode included: Delta still reports what its commits rewrite); the "Costly
  MERGE" chip (another sink's table is never costly: it reports no file count).

**Tech Stack:** the console (`ui/`): Svelte 5.61.0, TypeScript 6.0.3, Vite 8.4.2, Vitest 5.1.2,
svelte-check 4.8.0. The docs site (`docs/`). No Rust change, nothing added.

**Spec:**
- `doc/specs/System-Overview.md`, the pipeline live figures row ("last commit and Delta version,
  the last MERGE's files rewritten against the table's files"): describes the API, which doesn't
  change. **No spec patch.**
- Design record: `doc/research/Admin_Console.md` §4.5 (the Tables and a table's page). It gains a
  bullet for another sink's tables (Task 1).
- Evidence: the verification below.

## Global Constraints

- **`reportsMergeCost(type: SinkAt['type'] | undefined): boolean`** in `ui/src/model/facts.ts`,
  after `sinkName`: `(type ?? 'delta') === 'delta'`. A node before 1.3.0 names no type, which is
  Delta's. Its doc says why another sink has no such cost.
- **The pipeline's page** (`ui/src/pipelines/Pipeline.svelte`):
  - `merges = reportsMergeCost(page.detail?.sink.type ?? item?.sink.type)`.
  - The heading is `Delta v` when `merges`, else `Version`. `Files / MERGE` (heading and cell) only
    when `merges`. The empty row's `colspan` is `7`, else `6`.
- **The Tables page** (`ui/src/tables/rows.ts`, `Tables.svelte`):
  - `TableRow.merges: boolean`, from its pipeline's `sink.type` in `f.pipelines`. When `false`, the
    row's `files` is `null` and its `costly` is `false`.
  - `allDelta` = every row `merges`; `anyDelta` = no rows, or some row `merges`. Both are taken over
    all the rows (`all`), not the filtered ones, so the columns don't change with a filter.
  - The version heading is `Delta version` when `allDelta`, else `Version`. The `Files rewritten /
    MERGE` heading and cells only when `anyDelta`; a non-Delta row's cell shows `—`. The empty
    row's `colspan` is `8`, else `7`. `headings` becomes `$derived`.
- **The table's page** (`ui/src/tables/Table.svelte`):
  `merges = reportsMergeCost(d?.sink_type ?? model.facts.pipelines.find((p) => p.id ===
  page.pipeline)?.sink.type)`, so the chart is right before the detail is read. The `Files
  rewritten / MERGE, 24 h` chart only when `merges`; the grid (`auto-fit`) lays out the other two.
- **Gates** (before the commit): in `ui/`, `npm run check`, `npm test`, `npm run build`; in
  `docs/`, `npm run build`; the workspace's `cargo fmt --all --check`, `cargo clippy --workspace
  --all-targets -- -D warnings`, `cargo clippy -p data-avalanche --features e2e-hooks
  --all-targets -- -D warnings` and `cargo test --workspace` (the binary embeds `ui/dist`). One
  commit for the task, plus the doc commits.

## Review Focus

1. **A list with no Delta table** (every pipeline on the object store, or a filter's empty view of
   such a list): no `Files rewritten / MERGE` heading and 7 cells a row. Pinned by the Tables page
   test's second render. The empty view keeps the columns of the full list, since `anyDelta` is
   taken over `all`.
2. **A mixed list**: the heading `Version` once any non-Delta table is listed, the Delta rows'
   files kept, the other rows' cell `—`, never orange. Pinned by the Tables page test's first
   render and the `rows.ts` unit test.
3. **The table's page before its detail is read**: the sink type comes from the pipeline list, so
   the chart doesn't show and then vanish. Pinned by the table page test's `noDetail` render.
4. **A node before 1.3.0** (no `sink_type` on a table's detail): treated as Delta, as `sinkOf`
   already does. Covered by every existing test, whose fixtures are Delta.
5. **Delta's pages stay as they are**: every existing test (397) passes unchanged, and the new
   pipeline page test asserts Delta's headings first.

## Decisions and rulings

- **D-M19g.1 — Hide, don't relabel (Oleksii, 2026-12-22).** "Hide files/merge for non-delta
  sinks and change Delta v column to Version for such sinks." Considered: having the object-store
  sink report the files each append writes. Rejected for 1.3.0: it changes the sink and its
  figures, not only labels.
- **D-M19g.2 — The Tables page lists every sink's tables, so its columns follow the rows.** A
  column can't be dropped for some rows only. `Version` names a Delta version and a sequence alike.
  `Delta version` stays while every table is Delta's, so a Delta-only cluster sees no change.
- **D-M19g.3 — One helper, by sink type.** `reportsMergeCost` names what the pages need, not
  "isDelta", so a later sink that reports a MERGE's cost changes one line.
- **Q-M19g-1 — The other Delta-only wording on these pages.** A non-Delta table also meets "not
  in Delta yet" and "Delta's unknown" (its columns), the halts' fixes ("drop the Delta table"),
  the copy dialog's "stay in Delta", and the Tables page's footnote ("committed to the Delta
  table"). Each needs its own text per sink, not a label swap. **Ruled (Oleksii, 2026-12-22): as
  recommended.** Out of M19g: a new gap for 1.4.0, when the Kafka sink brings the same question
  (DA-API-24, recorded in the tracker at M19g's merge).

## File map

| File | Task | Change |
|---|---|---|
| `ui/src/model/facts.ts` | 1 | `reportsMergeCost` |
| `ui/src/pipelines/Pipeline.svelte`, `Pipeline.test.ts` | 1 | the version heading and the files column by sink; a test |
| `ui/src/tables/rows.ts`, `rows.test.ts` | 1 | `TableRow.merges`; `files` and `costly` by sink; a test |
| `ui/src/tables/Tables.svelte`, `Tables.test.ts` | 1 | the headings over all the rows; the files cell; a test |
| `ui/src/tables/Table.svelte`, `Table.test.ts` | 1 | the files chart by sink; a test |
| `docs/src/content/docs/deployment/console.md` | 1 | the three pages' descriptions |
| `doc/research/Admin_Console.md` | 1 | §4.5: a bullet for another sink's tables |
| `doc/v1.3/M19g-console-sink-labels.md`, `doc/v1.3/README.md` | plan | this plan; the index row and "For 1.3.0" |
| `doc/analysis/CDC_Design_Gap_Analysis_v1.md` | merge | DA-API-23 🆕 and ✅, DA-API-24 🆕 (for 1.4.0), a dated section (its own gap PR) |

## Verification (where the code came from)

Replayed 2026-12-22 in a scratch worktree detached at `origin/main` (`bd15b0c`), with nothing
committed, `npm ci` in `ui/` and `docs/`:
- **The four new tests** pass with the change and fail without it (the source files put back to
  `origin/main`, the tests kept): `Failed Tests 4`, one in each of `Pipeline.test.ts`,
  `Table.test.ts`, `Tables.test.ts` and `rows.test.ts`.
- **The console's gates:** `npm run check`: 0 errors, 0 warnings. `npm test`: 397 passed (393
  before, plus the four). `npm run build`: built.
- **The docs site:** `npm run build`, 33 pages.
- **Not replayed:** the workspace's cargo gates (no Rust file changes; Task 1's gate), the
  `Admin_Console.md` bullet.

## Tasks

### Task 1: Another sink's tables without Delta's MERGE cost

**Files:**
- Modify: `ui/src/model/facts.ts` (after `sinkName`)
- Modify: `ui/src/pipelines/Pipeline.svelte` (the import from `../model/facts`, after `tables`, the
  tables' `thead` and row, the empty row), `ui/src/pipelines/Pipeline.test.ts`
- Modify: `ui/src/tables/rows.ts` (the import, `TableRow`, `tableRows`), `ui/src/tables/rows.test.ts`
- Modify: `ui/src/tables/Tables.svelte` (`headings`, the files cell, the empty row),
  `ui/src/tables/Tables.test.ts`
- Modify: `ui/src/tables/Table.svelte` (an import, after `sink`, the charts),
  `ui/src/tables/Table.test.ts`
- Modify: `docs/src/content/docs/deployment/console.md`, `doc/research/Admin_Console.md`

**Interfaces:**
- Produces: `reportsMergeCost`, `TableRow.merges` (Global Constraints).

- [x] **Step 1: Write the failing tests.**
  - **`Pipeline.test.ts`:** `render` takes `sink?: SinkAt['type']`. It sets `page.detail` to
    `detail({ sink: { ...facts().pipelines[0].sink, type: over.sink } })` and
    `model.facts.pipelines[0].sink.type`. The test, `shows another sink's tables by their version,
    without Delta's MERGE files`:
    - by default, the headings of `.cols table thead th` are `['Table', 'State', 'Changes/min',
      'Last commit', 'Delta v', 'Files / MERGE', 'Schema']`;
    - with `sink: 'object_store'`: `['Table', 'State', 'Changes/min', 'Last commit', 'Version',
      'Schema']`, and each of the two rows has 6 cells.
  - **`rows.test.ts`:** `leaves Delta's MERGE files out of another sink's tables, and never calls
    them costly`. With `billing-mysql`'s sink `object_store` in `tableFacts()`, `[key, files,
    costly, merges]` of `tableRows(f, [], {}, NOW)` is:

    ```ts
    [
      ['orders-pg/public.refunds', null, false, true],
      ['billing-mysql/invoices', null, false, false],
      ['customers/public.customers', null, false, true],
      ['inventory/public.items', '300 of 400', true, true],
      ['orders-pg/public.orders', '6 of 820', false, true],
    ]
    ```
  - **`Tables.test.ts`:** `render` takes `objectStore?: string[]` (pipeline ids whose sink becomes
    `object_store`). `import { facts, NOW }`. The test, `names the version a sink's, and leaves
    Delta's MERGE files out of another sink's tables`:
    - with `['billing-mysql']`: the headings are `['Table', 'Pipeline', 'State', 'Fresh as of',
      'Changes/min, 6 h', 'Version', 'Files rewritten / MERGE', 'Schema']`; row 1's cells are
      `['invoices', 'billing-mysql', 'stale', '1 min ago', '1120', '9812', '—',
      expect.stringContaining('evolved in part')]`, its `td.files` not `orange`; row 3's files cell
      is `'300 of 400'`;
    - with every pipeline of `facts()`: the headings without `Files rewritten / MERGE`, and 7 cells
      in each of the 5 rows.
  - **`Table.test.ts`:** `render` takes `sink?: SinkAt['type']`, set on
    `model.facts.pipelines[0].sink.type` and, when there is a detail, its `sink_type`. The test,
    `draws Delta's MERGE files only for a Delta table, before its detail is read too`: with
    `sink: 'object_store'`, and again with `noDetail: true` as well, the charts' captions are
    `['Changes/min, 24 h', 'Commit duration, 24 h']`.

- [x] **Step 2: Run them to see them fail.**
  `npx vitest run src/pipelines/Pipeline.test.ts src/tables` in `ui/`. Expected: the four new
  tests fail (Delta's headings, a files cell and `merges` missing, a third chart), and the other
  49 pass.

- [x] **Step 3: Implement** as the Global Constraints say. Then:
  - **`console.md`:**
    - the pipeline's page: after "last schema change" add "(on another sink, the version alone:
      it rewrites no files)";
    - the Tables page: after "orange when over half of them" add "; empty for another sink's
      table, and the heading `Version` once one is listed";
    - a table's page: "MERGE cost" becomes "MERGE cost (a Delta table's)".

    Keep the lines wrapped at 100.
  - **`Admin_Console.md` §4.5:** a last bullet, **Another sink's tables (1.3.0, M19g).** "An
    object-store table rewrites no files: the pipeline's page and the table list head its version
    `Version` (the list once any such table is listed), and leave out the last MERGE's files (the
    list's cell empty), and its page draws no files-rewritten chart." Bump `updated:`.

- [x] **Step 4: Run them to see them pass.**
  - The same command. Expected: 53 passed.
  - Then the gates: in `ui/`, `npm run check` (0 errors, 0 warnings), `npm test` (397 passed),
    `npm run build`; in `docs/`, `npm run build`; the cargo gates.

- [x] **Step 5: Commit.**
  `fix(ui): another sink's tables show their version, without Delta's MERGE cost (DA-API-23)`.

## After the last task

- **Pause** for the whole-branch review (CLAUDE.md).
- **After its fixes:** push, open the PR (`1.3.0 M19g: the console shows another sink's tables
  without Delta's MERGE cost`), and don't merge.
- **At the merge:** the tracker's section records DA-API-23 🆕 and ✅ together, and DA-API-24 🆕
  (Q-M19g-1, for 1.4.0). Open (v1) stays 0 unless DA-API-24 is counted as a v1 row: the gap PR
  says which.

## Deviations during execution

- **Executed 2026-12-22:** Task 1 in `222f37e`, reviewed with no Critical or Important finding.
  The whole-branch review (no Critical or Important either) left six minors. The fix wave
  (`2d21e51`), with a scoped re-review, took three of them:
  - `listedAs` takes the sink's `merges` (default `true`), so another sink's table is never ranked
    `costly`. Today it couldn't be (the object-store sink reports no file count); a later sink
    that reports one without a MERGE would have been. The existing test's `t.map(listedAs)` became
    `t.map((x) => listedAs(x))`, since `map` would pass the index as `merges`.
  - `console.md`'s clauses moved next to what each describes; the Tables page says the files
    column is left out when no Delta table is listed.
  - Tests of which sink type wins on the table's page (the detail's, over the pipeline list's) and
    of a filtered empty view of the Tables page (its columns follow the whole list).
- **Left, by ruling:** a cold deep link to an object-store table draws the empty files chart (and
  the pipeline page its columns) for the fraction of a second before the pipeline list arrives;
  the table page's chart grid keeps its `three` class with two charts, and `files_rewritten` is
  still fetched for a chart not drawn.
- **For DA-API-24 (1.4.0), beside Q-M19g-1's wording:** the "Costly MERGE" chip and the Tables
  page's footnote still show when no Delta table is listed.
- **Verified at `2d21e51`:** in `ui/`, `npm run check` 0 errors and 0 warnings, `npm test` 400
  passed, the build; the docs site 33 pages; fmt and both clippy runs clean, `cargo test
  --workspace` 2077 passed (the fixer's run).

// How the console speaks of a table in its sink (DA-API-24, M20g): each sink, and each write
// mode, in its own terms. A Delta mirror table is rows a MERGE keeps; a changelog (Delta's, the
// object store's files, a Kafka topic) is every change, a copy's rows appended as snapshot events
// and a truncate as an event; a Kafka mirror is an upsert topic, which Kafka can't empty.

import type { SinkAt, WriteMode } from './types';

/** A sink's words for a table of it. */
export interface SinkWords {
  /** The header when the sink holds nothing of the table yet. */
  none: string;
  /** A source column the sink's table doesn't have yet. */
  notYet: string;
  /** The sink's columns couldn't be read. */
  unknown: string;
  /** Who reads the table there. */
  readers: string;
  /** What a copy without truncate does of `it` (`the table`, `each table`). */
  keeps: (it: string) => string;
  /** What a copy that truncates `it` first does; `null` where a job can't truncate. */
  truncates: ((it: string) => string) | null;
  /** The halt panel's last words: what a copy brings back of the rows deleted meanwhile. */
  deleted: string;
  /** What a cancelled truncating copy left of the tables it had begun (`many` of them). */
  emptied: (many: boolean) => string;
  /** Each halt code's fix, in short (the runbook's "Fix the cause"). */
  fixes: Record<string, string>;
  /** What the sink's count of a table's commits is called: Delta's `version`, the object
   * store's `file sequence` (its files' numbers), Kafka's `marker sequence` (its appends). */
  version: string;
}

/** The fixes every sink shares. */
const SHARED: Record<string, string> = {
  EVOLUTION_DISABLED: 'enable schema_evolution, or accept the change by hand; then copy the table again.',
  TABLE_DROPPED:
    'on MySQL and MariaDB check the grants first (SHOW GRANTS); remove the table from the config, or, if it was created again, copy it again.',
  RESERVED_COLUMN_COLLISION: 'rename the column at the source, then copy the table again.',
  NO_IDENTIFIER: 'add a primary key, or a tables.primary_key entry (reload); then copy the table again.',
  IDENTIFIER_NOT_USABLE: 'choose other columns in tables.primary_key, or read the key column as text; then copy the table again.',
  IDENTIFIER_NOT_IN_REPLICA_IDENTITY: 'ALTER TABLE … REPLICA IDENTITY … to cover the key; then copy the table again.',
  NULL_IDENTIFIER: 'fix the source rows, or the key; then copy the table again.',
  TABLE_NOT_REPLICABLE:
    'make the table logged and published whole, or drop it from the config; for a failed read, fix what the detail names. Then copy it again.',
  NUMERIC_OVERFLOW: 'widen the type with tables.column_type_overrides, or numeric_overflow_action: string; then copy the table again.',
  INVALID_DATE_VALUE: 'override the column to string, or fix the rows; then copy the table again.',
  SNAPSHOT_TIMEOUT: 'raise source.timeouts.snapshot, then copy the table again.',
  COPY_CANCELLED: 'copy the table again, or retry the job that was cancelled.',
};

const DELTA_FIXES: Record<string, string> = {
  ...SHARED,
  UNSAFE_DDL: 'decide whether the Delta table can keep its history; if not, drop or move it. Then copy the table again.',
  EVOLUTION_UNSUPPORTED:
    "as for UNSAFE_DDL; for a column whose name differs from a Delta column's by case alone, rename it at the source, or drop the Delta table. Then copy the table again.",
  SCHEMA_MISMATCH: 'correct the column_type_overrides entry, or drop the Delta table; then copy the table again.',
  SINK_REJECTED: "fix what the detail names (a limit, a column, the Delta table's key), then copy the table again.",
};

const FILES_FIXES: Record<string, string> = {
  ...SHARED,
  UNSAFE_DDL:
    "decide whether the table's files can keep their history; if not, start the table afresh (move its folder aside, its marker with it). Then copy the table again.",
  EVOLUTION_UNSUPPORTED:
    "a change the files can't follow, such as a column's type: start the table afresh (move its folder aside, its marker with it), then copy the table again.",
  SCHEMA_MISMATCH: 'correct the column_type_overrides entry, or start the table afresh; then copy the table again.',
  SINK_REJECTED: "fix what the detail names (the write mode, another pipeline's marker), then copy the table again.",
};

const KAFKA_FIXES: Record<string, string> = {
  ...SHARED,
  UNSAFE_DDL:
    "decide whether the topic's consumers can follow the change; if not, start the table afresh in Kafka (the runbook says how). Then copy the table again.",
  EVOLUTION_UNSUPPORTED:
    "a change the topic's messages can't follow, such as a column's type: start the table afresh in Kafka (the runbook says how), then copy the table again.",
  SCHEMA_MISMATCH: 'correct the column_type_overrides entry, or start the table afresh in Kafka; then copy the table again.',
  SINK_REJECTED:
    "fix what the detail names (a message over max_message_bytes, the registry's refusal, the mode or the encoding, a truncate an upsert topic can't take), then copy the table again.",
};

const DELTA_MIRROR: SinkWords = {
  none: 'no Delta table yet',
  notYet: 'not in Delta yet',
  unknown: "Delta's unknown",
  readers: 'lake readers',
  keeps: (it) => `Without truncate, lake readers see ${it} as it is while it copies; rows deleted at the source meanwhile stay in Delta.`,
  truncates: (it) => `Truncate empties ${it} first: lake readers see it empty or partly copied until its copy ends.`,
  deleted: 'Rows deleted at the source meanwhile stay in Delta unless the copy truncates first.',
  emptied: (many) => {
    const p = many ? 'them' : 'it';
    return `the job emptied ${p} first, so lake readers see ${p} partly copied until a new job copies ${p}`;
  },
  fixes: DELTA_FIXES,
  version: 'version',
};

/** A log's cancelled truncating copy: its truncate event went first, then part of its rows. */
function logEmptied(readers: string): (many: boolean) => string {
  return (many) => {
    const p = many ? 'them' : 'it';
    return `the job appended ${many ? 'their' : 'its'} truncate event first, so ${readers} see ${p} emptied, then partly copied, until a new job copies ${p}`;
  };
}

/** A changelog's words; `to(it)` says where its events go (` to the table's files`), or nothing. */
function log(
  none: string,
  notYet: string,
  unknown: string,
  to: (it: string) => string,
  fixes: Record<string, string>,
  version: string,
): SinkWords {
  return {
    none,
    notYet,
    unknown,
    readers: 'readers',
    keeps: (it) =>
      `Without truncate, the copy appends ${it}'s rows${to(it)} as snapshot events (r): a row deleted at the source meanwhile gets no delete event.`,
    truncates: (it) =>
      `Truncate first appends a truncate event (T)${to(it)}, then the copy's rows (r): a reader that replays the log takes the T as ${it} emptied.`,
    deleted: 'A row deleted at the source meanwhile gets no delete event, unless the copy truncates first (a T event).',
    emptied: logEmptied('readers'),
    fixes,
    version,
  };
}

const DELTA_LOG = log('no Delta table yet', 'not in Delta yet', "Delta's unknown", () => '', DELTA_FIXES, 'version');
const FILES = log('no files yet', 'not in the files yet', "the files' unknown", (it) => ` to ${it}'s files`, FILES_FIXES, 'file sequence');

const KAFKA_LOG: SinkWords = {
  none: 'no messages yet',
  notYet: 'not in the messages yet',
  unknown: "the messages' unknown",
  readers: 'consumers',
  keeps: (it) =>
    `Without truncate, the copy writes ${it}'s rows to its topic as snapshot events (op r): a row deleted at the source meanwhile gets no delete event.`,
  truncates: (it) =>
    `Truncate first writes a truncate event (op t) to ${it}'s topic, then the copy's rows (r): consumers take the t as ${it} emptied. A compacted topic takes no truncate event: it is left out, with a warning.`,
  deleted: 'A row deleted at the source meanwhile gets no delete event in the topic, unless the copy truncates first (a truncate event).',
  emptied: logEmptied('consumers'),
  fixes: KAFKA_FIXES,
  version: 'marker sequence',
};

const KAFKA_UPSERT: SinkWords = {
  none: 'no messages yet',
  notYet: 'not in the messages yet',
  unknown: "the messages' unknown",
  readers: 'consumers',
  keeps: (it) =>
    `The copy writes the rows of ${it} as their keys' latest messages; a row deleted at the source meanwhile keeps its last message (no tombstone).`,
  truncates: null,
  deleted: "A row deleted at the source meanwhile keeps its last message: an upsert topic can't be emptied.",
  // No job truncates an upsert topic; one recorded so (by hand) halted the table and wrote nothing.
  emptied: (many) =>
    `the job's truncate halted ${many ? 'them' : 'it'} and wrote nothing (an upsert topic can't be emptied), so ${many ? 'their topics keep' : 'its topic keeps'} the messages`,
  fixes: KAFKA_FIXES,
  version: 'marker sequence',
};

/** Why a Kafka mirror's job doesn't offer truncate. */
export const NO_TRUNCATE =
  "An upsert topic can't be emptied, so the job doesn't truncate. To start a topic afresh, delete it and create it again, compacted, first (on a topic tables share, every table on it).";

/** The write mode of a sink: its own, else its type's default (a node before 1.4.0 names none). */
export function modeOf(sink: Pick<SinkAt, 'type' | 'write_mode'> | undefined): WriteMode {
  return sink?.write_mode ?? ((sink?.type ?? 'delta') === 'delta' ? 'mirror' : 'changelog');
}

/** The words for a table of sink `type` in `mode` (a node before 1.3.0 names no type: Delta). */
export function sinkWords(type: SinkAt['type'] | undefined, mode?: WriteMode): SinkWords {
  const t = type ?? 'delta';
  const m = mode ?? modeOf({ type: t });
  switch (t) {
    case 'object_store':
      return FILES;
    case 'kafka':
      return m === 'mirror' ? KAFKA_UPSERT : KAFKA_LOG;
    default:
      return m === 'changelog' ? DELTA_LOG : DELTA_MIRROR;
  }
}

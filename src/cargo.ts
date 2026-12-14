/** Local write-behind queue. Only closed files are published for upload. */
import { randomUUID } from "node:crypto";
import fs from "fs";
import path from "path";
import cluster from "cluster";
import assert from "assert";
import { Readable } from "node:stream";
import { createInterface } from "node:readline";
import type { ClickHouseClient, InsertResult } from "@clickhouse/client";
import debug from "debug";


// Use fs.promises API for async file operations
const fsAsync = fs.promises;

/** Identifies this process in log lines and rotation file names ("nocluster" when not running under cluster). */
const CLUSTER_WORKER_ID = cluster.isPrimary ? "nocluster" : String(cluster.worker!.id);
const debuglog = debug(`chcargo:cargo@${CLUSTER_WORKER_ID}`);

const FILENAME_PREFIX = "cargo_";            // prefix of every cargo cache file
const EXTNAME_UNCOMMITTED = ".uncommitted";  // suffix of rotated files waiting to be uploaded
const MIN_TIME = 1000;                       // lower bound (ms) for the maxTime option
const MIN_ROWS = 100;                        // lower bound (rows) for the maxRows option
const DEFAULT_COMMIT_INTERVAL = 5000;        // default interval (ms) between commit rounds
const DEFAULT_MAX_INSET_PARTS = 100;         // default max number of files combined into one INSERT

/** Monotonic counter that keeps rotation file names unique within this process. */
let StaticCountWithinProcess = 0;

// A successful INSERT acknowledges the entire file. Never allow bad rows
// or unknown object fields to be silently discarded by the server.
const CLICKHOUSE_SETTINGS_BASE = {
  wait_end_of_query: 1 as const,
  input_format_allow_errors_num: "0",
  input_format_allow_errors_ratio: 0,
  input_format_skip_unknown_fields: 0 as const,
  input_format_defaults_for_omitted_fields: 1 as const
};

/**
 * Whether a ClickHouse server version understands the
 * `input_format_json_throw_on_bad_escape_sequence` setting, introduced in
 * v24.4. Unparsable versions count as unsupported (conservative fallback).
 */
export function supportsBadEscapeSetting(version: string): boolean {
  const [major, minor] = version.split('.').map(Number);
  if (!Number.isFinite(major) || !Number.isFinite(minor)) {
    return false;
  }
  return major > 24 || (major === 24 && minor >= 4);
}

/**
 * Per-INSERT settings: the base settings, plus the bad-escape tolerance when
 * the connected server supports it (see {@link supportsBadEscapeSetting}).
 */
function buildInsertSettings(supportsBadEscape: boolean) {
  if (supportsBadEscape) {
    return {
      ...CLICKHOUSE_SETTINGS_BASE,
      input_format_json_throw_on_bad_escape_sequence: 0 as const
    };
  }
  return CLICKHOUSE_SETTINGS_BASE;
}

/**
 * Version probes that succeeded, cached per client for the process lifetime.
 * Failed probes are removed again so the next INSERT round retries them.
 */
const CLIENT_TO_BAD_ESCAPE_SUPPORT = new WeakMap<ClickHouseClient, Promise<boolean>>();

/**
 * Probe the server behind `client` with `SELECT version()` and report whether
 * it supports `input_format_json_throw_on_bad_escape_sequence`. The result is
 * cached per client; concurrent callers share one in-flight probe. On probe
 * failure (e.g. ClickHouse is down) nothing is cached and `false` is returned
 * for the current round — omitting the setting is accepted by every server
 * version, and the probe is retried on the next INSERT round.
 */
export async function detectBadEscapeSupport(client: ClickHouseClient): Promise<boolean> {
  const cached = CLIENT_TO_BAD_ESCAPE_SUPPORT.get(client);
  if (cached) {
    return cached;
  }

  const probing = (async () => {
    const resultSet = await client.query({
      query: 'SELECT version() AS version',
      format: 'JSONEachRow'
    });
    const [{ version }] = await resultSet.json<{ version: string }>();
    const supported = supportsBadEscapeSetting(version);
    debuglog(`[detectBadEscapeSupport] server version:${version}, badEscapeSetting:${supported ? 'supported' : 'unsupported'}`);
    return supported;
  })();

  const safe = probing.catch(err => {
    CLIENT_TO_BAD_ESCAPE_SUPPORT.delete(client);
    debuglog("Version probe failed", err);
    return false;
  });
  CLIENT_TO_BAD_ESCAPE_SUPPORT.set(client, safe);
  return safe;
}

type RowFormat = "JSONCompactEachRow" | "JSONEachRow";
const NAMED_PENDING = ".pending.jsonl";

export interface TableOptions {
  /** Keep the last named row per key in each in-memory flush batch. */
  dedupeKey?: string;
  /** Names for current positional push() calls, in producer order. */
  columns?: readonly string[];
  /** Original column order of legacy files, if known. */
  legacyColumns?: readonly string[];
}

function copyColumns(columns?: readonly string[]): readonly string[] | undefined {
  if (columns === undefined) return undefined;
  assert(Array.isArray(columns) && columns.length && columns.every(c => typeof c === "string" && c.length), "expected non-empty column names");
  assert(new Set(columns).size === columns.length, "duplicate column names");
  return Object.freeze([...columns]);
}

function normalizeValue(value: unknown): unknown {
  if (value instanceof Date) {
    assert(Number.isFinite(value.getTime()), "Invalid Date");
    return Math.floor(value.getTime() / 1000);
  }
  if (typeof value === "number") {
    assert(Number.isFinite(value), "Non-finite number");
    assert(!Number.isInteger(value) || Number.isSafeInteger(value), "Unsafe integer, use bigint or string");
  }
  if (typeof value === "boolean") return Number(value);
  if (typeof value === "bigint") return value.toString();
  return value;
}

type RowKey = string | number | symbol;

/** One flush window. count tracks accepted inputs, even when keys repeat. */
class RowBatch {
  count = 0;
  bytes = 0;
  get size() { return this.byKey?.size ?? this.lines.length; }
  private lines: string[] = [];
  private byKey?: Map<RowKey, string>;

  constructor(dedupe: boolean) {
    if (dedupe) this.byKey = new Map();
  }

  add(line: string, key: string | number | undefined, rowsLeft: number, bytesLeft: number): boolean {
    const previous = key === undefined ? undefined : this.byKey?.get(key);
    const delta = Buffer.byteLength(line) + 1 - (previous ? Buffer.byteLength(previous) + 1 : 0);
    if ((!previous && rowsLeft < 1) || delta > bytesLeft) {
      throw new RangeError("Cargo buffer full: retry after a successful flush");
    }
    this.bytes += delta;
    if (this.byKey) {
      const rowKey = key ?? Symbol();
      this.byKey.delete(rowKey);
      this.byKey.set(rowKey, line);
    } else {
      this.lines.push(line);
    }
    this.count++;
    return previous !== undefined;
  }

  toJSONL(): string {
    const lines = this.byKey ? Array.from(this.byKey.values()) : this.lines;
    return lines.join("\n") + "\n";
  }

  /** Restore a failed batch, applying rows accepted during I/O last. */
  appendNewer(newer: RowBatch): void {
    this.bytes += newer.bytes;
    if (this.byKey && newer.byKey) {
      for (const [key, line] of newer.byKey) {
        const old = this.byKey.get(key);
        if (old) this.bytes -= Buffer.byteLength(old) + 1;
        this.byKey.delete(key);
        this.byKey.set(key, line);
      }
    } else {
      this.lines = this.lines.concat(newer.lines);
    }
    this.count += newer.count;
  }
}

function originalName(file: string) {
  return file.replace(/\.uploading\.\d+\.[a-f0-9-]+$/, "");
}

class InvalidCargoRow extends Error {}

async function* readRows(files: string[], format: RowFormat) {
  for (const file of files) {
    const stream = fs.createReadStream(file, { encoding: "utf8" });
    const lines = createInterface({ input: stream, crlfDelay: Infinity });
    let number = 0;
    try {
      for await (const line of lines) {
        number++;
        let row;
        try {
          row = JSON.parse(line);
        } catch {
          throw new InvalidCargoRow(`Invalid JSON at ${file}:${number}`);
        }
        if (row === null || typeof row !== "object" || Array.isArray(row) !== (format === "JSONCompactEachRow")) {
          throw new InvalidCargoRow(`Expected ${format} at ${file}:${number}`);
        }
        yield row;
      }
    } finally {
      lines.close();
      stream.destroy();
    }
  }
}

// Match server input-parser errors only. Transport errors, missing tables,
// permission failures and other ambiguous errors must stay retryable.
function isRowError(error: unknown): boolean {
  return error instanceof Error && "code" in error &&
    ["6", "7", "26", "27", "38", "41", "72", "117", "376"].includes(String(error.code)) &&
    /(?:JSON(?:Compact)?EachRow|While executing \w*InputFormat)/i.test(error.message);
}

/** Constructor options of a Cargo. */
export interface BufferOptions {
  maxBufferedRows?: number;
  maxBufferedBytes?: number;
  onFlushError?: (error: unknown, table: string) => void;
  onCommitError?: (error: unknown, table: string) => void;
}

export interface CargoOptions extends TableOptions, BufferOptions {
  /** Folder holding the cargo cache files. Required. */
  pathToCargoFolder: string;
  /** Max age (ms) of the in-memory buffer before it is flushed to file. Default 1000. */
  maxTime?: number;
  /** Max number of rows kept in memory before flushing to file. Default 100. */
  maxRows?: number;
  /** Min interval (ms) between two commit rounds to ClickHouse. Default 5000. */
  commitInterval?: number;
  /** Max number of rotation files combined into a single INSERT. Default 100. */
  maxInsetParts?: number;
}

/**
 * One Cargo buffers inserts for one ClickHouse table.
 * Instances are created through `createCargo()` (see index.ts) which guarantees
 * one shared instance per table name.
 */
export class Cargo {
  public readonly tableName: string;
  public readonly maxTime: number;
  public readonly maxRows: number;
  public readonly commitInterval: number;
  public readonly maxInsetParts: number;
  public readonly pathToCargoFolder: string;
  /** Path of the active (non-rotated) cache file that in-memory rows are flushed into. */
  public readonly pathToCargoFile: string;
  public readonly clickhouseClient: ClickHouseClient;

  readonly columns?: readonly string[];
  readonly legacyColumns?: readonly string[];
  private readonly legacyInsertColumns?: [string, ...string[]];
  readonly pathToNamedFile: string;
  readonly dedupeKey?: string;
  private namedRows: RowBatch;
  private cachedRows = new RowBatch(false);
  /** Timestamp of the last flush, used together with maxTime. */
  private lastFlushAt: number = Date.now();
  private nextCommit: number;
  private failures = 0;
  private deduplicated = 0;
  private readonly limits: BufferOptions;
  private uploading?: Promise<void>;
  /** Guard against overlapping async flushToFile calls. */
  private pendingFlush?: Promise<void>;
  private closed = false;
  private inFlight?: { batch: RowBatch; file: string };
  /** Guard against overlapping async rotateFile calls. */
  private _isFileRotating = false;
  private pendingCommit?: Promise<void>;

  /** Compact representation used in debug log lines. */
  toString(): string {
    return `[Cargo ${this.tableName}]`;
  }

  /**
   * @param tableName - Name of the ClickHouse table to insert into
   * @param options - Configuration options
   * @param clickhouseClient - Clickhouse client instance
   */
  constructor(tableName: string, options: CargoOptions, clickhouseClient: ClickHouseClient) {
    this.tableName = tableName;
    this.maxTime = Math.max(parseInt(String(options.maxTime)) || MIN_TIME, MIN_TIME);
    this.maxRows = Math.max(parseInt(String(options.maxRows)) || MIN_ROWS, MIN_ROWS);
    this.commitInterval = Math.max(parseInt(String(options.commitInterval)) || DEFAULT_COMMIT_INTERVAL, this.maxTime);
    this.maxInsetParts = Math.max(parseInt(String(options.maxInsetParts)) || DEFAULT_MAX_INSET_PARTS, 1);

    this.nextCommit = Date.now() + this.commitInterval;
    this.limits = { ...options };
    for (const limit of [options.maxBufferedRows, options.maxBufferedBytes]) {
      assert(limit === undefined || (Number.isSafeInteger(limit) && limit > 0), "Expected positive buffer limit");
    }
    // Configure paths and HTTP options
    assert(options.pathToCargoFolder, "missing required option: pathToCargoFolder");
    this.pathToCargoFolder = options.pathToCargoFolder;
    this.pathToCargoFile = path.join(this.pathToCargoFolder, FILENAME_PREFIX + this.tableName);

    assert(options.dedupeKey === undefined || (typeof options.dedupeKey === "string" && options.dedupeKey.length > 0),
      "dedupeKey must be a non-empty column name");
    this.dedupeKey = options.dedupeKey;
    this.namedRows = new RowBatch(this.dedupeKey !== undefined);
    this.columns = copyColumns(options.columns);
    this.legacyColumns = copyColumns(options.legacyColumns);
    if (this.legacyColumns) {
      // The JS client interpolates the column list directly into INSERT SQL.
      const [first, ...rest] = this.legacyColumns.map(name => "`" + name.replace(/[\\`]/g, "\\$&") + "`");
      this.legacyInsertColumns = [first, ...rest];
    }
    this.pathToNamedFile = path.join(this.pathToCargoFolder, "cargo-v2_" + this.tableName + ".jsonl");
    this.clickhouseClient = clickhouseClient;

    debuglog(`[new Cargo] @tableName:${this.tableName}, @maxTime:${this.maxTime}, @maxRows:${this.maxRows}, @commitInterval:${this.commitInterval}, @pathToCargoFile:${this.pathToCargoFile}`);
  }

  /**
   * Push one row (one value per table column) into the in-memory cache.
   * Each `Date` is converted to unix seconds and each boolean to 0/1, then the
   * value array is serialized as one JSONCompactEachRow line.
   * Nothing is written to disk until the next flush.
   */
  push(...args: unknown[]): void {
    assert(!this.closed, "Cargo is closed");
    assert(args.length > 0, "blank row can not be accepted.");

    if (this.columns) {
      assert(args.length === this.columns.length, "push() value count must match columns");
      this.pushRow(Object.fromEntries(this.columns.map((name, i) => [name, args[i]])));
      return;
    }
    assert(!this.legacyColumns, "Set columns for new positional writes when legacyColumns is configured");
    this.enqueue(this.cachedRows, JSON.stringify(args.map(normalizeValue)));
  }

  /** Queue a named JSONEachRow object without contacting ClickHouse. */
  pushRow(row: Record<string, unknown>): void {
    assert(!this.closed, "Cargo is closed");
    assert(row && (Object.getPrototypeOf(row) === Object.prototype || Object.getPrototypeOf(row) === null),
      "pushRow() expects a plain object");
    const entries = Object.entries(row);
    assert(entries.length, "blank row can not be accepted");
    const normalized = Object.fromEntries(entries.map(([name, value]) => {
      assert(value !== undefined && typeof value !== "function" && typeof value !== "symbol", `invalid value for ${name}`);
      return [name, normalizeValue(value)];
    }));
    const key: unknown = this.dedupeKey !== undefined && Object.prototype.hasOwnProperty.call(normalized, this.dedupeKey)
      ? normalized[this.dedupeKey] : undefined;
    const scalar = typeof key === "string" || (typeof key === "number" && Number.isFinite(key));
    this.enqueue(this.namedRows, JSON.stringify(normalized), scalar ? key : undefined);
  }

  private usage() {
    return {
      rows: this.cachedRows.size + this.namedRows.size + (this.inFlight?.batch.size ?? 0),
      bytes: this.cachedRows.bytes + this.namedRows.bytes + (this.inFlight?.batch.bytes ?? 0)
    };
  }

  private enqueue(batch: RowBatch, line: string, key?: string | number) {
    const { rows, bytes } = this.usage();
    if (batch.add(line, key, (this.limits.maxBufferedRows ?? Infinity) - rows,
      (this.limits.maxBufferedBytes ?? Infinity) - bytes)) this.deduplicated++;
  }

  private report(kind: "onFlushError" | "onCommitError", error: unknown) {
    const handler = this.limits[kind];
    if (!handler) return console.error("[clickhouse-cargo]", this.tableName, kind, error);
    try {
      Promise.resolve(handler(error, this.tableName)).catch(err => console.error("Cargo notification failed", err));
    } catch (err) { console.error("Cargo notification failed", err); }
  }

  private buffers() {
    return [
      { slot: "cachedRows", file: this.pathToCargoFile, dedupe: false },
      { slot: "namedRows", file: this.pathToNamedFile, dedupe: this.dedupeKey !== undefined }
    ] as const;
  }

  private destination(file: string): string {
    const named = file === this.pathToNamedFile;
    const stem = named ? file.slice(0, -6) : file;
    const id = Date.now().toString(36) + "_" + (++StaticCountWithinProcess).toString().padStart(12,"0") + "-" + randomUUID();
    return stem + "." + id + "." + CLUSTER_WORKER_ID + (named ? NAMED_PENDING : EXTNAME_UNCOMMITTED);
  }

  async flushToFile(forced = false): Promise<void> {
    while (this.pendingFlush) await this.pendingFlush;
    const count = this.cachedRows.count + this.namedRows.count;
    if (!count || (!forced && count < this.maxRows && Date.now() < this.lastFlushAt + this.maxTime)) return;
    this.pendingFlush = this.persist().catch(error => { this.report("onFlushError", error); throw error; }).finally(() => { this.pendingFlush = undefined; });
    return this.pendingFlush;
  }

  private async persist(): Promise<void> {
    for (const { slot, file, dedupe } of this.buffers()) {
      const batch = this[slot];
      if (!batch.count) continue;
      const dest = this.destination(file);
      const data = batch.toJSONL();
      const temp = dest + ".writing." + process.pid + "." + Buffer.byteLength(data);
      this[slot] = new RowBatch(dedupe);
      this.inFlight = { batch, file };
      try {
        await fsAsync.writeFile(temp, data, { flag: "wx" });
        await fsAsync.rename(temp, dest);
      } catch (err) {
        batch.appendNewer(this[slot]);
        this[slot] = batch;
        await fsAsync.unlink(temp).catch(() => {});
        throw err;
      } finally {
        this.inFlight = undefined;
      }
    }
    this.lastFlushAt = Date.now();
  }

  private publishSync(file: string, batch: RowBatch): void {
    const dest = this.destination(file);
    const data = batch.toJSONL();
    const temp = dest + ".writing." + process.pid + "." + Buffer.byteLength(data);
    fs.writeFileSync(temp, data, { flag: "wx" });
    fs.renameSync(temp, dest);
  }

  flushSync(crashing = false): void {
    if (crashing && this.inFlight) this.publishSync(this.inFlight.file, this.inFlight.batch);
    for (const { slot, file, dedupe } of this.buffers()) {
      if (!this[slot].count) continue;
      this.publishSync(file, this[slot]);
      this[slot] = new RowBatch(dedupe);
    }
  }

  async close(): Promise<void> {
    this.closed = true;
    await this.flushToFile(true);
    await this.uploading;
    await this.pendingCommit;
  }

  private formatOf(file: string): RowFormat {
    file = originalName(file);
    return path.basename(file) === path.basename(this.pathToNamedFile) || file.endsWith(NAMED_PENDING) ? "JSONEachRow" : "JSONCompactEachRow";
  }

  private async insertFiles(files: string[], format: RowFormat): Promise<InsertResult> {
    const supported = await detectBadEscapeSupport(this.clickhouseClient);
    const values = Readable.from(readRows(files, format));
    try {
      return await this.clickhouseClient.insert({
        table: this.tableName,
        columns: format === "JSONCompactEachRow" ? this.legacyInsertColumns : undefined,
        format,
        values,
        clickhouse_settings: buildInsertSettings(supported)
      });
    } finally {
      values.destroy();
    }
  }

  async uploadCargoFile(filepath: string): Promise<InsertResult> {
    return this.insertFiles([filepath], this.formatOf(filepath));
  }

  private async quarantine(file: string, reason: unknown): Promise<void> {
    const rejected = originalName(file) + ".rejected";
    await fsAsync.rename(file, rejected);
    console.error(`[clickhouse-cargo] Preserved ${rejected} for repair:`, reason);
  }

  private async commitBatch(files: string[], format: RowFormat): Promise<void> {
    try {
      await this.insertFiles(files, format);
    } catch (error) {
      if (!isRowError(error)) throw error;
      if (files.length === 1) {
        await this.quarantine(files[0], error);
        return;
      }
      const middle = Math.floor(files.length / 2);
      await this.commitBatch(files.slice(0, middle), format);
      await this.commitBatch(files.slice(middle), format);
      return;
    }
    for (const file of files) await fsAsync.unlink(file);
  }

  async uploadLocalUncommitsToClickhouse(files: string[]): Promise<void> {
    for (const format of ["JSONCompactEachRow", "JSONEachRow"] as const) {
      const ready: string[] = [];
      for (const file of files.filter(f => this.formatOf(f) === format)) {
        // Validate before starting the HTTP request: a malformed local row
        // must never turn into a partial upload or an unhandled stream error.
        try {
          for await (const _row of readRows([file], format)) { /* validate each line */ }
          ready.push(file);
        } catch (error) {
          if (!(error instanceof InvalidCargoRow)) throw error;
          await this.quarantine(file, error);
        }
      }
      if (ready.length) await this.commitBatch(ready, format);
    }
  }

  /** Disk progress never waits for ClickHouse. Each table has at most one upload in flight. */
  async exam(): Promise<void> {
    if (this.closed) return;
    try { await this.flushToFile(); } catch { /* retained and reported */ }
    if (this.closed || this.uploading || Date.now() < this.nextCommit) return;
    this.uploading = this.uploadRound().finally(() => { this.uploading = undefined; });
  }

  private async uploadRound() {
    try {
      await this.rotateFile();
      await this.commitToClickhouseDB();
      this.failures = 0;
    } catch (err) {
      this.failures++;
      this.report("onCommitError", err);
    } finally {
      const delay = Math.min(300000, this.commitInterval * 2 ** Math.min(this.failures, 16));
      this.nextCommit = Date.now() + Math.max(this.commitInterval, delay);
    }
  }

  /**
   * Prepare uncommitted data for upload: rename the active cache file to a
   * timestamped `*.uncommitted` rotation file, so subsequent flushes start a
   * fresh file. A missing (ENOENT) or empty cache file simply means there is
   * nothing to rotate.
   * @returns true if a rotation happened, false otherwise
   */
  async rotateFile(): Promise<boolean> {
    await this.pendingFlush;
    if (this._isFileRotating) {
      debuglog("[rotateFile] SKIP @_isFileRotating");
      return false;
    }

    this._isFileRotating = true;

    try {
      let rotated = false;
      for (const file of [this.pathToCargoFile, this.pathToNamedFile]) {
        try {
          if (!(await fsAsync.stat(file)).size) continue;
          await fsAsync.rename(file, this.destination(file));
          rotated = true;
        } catch (err) {
          if ((err as NodeJS.ErrnoException).code !== "ENOENT") throw err;
        }
      }
      return rotated;
    } finally {
      this._isFileRotating = false;
    }
  }

  /**
   * Commit local rotated files to the remote ClickHouse DB: scan the cargo
   * folder for both formats, select the oldest rotations up to maxInsetParts,
   * and submit each format separately.
   */
  commitToClickhouseDB(): Promise<void> {
    if (!this.pendingCommit) {
      this.pendingCommit = this.commitRotations().finally(() => { this.pendingCommit = undefined; });
    }
    return this.pendingCommit;
  }

  private async commitRotations(): Promise<void> {
    let filenames = await fsAsync.readdir(this.pathToCargoFolder);
    const legacyPrefix = FILENAME_PREFIX + this.tableName + ".";
    const namedPrefix = "cargo-v2_" + this.tableName + ".";
    function rotationId(name: string): string {
      if (name.startsWith(legacyPrefix) && name.endsWith(EXTNAME_UNCOMMITTED))
        return name.slice(legacyPrefix.length, -EXTNAME_UNCOMMITTED.length);
      if (name.startsWith(namedPrefix) && name.endsWith(NAMED_PENDING))
        return name.slice(namedPrefix.length, -NAMED_PENDING.length);
      return "";
    }
    // A process may have died between close and rename. Never read live writers.
    for (const name of filenames) {
      const match = /^(.*)\.writing\.(\d+)\.(\d+)$/.exec(name)
        ?? /^(.*)\.uploading\.(\d+)\.[a-f0-9-]+$/.exec(name);
      if (!match || !/^[a-z0-9]+_[^.]+\.[^.]+$/i.test(rotationId(match[1]))) continue;
      try { process.kill(Number(match[2]), 0); continue; }
      catch (err) { if ((err as NodeJS.ErrnoException).code !== "ESRCH") continue; }
      const file = path.join(this.pathToCargoFolder, name);
      try {
        if (match[3] && (await fsAsync.stat(file)).size !== Number(match[3])) {
          await this.quarantine(file, "Interrupted write");
        } else {
          await fsAsync.rename(file, path.join(this.pathToCargoFolder, match[1]));
          filenames.push(match[1]);
        }
      } catch (err) { if ((err as NodeJS.ErrnoException).code !== "ENOENT") throw err; }
    }
    filenames = filenames.filter(name => /^[a-z0-9]+_[^.]+\.[^.]+$/i.test(rotationId(name)));
    // Drain the oldest files first, even when new rotations keep arriving.
    filenames.sort((a, b) => parseInt(rotationId(a), 36) - parseInt(rotationId(b), 36) || rotationId(a).localeCompare(rotationId(b)));

    // Truncate filenames if too long
    filenames = filenames.slice(0, this.maxInsetParts);

    // Add full file paths
    filenames = filenames.map(item => path.join(this.pathToCargoFolder, item));

    // POSIX rename is the exclusive claim. A competing worker sees ENOENT.
    const claimed: string[] = [];
    const suffix = ".uploading." + process.pid + "." + randomUUID();
    try {
      for (const file of filenames) {
        try {
          await fsAsync.rename(file, file + suffix);
          claimed.push(file + suffix);
        } catch (err) {
          if ((err as NodeJS.ErrnoException).code !== "ENOENT") throw err;
        }
      }
      await this.uploadLocalUncommitsToClickhouse(claimed);
    } finally {
      // Successful and quarantined files have already left the claimed set.
      const releases = await Promise.allSettled(claimed.map(async file => {
        try { await fsAsync.rename(file, originalName(file)); }
        catch (err) { if ((err as NodeJS.ErrnoException).code !== "ENOENT") throw err; }
      }));
      for (const release of releases) if (release.status === "rejected") throw release.reason;
    }
  }
}

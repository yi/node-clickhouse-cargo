# clickhouse-cargo

**English** | [中文文档](#中文文档)

clickhouse-cargo accumulates insert queries and commits them to [ClickHouse](https://clickhouse.yandex/) in batch jobs with retries on failure.

[ClickHouse is designed for batch data insertion with significant intervals](https://clickhouse.tech/docs/en/introduction/performance/#performance-when-inserting-data).
When inserting data to ClickHouse from distributed node clusters, [some sort of centralized queue mechanism is required](https://github.com/ClickHouse/ClickHouse/issues/1067#issuecomment-320471793) in order to prevent ClickHouse from hitting the performance limit.
That brings complexity to the service chain and more difficulty to maintenance.

Clickhouse-cargo provides an easy way to batch data insertion to ClickHouse. It accumulates insert queries to local file caches, and commits them to ClickHouse in batch. Clickhouse-cargo will also automatically restore uncommitted local caches. That efficiently prevents data loss from unexpected ClickHouse accidents.

## How it works

1.  A `cargo` instance accepts insert requests submitted by `push`/`pushRow` and keeps them in-memory.
2.  Each flush writes a unique temporary file per format, closes it and atomically renames it to a pending file. Uploads run independently of the disk scheduler.
3.  Retryable failures retain the file. The retry delay doubles up to five minutes or the configured interval if longer. Repeated failures trigger single-file probes to let healthy files progress.
4.  Signal handlers drain buffered writes. Emergency persistence on an uncaught exception is best effort. SIGKILL, machine failure or a full disk can still lose data.

### Local file storage

All queued data lives under `pathToCargoFolder` (default `${cwd()}/cargo_files`). The folder must already exist and be writable — `init()` throws otherwise.
Rows are buffered in memory and published as immutable files: once a flush publishes a file, nothing is appended to it again.

| Rows                                                             | Pending file name                                   | Line format                                          |
| :--------------------------------------------------------------- | :-------------------------------------------------- | :--------------------------------------------------- |
| Named objects (`pushRow`, or positional `push` with `columns`)   | `cargo-v2_<table>.<id>.<worker>.pending.jsonl`      | `JSONEachRow` — one JSON object per line             |
| Legacy arrays (positional `push` without `columns`)             | `cargo_<table>.<id>.<worker>.uncommitted`           | `JSONCompactEachRow` — one JSON array per line       |

`<id>` starts with a base-36 millisecond timestamp so files upload oldest-first; `<worker>` is the cluster worker id (or `nocluster`). Each upload round claims at most `maxInsertParts` files per table.

File lifecycle:

```
in-memory batch
  → <pending>.writing.<pid>.<size>     flush: exclusive-create temp file
  → <pending>                           atomic rename once the file is complete
  → <pending>.uploading.<pid>.<uuid>    claim for upload
  → deleted                            INSERT acknowledged by the server
```

Every commit round also scans for leftovers of dead processes:

- A complete `.writing` file of a dead writer is renamed back to its pending name; an interrupted one (recorded size mismatch) is preserved as `<name>.rejected`.
- An `.uploading` claim of a dead uploader is renamed back to its pending name and retried. A still-alive or reused PID is left untouched, which can delay recovery.
- A malformed local line or a confirmed server-side row error quarantines the whole file as `<name>.rejected` (see [Rejected files and repair](#rejected-files-and-repair)).

Delivery is at least once: when ClickHouse accepted some blocks before a failure, replay can duplicate them.

### Cluster mode support [(Demo Code)](src/cluster-test/05-restore-bulks-when-cluster.ts)

Workers sharing a local directory claim closed files by atomic rename. No UDP or permanent leader is required.
Use one host, one PID namespace and the same table options for every worker. Use separate directories for independent hosts, containers with different PID namespaces, and different ClickHouse destinations.

**Upgrade:** Stop all old writers and uploaders before starting this version on their directory.
Do not run both protocols concurrently. The next scheduled round imports old active files and pending rotations.
A dead process's complete `.writing` files and `.uploading` claims are recovered on a later scan.
Incomplete writes are preserved as rejected files. PID reuse can delay recovery. Never edit a claimed file. Delivery is at least once and concurrent uploads may finish out of order.

## NodeJS version requirements

[NodeJS Version: 18.x and above](https://clickhouse.com/docs/en/integrations/javascript#environment-requirements-nodejs)

## Install

```
$ npm install clickhouse-cargo
```

## Usage

```javascript
/*
sample table schema
`CREATE TABLE IF NOT EXISTS cargo_test.table_test
(
  \`time\` DateTime ,
  \`step\`  UInt32,
  \`pos_id\` String DEFAULT ''
)
ENGINE = Memory()`
*/

const clickhouseCargo = require("clickhouse-cargo");
const TABLE_NAME = `default.table_test`;
const NUM_OF_INSERTIONS = 27891;

// init clickhouse-cargo
clickhouseCargo.init({
  url: "https://play-api.clickhouse.tech:8443",
  username: "playground",
  password: "clickhouse",
});

// insert data
const theCargo = clickhouseCargo.createCargo(TABLE_NAME);
for (let i = 0; i < NUM_OF_INSERTIONS; i++) {
  theCargo.push(new Date(), i, "string");
}
```

### Usage examples

This cargo module is designed for inserting large numbers of records in a few batches. Thus it will be helpful to have some sort of insertion generator/validation.

I'd used [Joi](https://joi.dev/api/) for a while, and found it consumed too much CPU power, and [here is an example of how we are currently using the cargo module](https://github.com/yi/node-clickhouse-cargo/issues/1#issuecomment-1005407802)

## API

### Initialization

**Init by code**

```javascript
clickhouseCargo.init(options: InitConfig)
```

_Options_

| Option                           | required | default                | description                                                                                              |
| :------------------------------- | :------: | :--------------------- | :------------------------------------------------------------------------------------------------------- |
| `url`                            |    ✓     |                        | ClickHouse server base URL.                                                                              |
| @clickhouse/client configurations |          |                        | https://clickhouse.com/docs/en/integrations/javascript#configuration                                     |
| `pathToCargoFolder`              |          | `${cwd()}/cargo_files` | Existing writable folder for queue files.                                                                |
| `maxTime`                        |          | 1000                   | Max age (ms) of the in-memory buffer before a flush. Lower values are raised to 1000.                    |
| `maxRows`                        |          | 100                    | Input count threshold checked by the scheduler, including deduplicated rows. Lower values are raised to 100. |
| `commitInterval`                 |          | 5000                   | Min interval (ms) between upload rounds. Never falls below `maxTime`.                                    |
| `maxInsertParts`                 |          | 100                    | Max files claimed per upload round. The old spelling `maxInsetParts` remains supported.                   |
| `maxBufferedRows`                |          | unlimited              | Per-table retained rows, including the batch being flushed. Excess input throws `RangeError`.             |
| `maxBufferedBytes`               |          | unlimited              | Per-table UTF-8 JSONL bytes, including newlines and the batch being flushed. Excludes JS object overhead. |
| `onFlushError`, `onCommitError`  |          | stderr                 | Error callbacks receive `(error, tableName)` for disk failures and scheduled upload failures.             |
| `saveWhenCrash`                  |          | true                   | Register SIGINT, SIGTERM and uncaught-exception monitoring. Set `false` to manage shutdown yourself.      |

**Init by the environment variable**

Init by the environment variable is recommended for real-world production.
Clickhouse-cargo recognises `process.env.CLICKHOUSE_CARGO_PROFILE` and seeks the config JSON file from `~/.clickhouse-cargo/${process.env.CLICKHOUSE_CARGO_PROFILE}.json`

### Create a cargo instance

```javascript
/*
 * @param tableName String, the name of the ClickHouse table into which data is inserted
 * @param options Optional table-level options (see below); the same options must
 *   not conflict on later calls for the same table
 */
const cargo = clickhouseCargo.createCargo(tableName, options);
```

Cargos are bound to a table name: calling `createCargo` multiple times with the same table name returns one shared instance. Table-level options must therefore be passed on the **first** call; later calls assert that `columns`, `legacyColumns`, `uint64Columns` and `dedupeKey` do not conflict with the existing instance. Table names allow word characters, dots, dashes and underscores only.

_Options_

| Option           | Description                                                                                                                  |
| :--------------- | :--------------------------------------------------------------------------------------------------------------------------- |
| `columns`        | Column names for current positional `push()` calls, in argument order. Without it, positional `push` keeps writing legacy arrays. |
| `dedupeKey`      | Column name for optional enqueue deduplication. See [Optional enqueue deduplication](#optional-enqueue-deduplication).        |
| `uint64Columns`  | Non-nullable UInt64 columns validated at enqueue time. See [Insert rows](#insert-rows).                                       |
| `legacyColumns`  | Original column order of legacy array files, used for replay only. See [Upgrading legacy queues](#upgrading-legacy-queues).    |

### Insert rows

```javascript
cargo.push(column0, column1, column2, ...);  // positional
cargo.pushRow({ column0: value0 });          // named object
```

- With `columns` configured, `push` maps each argument to its column name and enqueues a named row; the argument count must match `columns`. Without `columns`, `push` enqueues a legacy array — but a cargo that configures `legacyColumns` or `uint64Columns` must also configure `columns`, otherwise `push` throws.
- `pushRow` accepts one plain, non-empty object. Omitted fields take server-side defaults (`input_format_defaults_for_omitted_fields`); unknown fields are rejected by the server rather than silently dropped (`input_format_skip_unknown_fields: 0`).

Value rules, applied to every row whether named or positional:

- `Date` becomes Unix seconds; an invalid date throws.
- Booleans become 0/1; bigint becomes a decimal string.
- Non-finite numbers throw. Integers beyond the JS safe range throw — use a decimal string or bigint instead.
- A field value of `undefined`, a function or a symbol throws; omit the field instead.

Set `uint64Columns: ["id"]` for non-nullable UInt64 fields to reject explicit null, negatives and overflow at enqueue time. Valid values are safe non-negative integers or decimal strings up to 2^64-1. Omitted fields still use server defaults. Legacy array files need `legacyColumns` for this check. Leave nullable and signed IDs out of this list.

### Optional enqueue deduplication

```js
const cargo = clickhouseCargo.createCargo("default.table_test", { dedupeKey: "id" });
cargo.pushRow({ id: 0, name: "old name" });
cargo.pushRow({ id: 0, name: "new name" }); // only the second row is flushed
```

Set `dedupeKey` on the first `createCargo` call to keep only the last complete named row per key within one flush window of this worker. Both `pushRow` and positional `push` with `columns` deduplicate; legacy arrays do not.

- Keys match on normalized values: numeric `1` stays distinct from string `"1"`, booleans match as 0/1, bigint becomes a string, a Date key matches by its Unix seconds.
- Rows with a missing key, a null key or a non-scalar key are kept individually.
- The original input count (including rows dropped by dedupe) still drives the flush threshold.
- A new window opens after each successful flush. The same key may appear in later files, in other workers and in replayed files — dedupe is an in-memory per-window optimization, not a global constraint. `getStats().deduplicatedRows` counts the dropped inputs.

### Queue statistics

`await cargo.getStats()` returns a snapshot for the table:

| Field                                                              | Scope          | Meaning                                                       |
| :----------------------------------------------------------------- | :------------- | :------------------------------------------------------------- |
| `bufferedRows`, `bufferedBytes`                                    | this worker    | Rows and JSONL bytes retained in memory, including the batch being flushed. |
| `deduplicatedRows`                                                | this worker    | Inputs dropped by dedupe.                                     |
| `consecutiveFailures`                                              | this worker    | Consecutive failed upload rounds; drives backoff and single-file probes. |
| `lastSuccessfulCommitAt`                                           | this worker    | ISO time of the last acknowledged INSERT, or `null`.          |
| `pendingFiles`, `pendingBytes`, `oldestPendingAgeSeconds`          | shared folder  | Closed files waiting for upload.                              |
| `uploadingFiles`                                                   | shared folder  | Files being written or claimed for upload.                   |
| `rejectedFiles`                                                    | shared folder  | Quarantined files.                                            |

The folder scan is approximate during concurrent changes.

### Shutdown and crash safety

Stop accepting new rows before calling `await clickhouseCargo.close()`. It flushes every cargo, waits for active uploads, closes the ClickHouse client and removes the signal handlers. `await cargo.close()` drains a single table without closing the client. Pending files replay on the next startup; close never forces a final network upload and does not exit the host process — for PM2, allow enough shutdown time.

With `saveWhenCrash` enabled (default), SIGINT/SIGTERM trigger the same drain, and an uncaught exception triggers a best-effort synchronous flush that includes the batch being written. SIGKILL, machine failure or a full disk can still lose data. Set `saveWhenCrash: false` to manage shutdown in the application.

Failures are never silently dropped:

- A rejected flush retains its rows — fix the disk error, then retry the flush or close.
- A configured buffer limit throws `RangeError` before accepting an excess row — apply upstream backpressure and retry that input.

### Upgrading legacy queues

```js
const cargo = clickhouseCargo.createCargo("default.table_test", {
  columns: ["time", "step", "pos_id"], // current positional argument order
  legacyColumns: ["time", "step", "pos_id"], // column order of legacy array files
});
cargo.pushRow({ step: 1, pos_id: "abc", time: new Date() });
cargo.push(new Date(), 2, "def"); // enqueues a named row via columns
```

- New named rows are saved as `cargo-v2_*.pending.jsonl`; legacy arrays stay `cargo_*.uncommitted`. Both formats upload independently, oldest rotations first.
- Old active files (exposed as `pathToCargoFile` and `pathToNamedFile`) and pending rotations from earlier versions are imported by the next scheduled round — no manual conversion.
- Set `columns` together with `legacyColumns` or `uint64Columns` so new positional writes know the current layout; without `columns`, positional `push` keeps writing arrays.
- Legacy array files upload with an explicit column list taken from `legacyColumns`. If one set of old files mixes several column orders, split it by origin and replay the parts separately.
- Added columns may use server defaults. Renamed keys and incompatible types require migration.

### Rejected files and repair

Monitor `*.rejected` and stderr. A malformed line or a confirmed server input error isolates the entire original file; healthy sibling files continue. Network and missing-table errors leave files pending for retry.

Repair a rejected file outside the queue, confirm which rows need re-insertion, then atomically move it back under its original pending filename to replay it.

Every upload round prevalidates rows locally; the results are cached by file metadata so unchanged files are not parsed repeatedly, while a repaired or replaced file is always validated again.

## Verification

Each suite runs isolated in its own temporary directory. Run `npm run test01` … `npm run test09` for a single suite, or `npm test` for all of them. Suites 01-06 connect through the `CLICKHOUSE_CARGO_PROFILE` config file and are skipped when it is unset; suites 07-09 run offline. `npm run test05` is the multiprocess check and also tests competing uploaders. The tests create and drop uniquely named tables. Run `npm run build && node scripts/benchmark-replay.cjs` for a 100,000-row offline retry benchmark.

---

# 中文文档

clickhouse-cargo 适用于分布式的 NodeJS 服务向 ClickHouse 频繁插入数据的应用场景。这个模块将向 ClickHouse 数据库的高频写入改为低频的批量插入。

## 工作原理

1.  `cargo` 实例接受 `push` / `pushRow` 方法所提交的插入请求，并将请求临时存放于内存中。
2.  每次落盘按格式生成独立临时文件，关闭后原子重命名为待提交文件。网络请求不会阻塞下一次定时落盘。
3.  临时故障时保留文件并指数退避，连续失败后逐个尝试文件。
4.  正常停止时等待落盘。异常退出时仅尽力保存，强制终止、断电或磁盘故障仍可能丢失数据。

### 本地文件存储

所有待提交数据保存在 `pathToCargoFolder`（默认 `${cwd()}/cargo_files`）。目录必须已存在且可写，否则 `init()` 抛错。数据先缓存在内存中，再以不可变文件的形式发布：文件一旦发布，不会再被追加。

| 数据行                                            | 待提交文件名                                         | 行格式                                        |
| :------------------------------------------------ | :--------------------------------------------------- | :-------------------------------------------- |
| 命名对象（`pushRow`，或配置了 `columns` 的位置参数 `push`） | `cargo-v2_<表名>.<id>.<worker>.pending.jsonl`        | JSONEachRow，每行一个 JSON 对象                |
| 旧数组（未配置 `columns` 的位置参数 `push`）        | `cargo_<表名>.<id>.<worker>.uncommitted`            | JSONCompactEachRow，每行一个 JSON 数组          |

`<id>` 以 36 进制毫秒时间戳开头，因此文件按从旧到新的顺序上传；`<worker>` 是集群 worker 标识（单进程时为 `nocluster`）。每轮上传每表最多认领 `maxInsertParts` 个文件。

文件生命周期：

```
内存批次
  → <待提交名>.writing.<pid>.<size>     落盘：独占创建临时文件
  → <待提交名>                          写完后原子重命名
  → <待提交名>.uploading.<pid>.<uuid>   认领上传
  → 删除                               服务端确认 INSERT 后删除
```

每轮提交前还会扫描已退出进程遗留的文件：

- 已退出进程的完整 `.writing` 临时文件恢复为待提交文件；写入中断的（记录的大小不符）保留为 `<原名>.rejected`。
- 已退出进程的 `.uploading` 认领恢复为待提交文件并重试。进程仍存活或 PID 被复用的先不动，恢复可能延迟。
- 本地坏行或确认的服务端行解析错误将整个文件隔离为 `<原名>.rejected`（见「隔离文件与修复」）。

提交采用至少一次语义：若 ClickHouse 已接收部分数据后才失败，重放可能产生重复。

### 支持集群模式 [(示例代码)](src/cluster-test/05-restore-bulks-when-cluster.ts)

多个进程通过原子重命名认领待提交文件，不再选举 leader。共用目录的进程必须位于同一主机、使用同一 PID 命名空间、相同的表配置及目标数据库。不同主机、PID 命名空间不同的容器、以及目标数据库不同的场景请使用独立目录。

**升级：** 共用此目录前，先停止所有旧版本的写入与上传进程，禁止新旧版本同时操作同一目录。下一次定时扫描会导入旧活动文件与待提交的轮转文件；已退出进程的完整 `.writing` 文件和 `.uploading` 认领会在此后的扫描中恢复；中断的写入保留为隔离文件。PID 被复用时恢复可能延迟。不要编辑已被认领的文件。投递为至少一次，并发上传的完成顺序不保证。

## NodeJS 版本要求

[NodeJS 18.x 及以上](https://clickhouse.com/docs/en/integrations/javascript#environment-requirements-nodejs)

## 安装

```
$ npm install clickhouse-cargo
```

## 使用

```javascript
/*
示例表结构
`CREATE TABLE IF NOT EXISTS cargo_test.table_test
(
  \`time\` DateTime ,
  \`step\`  UInt32,
  \`pos_id\` String DEFAULT ''
)
ENGINE = Memory()`
*/

const clickhouseCargo = require("clickhouse-cargo");
const TABLE_NAME = `default.table_test`;
const NUM_OF_INSERTIONS = 27891;

// init clickhouse-cargo
clickhouseCargo.init({
  url: "https://play-api.clickhouse.tech:8443",
  username: "playground",
  password: "clickhouse",
});

// insert data
const theCargo = clickhouseCargo.createCargo(TABLE_NAME);
for (let i = 0; i < NUM_OF_INSERTIONS; i++) {
  theCargo.push(new Date(), i, "string");
}
```

### 使用示例

此 cargo 模块的设计目标是：以少量批次向 ClickHouse 插入大量记录。因此，搭配某种插入数据生成器 / 校验器会很有帮助。

作者曾使用 [Joi](https://joi.dev/api/) 一段时间，发现其 CPU 消耗过高。[这里是当前使用 cargo 模块的一个例子](https://github.com/yi/node-clickhouse-cargo/issues/1#issuecomment-1005407802)。

## API / 接口

### 初始化

**通过代码初始化**

```javascript
clickhouseCargo.init(options: InitConfig)
```

_Options 参数_

| 选项                             | 必填 |     默认值      | 说明                                                                                          |
| :------------------------------- | :--: | :-------------: | :-------------------------------------------------------------------------------------------- |
| `url`                            |  ✓   |                 | ClickHouse 服务器地址。                                                                       |
| @clickhouse/client 配置项        |      |                 | https://clickhouse.com/docs/en/integrations/javascript#configuration                          |
| `pathToCargoFolder`              |      | `${cwd()}/cargo_files` | 已存在且可写的队列目录。                                                                 |
| `maxTime`                        |      |      1000       | 内存缓冲落盘前的最长保留时间（毫秒），低于 1000 按 1000 处理。                                 |
| `maxRows`                        |      |      100        | 定时检查的输入行数阈值，包含被去重的行，低于 100 按 100 处理。                                  |
| `commitInterval`                |      |      5000       | 两次上传轮之间的最小间隔（毫秒），不会低于 `maxTime`。                                          |
| `maxInsertParts`                 |      |      100        | 每轮最多认领的文件数，兼容旧名称 `maxInsetParts`。                                             |
| `maxBufferedRows`                |      |      不限       | 每表保留的行数上限，含正在落盘的批次，超出抛 RangeError。                                      |
| `maxBufferedBytes`               |      |      不限       | 每表 UTF-8 JSONL 字节上限，含换行和正在落盘的批次，不含 JS 对象开销。                           |
| `onFlushError`、`onCommitError`  |      |     stderr      | 落盘与定时上传失败时回调 `(error, tableName)`。                                                 |
| `saveWhenCrash`                  |      |      true       | 监听 SIGINT、SIGTERM 和未捕获异常，应用自行管理退出时设为 false。                               |

**通过环境变量初始化**

推荐在生产环境中通过环境变量初始化。
Clickhouse-cargo 识别 `process.env.CLICKHOUSE_CARGO_PROFILE`，并从 `~/.clickhouse-cargo/${process.env.CLICKHOUSE_CARGO_PROFILE}.json` 读取配置文件。

### 创建 Cargo 实例

```javascript
/*
 * @param tableName 字符串，数据所要插入的 ClickHouse 表名
 * @param options 可选的表级选项（见下表）；同一表名的后续调用不得与首次配置冲突
 */
const cargo = clickhouseCargo.createCargo(tableName, options);
```

Cargo 与表名绑定：对同一表名多次调用 `createCargo` 返回同一个共享实例。表级选项必须在**首次**创建时传入，后续调用传入的 `columns`、`legacyColumns`、`uint64Columns`、`dedupeKey` 若与既有实例冲突会断言报错。表名仅允许字母数字、点、下划线和连字符。

_表级选项_

| 选项             | 说明                                                                                                        |
| :--------------- | :---------------------------------------------------------------------------------------------------------- |
| `columns`        | 当前位置参数 `push()` 使用的列名，按参数顺序；不设置时位置参数继续写旧数组。                                  |
| `dedupeKey`      | 可选入队去重的键列名，见「可选的入队去重」。                                                                  |
| `uint64Columns`  | 非空 UInt64 字段列表，入队时校验取值，见「插入数据」。                                                        |
| `legacyColumns`  | 旧数组文件回放时使用的原始列顺序，仅用于升级，见「旧队列升级」。                                                |

### 插入数据

```javascript
cargo.push(column0, column1, column2, ...);  // 位置参数
cargo.pushRow({ column0: value0 });          // 命名对象
```

- 配置了 `columns` 的 `push` 按顺序把参数映射为列名并写入命名行，参数个数必须与 `columns` 一致。未配置 `columns` 时 `push` 写入旧数组——但配置了 `legacyColumns` 或 `uint64Columns` 的 cargo 必须同时配置 `columns`，否则 `push` 抛错。
- `pushRow` 接受一个非空的纯对象。省略的字段使用服务端默认值（`input_format_defaults_for_omitted_fields`）；未知字段不会被静默丢弃，而是让服务端拒绝整次插入（`input_format_skip_unknown_fields: 0`）。

值规则，命名行与位置参数统一处理：

- `Date` 转为 Unix 秒，无效日期抛错。
- 布尔转为 0/1；bigint 转为十进制字符串。
- 非有限数字抛错；超出 JS 安全整数范围的整数抛错——请改用十进制字符串或 bigint。
- 字段值为 `undefined`、函数或 symbol 时抛错；应省略该字段。

为非空 UInt64 字段设置 `uint64Columns: ["id"]`，在入队时就拒绝显式 null、负数和溢出。合法取值为安全非负整数或不超过 2^64-1 的十进制字符串。允许省略字段，省略后使用服务端默认值。旧数组文件需配置 `legacyColumns` 才能按名称校验。可空或有符号的 ID 不要放进该列表。

### 可选的入队去重

```js
const cargo = clickhouseCargo.createCargo("tgb.user_buffer", { dedupeKey: "id" });
cargo.pushRow({ id: 0, name: "旧名字" });
cargo.pushRow({ id: 0, name: "新名字" }); // 同一次落盘只写第二条完整记录
```

首次创建 Cargo 时设置 `dedupeKey` 即可开启：在本进程的一个落盘窗口内，每个键只保留最后一条完整命名行。`pushRow` 与配置了 `columns` 的位置参数 `push` 都会去重，旧数组格式不去重。

- 键按规范化后的值匹配：数字 `1` 与字符串 `"1"` 互不相同，布尔按 0/1 匹配，bigint 先转字符串，Date 按 Unix 秒匹配。
- 缺少键、键为 `null` 或非标量的记录逐条保留。
- 触发落盘阈值的仍是原始输入行数（含被去重的行）。每次成功落盘后开启新窗口。
- 不同批次、不同进程、磁盘回放之间允许重复——去重只是进程内按窗口的优化，不是全局约束。`getStats().deduplicatedRows` 统计被丢弃的输入行数。

### 队列统计

`await cargo.getStats()` 返回该表的当前快照：

| 字段                                                                  | 范围     | 含义                                                        |
| :-------------------------------------------------------------------- | :------- | :---------------------------------------------------------- |
| `bufferedRows`、`bufferedBytes`                                       | 本进程   | 内存中保留的行数 / JSONL 字节数，含正在落盘的批次。          |
| `deduplicatedRows`                                                    | 本进程   | 被去重丢弃的输入行数。                                       |
| `consecutiveFailures`                                                 | 本进程   | 连续失败的上传轮数，驱动退避和单文件探测。                    |
| `lastSuccessfulCommitAt`                                              | 本进程   | 最近一次成功 INSERT 的 ISO 时间，无则 `null`。               |
| `pendingFiles`、`pendingBytes`、`oldestPendingAgeSeconds`             | 共享目录 | 待上传文件数 / 字节数 / 最老文件年龄（秒）。                 |
| `uploadingFiles`                                                      | 共享目录 | 正在写入或已认领上传的文件数。                                |
| `rejectedFiles`                                                       | 共享目录 | 被隔离的文件数。                                             |

并发变化时目录扫描结果为近似值。

### 停止与崩溃保护

先停止接收新行，再调用 `await clickhouseCargo.close()`。close 会落盘所有 cargo 的内存缓冲、等待进行中的上传、关闭 ClickHouse client 并注销信号监听。`await cargo.close()` 只排空单个表，不关闭 client。剩余待提交文件在下次启动时重放；close 不会强制发起最后一次网络上传，也不会退出宿主进程——PM2 部署请预留足够的停止时间。

`saveWhenCrash` 默认开启：SIGINT / SIGTERM 触发同样的排空；未捕获异常触发尽力而为的同步落盘（含正在写入的批次）。SIGKILL、断电或磁盘故障仍可能丢失数据。应用自行管理退出时设为 `false`。

失败不会被静默丢弃：

- 落盘被拒时行保留在内存——修复磁盘错误后重试落盘或 close。
- 配置的缓冲上限在接收超出行之前就抛出 RangeError——调用方需暂缓生产并重试该输入。

### 旧队列升级

```js
const cargo = clickhouseCargo.createCargo("tgb.user_buffer", {
  columns: ["id", "name"], // 示例：当前 push 参数的顺序
  legacyColumns: ["id", "name"], // 示例：旧数组落盘时的列顺序
});
cargo.pushRow({ name: "示例", id: "9007199254740993" });
cargo.push("9007199254740994", "另一条记录");
```

- 新命名行保存为 `cargo-v2_*.pending.jsonl`，旧数组仍为 `cargo_*.uncommitted`。两种格式各自独立上传，均从最旧的文件开始。
- 旧版的活动文件（对应公开属性 `pathToCargoFile`、`pathToNamedFile`）和待提交轮转文件会在下一次定时扫描时自动导入，无需手动转换。
- 配置 `legacyColumns` 或 `uint64Columns` 时必须同时配置 `columns`，让新的位置参数写入知道当前列布局；不配置 `columns` 则位置参数继续写旧数组。
- 旧数组文件上传时使用 `legacyColumns` 提供的列名列表。若同一批旧文件包含多代列顺序，需先按来源区分并分别回放。
- 新增列可使用服务端默认值；改列名或类型不兼容需要显式迁移。

### 隔离文件与修复

请监控 `*.rejected` 文件和标准错误日志。遇到本地坏行或能识别的服务端行解析错误，程序保留整个问题文件并隔离为 `<原名>.rejected`，继续上传其他有效文件。目标表暂时不存在、网络中断等情况保留原文件继续重试。

修复时先在队列外处理问题文件，确认哪些记录需要补写，再将文件原子移回原待提交文件名以重放。

每轮上传前都会在本地预校验行；校验结果按文件元数据缓存，未变化的文件不会反复解析，修复或替换过的文件会重新校验。

## 验证

每个套件都在独立的临时目录中隔离运行。`npm run test01` … `npm run test09` 单独运行一个套件，`npm test` 运行全部。套件 01-06 通过 `CLICKHOUSE_CARGO_PROFILE` 配置文件连接 ClickHouse，未设置时自动跳过；07-09 完全离线。`npm run test05` 为多进程检查，同时测试多 worker 竞争上传。测试会创建并删除唯一命名的表。运行 `npm run build && node scripts/benchmark-replay.cjs` 可执行 10 万行的离线重试基准。

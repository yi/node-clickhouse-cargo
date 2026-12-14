# clickhouse-cargo

**English** | [中文文档](#中文文档)

clickhouse-cargo accumulates insert queries and commits them to [ClickHouse](https://clickhouse.yandex/) in batch jobs with retries on failure.

[ClickHouse is designed for batch data insertion with significant intervals](https://clickhouse.tech/docs/en/introduction/performance/#performance-when-inserting-data).
When inserting data to ClickHouse from distributed node clusters, [some sort of centralized queue mechanism is required](https://github.com/ClickHouse/ClickHouse/issues/1067#issuecomment-320471793) in order to prevent ClickHouse from hitting the performance limit.
That brings complexity to the service chain and more difficulty to maintenance.

Clickhouse-cargo provides an easy way to batch data insertion to ClickHouse. It accumulates insert queries to local file caches, and commits them to ClickHouse in batch. Clickhouse-cargo will also automatically restore uncommitted local caches. That efficiently prevents data loss from unexpected ClickHouse accidents.

## How it works

1.  A `cargo` instance accepts insert requests submitted by the `push` method and keeps inserts in-memory.
2.  Each flush writes a unique temporary file per format, closes it and atomically renames it to a pending file. Uploads run independently of the disk scheduler.
3.  Retryable failures retain the file. The retry delay doubles up to five minutes or the configured interval if longer. Repeated failures trigger single-file probes to let healthy files progress.
4.  Signal handlers drain buffered writes. Emergency persistence on an uncaught exception is best effort. SIGKILL, machine failure or a full disk can still lose data.

### Cluster mode support [(Demo Code)](src/cluster-test/05-restore-bulks-when-cluster.ts)

Workers sharing a local directory claim closed files by atomic rename. No UDP or permanent leader is required. Use one host, one PID namespace and the same table options for every worker. Use separate directories for independent hosts, containers with different PID namespaces, and different ClickHouse destinations.

**Upgrade:** Stop all old writers and uploaders before starting this version on their directory. Do not run both protocols concurrently. The next scheduled round imports old active files and pending rotations. A dead process's complete `.writing` files and `.uploading` claims are recovered on a later scan. Incomplete writes are preserved as rejected files. PID reuse can delay recovery. Never edit a claimed file. Delivery is at least once and concurrent uploads may finish out of order.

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
clickhouseCargo.init(options: Options)
```

_Options_

|                                   | required | default                | description                                                                                                  |
| :-------------------------------- | :------: | :--------------------- | :----------------------------------------------------------------------------------------------------------- |
| @clickhouse/client Configurations |          |                        | https://clickhouse.com/docs/en/integrations/javascript#configuration                                         |
| `pathToCargoFolder`               |          | `${cwd()}/cargo_files` | Path to local cargo cache.                                                                                   |
| `maxTime`                         |          | 1000                   | For how long in milliseconds, a cargo will keep in-memory insert buffer before flushing it to file.          |
| `maxRows`                         |          | 100                    | Input count threshold checked by the scheduler, including deduplicated rows.                                 |
| `commitInterval`                  |          | 5000                   | Interval(ms) for cargo to commit to ClickHouse.                                                              |
| `maxInsertParts`                  |          | 100                    | Maximum files claimed per round. The old spelling `maxInsetParts` remains supported.                         |
| `maxBufferedRows`                 |          | unlimited              | Per-table retained rows, including in-flight writes.                                                         |
| `maxBufferedBytes`                |          | unlimited              | Per-table UTF-8 JSONL bytes, including newlines and in-flight writes. Excludes JavaScript object overhead.   |
| `onFlushError`, `onCommitError`   |          | stderr                 | Error callbacks receive `(error, tableName)` for disk failures and scheduled upload failures.                |
| `saveWhenCrash`                   |          | true                   | Register SIGINT, SIGTERM and uncaught exception monitoring. Set false to manage shutdown in the application. |

Stop accepting requests before calling `await clickhouseCargo.close()`. It drains local writes, waits for active uploads and closes the client. Pending files can replay on the next startup. It does not force a final network upload or exit the host process. For PM2, allow enough shutdown time for active requests. A rejected flush retains its rows. Fix the disk error and retry the flush or close. A configured buffer limit throws `RangeError` before accepting an excess row. Apply upstream backpressure and retry that input.

Call `await cargo.getStats()` for a snapshot. Counts of buffered rows and bytes, deduplications, consecutive scheduled failures and the last successful insert are local to this worker. Pending files and bytes, oldest pending age, uploading files and rejected files cover this table in the shared directory. The scan is approximate during concurrent changes.

**Init by the environment variable**

Init by the environment variable is recommended for real-world production.
Clickhouse-cargo recognises `process.env.CLICKHOUSE_CARGO_PROFILE` and seeks the config JSON file from `~/.clickhouse-cargo/${process.env.CLICKHOUSE_CARGO_PROFILE}.json`

### Create a Cargo instance

```javascript
/*
 * @param tableName String, the name of the ClickHouse table into which data is inserted
 */
const cargo = clickhouseCargo.createCargo(tableName);
```

### Insert a row

```javascript
/*
Instead of inserting to ClickHouse directly, push rows to the cargo. And the cargo will commit accumulated insertions to ClickHouse in batch.
*/
cargo.push(column0, column1, column2, column3...)
```

### Named rows and upgrading existing queues

```js
const cargo = clickhouseCargo.createCargo("default.table_test", {
  columns: ["time", "step", "pos_id"],
  legacyColumns: ["time", "step", "pos_id"],
});
cargo.pushRow({ step: 1, pos_id: "abc", time: new Date() });
cargo.push(new Date(), 2, "def");
```

Both calls above enqueue named objects locally. Use `pushRow` on its own when callers already supply names. Set `columns` on the first creation of the shared cargo to map current positional arguments. Without it, positional `push` continues to write legacy arrays. Use `legacyColumns` for the original order of queued arrays when the table layout changes.

Set `dedupeKey` on the first `createCargo` call to keep only the last complete named row per key in the current worker's in-memory batch. Both `pushRow` and positional `push` with `columns` use this option. Missing, null and non-scalar keys keep their rows. String and numeric keys remain distinct after normal value conversion (e.g. bigint becomes a string). The original input count still drives the flush threshold. Later flushes may publish the same key in another file.

Named rows use `cargo-v2_*.pending.jsonl`. Arrays use `cargo_*.uncommitted`. The properties `pathToCargoFile` and `pathToNamedFile` identify old active files only. If you configure `legacyColumns` or `uint64Columns`, also set `columns` for new positional writes. Added columns may use server defaults. Renamed keys and incompatible types require migration.

Use decimal strings or bigint for integers beyond the JS safe range. Invalid dates, unsafe integer numbers and non-finite numbers throw. Set `uint64Columns: ["id"]` for non-nullable UInt64 fields to reject explicit null, negatives and overflow when present. Omitted fields still use server defaults. Legacy arrays need `legacyColumns` for this check. Leave nullable and signed IDs out of this list.

Monitor `*.rejected` and stderr. A malformed line or confirmed server input error isolates the entire original file. Healthy sibling files continue. Repair the rejected file outside the queue and atomically move it back under its original pending filename to replay it. Network and missing-table errors leave files pending. Delivery is at least once: when ClickHouse accepted some blocks before a failure, replay can duplicate them.

### Verification

Run `npm test` for isolated local suites. Set `CARGO_TEST_URL` to a disposable ClickHouse instance to include integration tests. Run `npm run test05` for the multiprocess check. With the URL set this also tests competing uploaders. The tests create and drop unique tables. Run `npm run build && node scripts/benchmark-replay.cjs` for a 100,000-row offline retry benchmark. The bounded metadata cache skips repeat prevalidation of unchanged files. Streaming still parses every row.

---

# 中文文档

clickhouse-cargo 适用于分布式的 NodeJS 服务向 ClickHouse 频繁插入数据的应用场景。这个模块将向 ClickHouse 数据库的高频写入改为低频的批量插入。

## 工作原理

1.  `cargo` 实例接受 `push` 方法所提交的插入请求，并将请求临时存放于内存中。
2.  每次落盘按格式生成独立临时文件，关闭后原子重命名为待提交文件。网络请求不会阻塞下一次定时落盘。
3.  临时故障时保留文件并指数退避，连续失败后逐个尝试文件。
4.  正常停止时等待落盘。异常退出时仅尽力保存，强制终止、断电或磁盘故障仍可能丢失数据。

### 支持集群模式 [(示例代码)](src/cluster-test/05-restore-bulks-when-cluster.ts)

多个进程通过原子重命名认领待提交文件，不再选举 leader。共用目录的进程必须位于同一主机、使用同一 PID 命名空间、相同的表配置及目标数据库。升级前先停止所有旧进程，禁止新旧版本同时操作同一目录。进程退出后，后续扫描会恢复完整的临时文件和未完成的上传，残缺文件会被隔离。PID 被复用时恢复可能延迟。并发上传不保证全局顺序。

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
clickhouseCargo.init(options: Options)
```

_Options 参数_

|                                       | 必填 | 默认值                 | 说明                                                                                                         |
| :------------------------------------ | :--: | :--------------------- | :----------------------------------------------------------------------------------------------------------- |
| @clickhouse/client 配置项             |      |                        | https://clickhouse.com/docs/en/integrations/javascript#configuration                                         |
| `pathToCargoFolder`                   |      | `${cwd()}/cargo_files` | 本地 cargo 缓存目录                                                                                          |
| `maxTime`                             |      | 1000                   | cargo 在内存中缓存插入记录的最长时间（毫秒），超过后将写入文件                                               |
| `maxRows`                             |      | 100                    | 定时检查的输入行数阈值，包含被去重的行。                                                                     |
| `commitInterval`                      |      | 5000                   | cargo 向 ClickHouse 提交的间隔时间（毫秒）                                                                   |
| `maxInsertParts`                      |      | 100                    | 每轮最多认领的文件数，兼容旧名称 `maxInsetParts`。                                                           |
| `saveWhenCrash`                       |      | true                   | 监听 SIGINT、SIGTERM 和未捕获异常。应用自行管理退出时设为 false。                                            |
| `maxBufferedRows`、`maxBufferedBytes` |      | 不限                   | 每个表的行数和 JSONL 字节上限，包含正在落盘的批次。超限时拒绝新行并抛出 RangeError，调用方需暂缓生产并重试。 |
| `onFlushError`、`onCommitError`       |      | stderr                 | 落盘和定时提交失败时回调 `(error, tableName)`。                                                              |

停止接收新请求后调用 `await clickhouseCargo.close()`，等待本地落盘和正在进行的上传。剩余文件下次启动时重放。调用 `await cargo.getStats()` 查看当前进程的缓冲、去重和提交统计，以及共享目录中该表的待提交、上传中和隔离文件数。

**通过环境变量初始化**

推荐在生产环境中通过环境变量初始化。
Clickhouse-cargo 识别 `process.env.CLICKHOUSE_CARGO_PROFILE`，并从 `~/.clickhouse-cargo/${process.env.CLICKHOUSE_CARGO_PROFILE}.json` 读取配置文件

### 创建一个 Cargo 实例

```javascript
/*
 * @param tableName 字符串，数据所要插入的 ClickHouse 表名
 */
const cargo = clickhouseCargo.createCargo(tableName);
```

### 插入一行

```javascript
/*
无需直接向 ClickHouse 插入，将数据 push 给 cargo 即可。cargo 会将累积的插入批量提交到 ClickHouse。
*/
cargo.push(column0, column1, column2, column3...)
```

### JSON 对象行与旧队列升级

```js
const cargo = clickhouseCargo.createCargo("tgb.user_buffer", {
  columns: ["id", "name"], // 示例：当前 push 参数的顺序
  legacyColumns: ["id", "name"], // 示例：旧数组落盘时的列顺序
});
cargo.pushRow({ name: "示例", id: "9007199254740993" });
cargo.push("9007199254740994", "另一条记录");
```

上面两种调用均写入带列名的 JSON 对象。只使用 `pushRow` 时可以省略 `columns`。保留原有位置参数调用时，在首次创建该表的 cargo 时配置 `columns`；不配置则该调用继续写旧数组。旧文件按独立的 `legacyColumns` 回放。若同一批旧文件包含多代列顺序，需先按来源区分并分别回放。

新版兼容旧活动文件和 `.uncommitted`。新对象行保存为 `cargo-v2_*.pending.jsonl`。配置 `legacyColumns` 或 `uint64Columns` 后，新的位置参数调用必须配置 `columns`。超出安全整数范围时使用十进制字符串或 bigint。可为非空 UInt64 字段设置 `uint64Columns: ["id"]`，拒绝显式 null、负数和溢出值。允许省略字段，旧数组需配置 `legacyColumns` 才能按名称校验。

请监控 `*.rejected` 文件和标准错误日志。遇到本地坏行或能识别的服务端行解析错误，程序保留整个问题文件，继续上传其他有效文件。修复时先在队列外处理，确认哪些记录需要补写，再将文件原子移回原待提交文件名。目标表暂时不存在、网络中断等情况保留原文件继续重试。提交采用至少一次语义，若服务端已写入部分数据，重试或人工回放可能产生重复。

### 可选的入队去重

```js
const cargo = clickhouseCargo.createCargo("tgb.user_buffer", { dedupeKey: "id" });
cargo.pushRow({ id: 0, name: "旧名字" });
cargo.pushRow({ id: 0, name: "新名字" }); // 同一次落盘只写第二条完整记录
```

首次创建 Cargo 时设置 `dedupeKey` 即可开启。配置了 `columns` 的位置参数 `push` 也会去重。按原始输入行数或时间触发落盘。缺少键、键为 `null` 或非标量的记录逐条保留。使用标准化后的键值匹配：数字 `1` 与字符串 `"1"` 分开处理，BigInt 先转成字符串。每次成功落盘后开启新窗口，不同批次、不同 worker、磁盘回放之间均允许重复。未设置该选项时保留所有记录。

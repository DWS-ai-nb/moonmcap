# 通用命令行

`cmd/diagnose validate|recover` 提供有资源预算的大文件完整校验和带时间证据的部分恢复，详见 [大文件诊断](source-diagnostics.md)。它按记录读取，不使用下文的完整文件载入预算。

内容条件与字段投影见 [JSON 查询](json-query.md)；持久任务、恢复、查看和清理见 [可恢复合并](resumable-merge.md)。输入句柄的关闭与有界预读见 [文件 I/O](file-io.md)。

大文件有序合并使用 `external-merge`，按输入读取、排序段和归并预算处理，不受整文件载入限制。参数和失败清理约定见 [外部排序与合并](external-merge.md)。

需要 Node.js 22.3+。以下命令从项目根目录运行；`--` 后面是应用参数。

```sh
moon run cmd/mcap --target js -- help
moon run cmd/mcap --target js -- inspect examples/files/zstd-summary.mcap
moon run cmd/mcap --target js -- query examples/files/zstd-summary.mcap --topic /imu --start 20000000000 --end 30000000000 --format csv
moon run cmd/mcap --target js -- slice input.mcap --topic /imu --start 20 --end 30 --compression lz4 --output sliced.mcap
moon run cmd/mcap --target js -- merge a.mcap b.mcap --compression zstd --output merged.mcap
moon run cmd/mcap --target js -- recover broken.mcap --output recovered.mcap
moon run cmd/mcap --target js -- rewrite input.mcap --compression zstd --output indexed.mcap
```

也可 `moon build --target js` 后运行 `node _build/js/debug/build/cmd/mcap/mcap.js ...`。

| 参数 | 含义 |
| --- | --- |
| --topic TOPIC | query/slice 的主题，可重复指定 |
| --start NS / --end NS | UInt64 十进制纳秒，闭区间；默认完整范围 |
| --descending / --offset N / --limit N | query/slice 的顺序及分页，默认最多 100000 条 |
| --output PATH | MCAP 输出必填；inspect/query 可指定报告文件，默认标准输出 |
| --compression none/lz4/zstd | MCAP 输出压缩方式，默认 none |
| --chunk-messages N | MCAP 输出每块消息数，默认 256 |
| --format json/csv | query 导出格式，默认 json；inspect 为 json |
| --cache-bytes N | query 解压缓存预算，默认 8 MiB |
| --max-file-bytes N | 整件读取默认 64 MiB，merge 合计计算。slice 默认不限制输入文件总长，显式指定时按文件大小拒绝超限输入 |
| --temp-dir DIR / --spool-bytes N | slice 和 stream-transform 使用的临时目录和排序空间。slice 默认在目标目录暂存，两者空间默认 512 MiB，附件载荷不进入排序文件 |
| --chunk-bytes N | slice 和 stream-transform 的单块未压缩字节上限，31 至 16777088。slice 默认取 run-bytes 减 12 并限制在上述范围内，默认 2097140。stream-transform 默认 262144 |
| --full | query 先执行完整容器校验；受完整读取预算约束 |

query 使用 RangeReader 的磁盘消息游标；快速模式只校验摘要和已读取块，在 JSON diagnostics 中明确标记 full_validation=false。无索引时使用有预算的完整扫描回退。NDJSON 逐条输出；普通 JSON/CSV 按查询 limit 收集返回消息。

slice 分段校验并复制全部原附件和元数据，查询条件只筛选消息。单条消息需要至少载荷长度加 31 字节的块预算，以及载荷长度加 43 字节的 `--run-bytes` 预算。附件载荷独立按 64 KiB 分段。过滤附件或调整时间请使用 [流式变换](december-clipping.md)。

inspect、merge、recover、rewrite 在内存中读取、校验和处理数据。recover 只恢复连续有效前缀，将停止位置/原因写到标准错误。JSON 消息时间使用字符串，负载使用 data_hex；显式 --where/--select 增加 JSON 内容解析与 decoded 字段。CSV 使用 CRLF 并将 topic 包在引号中。

输出路径必须不存在，包括作为输出的输入文件自身。先在同目录完整写入并同步临时文件，再通过硬链接独占发布，避免读到半成品或覆盖已有文件；文件系统必须支持同目录硬链接。不支持时报告失败，不退回覆盖写入。参数错误不产生输出；提交前失败尽力清理本次临时文件。硬链接成功后的清理失败返回 `output published`，完整目标可能已存在，且不会回滚删除；详见 [提交边界](architecture.md)。不保证跨断电的目录持久性。

成功退出码为 0，参数/操作错误为 2，错误以 JSON 输出到标准错误。validate 检查到格式错误时将诊断写到报告输出并退出 1，diff 检出差异也退出 1。`--` 作为应用参数可结束选项解析，随后将以 `--` 开头的名称当作输入路径。未知选项、重复单值选项、缺失值和数字溢出均报错。

0.17.1 起，二进制 MCAP/索引输出拒绝 `--format`，报告型命令拒绝压缩/分块参数；
`job-clean` 拒绝没有作用的 `--output`。索引、侧车查询、独立块恢复和 job 操作
拒绝 `--max-file-bytes`，避免把未被执行的预算当作保护。普通输入的该参数只限制
完整载入/无索引回退的编码字节，不限制总 RSS；其他入口使用各自的记录、块或索引预算。
快速侧车查询的 `--full` 会扫描源容器，但不消费 `--max-file-bytes`，该组合应使用
侧车/记录扫描本身的限制；CLI 不接受这个无效预算参数。

NDJSON 写到 stdout 时错误前已发出的行无法回滚；文件 `--output` 在内容写入并同步后才发布；提交后清理失败仍可能返回错误。
遇到晚发的非法 JSON 或 CRC 错误时，必须检查退出码，不能把已有部分 stdout 当作成功。
默认查询/裁剪最多 100000 条；需要更多必须显式指定 `--limit`，或选择专门的流式输出。

执行 `python tools/cli_workflows.py` 可验证命令、CSV、精确时间、压缩输出、防覆盖及失败原子性。

`transform` 命令支持主题映射、时间窗采样、时间对齐、附件及元数据筛选，参数与处理顺序见 [批量变换](batch-transform.md)。

`validate INPUT [--output report.json]` 提供结构化完整诊断；`reindex INPUT --output NEW.mcap` 在数据区完整有效时重建索引和摘要，支持压缩及分块参数。详见 [诊断与修复](diagnostics.md)。两者均受 --max-file-bytes 完整读取预算限制。
## 大附件命令

下面是本期贡献分支的命令行入口。先运行 `moon build --target js cmd/mcap`，再用 `node _build/js/debug/build/cmd/mcap/mcap.js` 加上下表中的命令及参数。时钟参数沿用 UInt64 十进制纳秒，`RECORD_OFFSET` 是文件中的十进制记录偏移，`START` 和 `LENGTH` 是附件载荷内的字节数。

| 命令 | 行为与输出 |
| --- | --- |
| `scan-query INPUT [--topic TOPIC] [--start NS] [--end NS] [--descending] [--offset N] [--limit N] [--output REPORT.json]` | 沿数据区查找消息并跳过附件载荷，支持无索引录制。输出消息和读取诊断，保留闭区间与等时物理顺序。分块解压、声明及结果仍有预算，`full_validation` 为 `false`。 |
| `attachment-list INPUT` | 按物理顺序列出附件描述和读取诊断，保留同名记录。JSON 列表有 8 MiB 预算，超出会报错。 |
| `attachment-catalog INPUT` | 核对物理记录覆盖，返回 `total`、`payload_bytes` 和最多前 1,000 项描述。`used_index` 提示使用了摘要索引，`coverage_checked` 提示已核对边界。 |
| `attachment-range INPUT RECORD_OFFSET START LENGTH` | 读取不超过 64 KiB 的附件内切片，结果为 `data_hex`。`full_payload_crc_verified` 为 `false`，全载荷校验可使用提取或完整范围校验。 |
| `attachment-extract INPUT RECORD_OFFSET NEW.bin` | 分段写入同目录暂存文件，核对可用附件 CRC 后独占发布，返回附件及 `attachment_crc_verified`。 |
| `attachment-export INPUT EXISTING_DIRECTORY` | 按记录偏移生成 `attachment-偏移.bin`，返回每个文件的收据。超过 1,000 个附件时在创建输出前拒绝，可用列表和单个提取，或用库 API 分页。 |
| `validate-range INPUT [--output REPORT.json]` | 按记录完整校验，包括大附件的可用 CRC 和数据区 CRC。成功报告含 `valid`、`messages`、`data_crc_verified`，校验错误退出 2。 |

命令成功退出 0，参数、预算、CRC 或发布失败退出 2。提取和批量导出要求新目标，CRC 缺失会明确报告未校验。批量导出逐文件发布，中途失败时之前已发布的文件可保留。目录与切片读取不能代替整文件校验。可复制的输入、参数及预期结果见 [首次使用](quickstart.md#本期大附件操作)，无索引大附件的对照见 [同输入复核](attachment-stream.md#同输入复核)。

## 独立块部分恢复

`recover-blocks INPUT --output NEW.mcap` 输出恢复清单到标准输出。完整边界及重定向示例见 [独立块恢复](block-recovery.md)。该模式不改变 `recover` 的连续前缀语义。


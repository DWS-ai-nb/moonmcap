# 通用命令行

`cmd/diagnose validate|recover` 提供有资源预算的大文件完整校验和带时间证据的部分恢复，详见 [大文件诊断](source-diagnostics.md)。它按记录读取，不使用下文的完整文件载入预算。

内容条件与字段投影见 [JSON 查询](json-query.md)；持久任务、恢复、查看和清理见 [可恢复合并](resumable-merge.md)。输入句柄的关闭与有界预读见 [文件 I/O](file-io.md)。

大文件有序合并使用 `external-merge`，按输入读取、排序段和归并预算处理，不受整文件载入限制。参数和失败清理约定见 [外部排序与合并](external-merge.md)。

需要 Node.js 22.3 或更高版本。以下命令从项目根目录运行，`--` 后面是应用参数。前四条可直接使用仓库样例，其余命令请替换为实际输入路径。输出文件要使用新名称。

```sh
moon run cmd/mcap --target js -- help
moon run cmd/mcap --target js -- inspect examples/files/zstd-summary.mcap
moon run cmd/mcap --target js -- query examples/files/zstd-summary.mcap --topic /imu --start 20000000000 --end 30000000000 --format csv
moon run cmd/mcap --target js -- slice examples/files/zstd-summary.mcap --topic /imu --start 20000000000 --end 30000000000 --compression lz4 --output sliced.mcap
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
| --format json/csv/ndjson | query 导出格式，默认 json。inspect 只支持 json |
| --cache-bytes N | query 解压缓存预算，默认 8 MiB |
| --max-file-bytes N | 整件读取默认 64 MiB，merge 合计计算。slice 默认不限制输入文件总长，显式指定时按文件大小拒绝超限输入 |
| --temp-dir DIR / --spool-bytes N | slice 和 stream-transform 使用的临时目录和排序空间。slice 默认在目标目录暂存，两者空间默认 512 MiB，附件载荷不进入排序文件 |
| --run-bytes N / --merge-bytes N | 排序段默认 2097152 字节，归并时各路在用记录合计默认 16777216 字节 |
| --fan-in N / --run-limit N | 单次归并路数默认 8，可选 2 至 64。排序段数量上限默认 32768 |
| --declaration-bytes N | 外部排序中声明、辅助记录索引及读取摘要的预算，默认 8388608 字节 |
| --chunk-bytes N | slice 和 stream-transform 的单块未压缩字节上限，31 至 16777088。slice 默认取 run-bytes 减 12 并限制在上述范围内，默认 2097140。stream-transform 默认 262144 |
| --full | query 先执行完整容器校验；受完整读取预算约束 |

`query` 使用 RangeReader 的磁盘消息游标。带块索引的快速查询仅读取摘要和相关块，普通 JSON 报告的 `diagnostics.full_validation` 为 `false`。缺少块索引时会回退到整件载入，`--full` 也要求整件载入。NDJSON 逐条输出，普通 JSON 和 CSV 按查询上限收集结果。消息时间使用十进制字符串，载荷使用 `data_hex`。`--where` 和 `--select` 可用于 JSON 内容查询，CSV 不支持这两项。CSV 使用 CRLF 并将话题包在引号中。

## 流式裁剪与附件筛选

从根目录运行以下命令。示例输出为新文件，`.` 是已存在的可写临时目录。完成构建后，两组命令可以分别运行。

```sh
moon build --target js
node _build/js/debug/build/cmd/mcap/mcap.js slice examples/files/zstd-summary.mcap --topic /imu --start 20000000000 --end 30000000000 --compression lz4 --output imu-window.mcap
node _build/js/debug/build/cmd/mcap/mcap.js validate-range imu-window.mcap
node _build/js/debug/build/cmd/mcap/mcap.js attachment-catalog imu-window.mcap
node _build/js/debug/build/cmd/mcap/mcap.js inspect imu-window.mcap
```

`slice` 在这个样例中选中 5 条消息，共 21135 字节原始消息载荷。还保留 1 个附件和 1 条元数据。源附件 `calibration.json` 的记录时间为 2 纳秒，落在消息窗口之外，仍应出现在目录中。

**怎样读报告。** `slice` 标准输出中的 `library` 来自源文件 Header，此处为 `official-python-mcap/1.3.0-reference`。新文件保留源 `profile`，Header 的 `library` 由当前写入器生成，在此版本为 `moonmcap/0.18.0`。使用 `inspect` 查看这个小样例的输出头即可区分。报告里的消息、声明、附件、元数据计数和各话题的首末时间按选中结果统计。

**消息、声明和附件顺序。** `slice` 对消息按 `log_time` 升序排列，相同时间按物理顺序排列。`--descending` 同时反转时间和等时顺序，再应用 `--offset` 和 `--limit`。保留被选消息引用的 Channel 和 Schema，沿用原 ID，分别按源数据区的声明顺序输出。`topics` 列表按通道列出，同名话题可有多个通道。所有附件和元数据在消息之后写入，保留它们彼此之间的原始交错顺序。即使没有消息命中，`slice` 仍保留这些辅助记录。

```sh
node _build/js/debug/build/cmd/mcap/mcap.js stream-transform examples/files/zstd-summary.mcap --topic /imu --start 20000000000 --end 30000000000 --attachment-name calibration.json --temp-dir . --output imu-filtered.mcap
node _build/js/debug/build/cmd/mcap/mcap.js validate-range imu-filtered.mcap
node _build/js/debug/build/cmd/mcap/mcap.js attachment-catalog imu-filtered.mcap
```

`stream-transform` 必须提供 `--temp-dir`。附件可以按原始名称、媒体类型和记录时间筛选，元数据可以按名称和键值筛选。消息窗口与附件窗口独立，后者使用 `--attachment-start` 和 `--attachment-end`。若指定 `--align-start`，以选中消息中最早的 `log_time` 为基准，统一平移消息的记录和发布时间、保留附件的记录时间和已知创建时间。附件创建时间为 0 时表示未提供，写出记录和索引都保留 0。没有选中消息或有时间溢出时无法对齐。该命令支持 `--where`，不支持改变载荷的字段投影。详见 [变换顺序](batch-transform.md) 和 [大附件对照](december-clipping.md)。

**资源边界。** 两个命令都要求可定位、处理期间保持不变的源文件。先对输入消息做外部排序，再选取、写出消息和回读源附件。临时空间包括排序段、归一化输入和选中消息的中间文件。附件只暂存引用，载荷按最多 64 KiB 分段读写。这个分段大小不约束普通记录、整块解压、其他读写或进程 RSS。要在保留大附件的同时提取上下文，参见 [incident clip](stream-context.md)。

- 消息进入排序段时占载荷长度加 43 字节，进入未压缩消息块时占载荷长度加 31 字节。即使某条消息之后会被筛掉，输入阶段也需要容纳它。512 KiB 的单条消息要求 `--run-bytes` 至少 524331，`--chunk-bytes` 至少 524319。归并还需为同时在用的各路记录留足空间。
- 缺省单条普通记录上限 16 MiB，单块解压上限 64 MiB，记录数上限 100000。记录数包括消息、声明、块和索引等，独立于查询分页。默认查询上限 100000 条，改用 NDJSON 仍会分页。增大 `--limit` 只会调整查询页长。对于记录数更多的单文件窗口，使用带 `input_records` 预算的 [流式事件裁剪](stream-context.md#模式选择与预算)。
- `slice` 默认不按文件总长拒绝输入，显式的 `--max-file-bytes` 会在裁剪前检查源文件总长，包括传入 0 的情况。`stream-transform` 不接受此选项。两者均使用上表中的记录、块、排序和临时空间限制。

## 其他入口和失败处理

`inspect`、`merge`、`recover`、`rewrite` 和 `transform` 走内存路径。`recover` 只恢复连续有效前缀，将停止位置和原因写到标准错误。`transform` 的话题映射、时间窗采样和筛选见 [批量变换](batch-transform.md)。

`validate INPUT [--output report.json]` 提供结构化完整诊断。`reindex INPUT --output NEW.mcap` 在数据区完整有效时重建索引和摘要，支持压缩及分块参数，详见 [诊断与修复](diagnostics.md)。两者均受 `--max-file-bytes` 整件读取预算限制。增大此预算不会放宽单条记录限制。对于含有 17 MiB 附件的文件，完整校验请用 `validate-range`，查看附件请用 `attachment-catalog`，跳过附件查询消息请用 `scan-query`。

二进制 MCAP 或索引输出拒绝 `--format`，报告型命令拒绝压缩和分块参数。`job-clean` 不接受 `--output`。索引构建、侧车查询、独立块恢复、任务管理、`scan-query`、`validate-range` 和外部合并都不接受 `--max-file-bytes`。侧车查询的 `--full` 使用逐记录扫描，仍受普通记录大小限制。

输出路径必须不存在。程序在同目录写入并同步临时文件，再通过硬链接独占发布。文件系统必须支持同目录硬链接。提交前失败会尽力清理临时文件，硬链接成功后的清理失败返回 `output published`，完整目标可能已存在，详见 [提交边界](architecture.md)。断电后的目录持久性取决于平台。

成功退出 0，参数或操作错误退出 2。普通命令的错误以 JSON 写到标准错误。`validate` 检查到格式错误时将诊断写到报告输出并退出 1，`diff` 检出差异也退出 1。应用参数中的 `--` 可结束选项解析，其后可以传入以 `--` 开头的路径。未知选项、重复单值选项、缺失值和数字溢出均报错。

NDJSON 写到标准输出后无法撤回。后续可能出现非法 JSON 或 CRC 错误，务必检查退出码。使用 `--output` 时会先完整写入文件，再发布。可用 `python tools/cli_workflows.py` 验证常规命令、CSV、精确时间、压缩输出、防覆盖与失败原子性。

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


# 流式事件与上下文片段

从一段录制中提取指定话题，还要携带原始标定文件时，可以用 `incident clip`。已知故障条件时用 `events` 确定窗口，多段导出和断点恢复用 `batch` 与 `resume-batch`。需要按名称、媒体类型或时间筛选附件时，改用 [stream-transform](cli.md#流式裁剪与附件筛选)。

## 先导出一个可核对的片段

在仓库根目录将下列内容保存为 UTF-8 编码的 `window.json`。示例使用随仓库提供的录制，时间按 `log_time` 取闭区间，单位为纳秒。

```json
{
  "start": "20000000000", "end": "30000000000",
  "topics": ["/imu"],
  "context": [],
  "stream": true,
  "copy_auxiliary": true,
  "input_records": 30000000,
  "index_bytes": 33554432,
  "context_bytes": 8388608,
  "context_messages": 10000,
  "output_messages": "10000000",
  "output_payload_bytes": "107374182400",
  "chunk_bytes": 262144
}
```

使用 Node.js 22.3 或更高版本。目标文件必须尚未创建，重复运行时请换用新文件名。

```sh
moon build --target js
node _build/js/debug/build/cmd/incident/incident.js clip examples/files/zstd-summary.mcap window.json window.mcap
node _build/js/debug/build/cmd/mcap/mcap.js validate-range window.mcap
node _build/js/debug/build/cmd/mcap/mcap.js attachment-catalog window.mcap
```

导出报告中的 `manifest.clip.messages` 为 `"5"`，`payload_bytes` 为 `"21135"`。校验返回 `valid:true`，目录包含一个 15 字节的 `calibration.json`。它的记录时间为 2 纳秒，早于窗口起点。这个小样例用于核对筛选语义，17 MiB 附件的独立复现命令见文末。

## 模式选择与预算

| 命令或设置 | 输出行为 |
| --- | --- |
| `clip` 或带前缀的 `events` 省略两个开关 | 默认在内存组装片段，仅保留被引用的声明，跳过源附件与源元数据，写入片段说明。 |
| `"stream": true` | 逐条写入消息，保留源声明，默认跳过源附件与源元数据。 |
| `"copy_auxiliary": true` | 省略 `stream` 时自动启用流式写出。每个输出都复制全部原附件和元数据，包括同名记录和窗口外记录。 |
| `events` 未给输出前缀 | 只报告事件及窗口。拒绝 `copy_auxiliary:true` 和下表内存或流式输出专用的预算。 |
| `batch`、`resume-batch` | 始终流式写出，配置不接受 `stream` 键。复制源附件和元数据仍需 `copy_auxiliary:true`。 |

`stream` 与 `copy_auxiliary` 使用 JSON 布尔值。`"true"` 字符串、`stream:false` 与 `copy_auxiliary:true` 的组合、混用两种输出模式的专用预算都会报错。设定流式预算不会自动启用流式写出。

下表为文件命令的默认值，每项单独生效。带引号的值用 UInt64 十进制字符串，其余预算用非负 JSON 整数，最大 2147483647。每个窗口独立计算输出预算，超过任一限制会失败。

| 适用范围 | 参数 | 默认值 | 计量方式 |
| --- | --- | --- | --- |
| 输入与写出 | `input_records` | 内存 100000，流式 30000000 | 包括声明、块内记录、索引等结构开销，写出也受记录数限制。请为消息以外的记录留余量。 |
| 输入 | `index_bytes` | 33554432 | 缺少块索引时临时位置表及声明的编码字节预算。有可用块索引时可设为 0。 |
| 内存输出 | `clip_messages` / `clip_bytes` | 100000 / 67108864 | 两项均须大于 0。上下文和窗口消息合计，每条计载荷长度加 31 字节。 |
| 流式输出 | `context_messages` / `context_bytes` | 10000 / 8388608 | 所有上下文规则共同保留的消息条数和载荷长度，每条另计 31 字节。 |
| 流式输出 | `output_messages` | `"10000000"` | 上下文和窗口消息总条数，须大于 0。 |
| 流式输出 | `output_payload_bytes` | `"107374182400"` | 上下文和窗口消息的原始载荷字节之和。记录头、附件、元数据与索引另计。 |
| 流式输出 | `chunk_bytes` | 262144 | 单个未压缩消息块的上限，范围 31 至 16777088。单条消息须容纳载荷和 31 字节记录开销。 |

例如，512 KiB 的单条消息需要 `"chunk_bytes": 524319` 或更大的值。17 MiB 的附件按最多 64 KiB 分段复制，无需为它放宽消息块预算。若要用内存模式导出 100001 条小消息，应同时给足 `clip_messages`、`clip_bytes` 和 `input_records`。本仓库的计数回归用例设定 `"clip_messages": 100001` 和 `"input_records": 200000`，逐条核对至最后一条。

## 读取、顺序与发布边界

`open_clip_source` 要求源文件可定位且在整个处理期间保持不变。它先做完整校验，有块索引时复用查询游标，无块索引时在内存构建临时位置表。索引预算用尽会报错。文件命令另读源文件计算 SHA-256。开启辅助记录复制后，每个片段都会再次扫描原文件，可能重复解压输入块。库函数 `copy_clip_auxiliary` 还支持分别指定附件和元数据名称允许列表。

`context` 最多包含 128 个不同话题，每个话题向前查找最后 `depth` 条消息。起点为 `max(0, start - max_age)`，终点严格早于 `start`。上下文按时间稳定排序，时间相同时按规则顺序排列，同一规则内保留原顺序。窗口消息随后按时间升序写出，同一时间按源中的物理顺序排列。空 `topics` 选择全部窗口话题。详细配置见 [上下文补全](incident-workflows.md#上下文补全)。

`stream_context_clip` 逐条拉取窗口消息。文件命令用 Zstd 写出消息块，增加 `moonmcap.stream-context` 元数据，包含源指纹与可用的事件证据。流式报告中的 `peak_chunk_bytes` 和 `retained_summary_bytes` 分别记录块缓冲峰值与保留的摘要字节。索引、上下文、解压、游标和写入缓冲独立占用空间，这些数字不能推算进程 RSS 上限。普通记录默认最多 16 MiB，单块解压默认最多 64 MiB，分段处理只针对附件载荷。

库函数直接写入调用方提供的 sink，失败时可能留下不完整前缀。文件命令先写暂存文件，发布前校验或预算失败时不创建最终文件，已有文件拒绝覆盖。发布后的清理失败可能留下完整目标。直接用 `events` 导出多个窗口时逐个发布，后续失败会保留之前已经发布的文件。

## 批量窗口与恢复

仓库已提供 [batch.json](../examples/incidents/batch.json)，按 20 至 25 秒、25 秒加 1 纳秒至 30 秒两个闭区间提取 `/imu`，开启辅助记录复制。首次运行须使用新目录，恢复时使用同一目录。

```sh
node _build/js/debug/build/cmd/incident/incident.js batch examples/files/zstd-summary.mcap examples/incidents/batch.json clip-job
node _build/js/debug/build/cmd/incident/incident.js resume-batch examples/files/zstd-summary.mcap examples/incidents/batch.json clip-job
```

首次得到 `clip-job/clip-0.mcap` 和 `clip-job/clip-1.mcap`，分别包含 3 条、2 条消息。已完成后重复恢复应返回 `reused:2` 和 `executed:0`。要演示中断续做，可在配置副本顶层添加 `"stop_after": 1`，两次命令都使用该副本和同一个新任务目录。

`batch` 和 `resume-batch` 均须明确提供 `windows`。空数组表示合法的零窗口任务。`stop_after: 0` 表示只建立或检查任务，不生成新的片段。即使没有事件命中或暂停执行，也会先校验话题、上下文规则及预算。配置文件上限和加入来源指纹、版本、格式标记后序列化任务计划的上限分别为 1 MiB。无效计划不会创建新任务文件。`events` 和 `capture` 不接受显式的空输出前缀。

`stop_after` 限制本次最多新执行的片段数，默认 4096。恢复时可以修改此项。其余处理配置、输入 SHA-256、窗口顺序或库版本变化时拒绝复用旧进度。每个任务最多 4096 个窗口，每份报告最多 1 MiB，整个 ABAT1 检查点最多 8 MiB。也可以把 `events` 报告中每个窗口的 `start` 和 `end` 提取到配置的 `windows` 数组。

核心 `run_artifact_batch` 接受存储适配器和逐片段执行回调。每个片段完成后，先刷新暂存文件，再把 SHA-256、执行报告和待发布状态写入带 CRC 的检查点，然后发布文件，最后提交完成状态。重启会校验所有已完成输出的 SHA-256，并补完待发布片段；没有完整收据的未完成 `.part` 会重做。恢复点位于完整输出之间，当前不恢复到单个输出内部或 Chunk 中间。孤立最终文件、损坏的收据和未知目录文件会报错，不会被当成成功，也不会被覆盖。

Node.js 适配器要求目录独占，拒绝活跃进程持有的锁；死进程的锁经独占恢复保护后重新获取。若进程恰好在锁恢复的临界区再次被终止，可能留下 `recovery` 目录，此时保守拒绝自动接管；应先确认无运行任务，再检查并移除这个空保护目录。文件会执行 fsync，支持的平台还会刷新目录；Windows 上不承诺断电后的目录持久性。该机制覆盖进程中断恢复，不等同于跨机器分布式协调。

## 独立复核

使用 Python 3.12 或 3.13，在仓库根目录运行以下命令。

```sh
python -m pip install mcap==1.3.0 lz4==4.4.5 zstandard==0.25.0
python tools/incident_clip_contracts.py
python tools/incident_preflight.py
python tools/large_clip_interop.py
python tools/stream_clip_workflows.py
python tools/clip_batch_workflows.py
```

- `incident_preflight.py` 在事件零命中、暂停及恢复场景中测试无效选项，并复核既有文件的身份、内容和重新读取的消息。
- `incident_clip_contracts.py` 使用独立 Python MCAP 写入器生成带索引与无索引输入，核对 17 MiB 附件、512 KiB 消息、等时顺序、配置冲突、预算失败和 100001 条消息的内容。结果写入 `_interop/incident-clip-contracts/report.json`。
- `large_clip_interop.py` 交叉验证 `slice`、`stream-transform` 与 `incident clip` 的大附件内容及校验字段。数据和判据见 [十二月裁剪证据](december-clipping.md)。
- `stream_clip_workflows.py` 覆盖三种输入压缩。每个输出包含 1100 × 65536 字节的窗口载荷和上下文，独立读者逐条核对原始字节、序号和顺序。脚本还检查附件保留、超限时无最终文件、已有输出拒绝及输入指纹不变。
- `clip_batch_workflows.py` 在写出过程中终止 Node.js 进程，再恢复并检查输出顺序和 CRC。还验证完成文件不重写、活锁拒绝、配置变更拒绝、输出篡改和检查点损坏。

这些样例为合成数据。单元测试还在收据保存后和文件发布后注入故障，检查恢复是否会重复执行已准备的片段。

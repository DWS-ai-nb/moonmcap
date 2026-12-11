# 在无索引录制中跳转并恢复事件上下文

设备异常后，操作员需要回到某一时刻，加载最近一次标定状态，再逐页比较两台设备的消息。标定文件可能有十几 MiB，两台设备的频道编号、时钟和消息顺序也可能不同。MoonMCAP 的 `SeekMap` 为每份可定位录制建立一份独立的时间目录。查询时可跨录制对齐时钟，按话题定位消息并保留各自的原始时间。

## 先复现一次完整查询

使用仓库支持的 MoonBit、Node.js 和 Python MCAP 依赖。以下命令从项目根目录执行。

```sh
python -m pip install mcap==1.3.0 lz4==4.4.5 zstandard==0.25.0
moon test --target js --deny-warn -f '*sparse seek*'
moon test --target wasm --deny-warn -f '*sparse seek*'
python tools/seekmap_interop.py
```

[独立验证脚本](../tools/seekmap_interop.py) 用 Python MCAP 生成平铺和 Zstd 分块两份无摘要录制，各含 80 条乱序消息和一份 17 MiB 的合成标定附件。两路时钟均从大于 2⁶⁰ 的时间开始，其中一路相差 200 ns。脚本用独立读者建立物理顺序的基准，再逐页启动新的 Node 进程，核对正反向各 24 条消息的设备、时间、位置、话题及载荷。其余检查包括以下情况。

- 拦截构建目录时读取原始录制的文件描述符，禁止整件加载，要求累计读取不超过 64 KiB。这个阈值只适用于该组夹具。分块录制需要读取和解压每个 Chunk。
- 预热两台设备的四个活动频道，显式报告两个没有消息的频道。更换查询方向后拒绝沿用旧书签，录制长度变化后拒绝旧目录。
- 对另一份 100,001 条消息的无原生索引录制定位最后一条。只需检查最后一个候选块。一个块在筛选和取回阶段可能各解码一次。

输出为 `_interop/seekmap/report.json`。其中 `build_bytes` 指 Node 读取原录制的字节数，`map_bytes` 指生成的目录大小，`selected_blocks` 是参与选择的块数。

## 使用文件命令

```sh
moon build cmd/seekmap --target js --deny-warn
node _build/js/debug/build/cmd/seekmap/seekmap.js build left.mcap left.msk 128
node _build/js/debug/build/cmd/seekmap/seekmap.js build right.mcap right.msk 128
node _build/js/debug/build/cmd/seekmap/seekmap.js verify left.mcap left.msk
node _build/js/debug/build/cmd/seekmap/seekmap.js page query.json
```

用实际录制替换文件名。`build` 的最后一个可选参数控制连续平铺消息的分组大小，范围为 1 到 65,536，默认 128。输出必须是新路径。`verify` 对源重新扫描并逐字节比较目录。查询使用 JSON 文件，路径按命令的当前工作目录解析。以下 `query.json` 把第二台设备的时钟平移到第一台，假设它的全部消息都在标定锚点的范围内。

```json
{
  "inputs": [
    {"name": "left", "source": "left.mcap", "index": "left.msk"},
    {
      "name": "right",
      "source": "right.mcap",
      "index": "right.msk",
      "anchors": [
        {"source": "1200", "target": "1000"},
        {"source": "2200", "target": "2000"}
      ]
    }
  ],
  "start": "1400",
  "end": "1800",
  "topics": ["/joint"],
  "tracks": ["left", "right"],
  "limit": 25,
  "reverse": false
}
```

时间均为十进制纳秒字符串，避免 JSON 数值舍入。`time` 是对齐后的记录时间，`log_time` 和 `publish_time` 始终保留源值。`track` 和 `channel` 共同标识设备内的频道。`ordinal` 从 0 开始，按原始文件中 Message 出现的物理顺序编号。压缩块内按解压后的记录顺序计数。`hex` 为原始载荷的十六进制表示。

| 操作 | 可用字段，另含公共字段 `inputs`、`topics`、`tracks` | 结果 |
| --- | --- | --- |
| `plan` | `start`、`end`、`reverse`、`after` | 按目录估算候选消息、块数和这些块的物理跨度，不读取消息载荷 |
| `page` | 与 `plan` 相同，另可用 `limit` | 取一页消息，并返回下一页可用的 `next` 和读取统计 |
| `warmup` | `at`、`max_age` | 在以 `at` 结束的闭区间内，每个选中频道只取最后一条，另列出缺失频道 |
| `neighbors` | `at`、`tolerance` | 分别返回严格早于目标、等于或晚于目标的相邻样本，以及较近的一项。距离相同时选较早的一项 |

`topics` 和 `tracks` 为空或缺省时选取全部。用 `plan` 时去掉上例的 `limit`。用 `warmup` 或 `neighbors` 时仅保留公共字段和对应时间选项。未知的参数会被拒绝。

建立轨道时会重新校验并复制时钟锚点。外部调整标定数组不会改变现有回放的时序。要使用新标定，请重建轨道和时间线并从第一页开始。

下一页把返回的非空 `next` 填入 `after`。页大小可以改变，来源顺序、时钟标定、话题和设备列表及顺序、起止时间和方向必须保持一致。`next` 为 `null` 表示读到末尾。排序依次依据公共时钟、输入设备顺序、设备内物理序号。降序反转全部三项，因此跨块同时间戳、时钟映射合并到同一纳秒也不会使分页重读或跳过消息。

## 从 MoonBit 接入回放器

导入 `"DWS-ai-nb/moonmcap" @mcap`。下例以一条可靠的版本回调为前提。回调应读取与当前字节源对应的版本号，内容变化时必须返回不同值。对象存储可使用绑定具体对象的不可变版本标识。

```moonbit
fn open_event(
  source : @mcap.ReadSource,
  version : () -> String raise @mcap.McapError,
  event : UInt64,
) -> @mcap.SeekJump raise @mcap.McapError {
  let index = @mcap.build_seek_map(source, version)
  let timeline = @mcap.seek_timeline([@mcap.seek_track("robot", index)])
  let player = timeline.player(@mcap.seek_request(topics=["/joint"]), page_size=32)
  player.jump(event, context_topics=["/tf_static"], max_age=5000000000UL)
}
```

`jump` 将事件前的上下文和从事件时刻开始的第一页分开返回。预热区间左闭右开，只有严格早于事件的样本才会作为上下文送出。预热和第一页共享一个载荷预算，任何一步失败都保持原游标位置。后续用 `player.next()` 取页。若需保存进度，记录 `position()` 的 `start_time`、`after` 和 `exhausted`，连同原查询条件一并持久化。尚未读完时，使用这个起始时间和书签重新创建播放器。已读完时不要用空书签从头开始。

`index.encode()` 返回可保存的目录。再次打开时用 `open_seek_map(source, bytes, version)`。初次接收来自其他来源的目录时应启用 `verify_directory=true`，比对重建结果。文件命令用磁盘文件身份和时间戳检测更换，复制或修改原录制后需重新建目录。

## 稀疏目录与使用边界

原有 MIDX1 和 MIDX2 记录每条消息的位置。新目录为每个连续平铺组或非空压缩块保存物理范围、首条消息序号所需的计数、块校验值和每个频道的时间上下界。索引构建仅读取平铺消息的固定头部，跳过 Attachment 正文。查询先排除无交集的块，再按候选块可能出现的最早或最晚位置访问。仅保留一页加一条候选的头部，选定后按块取回载荷，最后恢复逻辑顺序。预热按各频道独立判断较旧的块能否改进结果。

- 目录适合重复拖动时间轴、只取少量话题或稀疏预热的场景。时间高度乱序、所有块都覆盖同一时段时，可能需要扫描全部候选。`span_bound` 是候选块的物理跨度之和，不是网络传输上界。`io.bytes` 只计选择和取回期间的逻辑读取，不含打开文件、加载目录和版本检查。
- 默认库选项沿用 `default_limits()`。文件命令允许扫描 2,000,000 条记录，顶层记录和块内记录都计数。单个普通记录默认最多 16 MiB，单块解压默认最多 64 MiB。大附件按 64 位长度跨过，不受普通消息体的分配限制。
- CLI 最多 32 路输入，目录单份最多 32 MiB、累计最多 128 MiB，候选块最多 100,000 个。单页最多 4,096 条、4 MiB 载荷。`neighbors` 的两个方向独立计预算。超限时会报错，不返回部分结果。
- 目录和分页标记有独立 CRC，用于发现意外损坏。它们不提供来源认证。构建与重建都不会读完整个附件或平铺消息载荷，因此不能代替完整数据校验。要复核裁剪文件的附件内容和 CRC，请使用[流式裁剪复核步骤](december-clipping.md)。

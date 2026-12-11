# 多时段事件裁剪与时间回查

一段道路测试里，制动、侧滑和稍后的复位可能发生在同一份录制中。`reel` 把多段事件剪成一份 MCAP，保留重叠事件的标签、传感器消息和选定的标定附件。复核人员可以从回放时间查回源录制上的区间。处理一次针对一份可重复定位、执行期间保持不变的录制。

## 用仓库样例剪出两段

在仓库根目录使用 Node.js 22.3 及以上和项目支持的 MoonBit 工具链。将以下内容以 UTF-8 无 BOM 保存为 `recipe.json`。输入是[随仓库分发的 Zstd 合成录制](../examples/files/zstd-summary.mcap)，每秒一条消息，`/imu` 与 `/camera` 交替出现。

```json
{
  "windows": [
    {"id":"brake","start":"21000000000","end":"25000000000"},
    {"id":"slip","start":"25000000000","end":"29000000000"},
    {"id":"reset","start":"81000000000","end":"83000000000"}
  ],
  "topics": ["/imu"],
  "assets": [
    {"name":"calibration.json","media_type":"application/json","policy":"latest","required":true}
  ],
  "max_gap_ns": "999999999",
  "shift_publish": true,
  "limits": {"compression":"zstd","chunk_bytes":"262144"}
}
```

在 PowerShell 中运行。`events.mcap` 必须是新路径，第二次演练请换一个输出名。

```powershell
moon build cmd/reel --target js --deny-warn
$reel = "_build/js/debug/build/cmd/reel/reel.js"
$src = "examples/files/zstd-summary.mcap"
node $reel plan $src recipe.json
node $reel preview $src recipe.json
node $reel write $src recipe.json events.mcap
node $reel verify $src recipe.json events.mcap
node $reel timeline events.mcap
node $reel forward events.mcap 25000000000
node $reel reverse events.mcap 30000000000
node $reel reverse events.mcap 29500000000
node $reel ranges events.mcap 25000000000 31000000000
```

| 操作 | 应观察到的结果 |
| --- | --- |
| `plan` | `segments` 有两段，源时间为 21–29 秒和 81–83 秒，回放时间为 21–29 秒和 30–32 秒。`dropped_ns` 为 `"51000000000"`。标定附件来自源时间 2 **纳秒**，只复制一次。 |
| `preview` | 两段分别 5 条与 2 条消息，载荷合计 29,589 字节。标定附件 15 字节，原有元数据和时间线标记各一份。预览不写文件，`output_bytes` 为 `"0"`。 |
| `write`、`verify` | `write` 返回 `written`、`verified` 和目标路径。单独运行 `verify` 应得到与 `verified` 相同的结果。 |
| `timeline`、`forward` | 时间线有 3 个原始窗口。25 秒属于第 0 段，同时带 `brake` 和 `slip` 标签。 |
| `reverse` | 回放 30 秒对应源时间 81 秒。29.5 秒位于空隙，返回 JSON `null`。 |
| `ranges` | 回放 25–31 秒映射到两个源时间闭区间，分别为 25–29 秒和 81–82 秒。 |

回查依据输出文件中的 `moonmcap.reel.v1` 元数据，查询的是时间坐标。某个时间点能映射到原区间，并不保证这个时刻有一条消息。`ranges` 只返回时间范围，实际读取仍需要原文件或相应的时间索引。

## 时间、主题和附件规则

- 配方和触发器文件各限 1 MiB，拒绝重复键与未知字段。时间单位为纳秒。配置中的时间、容量与计数字段均写成无符号十进制字符串，避免超过 JavaScript 安全整数范围时丢失精度。布尔值直接用 `true` 或 `false`。
- `windows` 需要 1 至 4,096 个闭区间，`id` 必须唯一。起止时间相同可选单个时刻。窗口可乱序，重叠或相邻 1 纳秒的窗口合并。每条原消息只输出一次，同一时间戳下的不同消息全部保留。段号从 0 开始，按原时间排列。
- `max_gap_ns` 省略或填 `null` 时保留原时间。给定上限时，两个相邻段之间的空隙等于后一段起点减前一段终点再减 1 纳秒，只删除超出上限的部分。`"0"` 表示紧接上一段末尾的下一纳秒，首段起点保持不变。`shift_publish` 默认为 `false`，启用后从消息的 `publish_time` 中减去与 `log_time` 相同的偏移，遇到下溢则失败。附件的 `create_time` 始终保留。
- `topics` 省略或为空时选择所有主题，最多指定 1,024 个互异的已声明主题。输出仍保留原文件的 profile、全部 schema 和 channel 声明。`require_messages` 默认开启，每个**合并后的段**至少要有一条命中消息。设为 `false` 可保留空段。`keep_metadata` 默认开启，复制原元数据时跳过同名旧时间线，始终写入本次的新时间线。再次剪辑时坐标指向本次的直接输入。
- `assets` 省略或为空时不复制附件。最多 128 条选择规则，按 `name` 及可选 `media_type` 精确匹配，同一源记录不能由多条规则匹配。`required` 默认为 `false`，开启后会为每个合并段分别检查。

| `policy` | 保留内容 | `required: true` 的判据 |
| --- | --- | --- |
| `during` | 本段内的所有匹配版本 | 本段内至少一份 |
| `latest` | 本段内的所有匹配版本。如果起点没有匹配记录，再带入起点前最近的一份，时间相同时取文件位置最后的一份 | 段起点已有版本，或有符合时效要求的历史版本。仅在段中途出现的记录无法满足要求 |

`max_age` 仅适用于 `latest`，限制历史版本距离段起点的原始时间差，等于上限时仍可用。多个段复用同一源记录时只写一次。保留原时钟时，带入的附件可能落在窗口之外。设置 `max_gap_ns` 后，新带入的附件记在首次使用它的段起点。可保存 `plan` 的 `assets` 结果以追溯原偏移和附件时间，时间线本身只记录事件窗口与时钟策略。

## 从两个 JSON 主题自动发现事件

将以下内容保存为 `triggers.json`。样例读取消息 JSON 中的 `sequence` 字段。每个主题每两秒才有一个样本，需把允许的最大样本间隔从默认的 1 秒改为 2 秒。`enter` 和 `leave` 的值是字符串，字符串内容为 JSON 过滤条件。

```json
{
  "rules": [
    {
      "topic": "/imu",
      "enter": "{\"path\":\"/sequence\",\"op\":\">=\",\"value\":20}",
      "leave": "{\"path\":\"/sequence\",\"op\":\">=\",\"value\":26}",
      "max_gap": "2000000000"
    },
    {
      "topic": "/camera",
      "enter": "{\"path\":\"/sequence\",\"op\":\">=\",\"value\":20}",
      "leave": "{\"path\":\"/sequence\",\"op\":\">=\",\"value\":26}",
      "max_gap": "2000000000"
    }
  ],
  "minimum_topics": "2",
  "before": "1000000000",
  "after": "1000000000"
}
```

```powershell
$hits = node $reel discover $src triggers.json | ConvertFrom-Json
$hits.coincidences
$hits.windows
```

本例读到 100 条消息，两个主题同时满足条件的时间为 22–27 秒。前后各扩展 1 秒后，`windows` 给出 21–28 秒。将该数组替换到配方的 `windows` 字段即可复用前面的流程。整个发现结果还包含统计信息，不能直接作为配方。没有命中时返回空数组，此时应停止导出或调整规则。

- `rules` 要求 1 至 128 个互异主题，每个主题在输入中须能唯一定位到一个 channel。`minimum_topics` 默认为 `"1"`。同一主题的重叠事件只计一票，同一时刻的所有变化一起处理。`peak_topics` 是同时命中的峰值，`contributors` 是整段参与过的主题集合。
- 每条规则在满足 `enter` 且不满足 `leave` 后开始计时。持续达到 `duration` 的样本才确认，结束样本也计入闭区间。省略 `leave` 时按 `enter` 不成立结束。`cooldown` 控制结束后允许下一次触发的等待时间，`duration` 和 `cooldown` 均默认 0。`max_gap` 必须大于 0，超出时在上一个样本处标记未闭合。读到末尾仍未结束的事件同样计入 `incomplete`，默认 `closed_only: true` 排除它们。
- 全局 `start` 和 `end` 限定检测闭区间，不预读区间前的传感器历史。`minimum_span` 检查共同命中的终点减起点，默认 0。达标后再应用 `before`、`after`，并限制在检测区间内。`max_events` 默认 4,096，上限 65,536，统计过滤前各主题已确认事件的总数。最终最多输出 4,096 个窗口。
- CLI 检测要求所选消息载荷可解析为 JSON。对二进制传感器数据，可由宿主解码后按规则顺序提供各主题的 `EventSpan` 数组，调用 `combine_reel_events`。直接按指定窗口剪辑可保留任意消息载荷。

## 资源预算和失败处理

`limits` 可按字段覆盖默认值。各项限制按相应数据的编码字节、记录数或载荷大小计算。进程内存还包括解析对象、解压缓冲和缓存。

| 字段 | 默认值 | 用途 |
| --- | --- | --- |
| `messages`、`message_bytes` | 10,000,000 条、100 GiB | 所有选中消息的总数和数据载荷 |
| `asset_records`、`asset_bytes` | 65,536 条、100 GiB | 输入中匹配选择器的候选数量和最终复制的附件载荷 |
| `index_bytes`、`declaration_bytes` | 32 MiB、8 MiB | 无索引输入的临时位置表、声明及输入摘要相关预算 |
| `auxiliary_bytes`、`pending_bytes` | 8 MiB、64 MiB | 元数据与候选附件描述的预算、查询流待处理载荷预算 |
| `chunk_bytes`、`summary_bytes` | 256 KiB、8 MiB | 输出块和摘要预算。单条消息的载荷加 31 字节须能放入一个块 |
| `compression` | `none` | 也可选 `lz4` 或 `zstd` |

CLI 的 `discover` 和剪辑流程均使用 3,000 万条输入记录的预算，块内记录也会计入。`preview` 和 `write` 都检查单条消息是否装得进输出块。CLI 单独回查时不读取原配方，`timeline`、`forward`、`reverse` 和 `ranges` 固定采用默认的 8 MiB 声明与摘要读取预算。若剪辑时调高了 `summary_bytes` 且实际摘要超过 8 MiB，可在 MoonBit 中使用 `read_reel_timeline(source, declaration_bytes=32 * 1024 * 1024)` 等显式预算重新读取。

`plan` 和回查均可能扫描完整数据区，处理大文件会多次读取。附件载荷按至多 64 KiB 的窗口传输，普通消息、声明、摘要和压缩块有独立限制。CLI 的 `preview` 会验证所选附件，库调用 `plan.preview(verify_assets=true)` 可启用相同行为。最终编码、摘要生成和输出复读仍需执行 `write` 与 `verify`。CRC 字段为零表示未提供对应校验，不能计为已经校验成功。

`write` 先写同目录的临时文件，检查源文件身份并复读验证，成功后使用硬链接创建目标路径，拒绝覆盖现有文件。目标目录须支持硬链接。命令出错时向标准错误输出原因并返回 2。如果提示 `output published`，说明目标已创建，临时文件清理失败，应先检查目标。使用库接口时，请为 `plan_reel` 提供能反映源变更的 `revision`，向空的私有 `WriteSink` 调用 `write`，随后用 `verify` 检查结果，失败或取消后丢弃未完成的输出。

`verify` 根据原件和配方重新计算选择，核对 profile、声明、按时间读取的消息序列、元数据及附件。附件检查覆盖索引、描述字段与逐窗口原始字节。允许压缩布局变化，验证结果不能用于证明文件逐字节相同。请保存原录制和配方供后续核验。

## 独立复验

```sh
python -m pip install mcap==1.3.0 lz4==4.4.5 zstandard==0.25.0
moon test reel_wbtest.mbt --target js --deny-warn
moon test reel_wbtest.mbt --target wasm --deny-warn
python tools/reel_interop.py
```

[互操作脚本](../tools/reel_interop.py) 使用 Python MCAP 分别生成带索引的 Zstd 和无摘要平铺录制，选取超过 JavaScript 安全整数范围的时间戳，以及一份 17 MiB 加 17 字节的附件。两种输入均应输出 9 条消息、2 个附件，共 17,825,811 字节附件载荷，分 274 个窗口对比。脚本另行验证重复时间戳、同一时刻的标定版本、时间双向回查、多主题事件发现、损坏数据、无效配方和已有目标。详见运行后生成的 `_interop/reel/report.json`。合成样例中的文件读写观测只适用于这些输入。

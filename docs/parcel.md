# 大附件分片传输与重组

事故片段与标定附件可能走不同的链路。车辆通过移动网络先上传关键区间，维修站稍后用离线介质补齐缺块。接收端可以预览已覆盖的区间、只请求缺失片段，最终恢复原始附件或生成一份仅含该附件的 MCAP。已有的 `AttachmentCopy` 可以从连续前缀恢复，适合单路顺序导出。分片接口另外记录任意位置的覆盖状态，适合多次断连和乱序到达。

## 快速复验

在仓库根目录运行以下命令。Python 只参与独立生成与复读，库路径支持 JS 和 Wasm，文件命令使用 Node.js 22.3 以上。

```sh
python -m pip install mcap==1.3.0 lz4==4.4.5 zstandard==0.25.0
moon test parcel_test.mbt --target js --deny-warn
moon test parcel_test.mbt --target wasm --deny-warn
python tools/parcel_interop.py
```

[独立脚本](../tools/parcel_interop.py) 写出带索引的 Zstd 录制和无摘要的平铺录制，各含一份 17 MiB 加 123 字节的确定性标定附件。测试先拆成 273 块，传来三份顺序打乱且有两块重叠的分片包。缺少的块号为 90 至 149 和 270 至 272，只需重传 4,063,355 字节载荷。最后通过 Python MCAP 检查附件原始字节、两个时间、名称、媒体类型、索引位置与长度，再单独验算附件 CRC。传错源标识、损坏包尾或载荷、缺片以及目标已存在都要失败。执行结果写入 `_interop/parcel/report.json`。

## 用文件交换分片

先构建命令，随后从 `attachment-list` 的输出中选取目标记录的 `offset`。该值为 MCAP 记录起点，和后续 `preview` 的附件内偏移不同。

```sh
moon build cmd/mcap --target js --release --deny-warn
moon build cmd/parcel --target js --release --deny-warn
node _build/js/release/build/cmd/mcap/mcap.js attachment-list input.mcap
```

下面示例采用 POSIX shell。假设所选附件有 273 块，设置 `OFFSET` 为上一步实际取得的十进制记录偏移，`SOURCE` 为应用分配的不可变录制版本。每次输出都需新路径。发送侧运行以下命令。

```sh
P=_build/js/release/build/cmd/parcel/parcel.js
SOURCE=capture-2026-12-v1
node "$P" index input.mcap "$OFFSET" "$SOURCE" 65536 manifest.bin
node "$P" inspect manifest.bin
node "$P" split input.mcap "$SOURCE" manifest.bin 0 65 left.partbin
node "$P" split input.mcap "$SOURCE" manifest.bin 63 27 right.partbin
node "$P" split input.mcap "$SOURCE" manifest.bin 150 120 tail.partbin
```

把清单和分片包交给接收端。接收端无需原始 MCAP。以下四条命令分别检查进度、预览已覆盖字节、预览未覆盖字节、生成缺块请求。各进程都直接从包内偏移读取数据。`preview` 在未覆盖时返回 `data_hex=null` 与缺块数量。

```sh
P=_build/js/release/build/cmd/parcel/parcel.js
node "$P" status manifest.bin right.partbin tail.partbin left.partbin
node "$P" preview manifest.bin 65533 10 right.partbin tail.partbin left.partbin
node "$P" preview manifest.bin 5963776 5 right.partbin tail.partbin left.partbin
node "$P" request manifest.bin 0 256 gaps.bin right.partbin tail.partbin left.partbin
```

`request` 的两个整数分别是扫描起始块号和本页最多请求的块数。若响应中的 `next` 非空，可从该块号生成下一页。网络丢包后可从零重新扫描。把 `gaps.bin` 传回发送侧，依据同一源版本生成回复。

```sh
node "$P" serve input.mcap "$SOURCE" manifest.bin gaps.bin retry.partbin
```

接收端把回复与现有分片放在一起即可恢复。下例分别输出二进制附件和独立的 MCAP 文件。`repack` 保留附件元数据并重新构建索引，不复制原录制的消息、频道和其他附件。需要同时保留观测消息时，在业务自己的 `StreamWriter` 上使用 `append_to`，或先运行[流式裁剪](december-clipping.md)。

```sh
node "$P" extract manifest.bin calibrated.bin retry.partbin right.partbin tail.partbin left.partbin
node "$P" repack manifest.bin recovered.mcap retry.partbin right.partbin tail.partbin left.partbin
```

## 在应用里恢复传输

在包中导入 `"DWS-ai-nb/moonmcap" @mcap`。应用负责安全传输和独占、可随机访问的暂存设备。`read_at` 必须按偏移返回恰好指定字节，`write_at` 完整写入或抛出错误，`flush` 将先前写入持久化。偏移从载荷首字节算起。`store.identity` 必须唯一标识暂存文件这一代，不能复用被替换文件的名称。

1. 用 `attachment.parcel_sender(source_id, block_bytes=65536)` 扫描稳定的录制。若需分时处理，调用 `start_parcel_index` 后重复 `step(max_blocks=16)`，报告 `ready` 才能取 `sender()`。发送 `sender.manifest().encode()`。重启后可以用 `manifest.bind(attachment, source_id)` 复用清单，发送每块前仍核对摘要。
2. 用 `decode_parcel_manifest` 读取清单，传入接收端允许的 `max_blocks` 与 `max_payload`。用 `new_parcel_store` 接入暂存设备并创建 `manifest.receiver(store)`。每块通过 `sender.packet(i)` 和 `receiver.accept(packet)` 传递。重复包先复读原位置，内容一致时不重复写。只有写后复读正常才确认该块。
3. 将 `receiver.checkpoint()` 原子保存。恢复时 `manifest.resume_receiver(store, saved)` 逐块复读已确认数据。严格模式遇到摘要错误会失败，`repair=true` 只撤销受损块。暂存 I/O 错误仍会向上传递。预分配载荷文件可用 `scrub(discover=true)` 分页找回上一次保存后已经写入的完整块。
4. 通过 `missing` 生成有界缺块列表。相邻缺块合并为一个区间，请求按块号、区间数和实际载荷字节限制。`sender.dispatch` 可以在回调返回 `false` 时暂停，随后将同一请求和 `next_ordinal` 交回。需要优先恢复指定窗口时，先查 `window`，再用其块边界限制 `missing`。
5. 链路可额外传输 `sender.parity(first, count)`。每个连续的 2 至 64 块组只生成一块等宽异或冗余。`receiver.repair` 能恢复一个缺失或损坏的块，包括短尾块。缺失两块以上时返回仍未取得的数量，需要先补发数据。所有已到达时会核对整组冗余。
6. `progress().complete` 表示块已齐。`finish()` 才会刷新暂存、按原序重读全部载荷、逐块校验、复算整体 XXH64 与 MCAP 头加数据的 CRC32。源记录没有提供校验时，`crc_verified` 为 `false`，清单仍保留首次扫描计算的值。可将返回回执编码交给 `manifest.read_receipt` 配合暂存标识复核。

## 边界与部署约束

- 分片、请求、清单和检查点使用 MoonMCAP 自定义的第 1 版小端格式。分片包使用 `MCPBND02`，整包 CRC 按顺序覆盖包头和各帧的头与载荷，排除每段单独存储的 CRC 字段。早期开发版 `MCPBND01` 需从源重新导出。标准 MCAP 文件只出现在输入和重新封装的输出。CRC32 和 XXH64 检测意外损坏，不能认证发送者身份。应通过可信渠道分发清单及版本标识。
- 单块载荷为 1 到 65,536 字节，最多 1,048,576 块。选择 64 KiB 时单附件最大 64 GiB。清单上限为 12 MiB，保存每块 8 字节摘要以及源和记录信息。索引、验收、恢复和重新导出会多次读取数据。64 KiB 指单次载荷窗口，元数据、传输帧、摘要表和其他内存占用另计。
- 每份磁盘分片包默认最多 4,096 块、256 MiB 载荷。CLI 同时最多打开 256 个分片源。每次导入先检查整个分片包，确认无误后才更新映射。多份包可交叠，包内块号必须严格递增。读取依赖原始分片包保持可定位且内容稳定。
- 调用方负责隔离并保存暂存文件、原子替换检查点、处理失败输出和取消操作。文件命令使用独占发布。公共接口发生异常后不得发布已有部分输出，重新校验暂存所列块再决定是否复用。单测模拟取消、短读、错误写入与刷盘故障，未模拟物理掉电。

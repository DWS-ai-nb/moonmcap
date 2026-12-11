# MoonMCAP 十二月复核说明

**这次要验证的是一份完整、可读的裁剪结果。** 输入包含一个 17 MiB 的标定包，时间窗只命中一条传感器消息。保留附件后，使用独立读者取出载荷，核对全部字节、原始时间或指定偏移，以及重建索引所指向的记录。

| 复核项目 | 结果与证据 |
| --- | --- |
| 有索引和无索引输入 | Python MCAP 生成 Zstd 带索引、平铺无摘要两种录制。三个入口各通过两种布局，合计六个成功输出。[逐例读写数据](evidence/large-clip-december.json) |
| 损坏检测 | 将附件末字节翻转后重算数据区 CRC，单独保留错误的附件 CRC。六个输入均以状态码 2 退出，未发布目标文件，临时目录无残留。 |
| 大附件资源边界 | 附件共 17,825,792 字节。对本组小消息夹具的 Node 文件描述符观测中，单次读写最大各 65,536 字节。`stream-transform` 使用 1 MiB 临时排序预算完成。 |
| 依赖方 | 候选模块 `DWS-ai-nb/moonmcap@0.18.0` 与上游分开。实际 ZIP 的独立消费者在 JS、Wasm 上执行 17 MiB 裁剪及逐块比对。线上安装须另查 [发行核验](distribution.md)。 |

## 从查询到交付

| 使用者的问题 | 可复验的行为 | 独立验证命令 |
| --- | --- | --- |
| 录制没有可用摘要，能否定位多个设备的同一时刻？ | [回放目录](seekmap.md)保存原始消息位置，按时钟映射合并正逆向页，验证 100,001 条消息的尾部查找。 | `python tools/seekmap_interop.py` |
| 多个传感器同时触发时，能否导出一次并找回原时间？ | [多事件裁剪](reel.md)计算交集、合并相交时间窗，按时段选择标定版本。独立重开两种布局的输出，核对 9 条消息、两个附件、时间映射和索引。 | `python tools/reel_interop.py` |
| 中断后能否只补齐丢失的标定数据？ | [附件分片](parcel.md)验证检查点和落盘内容，重发所缺块，重组后逐字节核对，复查新 MCAP 的 CRC 和索引。 | `python tools/parcel_interop.py` |

三组测试均使用程序生成的录制。回放目录、分片与检查点是库自用的辅助格式，最终供其他读者读取的文件仍为 MCAP。

## 复现步骤

在仓库根目录运行，使用 Python 3.12 或 3.13、Node.js 22.3 及以上和项目支持的 MoonBit 工具链。正式 CI 在依赖安装后执行相同脚本。

```sh
python -m pip install mcap==1.3.0 lz4==4.4.5 zstandard==0.25.0
moon test --target js --deny-warn
moon test --target wasm --deny-warn
python tools/large_clip_interop.py
python tools/verify_clip_install.py
```

[互操作脚本](../tools/large_clip_interop.py) 先构建 CLI，生成确定性载荷并计算独立摘要。读回时核对消息话题、序号、内容、发布时间、记录时间、附件名称与类型、元数据和附件索引偏移及长度。针对 Python 读者默认未核对的校验字段，另用 zlib 验算附件和摘要 CRC。原输入也是测试结束前的核对对象。

载荷的 SHA-256 为 `974bc06af36c4743d97e1b0e2efcade8f7ef330ee260ea3d6aea0b963e0775ab`。逐项结果写入 `_interop/large-clip/report.json`。安装脚本在空白临时目录中用候选 ZIP 建立离线索引和缓存，执行 moon add，逐文件比对安装内容。在 JS、Wasm 上各核对 272 个窗口，并实际调用流式裁剪、分片恢复、跨录制回放与多事件裁剪接口。结果写入 `_interop/clip-install/archive.json`。线上复验需要单独运行 `python tools/verify_clip_install.py --registry`。

在干净的 Git 检出目录执行 `python tools/verify.py --profile clipping` 可一次完成专项复测。结果见 `_interop/verification/latest.json`。除上述用例外，还包括下列独立检查。

- [附件边界](../tools/clip_boundaries.py) 覆盖 17 MiB 加 37 字节的非周期载荷、同名空附件、可选 CRC、超出 JS 安全整数的时间及已有目标保护。
- [附件时间](../tools/clip_clock_interop.py) 比较向前与向后对齐、未知创建时间、已知时间下溢、域外校准和重建索引。运行 `python tools/clip_clock_interop.py` 获取逐例结果。
- [声明与顺序](../tools/clip_order_interop.py) 核对无摘要输入的声明顺序和同一时间戳下超过 64 MiB 的消息组，分别执行正序与逆序裁剪。
- [事件参数](../tools/incident_clip_contracts.py) 校验 100,001 条消息、跨块上下文、较大单帧、批次恢复和参数冲突。只写 copy_auxiliary=true 时会自动使用流式路径，显式关闭流式处理则会拒绝该组合。
- [时间对齐](../tools/clip_clock_interop.py) 分别检查未知创建时间、非零时间下溢、上溢、过滤与分段校准。[MCAP 规范](https://mcap.dev/spec#attachment-op0x09) 要求未知创建时间写为零。
- [完整性检查](../tools/clip_integrity.py) 使用 17 MiB 加 1 字节的附件，逐项改变长度、数据、索引和校验字段。外层 CRC 正确但内层错误的文件也要拒绝。
- [事件预检](../tools/incident_preflight.py) 和 [Wasm 文件输出](../tools/wasm_attachment_contracts.mjs) 验证失败时不误写文件，已完成的目标可重新读取。
- [分发检查](distribution-provenance.md) 直接读取候选 ZIP。安装测试复用同一份经审核的归档，离线安装及公开安装各有独立记录。

## 使用方式

下例假定 `input.mcap` 包含 `/events` 话题，输出文件尚不存在，`scratch` 是已有的可写目录。时间为含两端的纳秒区间。

```sh
moon build --target js
node _build/js/debug/build/cmd/mcap/mcap.js slice input.mcap --topic /events --start 20 --end 20 --output selected.mcap
node _build/js/debug/build/cmd/mcap/mcap.js stream-transform input.mcap --topic /events --start 20 --end 20 --attachment-name calibration.bin --align-start 1000 --temp-dir scratch --spool-bytes 1048576 --output aligned.mcap
node _build/js/debug/build/cmd/incident/incident.js clip input.mcap config.json context.mcap
```

`config.json` 内容如下。

```json
{"start":"20","end":"20","topics":["/events"],"stream":true,"copy_auxiliary":true}
```

- **常规裁剪**　`stream_slice` 仅按查询条件筛选消息，保留全部附件与元数据。CLI 的 `slice` 保持原 JSON 摘要和独占发布语义。输出通道只保留被选消息使用的声明。
- **筛选及对齐**　`stream_transform` 在附加筛选条件上使用原始附件头。示例将消息从 20 对齐到 1000，附件记录时间从 12 变为 992，创建时间从 11 变为 991，重新计算校验字段。附件创建时间为 0 时按未提供处理，重建索引同步保留 0。其他时间字段发生溢出或下溢时拒绝输出。
- **事件复现**　`open_clip_source` 先校验输入。缺少块索引时，保存声明、时间、频道和消息的物理位置，按时间及原顺序建立查询入口。将其交给 `stream_context_clip`，按需通过 `copy_clip_auxiliary` 携带原始附件。CLI 默认不复制辅助记录，须显式开启。

## 与十一月版本使用同一输入对照

在包含两版提交历史的 Git 检出目录，使用 Python 3.12+ 和能编译旧版依赖的工具链（本地用 moonc 0.10.17+093cb8f9c），运行 `python tools/compare_clip_baseline.py`。脚本分别导出 486a764 和 HEAD，编译后读取同一份无摘要录制。基线的三个命令都应报记录超限并返回 2。当前版本应全部返回 0，核对全部载荷、两种时间、索引偏移和 CRC。完整提交号及输入指纹见 `_interop/clip-baseline/report.json`。浅克隆、源码 ZIP 和缺少旧工具链的环境可单独运行上面的专项测试。

## 贡献边界

[上游 0.17.5](https://github.com/LilaLola67/moonmcap/tree/e99a19f101092c982189d85d9536cf47eb5587c4) 提供容器、压缩、索引、查询和变换框架，保留 [MIT 许可](../LICENSE) 及 [第三方说明](../third_party/README.md)。[十一月基线 486a764](https://github.com/DWS-ai-nb/moonmcap/commit/486a764a691304e03cd2653f3739d069f89d78d3) 已支持附件引用、独立导出和无索引选择性查询。单独提取附件成功无法证明裁剪结果仍包含完整附件。

十二月修改了常规裁剪的整文件读取、流式变换的末次整件扫描，以及事件裁剪的预检和无索引回退。归一化阶段记录附件引用与前置元数据数量，用于恢复交错次序。读取阶段检查输入校验字段，包括未选中的载荷。输出时从同一稳定数据源重新分段读取选中附件，按实际新位置重建附件索引。公开接口和使用示例统一使用维护分支坐标。

## 限制与失败语义

输入须可重复定位，执行期间不可变。此实现分多遍读取，64 KiB 指附件载荷的传输窗口。常规消息、摘要、声明、解压块及临时排序文件各有独立预算。无索引事件裁剪默认给消息位置表及声明 32 MiB 编码预算，超过时会明确失败。输入校验字段为零时，不能据此证明输入完整。测试使用合成录制，未声称真实设备部署或总内存上限。

内存 API `read_log`、`slice_log` 及整件 `transform` 命令仍保留原有资源限制。直接使用库时，输出端若发生写入失败、取消或后续校验失败，调用者必须放弃该输出。CLI 通过临时文件完成写入并在成功后发布，拒绝覆盖已有目标。

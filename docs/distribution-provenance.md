# 发行材料来源与复核

## 贡献范围

[上游 MoonMCAP 0.17.5](https://github.com/LilaLola67/moonmcap/tree/e99a19f101092c982189d85d9536cf47eb5587c4) 保留了 [LilaLola67 的 MIT 版权声明](../LICENSE)。维护分支由 DWS-ai-nb 交付，模块坐标为 `DWS-ai-nb/moonmcap`。版本和依赖以 [moon.mod](../moon.mod) 为准。

本地浅克隆可核实从 `e99a19f` 到 [十一月基线 486a764](https://github.com/DWS-ai-nb/moonmcap/commit/486a764a691304e03cd2653f3739d069f89d78d3) 的 15 次提交。十二月从该基线另算，`a0e222c` 增加分段裁剪和消息位置表，`bbeb515` 接通命令行，`169ab26` 增加独立裁剪测试，`7fc8744` 调整发行坐标和下游核验。上述 19 次提交在本地均以 DWS-ai-nb 为作者及提交者。此统计只覆盖这两个固定区间，后续修订另见提交历史。它不证明更早的完整作者排名、线上发布状态或当月参赛资格。

## 随包内容

| 材料 | 来源与复核边界 |
| --- | --- |
| `internal/` 内的 20 个运行时实现 | [bikallem/compress 0.3.4](https://github.com/bikallem/compress) 提供 LZ4、校验及 Zstd 共 17 个文件，[bikallem/blit 0.2.2](https://github.com/bikallem/blit) 提供 3 个。按 [通用来源表](../third_party/runtime-sources.json) 及 [Zstd 来源表](../third_party/zstd-source.json) 逐项核对文件头、修改说明和 [Apache-2.0 文本](../third_party/Apache-2.0.txt)。这些实现来自上游，不计入本月原创实现。 |
| 异步运行时 | `moonbitlang/async@0.22.5` 通过包管理器解析，未把运行时源码打入库。核对本地缓存发行包与索引 SHA-256 一致，包内 LICENSE 与本库的 Apache-2.0 文本逐字节一致，未发现该依赖随包附有单独 NOTICE。 |
| 生成的 MoonBit 测试 | [合成 MCAP](../tools/interop.py)、[压缩帧](../tools/compression_fixtures.py)、[CDR](../tools/cdr_workflows.py)、[自定义 Protobuf](../tools/protobuf_workflows.py) 及 [ProtoJSON](../tools/protojson_workflows.py) 对应根目录五个 `*_fixture_test.mbt`。Google 的 7 个标准类型描述符和 ROS 2 Humble 嵌套消息定义另见 [测试数据署名](../third_party/README.md) 与 [Google 许可](../third_party/Protobuf-LICENSE.txt)。 |
| 录制与兼容性文件 | [样本清单](../examples/manifest.json) 记录 10 个合成输入与预期输出。[0.17.1 清单](../tests/fixtures/v0.17.1/manifest.json) 记录 13 个录制、索引与持久化文件。复核归档中各文件长度与 SHA-256。16 份 MCAP 中，`truncated-zstd.mcap` 是故意截断的恢复样本。 |
| 公开语料与展示材料 | [语料清单](../examples/validation/public-corpus.json) 记录 SO-101、驾驶记录原件及转换件的来源和指纹。归档内没有与这些指纹相同的文件。[预览](../examples/so101/preview.html) 只展示结果与链接。用户另行取得的原始数据遵循来源方条款。 |
| 生成接口、脚本与历史报告 | `*.mbti` 由 `moon info` 生成。[历史接口快照](../tests/fixtures/public-api-0.17.3.json) 来自上游 0.17.3，保留来源提交与归档指纹。`examples/` 和 `tests/` 在 `e99a19f..HEAD` 间无改动。脚本与旧验证报告从上游继承的部分保留 MIT 声明。新脚本的具体改动可用下方 Git 命令逐项检查。 |

## 离线复核

依赖已就绪时，在仓库根目录执行以下命令。第一项包审计会用当前 Git 索引核对新生成的归档，故用于交付的变更应已纳入索引。

```sh
git log --format="%h %an %cn %s" 486a764..HEAD
git diff --name-status e99a19f..HEAD -- tools examples tests third_party
python tools/package_audit.py
python third_party/verify_distribution.py
```

[归档核验工具](../third_party/verify_distribution.py) 也可直接接收 ZIP 路径，输出被查归档的 SHA-256。核验范围包括三个许可文本、来源表覆盖、两组嵌入式定义、样本摘要和已知公开录制的排除情况。定义或许可变化时须重新核对来源，不能直接接受新摘要。

## 上游原件与 NOTICE

2026 年 12 月 11 日，从 Mooncakes 的固定版本页面核对归档摘要，再对原包中的源文件逐个计算 SHA-256。两个原包的 `moon.mod.json` 和 README 均标明 Apache-2.0。原包均未附单独的 NOTICE、LICENSE 或 COPYING 文件。本项目保留完整 Apache-2.0 许可文本、来源与适配说明。该判断只覆盖下表固定版本的分发包。

| 版本元数据及原包 | 原包 SHA-256 | 来源清单核对 |
| --- | --- | --- |
| [bikallem/compress 0.3.4](https://mooncakes.io/api/v0/modules/bikallem/compress@0.3.4) · [ZIP](https://download.mooncakes.io/user/bikallem%2Fcompress%2F0.3.4.zip) | `5ff3d353ec33356c22f889c737105c9f4a654067d49bdd52d1866768712bce00` | 17/17 |
| [bikallem/blit 0.2.2](https://mooncakes.io/api/v0/modules/bikallem/blit@0.2.2) · [ZIP](https://download.mooncakes.io/user/bikallem%2Fblit%2F0.2.2.zip) | `0d00cfab8650733b911e69dd5f4ec8e6e6f297470ae9a3ff2903653989b7eeb3` | 3/3 |

重算时将上述原包分别保存为 `_interop/provenance-review/compress-0.3.4.zip` 和 `_interop/provenance-review/blit-0.2.2.zip`，执行以下命令。原包不随 MoonMCAP 分发，未指定目录时脚本只核对本库的交付内容，并将 `upstream_archives_reverified` 标记为 `false`。

```sh
python third_party/verify_distribution.py --upstream-dir _interop/provenance-review
```

**核验限制**　将 [protobuf 6.33.0 的 Windows 发行包](https://pypi.org/pypi/protobuf/6.33.0/json) 与 PyPI 的 SHA-256 核对后，逐字节比对了七个标准描述符和包内 LICENSE，均与本项目一致。ROS 2 定义与合成消息使用 rosbags 0.11.0 重新生成并核对。指纹比对只能识别已知原件，不涵盖所有可能的派生数据。

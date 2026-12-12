# 发行包与复现

当前维护分支使用独立坐标 `DWS-ai-nb/moonmcap@0.18.1`，保留 [上游](https://github.com/LilaLola67/moonmcap) MIT 与第三方许可。十一月历史交付仍见 [原始说明](acceptance-november.md)。以下两种结果分别记录。缺少线上报告时，不能从本地结果推断 Mooncakes 发布成功。

## 本地压缩包

```sh
moon check --target js --deny-warn
moon check --target wasm --deny-warn
python tools/package_audit.py
python third_party/verify_distribution.py
python tools/verify_clip_install.py --audited
python tools/install_smoke.py --audited
python tools/clip_install_contracts.py
```

第一项脚本核对归档成员与 Git 索引，排除未跟踪的文件、登录信息、私人材料和构建缓存。第二项检查 ZIP 中的[许可、改写源文件和测试夹具](distribution-provenance.md)。第三项再次核对同一 ZIP 的 SHA-256，在独立临时 MOON_HOME 中用它和已校验的 async 依赖构造离线索引及缓存。新项目没有 moon.work，执行 moon add --no-update 后逐文件核对安装结果，核对 41 个公开接口，编译运行裁剪、回放、断点恢复及事件合并四组消费代码，在两个目标上逐块读回 17 MiB 载荷。离线结果写入 `_interop/clip-install/archive.json`。第四项另外编译使用方的 JS 宿主和独立 worker，离线报告是 `_interop/installed/archive.json`。

最后一项只修改临时副本，分别验证两个使用方会拒绝错误版本、依赖缺失、ZIP 摘要失配和上级工作区覆盖，并确认失败后不会留下旧的通过报告。

## Mooncakes 独立安装

只有 `moon whoami` 对应发布者 `DWS-ai-nb` 时才发布此坐标。公开版本可用后运行以下只读核验。

```sh
python tools/verify_clip_install.py --registry
python tools/install_smoke.py --version 0.18.1
```

第一条命令从空的临时 MOON_HOME 开始，核对公开版本状态和归档 SHA-256，在无 `moon.work` 的新目录声明精确版本，刷新注册表、解析依赖、核对实际安装的模块名和版本，再运行同一组 JS / Wasm 测试。结果单独写入 `_interop/clip-install/registry.json`。第二条覆盖宿主适配器等既有能力。若依赖缺失、版本偏移、编译失败或数据不一致，验证会失败。命令均不上传包。

## 对照公开包、提交与测试记录

在干净检出目录运行 `python tools/verify.py --profile release --version 0.18.1 --commit FULL_SHA`，将 `FULL_SHA` 换成该版本的完整提交号。核验会下载公开归档，逐文件核对 Git 内容和许可，检查源码测试、两个独立使用方和在线文档。查看 `_interop/release/report.json` 可以找到测试链接、触发方式、分支和执行者。

只接受本仓库同一提交的 `.github/workflows/ci.yml`。优先检查最新的推送测试。如果该提交没有推送测试记录，才检查仓库所有者在 `main` 手动触发的最新一次测试。两条路径都要求八项必需任务成功，包括两种工具链、JS 和 Wasm，以及 Linux、Windows、macOS 的宿主验证。测试仍在运行、失败或记录不完整时，核验会停止。

## GitHub Release

发行按确切提交执行：先通过源码 CI（包含 macOS ARM64），发布 Mooncakes 并通过只读发行包核验，再创建指向该提交的 annotated tag `vVERSION`。GitHub Release 说明记录版本、完整提交、兼容变化、安装方式、边界及 CI 链接。先上传草稿资产并校验，再公开发布。

资产为与 Mooncakes SHA-256 一致的实际 ZIP、`SHA256SUMS`、去除本地路径的 `quality-evidence.json` 和仅含元数据的 `so101-preview.html`。不附带公开录制原件、私人文档、凭据或聊天内容。GitHub 自动生成的 Source code 压缩包与 Mooncakes 发行 ZIP 不同，二者不要求字节相同。

发布后任何人可只读复核固定标签、提交、四项资产及 registry 归档的一致性：

```sh
python tools/github_release_verify.py --version VERSION --commit FULL_SHA
```

验证检查当前公开状态，不宣称未来资产不可修改；测试详情以固定提交的 CI 证据为准。[GitHub Release 列表](https://github.com/DWS-ai-nb/moonmcap/releases)提供实际发布入口。

只读 `verify-published-release` 工作流支持 `github_release=true`；在 GitHub Release 公开后启用，除发行包核验外还执行上述标签和资产检查，并保存报告。发布前保持该选项关闭。

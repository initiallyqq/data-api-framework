# 工程检查

本地与 GitHub Actions 共用仓库根目录的 Bash 入口。Windows 使用 Git Bash。要求 Go 1.25，检查时关闭工作区模式，无需其他仓库和生产凭据。

| 命令 | 验证内容 |
| --- | --- |
| `bash tools/ci/check.sh fast` | 脚本语法、gofmt、vet、构建、包清单和依赖方向 |
| `bash tools/ci/check.sh modules` | 禁止跟踪工作区文件和模块替换，执行 tidy -diff 与 verify |
| `bash tools/ci/check.sh lint` | golangci-lint v2.15.0，配置见 [.golangci.yml](../.golangci.yml) |
| `bash tools/ci/check.sh scenarios` | Linux 执行完整测试、核对必跑终态、检查覆盖率证据与文件摘要 |

前三项无需数据库。最后一项需要独立的 DolphinDB v2.00.12.11，通过 `DATA_API_E2E_DOLPHINDB_ADDRESS` 提供，涉及临时建库、写入与清理。测试地址必须指向可丢弃的实例。

## 阻断项

- [包清单](../.config/checks/packages.json)列出每个包含非测试 Go 源文件的包及其允许的模块内直接依赖。增加包或依赖时同批评审清单。模块内业务库不可依赖测试工具。
- [必跑清单](../.config/checks/scenarios.txt)按完整包名和顶层用例名核对，包含检查器自身回归。必跑项必须执行一次、通过且所属包成功结束。重复、跳过（含子场景）、缺失、缓存命中、事件流损坏、任何包失败均阻断。日志只提取测试标识和源码位置。不要上传原始 JSON 测试流。
- 测试使用 `-count=1 -covermode=atomic -coverpkg=./...`。跨包命中的同一源文件区间只计一次。分母为 Go 原生语句数，含测试辅助库和检查器。包内有可执行函数体却缺少计数器时失败。无语句的声明包显示 N/A。
- 成功报告包含 scenarios.txt、coverage.out、coverage.txt、coverage-functions.txt 和 test.sha256。用 `sha256sum -c build/quality/test.sha256` 检查完整性。新一轮先清空旧结果。GitHub Actions 按提交和运行尝试保存 7 天。

## 观察项

暂不设覆盖率百分比硬阈值。收集真实 Linux CI 基线后再评审。以 coverage.txt 的计数器并集为准。coverage-functions.txt 是 `go tool cover -func` 的函数视图，可能遗漏包级初始化中的匿名函数，例如北京时间解析布局的初始化，因此两个汇总值可能有细微差异。

分区大小、首轮初始化时间、内存峰值、SQLite 文件增长和备份核验耗时需要结合实际业务数据测量。

发布前核对拟发布提交的 test、modules 和 lint 全部通过，复查分区恢复、全量模式兼容及 HTTP/MCP 契约。发布和消费仓升级分开进行。

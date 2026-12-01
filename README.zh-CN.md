<p align="center"><img src="assets/logo.png" alt="Agent Harbor" width="640"></p>

# Agent Harbor · 智能体港湾

[English](README.md) · [配置参考](CONFIG.md) · [架构](ARCHITECTURE.md)

面向个人与小团队 AI Agent 的轻量、高可靠网关，前身为 Free Agent Gateway。使用 Rust 和内嵌 SQLite，无需 Docker、Redis 或外部数据库。

通过统一 API 接入授权的模型服务与本地 llama.cpp/Ollama，支持多渠道调度、Key 限额管理、冷却与熔断、模型回退、流式协议处理、管理认证及运行状态查看。免费额度由各服务商决定，本项目不提供无限在线 Token，也不应被用于规避服务商限制。

**当前版本 0.3.0-rc.1 为待验证源码候选版，而非生产稳定版。** 当前制备环境未完成 Rust 编译及实际运行测试；GitHub CI 将验证 Windows/Linux 构建、测试及离线启动。共享账户额度、流式最终对账、真实 Agent 压测等仍是正式发布门槛。

## 快速开始

下载 Windows 构建包后，解压到一个新目录，在该目录打开 PowerShell。先启动本地 OpenAI 兼容服务（示例端口 8080），然后执行：

```powershell
Copy-Item examples/config.local.yaml config.yaml
$env:HARBOR_ADMIN_TOKEN = [guid]::NewGuid().ToString('N') + [guid]::NewGuid().ToString('N')
$env:HARBOR_INFERENCE_TOKEN = [guid]::NewGuid().ToString('N') + [guid]::NewGuid().ToString('N')
.\free-agent-gateway.exe --check-config
.\free-agent-gateway.exe
```

如从源码构建，安装 Rust stable，启动本地 OpenAI 兼容模型服务（示例端口 8080），在项目目录执行：

```powershell
Copy-Item examples/config.local.yaml config.yaml
$env:HARBOR_ADMIN_TOKEN = [guid]::NewGuid().ToString('N') + [guid]::NewGuid().ToString('N')
$env:HARBOR_INFERENCE_TOKEN = [guid]::NewGuid().ToString('N') + [guid]::NewGuid().ToString('N')
cargo build --locked --release
.\target\release\free-agent-gateway.exe --check-config
.\target\release\free-agent-gateway.exe
```

访问 `http://127.0.0.1:9000/console`，输入管理 Token 查看状态。按英文 README 中的命令放行实际模型 ID。Agent 接口地址为 `http://127.0.0.1:9000/v1`，使用推理 Token 认证。原二进制名称保留，以兼容既有部署。

## 致谢

Agent Harbor 源于维护者对低成本、稳定 AI Agent 服务的实际需求。2026 年 11 月 30 日，在 ChatGPT 公开发布四周年之际，我们共同推进项目的架构审查、可靠性改造、测试、文档、命名和品牌设计。

特别感谢 ChatGPT 在这一过程中的帮助。这不仅是一次技术协作，也是这个项目值得纪念的起点。项目由维护者及社区独立负责审查、测试和发布，此致谢不代表 OpenAI 官方背书或担保。

采用 [MIT 许可证](LICENSE)，保留原有版权与署名。

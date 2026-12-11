# linden-core

[English](README.md)

`linden-core` 是 [Unter den Linden](https://github.com/ImperatorVienna/Unter-den-Linden) 的 Rust 核心，负责对话、模型请求、工具、长期记忆、上下文压缩、文档处理和 MCP 连接。桌面客户端把它作为独立的本机进程启动，通过本机 HTTP 接口与它通信。

本仓库只包含核心，不包含桌面应用、界面和云端网关。

## 构建

安装 [`rust-toolchain.toml`](rust-toolchain.toml) 指定的 Rust 工具链（目前为 1.99.1），然后在仓库根目录构建：

```sh
cargo build --locked --release -p linden-server --bin linden-core
```

可执行文件位于 `target/release/linden-core`。本项目不发布预编译程序，请在自己的平台上构建。

桌面版默认带编程工具（文件、命令行）和本机 MCP 进程。只需要聊天的宿主可以不启用默认功能：

```sh
cargo build --locked --release -p linden-server --bin linden-core --no-default-features
```

## 运行

`linden-core` 只在回环地址上提供接口，并要求 HTTP Basic 认证：用户名为 `linden`，密码取自环境变量 `LINDEN_HTTP_PASSWORD`：

```sh
export LINDEN_HTTP_PASSWORD='自选一个本机密码'
./target/release/linden-core serve --hostname 127.0.0.1 --port 4090
```

`linden-core --help` 会列出全部选项（模型、数据库、MCP、记忆、宿主集成）。

直接使用某个模型时，传入它的接口地址和协议；API 密钥只从环境变量 `LINDEN_MODEL_BEARER` 读取，不写在命令行上：

```sh
export LINDEN_MODEL_BEARER='服务商密钥'
./target/release/linden-core serve --hostname 127.0.0.1 --port 4090 \
  --model-origin https://api.example.com --model-id example-model --model-protocol chat_completions
```

支持的协议为 `chat_completions`、`responses` 和 `messages`。嵌入核心的宿主应通过自己的安全配置提供密钥。

## 测试

```sh
cargo test --workspace
cargo fmt --all -- --check
bash tooling/check-platform-capabilities.sh
```

最后一个脚本检查只用于聊天的构建没有带入桌面工具。

## 目录

| 目录 | 职责 |
| --- | --- |
| `crates/server` | 本机 HTTP 接口与 `linden-core` 可执行文件 |
| `crates/engine` | 会话工具：记忆、网页读取、提问、技能；桌面版另有文件与命令行 |
| `crates/executor`、`crates/session-store` | 对话执行与持久状态 |
| `crates/model-*` | 模型请求与服务商协议 |
| `crates/tool-api`、`crates/tool-router`、`crates/desktop-tools` | 工具接口、分发，以及桌面文件与命令工具 |
| `crates/mcp-*` | MCP 配置、导入、运行与工具桥接 |
| `crates/features/*` | 记忆、压缩与文档功能 |
| `crates/protocol`、`crates/skills` | 共享接口类型与技能 |
| `crates/webfetch` | 网页读取 |
| `crates/code-mode` | 实验性 JavaScript 沙箱，未编入可执行文件 |

## 许可

`linden-core` 以 [MIT 许可](LICENSE) 发布。依赖项保留各自的许可，随附的第三方声明见 [`LICENSES`](LICENSES)。

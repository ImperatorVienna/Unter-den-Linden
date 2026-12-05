# linden-core

[中文](README.zh-CN.md)

`linden-core` is the Rust core of [Unter den Linden](https://github.com/ImperatorVienna/Unter-den-Linden). It runs conversations, model requests, tools, long-term memory, context compaction, document processing and MCP connections. The desktop client starts it as a separate local process and talks to it over a local HTTP API.

This repository holds the core only. The desktop application, its user interface and the cloud gateway are not part of it.

## Build

Install the Rust toolchain named in [`rust-toolchain.toml`](rust-toolchain.toml) (currently 1.99.1), then build from the repository root:

```sh
cargo build --locked --release -p linden-server --bin linden-core
```

The executable is written to `target/release/linden-core`. No prebuilt binaries are published; build it for your platform.

Desktop builds include the coding tools (files, shell) and local MCP processes by default. A host that only needs chat can build without default features:

```sh
cargo build --locked --release -p linden-server --bin linden-core --no-default-features
```

## Run

`linden-core` serves its API on a loopback address and requires HTTP Basic authentication with the user name `linden` and the password in `LINDEN_HTTP_PASSWORD`:

```sh
export LINDEN_HTTP_PASSWORD='choose-a-local-password'
./target/release/linden-core serve --hostname 127.0.0.1 --port 4090
```

`linden-core --help` prints every option (models, database, MCP, memory, host integration).

To use a model directly, pass its endpoint and protocol; the API key is read from `LINDEN_MODEL_BEARER`, never from the command line:

```sh
export LINDEN_MODEL_BEARER='your-provider-key'
./target/release/linden-core serve --hostname 127.0.0.1 --port 4090 \
  --model-origin https://api.example.com --model-id example-model --model-protocol chat_completions
```

Supported protocols are `chat_completions`, `responses` and `messages`. A host that embeds the core should supply credentials through its own secure configuration.

## Test

```sh
cargo test --workspace
cargo fmt --all -- --check
bash tooling/check-platform-capabilities.sh
```

The last script checks that a chat-only build does not pull in the desktop tools.

## Layout

| Directory | Responsibility |
| --- | --- |
| `crates/server` | Local HTTP API and the `linden-core` executable |
| `crates/engine` | Session tools: memory, web fetch, questions, skills; files and shell on desktop |
| `crates/executor`, `crates/session-store` | Conversation execution and durable state |
| `crates/model-*` | Model requests and provider protocols |
| `crates/tool-api`, `crates/tool-router`, `crates/desktop-tools` | Tool interfaces, dispatch, and desktop file and command tools |
| `crates/mcp-*` | MCP configuration, import, runtime and tool bridge |
| `crates/features/*` | Memory, compaction and document features |
| `crates/protocol`, `crates/skills` | Shared API types and skills |
| `crates/webfetch` | Web page fetching |
| `crates/code-mode` | Experimental JavaScript sandbox, not built into the executable |

## License

`linden-core` is released under the [MIT license](LICENSE). Dependencies keep their own licenses; bundled third-party notices are in [`LICENSES`](LICENSES).

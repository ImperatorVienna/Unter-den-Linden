# 代码模式 JavaScript 运行时

`linden-code-mode` 是独立的功能 crate，供工程模式的 `script` 工具使用（设计见 `docs/code-mode-design.zh-CN.md`，接线在 `crates/server/src/script.rs`，由 `linden-server` 的 `code-mode` 特性引入）。它使用 `rquickjs = 0.14.0`（MIT），每次执行创建全新 QuickJS 运行时；不注入文件、网络、进程、模块加载器或其他运行环境。

脚本是一个异步函数体，用 `return` 返回 JSON；宿主声明的工具可用 `await tools.<名字>({ ... })` 调用。没有声明的工具不可见，默认 `DenyAll`。即使脚本直接调用内部回调，Rust 仍逐次核对工具名和参数；**出现在 `tools` 里不等于审批通过**，宿主的 `ToolHost` 必须接入正常的权限与取消流程。

宿主回调的结果：

- `Ok(value)`：脚本拿到 `value`。
- `HostError::Failed(消息)`：脚本里抛出带这条消息的 `Error`，脚本可以捕获后继续。
- `HostError::Stop(原因)`：这次调用没有执行，整段脚本结束，返回 `CodeError::Stopped(原因)`；脚本捕获了错误也一样，之后的调用都不再交给宿主。
- `HostError::Cancelled`：脚本按取消结束。

限制：脚本不超过 64 KiB，输入不超过 1 MiB，返回结果上限由宿主设定（最多 1 MiB，超出时返回实际大小与上限），单次工具参数不超过 128 KiB，交给脚本的单次工具结果不超过 12 MiB，QuickJS 内存 64 MiB、栈 512 KiB，执行超时上限 300 秒。超时与取消中断覆盖 JS 执行和 microtask；同步 `ToolHost` 回调若阻塞，必须自身检查取消与超时。原生 JS 运行时在核心进程内，是能力限制，不是操作系统级隔离。脚本抛出的异常只对外返回异常消息（最多 2 KiB），不带堆栈等运行时内部信息。

验证：`cargo test -p linden-code-mode --offline`（13 项）、`cargo clippy -p linden-code-mode --all-targets --offline -- -D warnings`。

//! Session-scoped local tools for the Linden core host: account memory, web
//! fetch, questions and skills on every platform, plus file and shell tools in
//! a `desktop` build. A `chat` build does not link the desktop tool crate at
//! all; the host (`linden-server`) uses the other core crates directly.

#[cfg(not(feature = "chat"))]
compile_error!("linden-core requires either the chat or desktop feature");

pub mod local_tools;
pub mod question;
mod webfetch_tool;

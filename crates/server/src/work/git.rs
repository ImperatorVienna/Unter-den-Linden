//! Git is installed and selected by the desktop host. The core only consumes
//! the absolute executable path that Unter den Linden 1.8.0 already passes to the
//! engine and its package-install subprocesses as `npm_config_git`.

use std::path::PathBuf;

pub(crate) fn executable() -> Result<PathBuf, &'static str> {
    let value =
        std::env::var_os("npm_config_git").ok_or("Host Git executable is not configured")?;
    let path = PathBuf::from(value);
    if !path.is_absolute() {
        return Err("Host Git executable path is invalid");
    }
    Ok(path)
}

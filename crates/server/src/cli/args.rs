//! Command-line options.

use super::*;

pub(super) struct McpOptions {
    pub(super) path: PathBuf,
    pub(super) format: ImportFormat,
    pub(super) environment_names: Vec<String>,
    pub(super) allow_service_ids: Vec<String>,
    pub(super) grant_directory: Option<PathBuf>,
}

pub(super) struct McpPrivateOptions {
    pub(super) path: PathBuf,
    pub(super) profile_id: String,
    pub(super) environment_names: Vec<String>,
}

pub(super) struct Options {
    pub(super) hostname: String,
    pub(super) port: u16,
    pub(super) database: PathBuf,
    pub(super) model: Option<(
        String,
        String,
        TextProtocol,
        ModelGenerationOptions,
        Option<u64>,
    )>,
    pub(super) local_model_origin: Option<String>,
    pub(super) mcp: Option<McpOptions>,
    pub(super) mcp_private: Option<McpPrivateOptions>,
    /// Services the host lets into no-folder chat (each still needs the
    /// session's ordinary MCP grant).
    pub(super) chat_mcp_service_ids: Vec<String>,
    /// Services that receive the calling session's ID in tool call metadata.
    pub(super) session_context_service_ids: Vec<String>,
    /// The host-only service that writes compaction summaries.
    pub(super) compaction_service_id: Option<String>,
    /// Actions that ask in the automatic approval mode (`--ask-action`).
    pub(super) ask_actions: Vec<String>,
    /// `--folder-requests on`: the host shows a folder picker on requests.
    pub(super) folder_requests: bool,
    /// Where folderless conversations live (`--chat-directory`); defaults to
    /// `chat-workspace` next to the database.
    pub(super) chat_directory: Option<PathBuf>,
    /// Where memories are kept (`--memory-directory`); defaults to the
    /// `linden` folder of the configuration directory.
    pub(super) memory_directory: Option<PathBuf>,
    /// `--desktop-host on`: started by a desktop host without a control
    /// channel. Its workspace selects work folders over HTTP, the engine exits
    /// with it, and its MCP services are read from the configuration directory
    /// and apply to every session in the engine's working directory.
    pub(super) desktop_host: bool,
    pub(super) host_control: bool,
}

pub(super) fn default_database() -> Result<PathBuf, &'static str> {
    let base = env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .or_else(|| env::var_os("HOME").map(|home| PathBuf::from(home).join(".local/share")))
        .ok_or("set XDG_DATA_HOME or HOME, or pass --database")?;
    if !base.is_absolute() {
        return Err("XDG_DATA_HOME must be absolute");
    }
    Ok(base.join("unter-den-linden/sessions.sqlite"))
}

pub(super) fn parse_protocol(value: &str) -> Result<TextProtocol, String> {
    match value {
        "chat_completions" => Ok(TextProtocol::ChatCompletions),
        "responses" => Ok(TextProtocol::Responses),
        "messages" => Ok(TextProtocol::Messages),
        _ => Err("--model-protocol must be chat_completions, responses or messages".into()),
    }
}

pub(super) fn parse_model_tool_choice(value: &str) -> Result<ToolChoice, String> {
    match value {
        "auto" => Ok(ToolChoice::Auto),
        "none" => Ok(ToolChoice::None),
        "required" => Ok(ToolChoice::Required),
        _ => value
            .strip_prefix("named:")
            .filter(|name| !name.is_empty())
            .map(|name| ToolChoice::Named(name.to_owned()))
            .ok_or_else(|| "--model-tool-choice must be auto, none, required or named:NAME".into()),
    }
}

pub(super) fn parse_mcp_format(value: &str) -> Result<ImportFormat, String> {
    match value {
        "opencode-jsonc" => Ok(ImportFormat::OpenCodeJsonc),
        "codex-toml" => Ok(ImportFormat::CodexToml),
        "claude-json" => Ok(ImportFormat::ClaudeJson),
        _ => Err("--mcp-format must be opencode-jsonc, codex-toml or claude-json".into()),
    }
}

pub(super) fn valid_environment_name(value: &str) -> bool {
    let mut bytes = value.bytes();
    matches!(bytes.next(), Some(b'A'..=b'Z' | b'a'..=b'z' | b'_'))
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

pub(super) fn parse_args() -> Result<Options, String> {
    let mut args = env::args().skip(1);
    let command = args
        .next()
        .ok_or_else(|| format!("expected: {} serve [options]", env!("CARGO_BIN_NAME")))?;
    if command == "--help" || command == "help" {
        println!(
            "Usage: {} serve [--hostname 127.0.0.1] [--port 0] [--database ABSOLUTE_PATH] [--model-origin URL --model-id ID --model-protocol chat_completions|responses|messages [--model-temperature NUMBER] [--model-top-p NUMBER] [--model-stop TEXT ...] [--model-tool-choice auto|none|required|named:NAME] [--model-compaction-buffer TOKENS]] [--local-model-origin LOOPBACK_URL] [--mcp-config ABSOLUTE_PATH --mcp-format opencode-jsonc|codex-toml|claude-json] [--mcp-env NAME ...] [--mcp-allow-service ID ... --mcp-grant-directory ABSOLUTE_PATH] | [--mcp-private-db ABSOLUTE_PATH --mcp-profile-id ID --mcp-env NAME ...] [--chat-mcp-service ID ...] [--mcp-session-context ID ...] [--compaction-mcp-service ID] [--ask-action ACTION ...] [--folder-requests on] [--chat-directory ABSOLUTE_PATH] [--memory-directory ABSOLUTE_PATH] [--desktop-host on] [--host-control stdio]",
            env!("CARGO_BIN_NAME")
        );
        std::process::exit(0);
    }
    if command != "serve" {
        return Err(format!(
            "expected: {} serve [options]",
            env!("CARGO_BIN_NAME")
        ));
    }
    let mut hostname = "127.0.0.1".to_owned();
    let mut port = 0u16;
    let mut database = None;
    let mut model_origin = None;
    let mut model_id = None;
    let mut model_protocol = None;
    let mut generation = ModelGenerationOptions::default();
    let mut has_generation_flags = false;
    let mut model_compaction_buffer = None;
    let mut local_model_origin = None;
    let mut mcp_path = None;
    let mut mcp_format = None;
    let mut mcp_private_path = None;
    let mut mcp_profile_id = None;
    let mut mcp_environment_names = Vec::new();
    let mut mcp_allow_service_ids = Vec::new();
    let mut mcp_grant_directory = None;
    let mut chat_mcp_service_ids = Vec::new();
    let mut session_context_service_ids = Vec::new();
    let mut compaction_service_id = None;
    let mut ask_actions = Vec::new();
    let mut folder_requests = false;
    let mut chat_directory = None;
    let mut memory_directory = None;
    let mut desktop_host = false;
    let mut host_control = false;
    while let Some(flag) = args.next() {
        let value = args
            .next()
            .ok_or_else(|| format!("missing value for {flag}"))?;
        match flag.as_str() {
            "--hostname" => hostname = value,
            "--port" => port = value.parse().map_err(|_| "--port must be 0..65535")?,
            "--database" => database = Some(PathBuf::from(value)),
            "--model-origin" => model_origin = Some(value),
            "--local-model-origin" if local_model_origin.is_none() => {
                local_model_origin = Some(value)
            }
            "--local-model-origin" => {
                return Err("--local-model-origin may be supplied only once".into())
            }
            "--model-id" => model_id = Some(value),
            "--model-protocol" => model_protocol = Some(parse_protocol(&value)?),
            "--model-temperature" if generation.temperature.is_none() => {
                let parsed: f64 = value
                    .parse()
                    .map_err(|_| "--model-temperature must be finite")?;
                if !parsed.is_finite() {
                    return Err("--model-temperature must be finite".into());
                }
                generation.temperature = Some(parsed);
                has_generation_flags = true;
            }
            "--model-top-p" if generation.top_p.is_none() => {
                let parsed: f64 = value.parse().map_err(|_| "--model-top-p must be finite")?;
                if !parsed.is_finite() {
                    return Err("--model-top-p must be finite".into());
                }
                generation.top_p = Some(parsed);
                has_generation_flags = true;
            }
            "--model-stop" => {
                if value.is_empty() {
                    return Err("--model-stop must not be empty".into());
                }
                generation.stop.push(value);
                has_generation_flags = true;
            }
            "--model-tool-choice" if generation.tool_choice.is_none() => {
                generation.tool_choice = Some(parse_model_tool_choice(&value)?);
                has_generation_flags = true;
            }
            "--model-compaction-buffer" if model_compaction_buffer.is_none() => {
                model_compaction_buffer = Some(
                    value
                        .parse::<u64>()
                        .map_err(|_| "--model-compaction-buffer must be a nonnegative integer")?,
                );
            }
            "--model-temperature"
            | "--model-top-p"
            | "--model-tool-choice"
            | "--model-compaction-buffer" => {
                return Err(format!("duplicate option: {flag}"));
            }
            "--mcp-config" => mcp_path = Some(PathBuf::from(value)),
            "--mcp-format" => mcp_format = Some(parse_mcp_format(&value)?),
            "--mcp-private-db" if mcp_private_path.is_none() => {
                mcp_private_path = Some(PathBuf::from(value));
            }
            "--mcp-profile-id" if mcp_profile_id.is_none() => {
                mcp_profile_id = Some(value);
            }
            "--mcp-private-db" | "--mcp-profile-id" => {
                return Err("private MCP options may be supplied only once".into());
            }
            "--mcp-env" => {
                if !valid_environment_name(&value)
                    || mcp_environment_names.iter().any(|name| name == &value)
                {
                    return Err("--mcp-env requires a unique environment variable name".into());
                }
                mcp_environment_names.push(value);
            }
            "--mcp-allow-service" => {
                if value.is_empty() || mcp_allow_service_ids.iter().any(|id| id == &value) {
                    return Err("--mcp-allow-service requires a unique nonempty service ID".into());
                }
                mcp_allow_service_ids.push(value);
            }
            "--mcp-grant-directory" => mcp_grant_directory = Some(PathBuf::from(value)),
            "--ask-action" => {
                if value.is_empty()
                    || value.len() > 256
                    || value == "*"
                    || value.chars().any(|c| c.is_control() || c.is_whitespace())
                    || ask_actions.contains(&value)
                {
                    return Err("--ask-action requires a unique action name or pattern".into());
                }
                ask_actions.push(value);
            }
            "--folder-requests" if !folder_requests => {
                if value != "on" {
                    return Err("--folder-requests takes on".into());
                }
                folder_requests = true;
            }
            "--chat-directory" if chat_directory.is_none() => {
                chat_directory = Some(absolute_flag("--chat-directory", value)?);
            }
            "--memory-directory" if memory_directory.is_none() => {
                memory_directory = Some(absolute_flag("--memory-directory", value)?);
            }
            "--desktop-host" if !desktop_host => {
                if value != "on" {
                    return Err("--desktop-host takes on".into());
                }
                desktop_host = true;
            }
            "--chat-mcp-service" => {
                if !host_service_id(&value) || chat_mcp_service_ids.contains(&value) {
                    return Err(
                        "--chat-mcp-service requires a unique ordinary MCP service ID".into(),
                    );
                }
                chat_mcp_service_ids.push(value);
            }
            "--mcp-session-context" => {
                if !host_service_id(&value) || session_context_service_ids.contains(&value) {
                    return Err(
                        "--mcp-session-context requires a unique ordinary MCP service ID".into(),
                    );
                }
                session_context_service_ids.push(value);
            }
            "--compaction-mcp-service" => {
                if !host_service_id(&value) || compaction_service_id.is_some() {
                    return Err(
                        "--compaction-mcp-service requires one ordinary MCP service ID".into(),
                    );
                }
                compaction_service_id = Some(value);
            }
            "--host-control" if !host_control => {
                if value != "stdio" {
                    return Err("--host-control accepts only stdio".into());
                }
                host_control = true;
            }
            "--host-control" => return Err("--host-control may be supplied only once".into()),
            _ => return Err(format!("unknown option: {flag}")),
        }
    }
    let database = database
        .map(Ok)
        .unwrap_or_else(default_database)
        .map_err(str::to_owned)?;
    if !database.is_absolute() {
        return Err("--database must be an absolute path".into());
    }
    let model = match (model_origin, model_id, model_protocol) {
        (None, None, None) if !has_generation_flags && model_compaction_buffer.is_none() => None,
        (Some(origin), Some(id), Some(protocol)) => {
            if protocol == TextProtocol::Responses && !generation.stop.is_empty() {
                return Err("--model-stop is unsupported with responses".into());
            }
            Some((origin, id, protocol, generation, model_compaction_buffer))
        }
        _ => return Err("model origin, ID and protocol must be supplied together".into()),
    };
    if mcp_allow_service_ids.is_empty() != mcp_grant_directory.is_none() {
        return Err(
            "--mcp-allow-service and --mcp-grant-directory must be supplied together".into(),
        );
    }
    if let Some(directory) = &mcp_grant_directory {
        if !directory.is_absolute() {
            return Err("--mcp-grant-directory must be an absolute path".into());
        }
    }
    let (mcp, mcp_private) = if mcp_private_path.is_some() || mcp_profile_id.is_some() {
        if mcp_path.is_some()
            || mcp_format.is_some()
            || !mcp_allow_service_ids.is_empty()
            || mcp_grant_directory.is_some()
        {
            return Err(
                "private MCP restore cannot be combined with MCP file import or grants".into(),
            );
        }
        let (Some(path), Some(profile_id)) = (mcp_private_path, mcp_profile_id) else {
            return Err("--mcp-private-db and --mcp-profile-id must be supplied together".into());
        };
        if !path.is_absolute() {
            return Err("--mcp-private-db must be an absolute path".into());
        }
        if profile_id.is_empty()
            || profile_id.len() > 256
            || profile_id.chars().any(char::is_control)
        {
            return Err(
                "--mcp-profile-id must be a nonempty account ID without control characters".into(),
            );
        }
        (
            None,
            Some(McpPrivateOptions {
                path,
                profile_id,
                environment_names: mcp_environment_names,
            }),
        )
    } else {
        let mcp = match (mcp_path, mcp_format) {
            (None, None)
                if mcp_environment_names.is_empty() && mcp_allow_service_ids.is_empty() =>
            {
                None
            }
            (Some(path), Some(format)) if path.is_absolute() => Some(McpOptions {
                path,
                format,
                environment_names: mcp_environment_names,
                allow_service_ids: mcp_allow_service_ids,
                grant_directory: mcp_grant_directory,
            }),
            (Some(path), Some(_)) if !path.is_absolute() => {
                return Err("--mcp-config must be an absolute path".into());
            }
            _ => return Err("--mcp-config and --mcp-format must be supplied together".into()),
        };
        (mcp, None)
    };
    Ok(Options {
        hostname,
        port,
        database,
        model,
        local_model_origin,
        mcp,
        mcp_private,
        chat_mcp_service_ids,
        session_context_service_ids,
        compaction_service_id,
        ask_actions,
        folder_requests,
        chat_directory,
        memory_directory,
        desktop_host,
        host_control,
    })
}

pub(super) fn absolute_flag(flag: &str, value: String) -> Result<PathBuf, String> {
    let path = PathBuf::from(value);
    if !path.is_absolute() {
        return Err(format!("{flag} must be an absolute path"));
    }
    Ok(path)
}

/// A service ID the host may designate at startup: an ordinary MCP name, never
/// a reserved `linden_*` built-in.
pub(super) fn host_service_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
        && !value.starts_with("linden_")
}

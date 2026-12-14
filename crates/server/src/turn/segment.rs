//! One turn: its segments, and the per-segment assembly of model, tools and
//! instructions. Optional parts that cannot be set up are reported and left
//! out (docs/architecture.zh-CN.md, "Fault isolation").

use super::*;

/// An optional part of a turn that could not be set up. The turn goes on
/// without it (docs/architecture.zh-CN.md, "Fault isolation"): the client
/// hears which part, the engine log keeps the cause.
pub(crate) fn report_unavailable(
    state: &ServerState,
    session_id: &str,
    run_id: &str,
    feature: &'static str,
    cause: &str,
) {
    crate::log_line(&format!(
        "Session {session_id} run {run_id}: {feature} unavailable: {cause}"
    ));
    state.publish(
        "session.feature.unavailable",
        json!({"runID": run_id, "sessionID": session_id, "feature": feature}),
    );
}

/// Add core-owned tools to the turn, or leave them out and report it.
pub(super) fn attach_native_or_report(
    state: &ServerState,
    session_id: &str,
    run_id: &str,
    feature: &'static str,
    runtime: Option<ToolRuntime>,
    definitions: Vec<ToolDefinition>,
    tools: Box<dyn ToolExecutor + Send>,
) -> Option<ToolRuntime> {
    Some(match runtime {
        Some(current) => {
            current
                .attach_native(definitions, tools)
                .unwrap_or_else(|(current, error)| {
                    report_unavailable(state, session_id, run_id, feature, error);
                    *current
                })
        }
        None => ToolRuntime::native(definitions, tools),
    })
}

/// Names of every tool the core provides itself. They are reserved whether
/// or not this turn attaches them, so an MCP service cannot take one.
pub(super) fn core_tool_names() -> HashSet<String> {
    let mut definitions = crate::goal::definitions();
    definitions.push(crate::subagent::definition());
    definitions.push(crate::sketch::definition());
    definitions.push(crate::widget::definition());
    definitions.push(crate::conversation::reference::definition());
    #[cfg(feature = "code-mode")]
    definitions.push(crate::script::definition());
    #[cfg(feature = "coding")]
    {
        definitions.extend(crate::tasks::definitions());
        definitions.push(crate::work::folder_tool::definition());
    }
    definitions
        .into_iter()
        .map(|definition| definition.name)
        .collect()
}

pub(super) fn run_turn(
    state: &ServerState,
    config: &ModelRuntimeConfig,
    session_id: &str,
    run_id: &str,
    cancelled: Arc<AtomicBool>,
    steered_resume: bool,
) -> Result<RunOutcome, TurnFailure> {
    // Change review is optional for the turn: without a snapshot the turn
    // runs and its changes are simply not reviewable or revertible.
    #[cfg(feature = "coding")]
    if let Err(error) = begin_git_snapshot(state, session_id) {
        report_unavailable(state, session_id, run_id, "change_review", &error);
    }
    let mut completed_steps = 0;
    let mut moved_segments = 0;
    for _ in 0..10 {
        if completed_steps >= 10 {
            return Ok(RunOutcome::StepLimit {
                steps: completed_steps,
            });
        }
        if moved_segments > 0 && cancelled.load(Ordering::SeqCst) {
            state
                .store
                .lock()
                .map_err(|_| "Session store lock failed".to_owned())?
                .end_execution(session_id, ExecutionEnd::UserInterrupted)
                .map_err(|error| error.to_string())?;
            return Ok(RunOutcome::Interrupted {
                steps: completed_steps,
            });
        }
        let segment = run_turn_segment(
            state,
            config,
            session_id,
            run_id,
            cancelled.clone(),
            10 - completed_steps,
            steered_resume,
        );
        let segment = match segment {
            Ok(segment) => segment,
            Err(error) => {
                if moved_segments > 0 {
                    state
                        .store
                        .lock()
                        .map_err(|_| "Session store lock failed".to_owned())?
                        .end_execution(session_id, ExecutionEnd::Failed)
                        .map_err(|store_error| store_error.to_string())?;
                }
                return Err(error);
            }
        };
        match segment {
            SegmentOutcome::Final(outcome) => {
                let outcome = add_completed_steps(*outcome, completed_steps);
                #[cfg(feature = "coding")]
                if matches!(outcome, RunOutcome::Completed { .. }) {
                    if let Err(error) = finish_git_snapshot(state, session_id) {
                        report_unavailable(state, session_id, run_id, "change_review", &error);
                    }
                }
                return Ok(outcome);
            }
            SegmentOutcome::Moved { steps } => {
                completed_steps += steps;
                moved_segments += 1;
            }
        }
    }
    state
        .store
        .lock()
        .map_err(|_| "Session store lock failed".to_owned())?
        .end_execution(session_id, ExecutionEnd::Failed)
        .map_err(|error| error.to_string())?;
    Err("Too many move controls in one run".into())
}

pub(super) fn run_turn_segment(
    state: &ServerState,
    config: &ModelRuntimeConfig,
    session_id: &str,
    run_id: &str,
    cancelled: Arc<AtomicBool>,
    max_steps: usize,
    steered_resume: bool,
) -> Result<SegmentOutcome, TurnFailure> {
    // A broken live settings document leaves the host's startup settings.
    let live_agents = state.agent_catalog.as_ref().map(|catalog| {
        catalog.live().unwrap_or_else(|error| {
            report_unavailable(state, session_id, run_id, "agent_settings", error.message());
            catalog.startup()
        })
    });
    let (session, work_lease, selected_agent, workspace_folders, tree_depth, fell_back) = {
        let mut store = state
            .store
            .lock()
            .map_err(|_| "Session store lock failed".to_owned())?;
        let session = store
            .get_session(session_id)
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "Session not found".to_owned())?;
        if session.mode == SessionMode::Unclassified {
            return Err("Core session mode is unclassified".into());
        }
        let mut selected_agent = store
            .session_state(session_id)
            .map_err(|error| error.to_string())?
            .agent;
        // A conversation whose mode no longer exists (renamed or removed)
        // continues in the default mode instead of failing every run.
        let mut fell_back = None;
        if let (Some(catalog), Some(agent)) = (live_agents.as_ref(), selected_agent.clone()) {
            if catalog.public_info(&agent).is_none() {
                let to = crate::agent_catalog::DEFAULT_AGENT;
                if store
                    .replace_agent(session_id, &agent, to, now_ms())
                    .map_err(|error| error.to_string())?
                {
                    fell_back = Some(agent);
                }
                selected_agent = Some(to.to_owned());
            }
        }
        // Revalidate at worker entry and bind this segment to the exact host
        // lease ID, not merely to the path. A same-path regrant cannot revive it.
        let work_lease = if session.mode == SessionMode::Work
            && !crate::agent_catalog::folderless_agent(selected_agent.as_deref())
            && !crate::workspace::awaiting_first_folder(state, &session)
        {
            Some(
                core_work_lease(state, &session)
                    .ok_or_else(|| "Work directory lease is unavailable".to_owned())?,
            )
        } else {
            None
        };
        let workspace_folders = store
            .session_workspace(session_id)
            .map_err(|error| error.to_string())?
            .map(|workspace| workspace.folders)
            .unwrap_or_default();
        let mut ancestor_id = session.parent_id.clone();
        let mut tree_depth = 0;
        for _ in 0..32 {
            let Some(id) = ancestor_id.take() else { break };
            tree_depth += 1;
            let parent = store
                .get_session(&id)
                .map_err(|error| error.to_string())?
                .ok_or_else(|| "Session ancestor is unavailable".to_owned())?;
            ancestor_id = parent.parent_id;
        }
        if ancestor_id.is_some() {
            return Err("Session ancestry exceeds supported depth".into());
        }
        (
            session,
            work_lease,
            selected_agent,
            workspace_folders,
            tree_depth,
            fell_back,
        )
    };
    if let Some(previous) = fell_back {
        state.publish(
            "session.agent.selected",
            json!({"sessionID": session_id, "agent": crate::agent_catalog::DEFAULT_AGENT, "previous": previous}),
        );
    }
    let chat_system = match (live_agents.as_ref(), selected_agent.as_deref()) {
        (Some(catalog), Some(agent)) if catalog.owns_system(agent) => catalog.system(agent),
        (Some(catalog), Some(agent)) if catalog.public_info(agent).is_none() => {
            return Err("selected agent is not executable".into());
        }
        _ => None,
    };
    let chat_agent = selected_agent.as_deref() == Some("chat");
    let office_agent = selected_agent.as_deref() == Some("office");
    // Ask mode sends each question alone, with webfetch as its only tool and
    // no conversation folder (docs/ask-mode.zh-CN.md).
    let ask_agent = selected_agent.as_deref() == Some("ask");
    if ask_agent {
        // A fresh instruction epoch per question: the system prompt and tools
        // are rendered anew instead of as notices after earlier questions,
        // which the request leaves out.
        state
            .store
            .lock()
            .map_err(|_| "Session store lock failed".to_owned())?
            .start_instruction_epoch(session_id)
            .map_err(|error| error.to_string())?;
    }
    // Every conversation has its conversation folder: the attachments, the
    // files the model makes or changes and generated media
    // (docs/conversation-files-design.zh-CN.md).
    #[cfg(feature = "coding")]
    let conversation_root = state
        .conversation_files
        .as_ref()
        .filter(|_| !ask_agent)
        .and_then(|files| match files.ensure(session_id) {
            Ok(root) => Some(root),
            Err(error) => {
                report_unavailable(
                    state,
                    session_id,
                    run_id,
                    "conversation_folder",
                    &error.to_string(),
                );
                None
            }
        });
    #[cfg(not(feature = "coding"))]
    let conversation_root: Option<PathBuf> = None;
    let without_folders = match session.mode {
        SessionMode::Chat => true,
        SessionMode::Work => crate::workspace::awaiting_first_folder(state, &session),
        SessionMode::Unclassified => return Err("Core session mode is unclassified".into()),
    };
    // Without working folders a conversation works only in its conversation
    // folder. A conversation with folders may still choose the chat agent,
    // which then works like one without folders. Office mode keeps its own
    // tools, with or without folders.
    let no_folder_chat = !office_agent
        && match session.mode {
            SessionMode::Chat => true,
            SessionMode::Work => chat_agent || ask_agent || without_folders,
            SessionMode::Unclassified => return Err("Core session mode is unclassified".into()),
        };
    let explore_agent = selected_agent.as_deref() == Some("explore");
    let engineering_agent = selected_agent.as_deref() == Some("engineering");
    // Descendants of an Engineering session may spawn nested agents even when the
    // selected child agent is named "general" or "explore".
    let subagents_enabled = engineering_agent || session.parent_id.is_some();
    #[cfg(feature = "coding")]
    let read_only_agent = explore_agent;
    let working_roots = if no_folder_chat {
        Vec::new()
    } else {
        workspace_folders
            .into_iter()
            .filter_map(|folder| std::fs::canonicalize(folder).ok())
            .collect::<Vec<_>>()
    };
    // Where relative tool paths resolve, as the tool router does: the first
    // working folder, or the conversation folder when there is none.
    #[cfg_attr(not(feature = "coding"), allow(unused_variables))]
    let path_base = working_roots
        .first()
        .cloned()
        .or_else(|| conversation_root.clone());
    let local = state
        .tool_factory
        .as_ref()
        .filter(|_| config.supports_tools != Some(false))
        .map(|factory| {
            factory(
                &session,
                ToolPlaces {
                    conversation_folder: conversation_root.as_deref(),
                    working_folders: !no_folder_chat,
                    script: false,
                },
            )
        })
        .and_then(|built| {
            built
                .map_err(|error| {
                    report_unavailable(state, session_id, run_id, "local_tools", &error)
                })
                .ok()
        })
        .map(|runtime| {
            if ask_agent {
                runtime.restrict_to_ask_tools()
            } else if no_folder_chat {
                runtime.restrict_to_chat_tools(conversation_root.clone())
            } else if office_agent {
                runtime.restrict_to_office_tools()
            } else if explore_agent {
                runtime.restrict_to_reads()
            } else {
                runtime
            }
        });
    // Changes in the conversation folder each keep a version to hand back.
    #[cfg(feature = "coding")]
    let versioned = |runtime: Option<ToolRuntime>| match (
        runtime,
        &state.conversation_files,
        &conversation_root,
    ) {
        (Some(mut runtime), Some(files), Some(root)) => {
            runtime.executor = Box::new(crate::conversation::files::VersionedTools {
                inner: runtime.executor,
                files: files.clone(),
                session_id: session_id.to_owned(),
                root: root.clone(),
                base: path_base.clone().unwrap_or_else(|| root.clone()),
            });
            Some(runtime)
        }
        (runtime, ..) => runtime,
    };
    #[cfg(feature = "coding")]
    let local = versioned(local);
    // The old desktop host owns the visible browser MCP and connects over an
    // authenticated WebSocket. Its tools are available only in the exact
    // canonical directory of this session. Attach after chat-agent local tool
    // restriction, since the browser remains available without folder access.
    let browser = state
        .client_mcp
        .as_ref()
        .filter(|_| !explore_agent && !ask_agent && config.supports_tools != Some(false))
        .zip(state.mcp_bridge.as_ref())
        .and_then(|(registry, (_, handle))| {
            registry.attach(&session.directory, session_id, handle.clone())
        })
        .map(|attachment| -> Result<ToolRuntime, String> {
            let backend = match work_lease.clone() {
                Some(lease) => attachment
                    .backend
                    .with_live_gate(move || lease.is_current()),
                None => attachment.backend,
            };
            let mut router = ToolRouter::with_policy(
                NoLocal,
                backend,
                DynamicPolicy(state.mcp_approval_policy.as_ref().map_or_else(
                    || Box::new(AskEveryTime) as Box<dyn ApprovalPolicy + Send>,
                    |factory| factory(&session),
                )),
            );
            let mut definitions = Vec::new();
            let mut registrations = Vec::new();
            for tool in attachment.tools {
                let name = mcp_model_name("linden_browser", tool.name).map_err(str::to_owned)?;
                registrations.push(McpToolRegistration {
                    model_name: name.clone(),
                    tool_name: tool.name.to_owned(),
                    action: name.clone(),
                    approval_identity: attachment.approval_identity.clone(),
                });
                definitions.push(ToolDefinition {
                    name,
                    description: tool.description.to_owned(),
                    input_schema: tool.input_schema,
                });
            }
            router
                .replace_mcp_tools("linden_browser", registrations)
                .map_err(|_| "Invalid browser MCP tool registration".to_owned())?;
            ToolRuntime::from_router(router, definitions).map_err(str::to_owned)
        })
        .and_then(|built| {
            built
                .map_err(|error| {
                    report_unavailable(state, session_id, run_id, "browser_tools", &error)
                })
                .ok()
        });
    let local = match (local, browser) {
        (Some(local), Some(browser)) => {
            // Checked first so a failed merge keeps the local tools.
            let names = local
                .definitions
                .iter()
                .map(|definition| &definition.name)
                .collect::<HashSet<_>>();
            if browser
                .definitions
                .iter()
                .any(|definition| names.contains(&definition.name))
            {
                report_unavailable(
                    state,
                    session_id,
                    run_id,
                    "browser_tools",
                    "tool names overlap",
                );
                Some(local)
            } else {
                match ToolRuntime::merge_static(local, browser) {
                    Ok(merged) => Some(merged),
                    Err(error) => {
                        report_unavailable(state, session_id, run_id, "local_tools", error);
                        None
                    }
                }
            }
        }
        (Some(local), None) => Some(local),
        (None, Some(browser)) => Some(browser),
        (None, None) => None,
    };
    // MCP tools may not take a name of this turn's tools or of any tool the
    // core provides itself, attached below or not.
    let mut reserved_names = core_tool_names();
    if let Some(runtime) = &local {
        reserved_names.extend(
            runtime
                .definitions
                .iter()
                .map(|definition| definition.name.clone()),
        );
    }
    let mcp = state
        .mcp_bridge
        .as_ref()
        .filter(|_| !explore_agent && !ask_agent && config.supports_tools != Some(false))
        .map(|(bridge, handle)| -> Result<_, String> {
            let mut allowed = state
                .mcp_service_grants
                .as_ref()
                .map(|policy| policy(&session))
                .unwrap_or_default();
            if let Some(lease) = work_lease.clone() {
                allowed = allowed.with_additional_live_gate(move || lease.is_current());
            }
            let mut restricted = bridge.restrict_to_services(allowed);
            if !engineering_agent {
                // Primary modes other than Engineering expose only host-designated
                // built-ins. Ordinary session grants are still required.
                let chat_grants = state
                    .chat_mcp_service_grants
                    .as_ref()
                    .map(|policy| policy(&session))
                    .unwrap_or_default();
                restricted = restricted.restrict_to_services_or_fixed(
                    chat_grants,
                    ["linden_folder", "linden_browser"]
                        .into_iter()
                        .map(str::to_owned),
                );
            }
            // The host built-in folder service reads the authenticated session
            // context from MCP request metadata. Ordinary services do not receive it.
            let restricted = restricted
                .with_session_context_id(session_id)
                .map_err(str::to_owned)?;
            Ok(ToolRuntime::from_mcp_bridge_with_reserved(
                restricted,
                handle.clone(),
                reserved_names,
                state.mcp_approval_policy.as_ref().map_or_else(
                    || Box::new(AskEveryTime) as Box<dyn ApprovalPolicy + Send>,
                    |factory| factory(&session),
                ),
            ))
        })
        .and_then(|built| {
            built
                .map_err(|error| report_unavailable(state, session_id, run_id, "mcp_tools", &error))
                .ok()
        });
    let mut runtime = match (local, mcp) {
        (Some(local), Some(mcp)) => Some(ToolRuntime::combine(local, mcp)),
        (Some(local), None) => Some(local),
        (None, Some(mcp)) => Some(mcp),
        (None, None) => None,
    };
    // A shell that can run background commands brings the tools that read
    // and stop them.
    #[cfg(feature = "coding")]
    if state.shell_jobs().is_some()
        && runtime.as_ref().is_some_and(|current| {
            current
                .definitions
                .iter()
                .any(|definition| definition.name == "shell")
        })
    {
        runtime = attach_native_or_report(
            state,
            session_id,
            run_id,
            "task_tools",
            runtime,
            crate::tasks::definitions(),
            Box::new(crate::tasks::TaskTools::new(
                state.clone(),
                session_id.to_owned(),
            )),
        );
    }
    // The Engineering mode and its subagents run scripts with the same shell,
    // read, grep and glob, built for a script (docs/code-mode-design.zh-CN.md).
    #[cfg(feature = "code-mode")]
    if subagents_enabled
        && !read_only_agent
        && runtime.as_ref().is_some_and(|current| {
            current
                .definitions
                .iter()
                .any(|definition| definition.name == "shell")
        })
    {
        let script_tools = state
            .tool_factory
            .as_ref()
            .map(|factory| {
                factory(
                    &session,
                    ToolPlaces {
                        conversation_folder: conversation_root.as_deref(),
                        working_folders: !no_folder_chat,
                        script: true,
                    },
                )
            })
            .transpose()
            .map(|built| {
                versioned(built.map(|runtime| {
                    runtime.restrict_to_names(crate::script::SCRIPT_TOOLS.iter().copied())
                }))
            });
        match script_tools {
            Ok(Some(tools)) => {
                let names = tools
                    .definitions
                    .iter()
                    .map(|definition| definition.name.clone())
                    .collect();
                let step_state = state.clone();
                let step_session = session_id.to_owned();
                runtime = attach_native_or_report(
                    state,
                    session_id,
                    run_id,
                    "script",
                    runtime,
                    vec![crate::script::definition()],
                    Box::new(crate::script::ScriptTool::new(
                        tools.executor,
                        names,
                        std::sync::Arc::new(move |call_id, step| {
                            step_state.publish(
                                "session.script.step",
                                json!({"sessionID": step_session, "callID": call_id, "step": step}),
                            );
                        }),
                    )),
                );
            }
            Ok(None) => {}
            Err(error) => report_unavailable(state, session_id, run_id, "script", &error),
        }
    }
    // A durable independent worker connection is required while the parent
    // waits. The live catalog depth limit is enforced by SubagentTool.
    if subagents_enabled && config.supports_tools != Some(false) {
        let file_backed = state
            .store
            .lock()
            .map_err(|_| "Session store lock failed".to_owned())
            .and_then(|store| store.reopen_for_worker().map_err(|error| error.to_string()))
            .map(|worker| worker.is_some());
        match file_backed {
            Ok(true) => {
                let child = crate::subagent::SubagentTool::new(
                    state.clone(),
                    session.clone(),
                    live_agents.clone(),
                    tree_depth,
                );
                runtime = Some(match runtime {
                    Some(current) => {
                        current
                            .attach_subagent(child)
                            .unwrap_or_else(|(current, error)| {
                                report_unavailable(state, session_id, run_id, "subagent", error);
                                *current
                            })
                    }
                    None => ToolRuntime::native(vec![child.definition()], Box::new(child)),
                });
            }
            Ok(false) => {}
            Err(error) => report_unavailable(state, session_id, run_id, "subagent", &error),
        }
    }
    // A session with a goal can read it and report it done. Once declared,
    // the tools stay in the request (tools only accumulate), so clearing the
    // goal later leaves them listed as unavailable.
    let has_goal = config.supports_tools != Some(false)
        && !ask_agent
        && state
            .store
            .lock()
            .ok()
            .and_then(|store| store.goal(session_id).ok())
            .flatten()
            .is_some();
    if has_goal {
        runtime = attach_native_or_report(
            state,
            session_id,
            run_id,
            "goal_tools",
            runtime,
            crate::goal::definitions(),
            Box::new(crate::goal::GoalTools::new(
                state.clone(),
                session_id.to_owned(),
            )),
        );
    }
    // Referenced conversations stay outside the prompt until the model asks to read one.
    if config.supports_tools != Some(false)
        && !ask_agent
        && state
            .store
            .lock()
            .ok()
            .and_then(|store| store.messages(session_id).ok())
            .is_some_and(|messages| {
                messages.iter().any(|message| {
                    message.kind == "user"
                        && crate::conversation::reference::has_marker(&message.body)
                })
            })
    {
        runtime = attach_native_or_report(
            state,
            session_id,
            run_id,
            "conversation_reference",
            runtime,
            vec![crate::conversation::reference::definition()],
            Box::new(
                crate::conversation::reference::ConversationReferenceTool::new(
                    state.clone(),
                    session_id.to_owned(),
                ),
            ),
        );
    }
    if config.supports_tools != Some(false) && !ask_agent {
        runtime = attach_native_or_report(
            state,
            session_id,
            run_id,
            "sketch",
            runtime,
            vec![crate::sketch::definition()],
            Box::new(crate::sketch::SketchTool),
        );
        runtime = attach_native_or_report(
            state,
            session_id,
            run_id,
            "widget",
            runtime,
            vec![crate::widget::definition()],
            Box::new(crate::widget::WidgetTool),
        );
    }
    // A session that uses tools can ask the user for a local folder when
    // the host can show a folder picker.
    #[cfg(feature = "coding")]
    if state.folder_requests && !read_only_agent && !ask_agent && runtime.is_some() {
        runtime = attach_native_or_report(
            state,
            session_id,
            run_id,
            "folder_request",
            runtime,
            vec![crate::work::folder_tool::definition()],
            Box::new(crate::work::folder_tool::FolderTool::new(
                state.clone(),
                session_id.to_owned(),
            )),
        );
    }
    // An approval resume executes outstanding tools before calling model.step.
    // Refresh once here so a disconnected or removed service cannot keep its
    // old route; GuardedModel refreshes again before every actual model step.
    if let Some(runtime) = &mut runtime {
        if let Some(refresh) = &mut runtime.refresh {
            let tools = match refresh(&FlagCancellation(cancelled.clone())) {
                Ok(tools) => tools,
                Err(ModelFailure::Cancelled) => {
                    return Ok(SegmentOutcome::Final(Box::new(RunOutcome::Interrupted {
                        steps: 0,
                    })));
                }
                Err(_) => return Err("MCP tool refresh failed".into()),
            };
            runtime.definitions = tools.definitions;
            publish_mcp_failures(state, session_id, run_id, tools.failures);
        }
    }
    // The system prompt's agent and environment parts are instruction sources:
    // a later agent switch or move appends a notice instead of rewriting the
    // prompt the provider already saw.
    let mut settings = config.settings.clone();
    let mut agent_system = match chat_system {
        // Chat has no work-folder grant, so it never inherits generic coding
        // instructions.
        Some(system) => vec![system.to_owned()],
        None => std::mem::take(&mut settings.system),
    };
    settings.system.clear();
    let mut harness = false;
    let mut directory = None;
    if chat_system.is_none()
        && !no_folder_chat
        && (selected_agent.is_some() || (session.mode == SessionMode::Work && work_lease.is_some()))
    {
        // The host resolves relative paths against this session's current
        // location, so the environment follows each move.
        harness = true;
        if session.mode != SessionMode::Work
            || !core_read_fully_disabled(session.permissions.as_ref())
        {
            directory = Some(session.directory.clone());
        }
        // Without working folders, Office mode works in its conversation folder.
        if without_folders {
            if let Some(root) = &conversation_root {
                directory = Some(root.to_string_lossy().into_owned());
            }
        }
    }
    // Child agents may be spawned from folderless chat. Their own instructions
    // still apply, but never grant a working directory or local tools.
    if chat_system.is_none() {
        if let Some(system) = live_agents.as_ref().and_then(|catalog| {
            selected_agent
                .as_deref()
                .and_then(|agent| catalog.system(agent))
        }) {
            agent_system.push(system.to_owned());
        }
    }
    if let Some(root) = &conversation_root {
        agent_system.push(format!(
            "Conversation folder: {}\nThis folder belongs to the conversation. The files the user attaches are copied here (a repeated name gets a number, such as \"report (2).docx\"). You may find, read, create and change files here without asking; the user's own files stay untouched. Use the document tools for Word, Excel and PowerPoint files and the text tools for other files. Every file you create or change here is handed back to the user as a file they can open or save, so put files the user asks for here unless they name another place, and mention each file's name in your reply.",
            root.display()
        ));
    }
    let segment_sources = vec![
        (
            "core/agent".to_owned(),
            json!({
                "name": selected_agent.as_deref().filter(|name| !name.is_empty()),
                "system": agent_system,
            }),
        ),
        (
            "core/environment".to_owned(),
            json!({"harness": harness, "directory": directory}),
        ),
    ];
    if let Some(runtime) = &runtime {
        settings.tools = runtime.definitions.clone();
    }
    let instruction_baseline = Arc::new(Mutex::new(None));
    let baseline_shares = Arc::new(BaselineShares::default());
    let prepared_tools = Arc::new(Mutex::new(None));
    let declared_tools = Arc::new(Mutex::new(None));
    let mut preparer = InstructionStepPreparer {
        catalog: state.agent_catalog.clone(),
        memory: state.memory.clone().filter(|_| !ask_agent),
        segment_sources,
        static_tools: settings.tools.clone(),
        tools_supported: config.supports_tools != Some(false),
        declared_tools: declared_tools.clone(),
        baseline: instruction_baseline.clone(),
        baseline_shares: baseline_shares.clone(),
        clock: config.instruction_clock.clone(),
        refresh: runtime.as_mut().and_then(|runtime| runtime.refresh.take()),
        prepared_tools: prepared_tools.clone(),
        events: state.clone(),
        run_id: run_id.to_owned(),
        reported: HashSet::new(),
    };
    let dynamic_tools = preparer.refresh.is_some();
    let static_system = settings.system.clone();
    let mut model = GuardedModel {
        origin: config.origin.clone(),
        bearer: config.bearer.clone(),
        local_route: config.local_route,
        settings,
        static_system,
        instruction_baseline,
        baseline_shares,
        generation: config.generation.clone(),
        readable_reasoning: config.readable_reasoning,
        reasoning_params: config.reasoning_params.clone(),
        retry_policy: config.retry_policy,
        prepared_tools,
        declared_tools,
        can_call_tools: false,
        dynamic_tools,
        context_updates: config.context_updates,
        stream_state: state.clone(),
        work_lease,
        session_id: session_id.to_owned(),
        run_id: run_id.to_owned(),
        capture_progress: true,
        interrupted_step: None,
        context_limit_tokens: config.context_limit_tokens,
        supports_tools: config.supports_tools,
        input_modalities: config.input_modalities.clone(),
        // An Ask request holds one question, so there is nothing to compact.
        auto_compaction: config.auto_compaction
            && config.output_limit_tokens.is_some()
            && !ask_agent,
        latest_question_only: ask_agent,
        compaction_buffer_tokens: config.compaction_buffer_tokens,
        compaction_width_permille: state.compaction_width_permille(),
        reasoning_binding: None,
    };
    let mut tools = DynTools(match runtime {
        Some(runtime) => runtime.executor,
        None => Box::new(NoTools),
    });
    let mut ids = UuidMessageIds;
    // The HTTP connection is only held long enough to discover the database
    // file. A file-backed worker uses its own connection while waiting for
    // model and tool I/O, so other requests can admit input or resolve an
    // approval during a running turn. In-memory fixtures have no file and
    // retain the original single-connection behavior.
    let mut worker_store = state
        .store
        .lock()
        .map_err(|_| "Session store lock failed".to_owned())?
        .reopen_for_worker()
        .map_err(|error| error.to_string())?;
    let mut shared_store = if worker_store.is_none() {
        Some(
            state
                .store
                .lock()
                .map_err(|_| "Session store lock failed".to_owned())?,
        )
    } else {
        None
    };
    let store: &mut SessionStore = worker_store
        .as_mut()
        .or(shared_store.as_deref_mut())
        .expect("worker or shared store exists");
    let mut completed_steps = 0;
    // A provider can reject a prompt that our local token estimate accepted.
    // One recovery per segment bounds retries even if its summary is too short.
    let mut overflow_recovered = false;
    for _ in 0..10 {
        if completed_steps >= max_steps {
            return Ok(SegmentOutcome::Final(Box::new(RunOutcome::StepLimit {
                steps: completed_steps,
            })));
        }
        let mut options = RunOptions::new(now_ms());
        options.max_steps = max_steps - completed_steps;
        let mut executor = Executor {
            store: &mut *store,
            model: &mut model,
            tools: &mut tools,
            ids: &mut ids,
        };
        let cancel = FlagCancellation(cancelled.clone());
        let result = if steered_resume {
            executor.run_steered_with_preparer(session_id, options, &cancel, &mut preparer)
        } else {
            executor.run_with_preparer(session_id, options, &cancel, &mut preparer)
        };
        let outcome = match result {
            Ok(outcome) => outcome,
            Err(linden_executor::RunError::ContextOverflow)
                if !overflow_recovered
                    && model.auto_compaction
                    && model.context_limit_tokens.is_some()
                    && !cancelled.load(Ordering::SeqCst) =>
            {
                let history = store
                    .messages(session_id)
                    .map_err(|error| error.to_string())?;
                if !auto_compaction_candidate(&history) && !trim_candidate(&history, 0) {
                    return Err(TurnFailure::ContextOverflow);
                }
                overflow_recovered = true;
                let admission = store
                    .admit_inbox(AdmitInbox {
                        id: new_id("msg_"),
                        session_id: session_id.to_owned(),
                        kind: InboxKind::Compaction,
                        payload: json!({"reason":"auto"}),
                        delivery: Delivery::Steer,
                        now_ms: now_ms(),
                    })
                    .map_err(|error| error.to_string())?;
                let item = match admission {
                    Admission::Enqueued(item) | Admission::AlreadyPending(item) => item,
                    Admission::AlreadyDelivered(_) => {
                        return Err("compaction control was already delivered".into());
                    }
                };
                RunOutcome::AwaitingControl { item, steps: 0 }
            }
            Err(linden_executor::RunError::ContextOverflow) => {
                return Err(TurnFailure::ContextOverflow);
            }
            Err(linden_executor::RunError::ProviderQuota) => {
                return Err(TurnFailure::ProviderQuota);
            }
            Err(linden_executor::RunError::Provider(kind)) => {
                return Err(TurnFailure::Provider(kind));
            }
            Err(error) => return Err(error.to_string().into()),
        };
        if matches!(&outcome, RunOutcome::Interrupted { .. }) {
            if let Some(partial) = model.interrupted_step.take() {
                let record = store
                    .record_message(partial, now_ms())
                    .map_err(|error| error.to_string())?;
                model.stream_state.publish(
                    "session.turn.recorded",
                    json!({
                        "runID": model.run_id,
                        "sessionID": session_id,
                        "messageID": record.id,
                        "kind": record.kind,
                    }),
                );
            }
        }
        match outcome {
            RunOutcome::AwaitingControl { item, steps } if item.kind == InboxKind::Compaction => {
                completed_steps += steps;
                // The compaction summary is not an executor assistant step and
                // does not consume MessageIds, so never emit a host step ID.
                model.capture_progress = false;
                let expected_backend = match store.compaction_retry_backend(session_id, &item.id) {
                    Ok(backend) => backend,
                    Err(error) => {
                        store
                            .end_execution(session_id, ExecutionEnd::Failed)
                            .map_err(|store_error| store_error.to_string())?;
                        return Err(error.to_string().into());
                    }
                };
                // An automatic compaction first tries trimming long tool
                // outputs. It keeps the conversation when that leaves the
                // next request within half the working window, or when there
                // is nothing older to summarize. A retry and a compaction the
                // user asked for always summarize.
                if expected_backend.is_none() && item.payload["reason"] == "auto" {
                    let history = store
                        .messages(session_id)
                        .map_err(|error| error.to_string())?;
                    if trim_candidate(&history, 0)
                        && (model.trim_suffices(&history) || !auto_compaction_candidate(&history))
                    {
                        let source_last_seq = history.last().map_or(0, |message| message.seq);
                        let marker = store.complete_trim(linden_session_store::CompleteTrim {
                            session_id,
                            control_id: &item.id,
                            marker_id: &new_id("msg_"),
                            notice: TRIM_NOTICE,
                            source_last_seq,
                            now_ms: now_ms(),
                        });
                        let marker = match marker {
                            Ok(marker) => marker,
                            Err(error) => {
                                store
                                    .end_execution(session_id, ExecutionEnd::Failed)
                                    .map_err(|store_error| store_error.to_string())?;
                                return Err(error.to_string().into());
                            }
                        };
                        state.publish(
                            "session.compaction.completed",
                            json!({
                                "runID": run_id,
                                "sessionID": session_id,
                                "messageID": marker.id,
                                "trimmed": true,
                            }),
                        );
                        model.capture_progress = true;
                        continue;
                    }
                }
                let mut backend_contract = expected_backend
                    .clone()
                    .unwrap_or_else(|| json!({"type":"unselected"}));
                let mut summary_cancelled = false;
                let mut non_retriable_compaction = false;
                // Why the summary failed; a failure before any summary request
                // (backend selection or identity) stays `backend`.
                let mut failure = json!({"reason":"backend"});
                let mut run_summary = || -> Result<(), TurnFailure> {
                    let mut selection = state.compaction_selector.as_ref().map_or_else(
                        || Ok(CompactionBackendSelection::CurrentModel),
                        |selector| {
                            selector(
                                &session,
                                &ConversationModel {
                                    id: config.settings.model_id.clone(),
                                    local: config.local_route,
                                },
                            )
                        },
                    )?;
                    let selected_backend = match &selection {
                        CompactionBackendSelection::CurrentModel => json!({
                            "type":"current",
                            "modelID":config.settings.model_id,
                            "protocol":format!("{:?}", config.settings.protocol),
                            "localRoute":config.local_route,
                        }),
                        CompactionBackendSelection::External(backend) => {
                            if backend.backend_id.is_empty()
                                || backend.backend_id.len() > 256
                                || backend.backend_id.chars().any(char::is_control)
                            {
                                return Err(
                                    "External compaction backend identity is invalid".into()
                                );
                            }
                            json!({
                                "type":"external",
                                "backendID":backend.backend_id,
                                "inputBudgetTokens":backend.input_budget_tokens,
                            })
                        }
                    };
                    if expected_backend.as_ref().is_some_and(|expected| {
                        expected["type"] != "unselected" && expected != &selected_backend
                    }) {
                        return Err(
                            "Compaction backend changed; retry requires the original backend"
                                .into(),
                        );
                    }
                    backend_contract = selected_backend;
                    let external = match &selection {
                        CompactionBackendSelection::CurrentModel => None,
                        CompactionBackendSelection::External(backend) => {
                            Some(ExternalSummaryOverride {
                                input_budget_tokens: backend.input_budget_tokens,
                            })
                        }
                    };
                    let current_model = CompactionModel {
                        provider_id: if config.local_route {
                            "local"
                        } else {
                            "linden"
                        }
                        .into(),
                        id: config.settings.model_id.clone(),
                        name: config.settings.model_id.clone(),
                        context: match (config.context_limit_tokens, external) {
                            (Some(limit), _) => u64::from(limit),
                            (None, Some(_)) => 0,
                            (None, None) => {
                                return Err("Model context limit is required for compaction".into());
                            }
                        },
                        output: match (config.output_limit_tokens, external) {
                            (Some(limit), _) => u64::from(limit),
                            (None, Some(_)) => 0,
                            (None, None) => {
                                return Err("Model output limit is required for compaction".into());
                            }
                        },
                    };
                    let summary_id = new_id("msg_");
                    let generator: &mut dyn SummaryGenerator = match &mut selection {
                        CompactionBackendSelection::CurrentModel => &mut model,
                        CompactionBackendSelection::External(backend) => backend.generator.as_mut(),
                    };
                    let summary = run_compaction(
                        &mut *store,
                        CompactionRequest {
                            control: &item,
                            summary_id: &summary_id,
                            current_model: &current_model,
                            external,
                            now_ms: now_ms(),
                        },
                        generator,
                        &FlagCancellation(cancelled.clone()),
                    )
                    .map_err(|error| {
                        summary_cancelled = matches!(
                            error,
                            CompactionRunError::Generator(ModelFailure::Cancelled)
                        );
                        if let CompactionRunError::Generator(model_failure) = &error {
                            failure = compaction_failure(model_failure, external.is_some());
                        }
                        non_retriable_compaction = matches!(
                            &error,
                            CompactionRunError::InvalidControl
                                | CompactionRunError::Store(_)
                                | CompactionRunError::Rule(_)
                                | CompactionRunError::NothingToCompact
                                | CompactionRunError::UnsupportedMedia
                                | CompactionRunError::UnsupportedHistory
                        );
                        TurnFailure::from(error)
                    })?;
                    if let (Some(memory), Some(candidates)) = (
                        state.memory.as_ref(),
                        summary.body.pointer("/layers/suggested_memories").cloned(),
                    ) {
                        if let Ok(candidates) = serde_json::from_value::<
                            Vec<linden_feature_memory::MemoryCandidate>,
                        >(candidates)
                        {
                            // Memory changes are account scoped and the existing
                            // sync loop carries them to the user's other devices.
                            let _ = memory.remember_candidates(&candidates, now_ms());
                        }
                    }
                    state.publish(
                        "session.compaction.completed",
                        json!({
                            "runID": run_id,
                            "sessionID": session_id,
                            "messageID": summary.id,
                            "throughSeq": summary.body["checkpoint"]["through_seq"],
                        }),
                    );
                    Ok(())
                };
                let summary_result = run_summary();
                model.capture_progress = true;
                if let Err(error) = summary_result {
                    if summary_cancelled {
                        store
                            .end_execution(session_id, ExecutionEnd::UserInterrupted)
                            .map_err(|store_error| store_error.to_string())?;
                        return Ok(SegmentOutcome::Final(Box::new(RunOutcome::Interrupted {
                            steps: completed_steps,
                        })));
                    }
                    if non_retriable_compaction {
                        // Structural and planning errors cannot be fixed by
                        // retrying the same control with the same backend.
                        // Fail closed without a retry question or consuming it.
                        store
                            .end_execution(session_id, ExecutionEnd::Failed)
                            .map_err(|store_error| store_error.to_string())?;
                        return Err(error);
                    }
                    // Keep the failed control and claim while a durable
                    // question asks whether to retry this exact summary or
                    // cancel this turn. No model/tool step runs on this path.
                    match store.record_compaction_failure_request(
                        session_id,
                        &item.id,
                        &new_id("req:compaction:"),
                        &backend_contract,
                        &failure,
                        now_ms(),
                    ) {
                        Ok(request) => {
                            state.publish(
                                "session.compaction.failed",
                                json!({
                                    "runID": run_id,
                                    "sessionID": session_id,
                                    "requestID": request.id,
                                }),
                            );
                            return Ok(SegmentOutcome::Final(Box::new(
                                RunOutcome::AwaitingRequest {
                                    request,
                                    steps: completed_steps,
                                },
                            )));
                        }
                        Err(_) => {
                            store
                                .end_execution(session_id, ExecutionEnd::Failed)
                                .map_err(|store_error| store_error.to_string())?;
                            return Err(error);
                        }
                    }
                }
            }
            RunOutcome::AwaitingControl { item, steps } if item.kind == InboxKind::Move => {
                completed_steps += steps;
                let move_result = (|| -> Result<(), String> {
                    let requested = item
                        .payload
                        .pointer("/location/directory")
                        .and_then(Value::as_str)
                        .ok_or_else(|| "Move control lacks a destination".to_owned())?;
                    let target = crate::ordinary_directory(requested)
                        .map_err(|_| "Move destination is unavailable".to_owned())?;
                    if target.to_str() != Some(requested) {
                        return Err("Move destination changed after admission".into());
                    }
                    store
                        .complete_control(session_id, &item.id, Some(requested), now_ms())
                        .map_err(|error| error.to_string())?;
                    state.publish(
                        "session.moved",
                        json!({"sessionID": session_id, "directory": requested}),
                    );
                    Ok(())
                })();
                if let Err(error) = move_result {
                    // A destination may disappear after admission. Discard the
                    // failed control so later prompts can still make progress.
                    store
                        .cancel_inbox(session_id, &item.id)
                        .map_err(|store_error| store_error.to_string())?;
                    store
                        .end_execution(session_id, ExecutionEnd::Failed)
                        .map_err(|store_error| store_error.to_string())?;
                    return Err(error.into());
                }
                // Rebuild the tool factory and MCP model-step snapshot from
                // the new session directory before any further model step.
                return Ok(SegmentOutcome::Moved {
                    steps: completed_steps,
                });
            }
            other => {
                return Ok(SegmentOutcome::Final(Box::new(add_completed_steps(
                    other,
                    completed_steps,
                ))));
            }
        }
    }
    store
        .end_execution(session_id, ExecutionEnd::Failed)
        .map_err(|error| error.to_string())?;
    Err("Too many compaction control items in one run".into())
}

pub(super) fn add_completed_steps(outcome: RunOutcome, previous: usize) -> RunOutcome {
    match outcome {
        RunOutcome::Completed { steps } => RunOutcome::Completed {
            steps: previous + steps,
        },
        RunOutcome::AwaitingRequest { request, steps } => RunOutcome::AwaitingRequest {
            request,
            steps: previous + steps,
        },
        RunOutcome::AwaitingControl { item, steps } => RunOutcome::AwaitingControl {
            item,
            steps: previous + steps,
        },
        RunOutcome::StepLimit { steps } => RunOutcome::StepLimit {
            steps: previous + steps,
        },
        RunOutcome::Interrupted { steps } => RunOutcome::Interrupted {
            steps: previous + steps,
        },
    }
}

/// No tool call or raw provider error is published as a successful output
/// frame. Consumers must treat all output frames as provisional until finished.
pub(super) fn output_event_data(event: OutputEvent) -> Option<Value> {
    match event {
        OutputEvent::TextStart { id } => Some(json!({"type":"text_start","id":id})),
        OutputEvent::TextDelta { id, text } => {
            Some(json!({"type":"text_delta","id":id,"text":text}))
        }
        OutputEvent::TextEnd { id, text } => Some(json!({"type":"text_end","id":id,"text":text})),
        OutputEvent::ReasoningStart { id } => Some(json!({"type":"reasoning_start","id":id})),
        OutputEvent::ReasoningDelta { id, text } => {
            Some(json!({"type":"reasoning_delta","id":id,"text":text}))
        }
        OutputEvent::ReasoningEnd { id, text, .. } => {
            Some(json!({"type":"reasoning_end","id":id,"text":text}))
        }
        OutputEvent::ToolInputStart { id, name } => {
            Some(json!({"type":"tool_input_start","id":id,"name":name}))
        }
        OutputEvent::ToolInputDelta { id, text } => {
            Some(json!({"type":"tool_input_delta","id":id,"text":text}))
        }
        OutputEvent::ToolInputEnd { id, text } => {
            Some(json!({"type":"tool_input_end","id":id,"text":text}))
        }
        OutputEvent::Finish { reason, usage } => Some(json!({
            "type":"finish",
            "reason":reason,
            "usage":usage.map(|usage| json!({
                "inputTokens":usage.input_tokens,
                "outputTokens":usage.output_tokens,
                "nonCachedInputTokens":usage.non_cached_input_tokens,
                "cacheReadInputTokens":usage.cache_read_input_tokens,
                "cacheWriteInputTokens":usage.cache_write_input_tokens,
                "reasoningTokens":usage.reasoning_tokens,
                "totalTokens":usage.total_tokens
            }))
        })),
        OutputEvent::ToolCall { .. }
        | OutputEvent::ProviderActivity
        | OutputEvent::ProviderBlock { .. }
        | OutputEvent::RedactedThinking { .. }
        | OutputEvent::ProviderError { .. } => None,
    }
}

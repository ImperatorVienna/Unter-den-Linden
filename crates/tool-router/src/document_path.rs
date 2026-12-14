//! Two-path authorization for a local document reader. The requested name is
//! checked before resolving symlinks; a different real path is checked again.
//! Approval payloads carry the exact prior pathname and authorization chain so
//! a resumed call cannot reuse a grant after the link or workspace has moved.

use super::*;

impl<L: LocalBackend, M: McpBackend, P: ApprovalPolicy> ToolRouter<L, M, P> {
    pub(super) fn execute_two_stage_path(
        &mut self,
        definition: &ToolDefinition,
        input: &Map<String, Value>,
        response: Option<&ResolvedRequest>,
        cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        let WorkspaceAccess::ExistingPathTwoStage { argument } = &definition.access else {
            return Ok(ToolOutcome::Failed("invalid_tool_definition".into()));
        };
        let ToolSource::Local { tool_id } = &definition.source else {
            return Ok(ToolOutcome::Failed("invalid_tool_definition".into()));
        };
        let requested = match self.requested_path(input, argument) {
            Ok(path) => path,
            Err(code) => return Ok(ToolOutcome::Failed(code.into())),
        };
        // A later approval stage may concern the resolved target under a
        // different lease. Keep the original requested path's lease in every
        // durable document request as well, even when its own rule allowed it
        // without prompting.
        let requested_binding = self.policy.approval_binding_for_path(&requested);
        if let Some(answer) = response {
            let saved = answer
                .request_payload
                .get("documentAuth")
                .and_then(|auth| auth.get("requestedLeaseID"));
            if saved.and_then(Value::as_str) != requested_binding.as_deref()
                || requested_binding.is_none() && saved.is_some()
            {
                return Ok(ToolOutcome::Failed("stale_document_approval".into()));
            }
        }
        let approved = response
            .and_then(|answer| {
                answer
                    .request_payload
                    .get("documentAuth")?
                    .get("approved")?
                    .as_array()
            })
            .cloned()
            .unwrap_or_default();
        let mut processed = Vec::new();
        let mut consumed = false;
        let initial = match self.authorize_document_identity(
            definition,
            input,
            &requested,
            &requested,
            None,
            "requested",
            &approved,
            &mut processed,
            response,
            &mut consumed,
        ) {
            Ok(outcome) => outcome,
            Err(code) => return Ok(ToolOutcome::Failed(code.into())),
        };
        if let Some(outcome) = initial {
            return Ok(outcome);
        }
        if cancel.is_cancelled() {
            return Err(ToolFailure::Cancelled);
        }
        let canonical = match requested.canonicalize() {
            Ok(path) => path,
            Err(_) => return Ok(ToolOutcome::Failed("workspace_access_denied".into())),
        };
        // Capture the resolved lease before any approval check. A revoke and
        // same-path regrant between that check and backend entry must fail
        // acquisition under the old ID rather than silently taking the new one.
        let resolved_binding = if canonical == requested {
            requested_binding.clone()
        } else {
            self.policy.approval_binding_for_path(&canonical)
        };
        if canonical != requested {
            let final_stage = match self.authorize_document_identity(
                definition,
                input,
                &requested,
                &canonical,
                Some(&canonical),
                "resolved",
                &approved,
                &mut processed,
                response,
                &mut consumed,
            ) {
                Ok(outcome) => outcome,
                Err(code) => return Ok(ToolOutcome::Failed(code.into())),
            };
            if let Some(outcome) = final_stage {
                return Ok(outcome);
            }
        }
        if response.is_some() && !consumed
            || approved.len() + usize::from(consumed) != processed.len()
        {
            return Ok(ToolOutcome::Failed("invalid_document_approval".into()));
        }
        if cancel.is_cancelled() {
            return Err(ToolFailure::Cancelled);
        }
        let external_scope = self.external_document_scope(&canonical)?;
        // The requested path and its resolved target can be covered by
        // different host leases. Keep both alive through the document read.
        let _requested_permit = match self
            .policy
            .acquire_execution_permit(&requested, requested_binding.as_deref())
        {
            Ok(permit) => permit,
            Err(code) => return Ok(ToolOutcome::Failed(code.into())),
        };
        let _resolved_permit = if canonical != requested {
            match self
                .policy
                .acquire_execution_permit(&canonical, resolved_binding.as_deref())
            {
                Ok(permit) => permit,
                Err(code) => return Ok(ToolOutcome::Failed(code.into())),
            }
        } else {
            None
        };
        let result = match external_scope {
            Some(scope) => self
                .local
                .invoke_external(tool_id, input, &canonical, &scope, cancel),
            None => self.local.invoke(tool_id, input, Some(&canonical), cancel),
        };
        if cancel.is_cancelled() {
            return Err(ToolFailure::Cancelled);
        }
        match result {
            Ok(value) => Ok(ToolOutcome::Complete(value)),
            Err(BackendFailure::Cancelled) => Err(ToolFailure::Cancelled),
            Err(BackendFailure::Transient) => {
                Err(ToolFailure::Failed("tool backend unavailable".into()))
            }
            Err(BackendFailure::InvalidInput) => {
                Ok(ToolOutcome::Failed("invalid_tool_input".into()))
            }
            Err(BackendFailure::Denied) => Ok(ToolOutcome::Failed("tool_access_denied".into())),
            Err(BackendFailure::Failed) => Ok(ToolOutcome::Failed("tool_failed".into())),
            Err(failure @ (BackendFailure::Reported(_) | BackendFailure::ReportedItem(..))) => Ok(
                ToolOutcome::Failed(failure.reported_text().unwrap_or_default()),
            ),
        }
    }

    fn requested_path(
        &self,
        input: &Map<String, Value>,
        argument: &str,
    ) -> Result<PathBuf, &'static str> {
        let supplied = input
            .get(argument)
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or("invalid_tool_input")?;
        let first = self
            .workspace_roots
            .first()
            .ok_or("workspace_access_denied")?;
        let supplied = Path::new(supplied);
        if supplied
            .components()
            .any(|component| component == Component::ParentDir)
        {
            return Err("workspace_access_denied");
        }
        let candidate = if supplied.is_absolute() {
            supplied.to_path_buf()
        } else {
            first.join(supplied)
        };
        Ok(candidate.components().collect())
    }

    fn external_document_scope(&self, path: &Path) -> Result<Option<PathBuf>, ToolFailure> {
        if self
            .workspace_roots
            .iter()
            .any(|root| path.starts_with(root))
        {
            Ok(None)
        } else {
            path.parent()
                .map(|parent| Some(parent.to_path_buf()))
                .ok_or_else(|| ToolFailure::Failed("document has no parent directory".into()))
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn authorize_document_identity(
        &self,
        definition: &ToolDefinition,
        input: &Map<String, Value>,
        requested: &Path,
        target: &Path,
        canonical: Option<&Path>,
        stage_prefix: &'static str,
        approved: &[Value],
        processed: &mut Vec<Value>,
        response: Option<&ResolvedRequest>,
        consumed: &mut bool,
    ) -> Result<Option<ToolOutcome>, &'static str> {
        let external_scope = if self
            .workspace_roots
            .iter()
            .any(|root| target.starts_with(root))
        {
            None
        } else {
            Some(target.parent().ok_or("workspace_access_denied")?)
        };
        if let Some(scope) = external_scope {
            match self.policy.decide_external_directory(scope) {
                PolicyDecision::Deny => return Err("workspace_access_denied"),
                PolicyDecision::Ask => {
                    let resource = format!("{}/*", scope.display());
                    let stage = format!("{stage_prefix}_external");
                    let pending = self.document_approval_stage(
                        definition,
                        requested,
                        scope,
                        canonical,
                        &stage,
                        "external_directory",
                        &resource,
                        approved,
                        processed,
                        response,
                        consumed,
                    )?;
                    if pending.is_some() {
                        return Ok(pending);
                    }
                }
                PolicyDecision::Allow => {}
            }
        }
        match self.policy.decide(ApprovalContext {
            tool: definition,
            input,
            authorized_path: Some(target),
            input_resource: None,
            approval_identity: None,
        }) {
            PolicyDecision::Deny => Err("approval_denied"),
            PolicyDecision::Allow => Ok(None),
            PolicyDecision::Ask => self.document_approval_stage(
                definition,
                requested,
                target,
                canonical,
                &format!("{stage_prefix}_read"),
                &definition.action,
                &target.to_string_lossy(),
                approved,
                processed,
                response,
                consumed,
            ),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn document_approval_stage(
        &self,
        definition: &ToolDefinition,
        requested: &Path,
        binding_path: &Path,
        canonical: Option<&Path>,
        stage: &str,
        action: &str,
        resource: &str,
        approved: &[Value],
        processed: &mut Vec<Value>,
        response: Option<&ResolvedRequest>,
        consumed: &mut bool,
    ) -> Result<Option<ToolOutcome>, &'static str> {
        let binding = self.policy.approval_binding_for_path(binding_path);
        let mut stage_identity = json!({"stage":stage,"action":action,"resource":resource});
        add_approval_binding(&mut stage_identity, binding.as_deref());
        if let Some(earlier) = approved.get(processed.len()) {
            if *earlier != stage_identity {
                return Err("stale_document_approval");
            }
            processed.push(stage_identity);
            return Ok(None);
        }
        if let Some(answer) = response {
            if !*consumed {
                let auth = answer
                    .request_payload
                    .get("documentAuth")
                    .ok_or("invalid_document_approval")?;
                if answer.kind != RequestKind::Permission
                    || !approval_binding_matches(&answer.request_payload, binding.as_deref())
                    || answer.request_payload.get("tool") != Some(&json!(definition.model_name))
                    || answer.request_payload.get("action") != Some(&json!(action))
                    || answer.request_payload.get("resources") != Some(&json!([resource]))
                    || auth.get("stage") != Some(&json!(stage))
                    || auth.get("requestedPath")
                        != Some(&json!(requested.to_string_lossy().as_ref()))
                    || auth.get("canonicalPath")
                        != Some(&json!(
                            canonical.map(|path| path.to_string_lossy().into_owned())
                        ))
                    || auth.get("approved") != Some(&json!(processed))
                    || !matches!(
                        answer.response.get("decision").and_then(Value::as_str),
                        Some("once" | "allow")
                    )
                {
                    return Err("invalid_document_approval");
                }
                *consumed = true;
                processed.push(stage_identity);
                return Ok(None);
            }
        }
        let mut payload = json!({
            "action": action,
            "resources": [resource],
            "tool": definition.model_name,
            "documentAuth": {
                "stage": stage,
                "requestedPath": requested.to_string_lossy(),
                "canonicalPath": canonical.map(|path| path.to_string_lossy().into_owned()),
                "approved": processed,
            }
        });
        if let Some(answer) = response {
            if *consumed {
                payload["previousPermissionRequest"] = answer.request_payload.clone();
            }
        }
        add_approval_binding(&mut payload, binding.as_deref());
        if let Some(id) = self.policy.approval_binding_for_path(requested) {
            payload["documentAuth"]["requestedLeaseID"] = json!(id);
        }
        Ok(Some(ToolOutcome::Pause {
            kind: RequestKind::Permission,
            payload,
        }))
    }
}

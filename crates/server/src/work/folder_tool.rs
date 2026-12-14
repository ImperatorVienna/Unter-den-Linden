//! `request_folder`: the model asks the user for a local folder. Approving
//! the request means choosing the folder, which joins the conversation's
//! working folders (see `workspace::reply_folder_request`); a conversation
//! without a folder moves into it before the reply's next step, so the same
//! reply goes on with the file and shell tools. A path already inside a
//! working folder needs no decision. In the always mode the conversation's
//! own session is given the folder it named without asking.

use crate::workspace::{self, FOLDER_REQUEST_ACTION};
use crate::{lock_store, ServerState};
use linden_protocol::ToolDefinition;
use linden_session_store::ApprovalMode;
use linden_tool_api::RequestKind;
use linden_tool_api::{
    Cancellation, ResolvedRequest, ToolCall, ToolExecutor, ToolFailure, ToolOutcome,
};
use serde_json::{json, Value};

const NOT_GRANTED: &str =
    "No folder was granted. Ask the user in your reply which folder to use instead.";

pub(crate) fn definition() -> ToolDefinition {
    ToolDefinition {
        name: FOLDER_REQUEST_ACTION.into(),
        description: "Ask the user for access to a local folder, which then becomes a working folder. Use it when the needed files are outside the working folders. Pass path when known; the user may choose another, and the result names the granted folder. If declined, do not ask again for the same purpose.".into(),
        input_schema: json!({
            "type": "object",
            "properties": {
                "reason": {"type": "string", "minLength": 1, "maxLength": 500, "description": "Why you need the folder, in the user's language; shown to the user."},
                "path": {"type": "string", "minLength": 1, "maxLength": 4096, "description": "Absolute path of the folder you need, if known."}
            },
            "required": ["reason"],
            "additionalProperties": false
        }),
    }
}

pub(crate) struct FolderTool {
    state: ServerState,
    session_id: String,
}

impl FolderTool {
    pub(crate) fn new(state: ServerState, session_id: String) -> Self {
        Self { state, session_id }
    }

    /// The answer given without asking: `path` is already inside a working
    /// folder, or in the always mode the conversation's own session is given
    /// `path` itself.
    fn without_asking(&self, path: &str) -> Result<Option<Value>, ToolFailure> {
        let unavailable = || ToolFailure::Failed("session store unavailable".into());
        let mut store = lock_store(&self.state).map_err(|_| unavailable())?;
        if let Some(folder) = workspace::folder_covering(&store, &self.session_id, path) {
            return Ok(Some(json!({
                "directory": folder,
                "message": format!("{path} is already inside the working folder {folder}; use absolute paths inside it."),
            })));
        }
        let own = store
            .get_session(&self.session_id)
            .map_err(|_| unavailable())?
            .is_some_and(|session| session.parent_id.is_none());
        let always = store
            .session_workspace(&self.session_id)
            .map_err(|_| unavailable())?
            .is_some_and(|settings| settings.approval_mode == ApprovalMode::Always);
        if !own || !always {
            return Ok(None);
        }
        // A folder that cannot be used goes to the user instead.
        let Ok((folder, moved)) =
            workspace::add_folder(&self.state, &mut store, &self.session_id, path)
        else {
            return Ok(None);
        };
        drop(store);
        workspace::finish_move(&self.state, moved)
            .map_err(|error| ToolFailure::Failed(error.message.into()))?;
        Ok(Some(granted(Some(path), &folder)))
    }
}

fn granted(requested: Option<&str>, folder: &str) -> Value {
    let same = requested.is_none_or(|path| {
        std::path::Path::new(path)
            .canonicalize()
            .is_ok_and(|path| path.to_string_lossy() == folder)
    });
    let text = if same {
        format!("The user granted access to {folder}. It is now one of this conversation's working folders; use absolute paths inside it.")
    } else {
        let requested = requested.unwrap_or_default();
        format!("The user did not grant the folder you requested ({requested}) and granted {folder} instead. Use {folder} and do not access {requested}. It is now one of this conversation's working folders; use absolute paths inside it.")
    };
    json!({"directory": folder, "message": text})
}

impl ToolExecutor for FolderTool {
    fn execute(
        &mut self,
        call: &ToolCall,
        response: Option<&ResolvedRequest>,
        cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        if cancel.is_cancelled() {
            return Err(ToolFailure::Cancelled);
        }
        let Some(input) = call
            .input
            .as_object()
            .filter(|input| input.keys().all(|key| key == "reason" || key == "path"))
        else {
            return Ok(ToolOutcome::Failed("invalid_input".into()));
        };
        let reason = input
            .get("reason")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|reason| !reason.is_empty() && reason.chars().count() <= 500);
        let path = match input.get("path") {
            None => None,
            Some(Value::String(path)) if !path.is_empty() && path.len() <= 4096 => {
                Some(path.as_str())
            }
            Some(_) => return Ok(ToolOutcome::Failed("invalid_input".into())),
        };
        let Some(reason) = reason else {
            return Ok(ToolOutcome::Failed("invalid_input".into()));
        };
        if let Some(answer) = response {
            let folder = (answer.kind == RequestKind::Permission
                && matches!(
                    answer.response["decision"].as_str(),
                    Some("once" | "always")
                ))
            .then(|| answer.response["directory"].as_str())
            .flatten();
            return Ok(match folder {
                Some(folder) => ToolOutcome::Complete(granted(path, folder)),
                None => ToolOutcome::Failed(NOT_GRANTED.into()),
            });
        }
        if let Some(path) = path {
            if let Some(answer) = self.without_asking(path)? {
                return Ok(ToolOutcome::Complete(answer));
            }
        }
        Ok(ToolOutcome::Pause {
            kind: RequestKind::Permission,
            payload: json!({
                "action": FOLDER_REQUEST_ACTION,
                "resources": [path.unwrap_or("*")],
                "reason": reason,
                "tool": FOLDER_REQUEST_ACTION,
            }),
        })
    }
}

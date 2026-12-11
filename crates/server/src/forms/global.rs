//! Global MCP forms in the old engine's shape. Two sources share it:
//! live rmcp elicitation callbacks (process-local, gone when the callback is),
//! and durable MCP input-required questions of a paused tool call, which are
//! answered through the same request reply path as any session question.

use crate::{lock_store, new_id, parse_body, ApiError, ServerState};
use axum::extract::{rejection::JsonRejection, Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use linden_mcp_runtime::{ElicitationHandler, PolicyFuture};
use linden_session_store::RequestRecord;
use rmcp::model::{ElicitRequestParams, ElicitResult, ElicitationAction, InputRequest};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use tokio::sync::{broadcast, oneshot};

const MAX_LIVE_FORMS: usize = 128;
const MAX_FORM_BYTES: usize = 32 * 1024;
const MAX_ANSWER_BYTES: usize = 32 * 1024;
const MAX_FIELDS: usize = 32;
const MAX_HISTORY: usize = 512;

struct Entry {
    form: Value,
    requested_schema: Value,
    state: Value,
    sender: Option<oneshot::Sender<ElicitResult>>,
}

#[derive(Clone)]
pub(crate) struct GlobalForms {
    entries: Arc<Mutex<HashMap<String, Entry>>>,
    events: broadcast::Sender<Value>,
}

impl GlobalForms {
    pub(crate) fn new(events: broadcast::Sender<Value>) -> Self {
        Self {
            entries: Arc::new(Mutex::new(HashMap::new())),
            events,
        }
    }

    fn publish(&self, kind: &str, data: Value) {
        let _ = self
            .events
            .send(json!({"id":new_id("evt_"),"type":kind,"data":data}));
    }

    fn close_abandoned(entries: &mut HashMap<String, Entry>) -> Vec<String> {
        let mut closed = Vec::new();
        for (id, entry) in entries.iter_mut() {
            if entry.state["status"] == "pending"
                && entry.sender.as_ref().is_none_or(oneshot::Sender::is_closed)
            {
                entry.sender.take();
                entry.state = json!({"status":"cancelled"});
                closed.push(id.clone());
            }
        }
        closed
    }

    fn list(&self) -> Result<Vec<Value>, ApiError> {
        let mut entries = self.entries.lock().map_err(|_| ApiError::unavailable())?;
        let closed = Self::close_abandoned(&mut entries);
        let mut forms = entries
            .values()
            .filter(|entry| entry.state["status"] == "pending")
            .map(|entry| entry.form.clone())
            .collect::<Vec<_>>();
        forms.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
        drop(entries);
        for id in closed {
            self.publish("form.cancelled", json!({"id":id,"sessionID":"global"}));
        }
        Ok(forms)
    }

    fn get(&self, id: &str) -> Result<Value, ApiError> {
        let mut entries = self.entries.lock().map_err(|_| ApiError::unavailable())?;
        let closed = Self::close_abandoned(&mut entries);
        let entry = entries.get(id).ok_or_else(|| missing(id))?;
        let mut form = entry.form.clone();
        form["state"] = entry.state.clone();
        drop(entries);
        for id in closed {
            self.publish("form.cancelled", json!({"id":id,"sessionID":"global"}));
        }
        Ok(form)
    }

    fn settle(&self, id: &str, answer: Option<Map<String, Value>>) -> Result<(), ApiError> {
        let mut entries = self.entries.lock().map_err(|_| ApiError::unavailable())?;
        let entry = entries.get_mut(id).ok_or_else(|| missing(id))?;
        if entry.state["status"] != "pending" {
            return Err(settled(id));
        }
        if let Some(answer) = &answer {
            let fields = entry.form["fields"]
                .as_array()
                .ok_or_else(ApiError::unavailable)?;
            if !serde_json::to_vec(answer).is_ok_and(|bytes| bytes.len() <= MAX_ANSWER_BYTES)
                || !crate::forms::validation::valid_mcp_answer(fields, answer)
                || !valid_requested_answer(&entry.requested_schema, answer)
            {
                return Err(invalid(id));
            }
        }
        let sender = entry.sender.take().ok_or_else(|| settled(id))?;
        if sender.is_closed() {
            entry.state = json!({"status":"cancelled"});
            drop(entries);
            self.publish("form.cancelled", json!({"id":id,"sessionID":"global"}));
            return Err(settled(id));
        }
        let response = match &answer {
            Some(answer) => ElicitResult::new(ElicitationAction::Accept)
                .with_content(Value::Object(answer.clone())),
            None => ElicitResult::new(ElicitationAction::Cancel),
        };
        if sender.send(response).is_err() {
            entry.state = json!({"status":"cancelled"});
            drop(entries);
            self.publish("form.cancelled", json!({"id":id,"sessionID":"global"}));
            return Err(settled(id));
        }
        entry.state = match &answer {
            Some(answer) => json!({"status":"answered","answer":answer}),
            None => json!({"status":"cancelled"}),
        };
        drop(entries);
        match answer {
            Some(answer) => self.publish(
                "form.replied",
                json!({"id":id,"sessionID":"global","answer":answer}),
            ),
            None => self.publish("form.cancelled", json!({"id":id,"sessionID":"global"})),
        }
        Ok(())
    }

    fn disconnected(&self, id: &str) {
        let changed = if let Ok(mut entries) = self.entries.lock() {
            if let Some(entry) = entries.get_mut(id) {
                if entry.state["status"] == "pending" {
                    entry.sender.take();
                    entry.state = json!({"status":"cancelled"});
                    true
                } else {
                    false
                }
            } else {
                false
            }
        } else {
            false
        };
        if changed {
            self.publish("form.cancelled", json!({"id":id,"sessionID":"global"}));
        }
    }
}

struct LiveGuard {
    forms: GlobalForms,
    id: String,
}

impl Drop for LiveGuard {
    fn drop(&mut self) {
        self.forms.disconnected(&self.id);
    }
}

impl ElicitationHandler for GlobalForms {
    fn respond<'a>(
        &'a self,
        server_id: &'a str,
        request: ElicitRequestParams,
    ) -> PolicyFuture<'a, ElicitResult> {
        Box::pin(async move {
            let Some((form, requested_schema)) = project_form(server_id, request) else {
                return ElicitResult::new(ElicitationAction::Decline);
            };
            let id = form["id"].as_str().expect("generated form id").to_owned();
            let (sender, receiver) = oneshot::channel();
            {
                let Ok(mut entries) = self.entries.lock() else {
                    return ElicitResult::new(ElicitationAction::Decline);
                };
                if entries
                    .values()
                    .filter(|entry| entry.state["status"] == "pending")
                    .count()
                    >= MAX_LIVE_FORMS
                {
                    return ElicitResult::new(ElicitationAction::Decline);
                }
                if entries.len() >= MAX_HISTORY {
                    entries.retain(|_, entry| entry.state["status"] == "pending");
                }
                entries.insert(
                    id.clone(),
                    Entry {
                        form: form.clone(),
                        requested_schema,
                        state: json!({"status":"pending"}),
                        sender: Some(sender),
                    },
                );
            }
            let _guard = LiveGuard {
                forms: self.clone(),
                id,
            };
            self.publish("form.created", json!({"form":form}));
            receiver
                .await
                .unwrap_or_else(|_| ElicitResult::new(ElicitationAction::Cancel))
        })
    }
}

fn project_form(server_id: &str, request: ElicitRequestParams) -> Option<(Value, Value)> {
    let ElicitRequestParams::FormElicitationParams {
        message,
        requested_schema,
        ..
    } = request
    else {
        return None;
    };
    if message.len() > 4_096 || server_id.len() > 256 {
        return None;
    }
    let schema = serde_json::to_value(&requested_schema).ok()?;
    if serde_json::to_vec(&schema).ok()?.len() > MAX_FORM_BYTES {
        return None;
    }
    let properties = schema["properties"].as_object()?;
    if properties.is_empty() || properties.len() > MAX_FIELDS {
        return None;
    }
    let required: HashSet<&str> = match schema["required"].as_array() {
        Some(values) => values.iter().map(Value::as_str).collect::<Option<_>>()?,
        None => HashSet::new(),
    };
    let keys = requested_schema
        .property_order
        .clone()
        .unwrap_or_else(|| properties.keys().cloned().collect());
    if keys.len() != properties.len() || required.iter().any(|key| !properties.contains_key(*key)) {
        return None;
    }
    let fields = keys
        .iter()
        .map(|key| project_field(key, properties.get(key)?, required.contains(key.as_str())))
        .collect::<Option<Vec<_>>>()?;
    if !crate::forms::validation::valid_fields(&fields) {
        return None;
    }
    let form = mcp_form(&new_id("frm_mcp_"), server_id, &message, fields)?;
    Some((form, schema))
}

/// The shape the old engine gave every MCP elicitation form.
fn mcp_form(id: &str, server_id: &str, message: &str, fields: Vec<Value>) -> Option<Value> {
    let form = json!({
        "id":id,
        "sessionID":"global",
        "title":format!("{server_id} is requesting input"),
        "metadata":{"kind":"mcp-elicitation","server":server_id,"message":message},
        "fields":fields,
    });
    (serde_json::to_vec(&form).ok()?.len() <= MAX_FORM_BYTES).then_some(form)
}

/// One form for a paused tool call: the fields of all its input requests,
/// keyed by input request so an answer splits back into `inputResponses`.
/// Requests whose field names collide are not projected.
struct InputForm {
    session_id: String,
    form: Value,
    schemas: Vec<(String, Value)>,
}

fn project_input_request(record: &RequestRecord) -> Option<InputForm> {
    let request = record.payload.get("request")?;
    let server_id = request.get("serverId")?.as_str()?;
    let requests = request.get("inputRequests")?.as_object()?;
    if requests.is_empty() || requests.len() > MAX_FIELDS {
        return None;
    }
    let mut fields = Vec::new();
    let mut messages = Vec::new();
    let mut schemas = Vec::new();
    for (key, value) in requests {
        let InputRequest::Elicitation(item) = serde_json::from_value(value.clone()).ok()? else {
            return None;
        };
        if let ElicitRequestParams::FormElicitationParams { message, .. } = &item.params {
            messages.push(message.clone());
        }
        let (form, schema) = project_form(server_id, item.params)?;
        fields.extend(form["fields"].as_array()?.iter().cloned());
        schemas.push((key.clone(), schema));
    }
    if fields.len() > MAX_FIELDS || !crate::forms::validation::valid_fields(&fields) {
        return None;
    }
    let form = mcp_form(&record.id, server_id, &messages.join("\n\n"), fields)?;
    Some(InputForm {
        session_id: record.session_id.clone(),
        form,
        schemas,
    })
}

fn input_forms(state: &ServerState) -> Result<Vec<InputForm>, ApiError> {
    Ok(lock_store(state)?
        .pending_mcp_input_requests()?
        .iter()
        .filter_map(project_input_request)
        .collect())
}

/// Turns a form answer (or a cancel) into the keyed MCP input responses and
/// settles the paused request through the ordinary reply path.
async fn settle_input_form(
    state: ServerState,
    input: InputForm,
    answer: Option<Map<String, Value>>,
) -> Result<(), ApiError> {
    let id = input.form["id"].as_str().unwrap_or_default().to_owned();
    let mut responses = Map::new();
    match &answer {
        Some(answer) => {
            let fields = input.form["fields"]
                .as_array()
                .ok_or_else(ApiError::unavailable)?;
            if !serde_json::to_vec(answer).is_ok_and(|bytes| bytes.len() <= MAX_ANSWER_BYTES)
                || !crate::forms::validation::valid_mcp_answer(fields, answer)
            {
                return Err(invalid(&id));
            }
            for (key, schema) in &input.schemas {
                let properties = schema["properties"]
                    .as_object()
                    .ok_or_else(ApiError::unavailable)?;
                let content = answer
                    .iter()
                    .filter(|(name, _)| properties.contains_key(*name))
                    .map(|(name, value)| (name.clone(), value.clone()))
                    .collect::<Map<_, _>>();
                if !valid_requested_answer(schema, &content) {
                    return Err(invalid(&id));
                }
                responses.insert(key.clone(), json!({"action":"accept","content":content}));
            }
        }
        None => {
            for (key, _) in &input.schemas {
                responses.insert(key.clone(), json!({"action":"cancel"}));
            }
        }
    }
    let _resolved = crate::reply_request(
        State(state.clone()),
        Path((input.session_id, id.clone())),
        Ok(Json(crate::ReplyInput {
            response: json!({"inputResponses":responses}),
        })),
    )
    .await?;
    match answer {
        Some(answer) => state.global_forms.publish(
            "form.replied",
            json!({"id":id,"sessionID":"global","answer":answer}),
        ),
        None => state
            .global_forms
            .publish("form.cancelled", json!({"id":id,"sessionID":"global"})),
    }
    Ok(())
}

fn project_field(key: &str, schema: &Value, required: bool) -> Option<Value> {
    let object = schema.as_object()?;
    let allowed = match schema["type"].as_str()? {
        "string" => &[
            "type",
            "title",
            "description",
            "minLength",
            "maxLength",
            "format",
            "default",
            "enum",
            "enumNames",
            "oneOf",
        ][..],
        "number" | "integer" => &[
            "type",
            "title",
            "description",
            "minimum",
            "maximum",
            "default",
        ][..],
        "boolean" => &["type", "title", "description", "default"][..],
        "array" => &[
            "type",
            "title",
            "description",
            "minItems",
            "maxItems",
            "items",
            "default",
        ][..],
        _ => return None,
    };
    if object.keys().any(|key| !allowed.contains(&key.as_str())) {
        return None;
    }
    let mut field = json!({"key":key,"required":required});
    for name in [
        "title",
        "description",
        "default",
        "format",
        "minLength",
        "maxLength",
        "minimum",
        "maximum",
        "minItems",
        "maxItems",
    ] {
        if let Some(value) = schema.get(name) {
            field[name] = value.clone();
        }
    }
    match schema["type"].as_str()? {
        "boolean" => field["type"] = json!("boolean"),
        "number" => field["type"] = json!("number"),
        "integer" => field["type"] = json!("integer"),
        "string" => {
            field["type"] = json!("string");
            if let Some(options) = choices(schema, "oneOf", "enum")? {
                field["options"] = Value::Array(options);
                field["custom"] = json!(false);
            }
        }
        "array" => {
            field["type"] = json!("multiselect");
            let items = schema["items"].as_object()?;
            if items.get("type").is_some_and(|value| value != "string") {
                return None;
            }
            if items
                .keys()
                .any(|key| !matches!(key.as_str(), "type" | "enum" | "anyOf"))
            {
                return None;
            }
            field["options"] = Value::Array(choices(&schema["items"], "anyOf", "enum")??);
            field["custom"] = json!(false);
        }
        _ => return None,
    }
    Some(field)
}

fn choices(schema: &Value, titled: &str, plain: &str) -> Option<Option<Vec<Value>>> {
    if let Some(values) = schema.get(titled) {
        let values = values.as_array()?;
        return Some(Some(
            values
                .iter()
                .map(|value| {
                    Some(json!({
                        "value":value.get("const")?.as_str()?,
                        "label":value.get("title")?.as_str()?,
                    }))
                })
                .collect::<Option<Vec<_>>>()?,
        ));
    }
    if let Some(values) = schema.get(plain) {
        return Some(Some(
            values
                .as_array()?
                .iter()
                .map(|value| {
                    let text = value.as_str()?;
                    Some(json!({"value":text,"label":text}))
                })
                .collect::<Option<Vec<_>>>()?,
        ));
    }
    Some(None)
}

fn valid_requested_answer(schema: &Value, answer: &Map<String, Value>) -> bool {
    let Some(properties) = schema["properties"].as_object() else {
        return false;
    };
    let required = schema["required"].as_array();
    if answer.keys().any(|key| !properties.contains_key(key)) {
        return false;
    }
    if required.is_some_and(|keys| {
        keys.iter()
            .any(|key| key.as_str().is_none_or(|key| !answer.contains_key(key)))
    }) {
        return false;
    }
    answer.iter().all(|(key, value)| {
        let property = &properties[key];
        match property["type"].as_str() {
            Some("string") => {
                let Some(text) = value.as_str() else {
                    return false;
                };
                let length = text.chars().count() as u64;
                !property["minLength"]
                    .as_u64()
                    .is_some_and(|min| length < min)
                    && !property["maxLength"]
                        .as_u64()
                        .is_some_and(|max| length > max)
                    && choices(property, "oneOf", "enum").is_some_and(|options| {
                        options.is_none_or(|options| {
                            options
                                .iter()
                                .any(|option| option["value"] == value.clone())
                        })
                    })
            }
            Some("integer") => {
                let Some(number) = value.as_i64() else {
                    return false;
                };
                !property["minimum"].as_i64().is_some_and(|min| number < min)
                    && !property["maximum"].as_i64().is_some_and(|max| number > max)
            }
            Some("number") => {
                let Some(number) = value.as_f64() else {
                    return false;
                };
                number.is_finite()
                    && !property["minimum"].as_f64().is_some_and(|min| number < min)
                    && !property["maximum"].as_f64().is_some_and(|max| number > max)
            }
            Some("boolean") => value.is_boolean(),
            Some("array") => {
                let Some(values) = value.as_array() else {
                    return false;
                };
                let length = values.len() as u64;
                !property["minItems"]
                    .as_u64()
                    .is_some_and(|min| length < min)
                    && !property["maxItems"]
                        .as_u64()
                        .is_some_and(|max| length > max)
                    && choices(&property["items"], "anyOf", "enum").is_some_and(|options| {
                        options.is_some_and(|options| {
                            values.iter().all(|value| {
                                value.is_string()
                                    && options
                                        .iter()
                                        .any(|option| option["value"] == value.clone())
                            })
                        })
                    })
            }
            _ => false,
        }
    })
}

fn missing(id: &str) -> ApiError {
    ApiError {
        status: StatusCode::NOT_FOUND,
        tag: "FormNotFoundError",
        message: "Form not found",
        id: Some(id.to_owned()),
    }
}
fn settled(id: &str) -> ApiError {
    ApiError {
        status: StatusCode::CONFLICT,
        tag: "FormAlreadySettledError",
        message: "Form already settled",
        id: Some(id.to_owned()),
    }
}
fn invalid(id: &str) -> ApiError {
    ApiError {
        status: StatusCode::BAD_REQUEST,
        tag: "FormInvalidAnswerError",
        message: "Invalid form answer",
        id: Some(id.to_owned()),
    }
}

pub(crate) async fn list(State(state): State<ServerState>) -> Result<Json<Value>, ApiError> {
    let mut forms = state.global_forms.list()?;
    forms.extend(input_forms(&state)?.into_iter().map(|input| input.form));
    Ok(Json(json!({"data":forms})))
}

pub(crate) async fn get(
    State(state): State<ServerState>,
    Path(form_id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    match state.global_forms.get(&form_id) {
        Err(error) if error.status == StatusCode::NOT_FOUND => {
            let mut form = input_form(&state, &form_id)?.form;
            form["state"] = json!({"status":"pending"});
            Ok(Json(json!({"data":form})))
        }
        result => Ok(Json(json!({"data":result?}))),
    }
}

fn input_form(state: &ServerState, form_id: &str) -> Result<InputForm, ApiError> {
    input_forms(state)?
        .into_iter()
        .find(|input| input.form["id"] == form_id)
        .ok_or_else(|| missing(form_id))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReplyInput {
    answer: Map<String, Value>,
}

pub(crate) async fn reply(
    State(state): State<ServerState>,
    Path(form_id): Path<String>,
    input: Result<Json<ReplyInput>, JsonRejection>,
) -> Result<StatusCode, ApiError> {
    let input = parse_body(input)?;
    match state
        .global_forms
        .settle(&form_id, Some(input.answer.clone()))
    {
        Err(error) if error.status == StatusCode::NOT_FOUND => {
            let input_form = input_form(&state, &form_id)?;
            settle_input_form(state, input_form, Some(input.answer)).await?;
        }
        result => result?,
    }
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn cancel(
    State(state): State<ServerState>,
    Path(form_id): Path<String>,
    Query(_query): Query<HashMap<String, String>>,
) -> Result<StatusCode, ApiError> {
    match state.global_forms.settle(&form_id, None) {
        Err(error) if error.status == StatusCode::NOT_FOUND => {
            let input_form = input_form(&state, &form_id)?;
            settle_input_form(state, input_form, None).await?;
        }
        result => result?,
    }
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn projects_format_and_enum_without_weakening_answers() {
        let request: ElicitRequestParams = serde_json::from_value(json!({
            "mode":"form", "message":"Contact",
            "requestedSchema":{
                "type":"object",
                "properties":{
                    "email":{"type":"string","format":"email"},
                    "color":{"type":"string","enum":["red","blue"]}
                },
                "required":["email","color"]
            }
        }))
        .unwrap();
        let (form, schema) = project_form("ordinary_service", request).unwrap();
        let fields = form["fields"].as_array().unwrap();
        assert!(fields.iter().any(|field| field["format"] == "email"));
        assert!(fields
            .iter()
            .any(|field| field["options"][0]["value"] == "red"));
        let good = json!({"email":"a@example.com","color":"red"});
        assert!(crate::forms::validation::valid_answer(
            fields,
            good.as_object().unwrap()
        ));
        assert!(valid_requested_answer(&schema, good.as_object().unwrap()));
        let bad_email = json!({"email":"invalid","color":"red"});
        assert!(!crate::forms::validation::valid_answer(
            fields,
            bad_email.as_object().unwrap()
        ));
        let bad_choice = json!({"email":"a@example.com","color":"green"});
        assert!(!valid_requested_answer(
            &schema,
            bad_choice.as_object().unwrap()
        ));
    }

    #[test]
    fn mcp_string_length_counts_unicode_scalars() {
        let request: ElicitRequestParams = serde_json::from_value(json!({
            "mode":"form", "message":"One character",
            "requestedSchema":{
                "type":"object",
                "properties":{"symbol":{"type":"string","minLength":1,"maxLength":1}},
                "required":["symbol"]
            }
        }))
        .unwrap();
        let (form, schema) = project_form("ordinary_service", request).unwrap();
        let fields = form["fields"].as_array().unwrap();
        let answer = json!({"symbol":"😀"});
        let answer = answer.as_object().unwrap();
        assert!(!crate::forms::validation::valid_answer(fields, answer));
        assert!(crate::forms::validation::valid_mcp_answer(fields, answer));
        assert!(valid_requested_answer(&schema, answer));
    }

    #[test]
    fn url_and_oversized_messages_are_not_projected() {
        let url = ElicitRequestParams::UrlElicitationParams {
            meta: None,
            message: "Open".into(),
            url: "https://example.com".into(),
            elicitation_id: String::new(),
        };
        assert!(project_form("ordinary_service", url).is_none());
        let request: ElicitRequestParams = serde_json::from_value(json!({
            "mode":"form", "message":"x".repeat(4_097),
            "requestedSchema":{"type":"object","properties":{"x":{"type":"string"}}}
        }))
        .unwrap();
        assert!(project_form("ordinary_service", request).is_none());
    }

    fn input_record(requests: Value) -> RequestRecord {
        RequestRecord {
            id: "req:ses_a:call_1".into(),
            session_id: "ses_a".into(),
            kind: linden_tool_api::RequestKind::Question,
            payload: json!({"request":{
                "type":"mcp_input_required","serverId":"image_generation",
                "toolName":"generate_image","inputRequests":requests,
            }}),
            status: linden_session_store::RequestStatus::Pending,
            response: None,
            created_at_ms: 0,
            resolved_at_ms: None,
        }
    }

    fn elicitation(message: &str, field: &str) -> Value {
        json!({"method":"elicitation/create","params":{
            "mode":"form","message":message,
            "requestedSchema":{"type":"object",
                "properties":{field:{"type":"string","enum":["a","b"]}},
                "required":[field]}
        }})
    }

    #[test]
    fn paused_tool_questions_use_the_old_engine_form_shape() {
        let record = input_record(json!({
            "model":elicitation("Pick a model", "model"),
            "size":elicitation("Pick a size", "size"),
        }));
        let input = project_input_request(&record).unwrap();
        assert_eq!(input.session_id, "ses_a");
        assert_eq!(input.form["id"], "req:ses_a:call_1");
        assert_eq!(input.form["sessionID"], "global");
        assert_eq!(input.form["title"], "image_generation is requesting input");
        assert_eq!(input.form["metadata"]["kind"], "mcp-elicitation");
        assert_eq!(input.form["metadata"]["server"], "image_generation");
        assert_eq!(input.form["fields"].as_array().unwrap().len(), 2);
        assert_eq!(input.schemas.len(), 2);
    }

    #[test]
    fn colliding_field_names_are_not_projected() {
        let record = input_record(json!({
            "first":elicitation("One", "model"),
            "second":elicitation("Two", "model"),
        }));
        assert!(project_input_request(&record).is_none());
    }
}

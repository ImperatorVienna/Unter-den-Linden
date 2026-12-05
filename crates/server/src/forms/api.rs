//! Bounded Form HTTP projection for executor-owned native questions.
//! The executor request is the durable source of truth; no second form store is
//! created. MCP elicitation and independently created forms are not projected.

use crate::{lock_store, new_id, now_ms, parse_body, turn, ApiError, ServerState};
use axum::extract::{rejection::JsonRejection, Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use linden_session_store::{FormRecord, RequestRecord, RequestStatus, StoreError};
use linden_tool_api::RequestKind;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::collections::HashMap;

const ID_PREFIX: &str = "frm_q_";

fn form_id(request_id: &str) -> String {
    let mut id = String::from(ID_PREFIX);
    for byte in request_id.as_bytes() {
        use std::fmt::Write;
        write!(&mut id, "{byte:02x}").expect("writing to String cannot fail");
    }
    id
}

fn request_id(id: &str) -> Option<String> {
    let hex = id.strip_prefix(ID_PREFIX)?;
    if hex.len() % 2 != 0 || hex.len() > 2_048 {
        return None;
    }
    let mut bytes = Vec::with_capacity(hex.len() / 2);
    for pair in hex.as_bytes().as_chunks::<2>().0 {
        let hi = (pair[0] as char).to_digit(16)?;
        let lo = (pair[1] as char).to_digit(16)?;
        bytes.push(((hi << 4) | lo) as u8);
    }
    let decoded = String::from_utf8(bytes).ok()?;
    decoded.starts_with("req:").then_some(decoded)
}

pub(crate) fn compaction_owned(request: &RequestRecord) -> bool {
    request.kind == RequestKind::Question
        && request.id.starts_with("req:compaction:")
        && request.payload["owner"] == "compaction"
}

fn questions(request: &RequestRecord) -> Option<&[Value]> {
    let input = request.payload.get("request")?;
    let native_tool =
        request.id.starts_with("req:") && request.payload["tool_call"]["name"] == "question";
    (request.kind == RequestKind::Question
        && (native_tool || compaction_owned(request))
        && linden_tool_router::question::valid_input(input))
    .then(|| {
        input
            .get("questions")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
    })?
}

pub(crate) fn info(request: &RequestRecord) -> Option<Value> {
    let fields = questions(request)?
        .iter()
        .enumerate()
        .map(|(index, question)| {
            let options = question["options"]
                .as_array()
                .expect("valid question input")
                .iter()
                .map(|option| {
                    json!({
                        "value": option["label"],
                        "label": option["label"],
                        "description": option["description"],
                    })
                })
                .collect::<Vec<_>>();
            json!({
                "key": format!("q{index}"),
                "title": question["header"],
                "description": question["question"],
                "type": if question["multiple"] == true { "multiselect" } else { "string" },
                "options": options,
                "custom": !compaction_owned(request),
            })
        })
        .collect::<Vec<_>>();
    Some(json!({
        "id": form_id(&request.id),
        "sessionID": request.session_id,
        "title": if compaction_owned(request) { "Compaction failed" } else { "Questions" },
        // A compaction question carries why the summary failed (see turn.rs
        // `compaction_failure`), so the host can say it in the user's language.
        "metadata": if compaction_owned(request) {
            json!({"kind": "compaction", "failure": request.payload["failure"]})
        } else {
            json!({"kind": "question"})
        },
        "fields": fields,
    }))
}

fn error(id: &str, status: StatusCode, tag: &'static str, message: &'static str) -> ApiError {
    ApiError {
        status,
        tag,
        message,
        id: Some(id.to_owned()),
    }
}

fn missing(id: &str) -> ApiError {
    error(
        id,
        StatusCode::NOT_FOUND,
        "FormNotFoundError",
        "Form not found",
    )
}

fn settled(id: &str) -> ApiError {
    error(
        id,
        StatusCode::CONFLICT,
        "FormAlreadySettledError",
        "Form already settled",
    )
}

fn invalid(id: &str) -> ApiError {
    error(
        id,
        StatusCode::BAD_REQUEST,
        "FormInvalidAnswerError",
        "Invalid form answer",
    )
}

fn lookup(state: &ServerState, session_id: &str, id: &str) -> Result<RequestRecord, ApiError> {
    if session_id == "global" {
        return Err(ApiError::unavailable_reason(
            "Global MCP elicitation forms are not implemented",
        ));
    }
    let source_id = request_id(id).ok_or_else(|| missing(id))?;
    let store = lock_store(state)?;
    // A form owned by another session must be indistinguishable from a missing
    // form, matching the old requireOwnedForm handler.
    let request = match store.request(session_id, &source_id) {
        Ok(Some(request)) => request,
        Ok(None) | Err(linden_session_store::StoreError::Conflict(_)) => return Err(missing(id)),
        Err(error) => return Err(error.into()),
    };
    info(&request).ok_or_else(|| missing(id))?;
    Ok(request)
}

fn form_answer(questions: &[Value], answer: &Map<String, Value>) -> Option<Value> {
    if answer.keys().any(|key| {
        key.strip_prefix('q')
            .and_then(|index| index.parse::<usize>().ok())
            .is_none_or(|index| index >= questions.len() || key != &format!("q{index}"))
    }) {
        return None;
    }
    let answers = questions
        .iter()
        .enumerate()
        .map(|(index, question)| match answer.get(&format!("q{index}")) {
            None => Some(json!([])),
            Some(Value::String(value)) if question["multiple"] != true => Some(json!([value])),
            Some(Value::Array(values))
                if question["multiple"] == true && values.iter().all(Value::is_string) =>
            {
                Some(Value::Array(values.clone()))
            }
            _ => None,
        })
        .collect::<Option<Vec<_>>>()?;
    Some(json!({"answers": answers}))
}

fn answer_from_response(questions: &[Value], response: &Value) -> Option<Map<String, Value>> {
    if !linden_tool_router::question::valid_answer(&json!({"questions": questions}), response) {
        return None;
    }
    let mut answer = Map::new();
    for (index, (question, values)) in questions
        .iter()
        .zip(response["answers"].as_array()?)
        .enumerate()
    {
        let values = values.as_array()?;
        if values.is_empty() {
            continue;
        }
        answer.insert(
            format!("q{index}"),
            if question["multiple"] == true {
                Value::Array(values.clone())
            } else {
                values[0].clone()
            },
        );
    }
    Some(answer)
}

fn independent_detail(record: &FormRecord) -> Value {
    let mut form = record.form.clone();
    form["state"] = record.state.clone();
    form
}

fn independent_lookup(
    state: &ServerState,
    session_id: &str,
    id: &str,
) -> Result<FormRecord, ApiError> {
    lock_store(state)?
        .form(session_id, id)?
        .ok_or_else(|| missing(id))
}

fn independent_answer(record: &FormRecord, answer: &Map<String, Value>) -> bool {
    record.form["fields"]
        .as_array()
        .is_some_and(|fields| crate::forms::validation::valid_answer(fields, answer))
}

fn create_input(input: Value, session_id: &str) -> Result<Value, ApiError> {
    let object = input
        .as_object()
        .ok_or_else(|| ApiError::invalid("Invalid form"))?;
    if object
        .keys()
        .any(|key| !matches!(key.as_str(), "id" | "title" | "metadata" | "fields"))
    {
        return Err(ApiError::invalid("Invalid form"));
    }
    let id = match object.get("id") {
        None => new_id("frm_"),
        Some(Value::String(id))
            if id.starts_with("frm_") && id.len() > 4 && !id.starts_with(ID_PREFIX) =>
        {
            id.clone()
        }
        _ => return Err(ApiError::invalid("Invalid form ID")),
    };
    let title = object
        .get("title")
        .and_then(Value::as_str)
        .ok_or_else(|| ApiError::invalid("Invalid form title"))?;
    let fields = object
        .get("fields")
        .and_then(Value::as_array)
        .ok_or_else(|| ApiError::invalid("Invalid form fields"))?;
    if !crate::forms::validation::valid_fields(fields) {
        return Err(ApiError::invalid("Invalid form fields"));
    }
    let mut form = json!({"id":id,"sessionID":session_id,"title":title,"fields":fields});
    if let Some(metadata) = object.get("metadata") {
        if !metadata.is_object() {
            return Err(ApiError::invalid("Invalid form metadata"));
        }
        form["metadata"] = metadata.clone();
    }
    Ok(form)
}

pub(crate) async fn create(
    State(state): State<ServerState>,
    Path(id): Path<String>,
    input: Result<Json<Value>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    if id == "global" {
        return Err(ApiError::unavailable_reason(
            "Global MCP elicitation forms are not implemented",
        ));
    }
    let form = create_input(parse_body(input)?, &id)?;
    let recorded = {
        let mut store = lock_store(&state)?;
        if store.get_session(&id)?.is_none() {
            return Err(ApiError::session_not_found(id));
        }
        store.create_form(&id, form.clone(), now_ms())?
    };
    state.publish("form.created", json!({"form":recorded.form}));
    Ok(Json(json!({"data":recorded.form})))
}

pub(crate) async fn list(
    State(state): State<ServerState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    if id == "global" {
        return Err(ApiError::unavailable_reason(
            "Global MCP elicitation forms are not implemented",
        ));
    }
    let store = lock_store(&state)?;
    let requests = store.pending_requests(&id)?;
    let mut data = requests
        .iter()
        .filter_map(|request| info(request).map(|form| (request.created_at_ms, form)))
        .collect::<Vec<_>>();
    data.extend(
        store
            .pending_forms(&id)?
            .into_iter()
            .map(|record| (record.created_at_ms, record.form)),
    );
    data.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| a.1["id"].as_str().cmp(&b.1["id"].as_str()))
    });
    Ok(Json(
        json!({"data":data.into_iter().map(|(_,form)|form).collect::<Vec<_>>()}),
    ))
}

pub(crate) async fn get(
    State(state): State<ServerState>,
    Path((id, form_id)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    if !form_id.starts_with(ID_PREFIX) {
        let record = independent_lookup(&state, &id, &form_id)?;
        return Ok(Json(json!({"data":independent_detail(&record)})));
    }
    let request = lookup(&state, &id, &form_id)?;
    let mut form = info(&request).ok_or_else(|| missing(&form_id))?;
    let state = match request.status {
        RequestStatus::Pending => json!({"status":"pending"}),
        RequestStatus::Resolved => {
            let response = request
                .response
                .as_ref()
                .ok_or_else(ApiError::unavailable)?;
            if let Some(answer) =
                answer_from_response(questions(&request).expect("projected"), response)
            {
                json!({"status":"answered","answer":answer})
            } else if response.get("cancelled") == Some(&Value::Bool(true)) {
                let mut state = json!({"status":"cancelled"});
                if let Some(message) = response.get("message") {
                    state["message"] = message.clone();
                }
                state
            } else {
                return Err(ApiError::unavailable_reason(
                    "Question response cannot be projected as a form",
                ));
            }
        }
    };
    form["state"] = state;
    Ok(Json(json!({"data":form})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReplyInput {
    answer: Map<String, Value>,
}

pub(crate) async fn reply(
    State(state): State<ServerState>,
    Path((id, form_id)): Path<(String, String)>,
    input: Result<Json<ReplyInput>, JsonRejection>,
) -> Result<StatusCode, ApiError> {
    let input = parse_body(input)?;
    if !form_id.starts_with(ID_PREFIX) {
        let record = independent_lookup(&state, &id, &form_id)?;
        if record.state["status"] != "pending" {
            return Err(settled(&form_id));
        }
        if !independent_answer(&record, &input.answer) {
            return Err(invalid(&form_id));
        }
        let settled_form = {
            let mut store = lock_store(&state)?;
            store
                .settle_form(
                    &id,
                    &form_id,
                    json!({"status":"answered","answer":input.answer}),
                    now_ms(),
                )
                .map_err(|error| match error {
                    StoreError::Conflict(_) => settled(&form_id),
                    other => ApiError::from(other),
                })?
        };
        state.publish(
            "form.replied",
            json!({"id":form_id,"sessionID":id,"answer":input.answer}),
        );
        debug_assert_eq!(settled_form.state["status"], "answered");
        return Ok(StatusCode::NO_CONTENT);
    }
    let request = lookup(&state, &id, &form_id)?;
    if request.status != RequestStatus::Pending {
        return Err(settled(&form_id));
    }
    let questions = questions(&request).expect("projected form");
    let response = form_answer(questions, &input.answer).ok_or_else(|| invalid(&form_id))?;
    if !linden_tool_router::question::valid_answer(&request.payload["request"], &response) {
        return Err(invalid(&form_id));
    }
    let resolved = {
        let mut store = lock_store(&state)?;
        // Re-read after acquiring the mutation lock; stale form reads must not
        // turn an already-settled request into a second successful reply.
        if store
            .request(&id, &request.id)?
            .is_none_or(|item| item.status != RequestStatus::Pending)
        {
            return Err(settled(&form_id));
        }
        if compaction_owned(&request) {
            store
                .resolve_compaction_failure_request(&id, &request.id, response, now_ms())?
                .0
        } else {
            store.resolve_request(&id, &request.id, response, now_ms())?
        }
    };
    state.publish(
        "form.replied",
        json!({"id":form_id,"sessionID":id,"answer":input.answer}),
    );
    state.publish(
        "session.request.resolved",
        json!({"sessionID":id,"request":crate::public_request(&resolved)}),
    );
    if compaction_owned(&request) {
        if resolved.response.as_ref() == Some(&json!({"answers":[["Retry"]]})) {
            turn::resume_after_reply(state, id);
        } else {
            state.publish(
                "session.compaction.cancelled",
                json!({"sessionID":id,"requestID":request.id}),
            );
            state.publish(
                "session.execution.interrupted",
                json!({"sessionID":id,"reason":"user"}),
            );
        }
    } else {
        turn::resume_after_reply(state, id);
    }
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn cancel(
    State(state): State<ServerState>,
    Path((id, form_id)): Path<(String, String)>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<StatusCode, ApiError> {
    let message = query.get("message");
    if !form_id.starts_with(ID_PREFIX) {
        let record = independent_lookup(&state, &id, &form_id)?;
        if record.state["status"] != "pending" {
            return Err(settled(&form_id));
        }
        let mut terminal = json!({"status":"cancelled"});
        if let Some(message) = message {
            terminal["message"] = json!(message);
        }
        {
            let mut store = lock_store(&state)?;
            store
                .settle_form(&id, &form_id, terminal, now_ms())
                .map_err(|error| match error {
                    StoreError::Conflict(_) => settled(&form_id),
                    other => ApiError::from(other),
                })?;
        }
        state.publish("form.cancelled", json!({"id":form_id,"sessionID":id}));
        return Ok(StatusCode::NO_CONTENT);
    }
    let request = lookup(&state, &id, &form_id)?;
    if request.status != RequestStatus::Pending {
        return Err(settled(&form_id));
    }
    if compaction_owned(&request) {
        let resolved = lock_store(&state)?
            .resolve_compaction_failure_request(
                &id,
                &request.id,
                json!({"answers":[["Cancel"]]}),
                now_ms(),
            )?
            .0;
        state.publish("form.cancelled", json!({"id":form_id,"sessionID":id}));
        state.publish(
            "session.request.resolved",
            json!({"sessionID":id,"request":crate::public_request(&resolved)}),
        );
        state.publish(
            "session.compaction.cancelled",
            json!({"sessionID":id,"requestID":request.id}),
        );
        state.publish(
            "session.execution.interrupted",
            json!({"sessionID":id,"reason":"user"}),
        );
        return Ok(StatusCode::NO_CONTENT);
    }
    let resolved = if let Some(message) = message {
        let mut store = lock_store(&state)?;
        if store
            .request(&id, &request.id)?
            .is_none_or(|item| item.status != RequestStatus::Pending)
        {
            return Err(settled(&form_id));
        }
        store.resolve_request(
            &id,
            &request.id,
            json!({"cancelled":true,"message":message}),
            now_ms(),
        )?
    } else {
        let mut store = lock_store(&state)?;
        store
            .dismiss_native_question(&id, &request.id, &new_id("msg_"), now_ms())
            .map_err(|error| match error {
                StoreError::Conflict(_) => settled(&form_id),
                other => ApiError::from(other),
            })?
    };
    state.publish("form.cancelled", json!({"id":form_id,"sessionID":id}));
    state.publish(
        "session.request.resolved",
        json!({"sessionID":id,"request":crate::public_request(&resolved)}),
    );
    if message.is_some() {
        turn::resume_after_reply(state, id);
    } else {
        // The old stream terminates as stopped without a second model step.
        state.publish(
            "session.execution.interrupted",
            json!({"sessionID":id,"reason":"user"}),
        );
    }
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;
    use linden_tool_api::RequestKind;

    #[test]
    fn request_form_id_is_stable_and_reversible() {
        let id = "req:abc-1:2";
        assert_eq!(request_id(&form_id(id)).as_deref(), Some(id));
        assert_eq!(request_id("frm_q_nothex"), None);
        assert_eq!(request_id("frm_q_"), None);
    }

    #[test]
    fn native_question_projects_old_form_fields_and_answer() {
        let request = RequestRecord {
            id: "req:abc".into(),
            session_id: "ses_abc".into(),
            kind: RequestKind::Question,
            payload: json!({"tool_call":{"id":"call_1","name":"question"},"request":{"questions":[
                {"header":"A","question":"Pick one","options":[{"label":"X","description":"X desc"}]},
                {"header":"B","question":"Pick many","options":[],"multiple":true}
            ]}}),
            status: RequestStatus::Pending,
            response: None,
            created_at_ms: 1,
            resolved_at_ms: None,
        };
        let form = info(&request).unwrap();
        assert_eq!(form["metadata"]["kind"], "question");
        assert_eq!(form["fields"][0]["key"], "q0");
        assert_eq!(form["fields"][1]["type"], "multiselect");
        assert_eq!(form["fields"][0]["options"][0]["value"], "X");
        let questions = questions(&request).unwrap();
        let answer = json!({"q0":"X","q1":["A","B"]})
            .as_object()
            .unwrap()
            .clone();
        let converted = form_answer(questions, &answer).unwrap();
        assert_eq!(converted, json!({"answers":[["X"],["A","B"]]}));
        assert_eq!(answer_from_response(questions, &converted).unwrap(), answer);
        let malformed = json!({"q2":"X"}).as_object().unwrap().clone();
        assert!(form_answer(questions, &malformed).is_none());
    }
}

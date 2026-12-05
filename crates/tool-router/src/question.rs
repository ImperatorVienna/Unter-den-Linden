//! Native question tool input and answer validation. The question is a core
//! request, never a filesystem or MCP action.
use serde_json::Value;

pub const NAME: &str = "question";

/// Match the old Question.Prompt shape while refusing malformed prompts
/// before persisting a request that a client cannot render.
pub fn valid_input(input: &Value) -> bool {
    let Some(root) = input.as_object() else {
        return false;
    };
    let Some(questions) = root.get("questions").and_then(Value::as_array) else {
        return false;
    };
    root.len() == 1
        && !questions.is_empty()
        && questions.iter().all(|question| {
            let Some(object) = question.as_object() else {
                return false;
            };
            let Some(options) = object.get("options").and_then(Value::as_array) else {
                return false;
            };
            object
                .get("header")
                .and_then(Value::as_str)
                .is_some_and(|value| !value.trim().is_empty())
                && object
                    .get("question")
                    .and_then(Value::as_str)
                    .is_some_and(|value| !value.trim().is_empty())
                && object.get("multiple").is_none_or(Value::is_boolean)
                && object.len()
                    == if object.contains_key("multiple") {
                        4
                    } else {
                        3
                    }
                && options.iter().all(|option| {
                    let Some(option) = option.as_object() else {
                        return false;
                    };
                    option.len() == 2
                        && option.get("label").is_some_and(Value::is_string)
                        && option.get("description").is_some_and(Value::is_string)
                })
        })
}

/// Native question replies are arrays of per-question string arrays. Empty
/// arrays mean that the user skipped a question. Each single-choice question
/// may contain at most one string; custom text is valid.
pub fn valid_answer(input: &Value, answer: &Value) -> bool {
    if !valid_input(input) {
        return false;
    }
    let Some(answers) = answer
        .as_object()
        .filter(|object| object.len() == 1)
        .and_then(|object| object.get("answers"))
        .and_then(Value::as_array)
    else {
        return false;
    };
    let questions = input["questions"].as_array().expect("valid input");
    answers.len() == questions.len()
        && answers.iter().zip(questions).all(|(answer, question)| {
            answer.as_array().is_some_and(|answers| {
                (question["multiple"] == true || answers.len() <= 1)
                    && answers.iter().all(Value::is_string)
            })
        })
}

/// Explicitly messaged form cancellation becomes ordinary model-facing tool
/// failure, matching the old question tool's cancellation-with-message path.
/// Dismissal without a message is handled separately and is not represented
/// by this response shape.
pub fn cancellation_message(response: &Value) -> Option<&str> {
    response
        .as_object()
        .filter(|object| object.len() == 2 && object.get("cancelled") == Some(&Value::Bool(true)))
        .and_then(|object| object.get("message"))
        .and_then(Value::as_str)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn validates_native_question_and_reply_shapes() {
        let input = json!({"questions":[
            {"header":"Format","question":"Which format?","options":[{"label":"Short","description":"A brief answer"}]},
            {"header":"Sections","question":"Which sections?","options":[],"multiple":true}
        ]});
        assert!(valid_input(&input));
        assert!(valid_answer(
            &input,
            &json!({"answers":[["Short"],["A","B"]]})
        ));
        assert!(!valid_answer(&input, &json!({"answers":[["A","B"],[]]})));
        assert!(!valid_answer(&input, &json!({"answers":[["A"]]})));
        assert!(!valid_answer(&input, &json!({"answers":["A",[]]})));
        assert!(!valid_answer(
            &input,
            &json!({"answers":[[],[]],"decision":"once"})
        ));
        assert!(!valid_input(
            &json!({"questions":[{"header":"x","question":"y"}]})
        ));
        assert_eq!(
            cancellation_message(&json!({"cancelled":true,"message":"User skipped this"})),
            Some("User skipped this")
        );
        assert_eq!(cancellation_message(&json!({"cancelled":true})), None);
    }
}

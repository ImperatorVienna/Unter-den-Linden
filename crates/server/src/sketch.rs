//! Small declarative diagrams that the client renders as SVG without executing model-supplied markup.

use linden_protocol::ToolDefinition;
use linden_tool_api::{
    Cancellation, ResolvedRequest, ToolCall, ToolExecutor, ToolFailure, ToolOutcome,
};
use serde::Deserialize;
use serde_json::json;

const TOOL: &str = "draw_sketch";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Sketch {
    title: String,
    elements: Vec<Element>,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
enum Element {
    Box {
        x: f32,
        y: f32,
        width: f32,
        height: f32,
        label: String,
    },
    Arrow {
        x1: f32,
        y1: f32,
        x2: f32,
        y2: f32,
    },
    Text {
        x: f32,
        y: f32,
        text: String,
    },
    Circle {
        x: f32,
        y: f32,
        radius: f32,
        label: String,
    },
}

pub(super) fn definition() -> ToolDefinition {
    ToolDefinition {
        name: TOOL.into(),
        description: "Draw a simple diagram in your reply: up to 40 labelled boxes, circles, arrows and texts on a 1000×600 canvas (labels up to 120 characters, title up to 80). No SVG or code. For auto-laid-out flowcharts use Mermaid; for interactive visuals use show_widget.".into(),
        input_schema: json!({"type":"object","properties":{"title":{"type":"string","maxLength":80},"elements":{"type":"array","maxItems":40,"items":{"oneOf":[
            {"type":"object","properties":{"kind":{"const":"box"},"x":{"type":"number"},"y":{"type":"number"},"width":{"type":"number"},"height":{"type":"number"},"label":{"type":"string"}},"required":["kind","x","y","width","height","label"],"additionalProperties":false},
            {"type":"object","properties":{"kind":{"const":"arrow"},"x1":{"type":"number"},"y1":{"type":"number"},"x2":{"type":"number"},"y2":{"type":"number"}},"required":["kind","x1","y1","x2","y2"],"additionalProperties":false},
            {"type":"object","properties":{"kind":{"const":"text"},"x":{"type":"number"},"y":{"type":"number"},"text":{"type":"string"}},"required":["kind","x","y","text"],"additionalProperties":false},
            {"type":"object","properties":{"kind":{"const":"circle"},"x":{"type":"number"},"y":{"type":"number"},"radius":{"type":"number"},"label":{"type":"string"}},"required":["kind","x","y","radius","label"],"additionalProperties":false}
        ]}}},"required":["title","elements"],"additionalProperties":false}),
    }
}

fn valid_coordinate(value: f32, max: f32) -> bool {
    value.is_finite() && (0.0..=max).contains(&value)
}

fn valid(sketch: &Sketch) -> bool {
    !sketch.title.trim().is_empty()
        && sketch.title.chars().count() <= 80
        && (1..=40).contains(&sketch.elements.len())
        && sketch.elements.iter().all(|element| match element {
            Element::Box {
                x,
                y,
                width,
                height,
                label,
            } => {
                valid_coordinate(*x, 1000.0)
                    && valid_coordinate(*y, 600.0)
                    && valid_coordinate(*width, 1000.0)
                    && valid_coordinate(*height, 600.0)
                    && *width > 0.0
                    && *height > 0.0
                    && x + width <= 1000.0
                    && y + height <= 600.0
                    && label.chars().count() <= 120
            }
            Element::Arrow { x1, y1, x2, y2 } => {
                [*x1, *x2].into_iter().all(|x| valid_coordinate(x, 1000.0))
                    && [*y1, *y2].into_iter().all(|y| valid_coordinate(y, 600.0))
            }
            Element::Text { x, y, text } => {
                valid_coordinate(*x, 1000.0)
                    && valid_coordinate(*y, 600.0)
                    && text.chars().count() <= 120
            }
            Element::Circle {
                x,
                y,
                radius,
                label,
            } => {
                valid_coordinate(*x, 1000.0)
                    && valid_coordinate(*y, 600.0)
                    && valid_coordinate(*radius, 300.0)
                    && *radius > 0.0
                    && x - radius >= 0.0
                    && x + radius <= 1000.0
                    && y - radius >= 0.0
                    && y + radius <= 600.0
                    && label.chars().count() <= 120
            }
        })
}

pub(super) struct SketchTool;

impl ToolExecutor for SketchTool {
    fn execute(
        &mut self,
        call: &ToolCall,
        _response: Option<&ResolvedRequest>,
        cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        if cancel.is_cancelled() {
            return Err(ToolFailure::Cancelled);
        }
        if call.name != TOOL {
            return Ok(ToolOutcome::Failed("tool_not_registered".into()));
        }
        let Ok(sketch) = serde_json::from_value::<Sketch>(call.input.clone()) else {
            return Ok(ToolOutcome::Failed("Invalid sketch".into()));
        };
        if !valid(&sketch) {
            return Ok(ToolOutcome::Failed(
                "Sketch is out of bounds or too large".into(),
            ));
        }
        Ok(ToolOutcome::Complete(json!({"sketch":call.input})))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use linden_tool_api::NeverCancel;

    #[test]
    fn accepts_safe_diagram_and_rejects_out_of_bounds_geometry() {
        let mut tool = SketchTool;
        let call = |input| ToolCall {
            id: "sketch".into(),
            name: TOOL.into(),
            input,
        };
        let result = tool.execute(&call(json!({"title":"Steps","elements":[{"kind":"box","x":10,"y":10,"width":200,"height":80,"label":"Start"}]})), None, &NeverCancel).unwrap();
        assert!(matches!(result, ToolOutcome::Complete(_)));
        let result = tool.execute(&call(json!({"title":"Steps","elements":[{"kind":"box","x":950,"y":10,"width":200,"height":80,"label":"Off canvas"}]})), None, &NeverCancel).unwrap();
        assert!(matches!(result, ToolOutcome::Failed(_)));
    }
}

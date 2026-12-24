//! Request-local recovery when a provider rejects the reserved output budget.

use std::sync::LazyLock;

use regex::Regex;

use crate::provider::classify::RawProviderError;
use crate::runtime_values::RuntimeJson as Value;

const OUTPUT_HEADROOM: u64 = 1_000;
const MIN_OUTPUT_TOKENS: u64 = 3_000;

static ANTHROPIC_OUTPUT_OVERFLOW: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)input length and `?(?:max_tokens|max_completion_tokens|max_output_tokens)`? exceed context limit:\s*(\d+)\s*\+\s*(\d+)\s*>\s*(\d+)",
    )
    .expect("valid anthropic output reservation overflow pattern")
});

static OPENAI_PARENTHETICAL_OVERFLOW: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?is)maximum context length (?:is|of)\s*(\d+)\s*tokens.*?(?:requested|has)(?:\s+a\s+total\s+of)?\s*(\d+)\s*(?:total\s+)?tokens\s*\(\s*(\d+)\s+(?:tokens?\s+)?(?:in|from)\s+(?:the\s+|your\s+)?(?:messages|prompt|input)(?:\s*[,;]\s*(\d+)\s+(?:tokens?\s+)?(?:in|from)\s+(?:the\s+)?functions)?\s*[,;]\s*(\d+)\s+(?:tokens?\s+)?(?:in|for)\s+(?:the\s+)?(?:completion|output)\s*\)",
    )
    .expect("valid openai parenthetical output reservation overflow pattern")
});

static VLLM_MAX_TOKENS_TOO_LARGE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?is)['`]?max_(?:completion_|output_)?tokens['`]?(?:\s+or\s+['`]?max_(?:completion_|output_)?tokens['`]?)?\s+is too large:\s*(\d+)\.\s*This model'?s maximum context length is\s*(\d+)\s*tokens and your request has\s*(\d+)\s*input tokens",
    )
    .expect("valid vllm max_tokens overflow pattern")
});

static PROSE_BREAKDOWN_OVERFLOW: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?is)maximum context length (?:is|of)\s*(\d+)\s*tokens.*?(?:requested|has)\s+(?:a\s+)?total of\s*(\d+)\s*tokens:\s*(\d+)\s*tokens?\s+(?:from|in)\s+(?:the\s+)?(?:input(?:\s+messages)?|messages|prompt)\s+and\s+(\d+)\s*tokens?\s+(?:for|in)\s+(?:the\s+)?(?:completion|output)",
    )
    .expect("valid prose breakdown output reservation overflow pattern")
});

static INPUT_PLUS_MAX_NEW_TOKENS_OVERFLOW: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?is)[`']?inputs?[`']?\s*tokens?\s*\+\s*[`']?max_(?:new_|completion_|output_)?tokens[`']?\s*must be\s*<=\s*(\d+)\.\s*Given:\s*(\d+)\s*[`']?inputs?[`']?\s*tokens?\s+and\s+(\d+)\s*[`']?max_(?:new_|completion_|output_)?tokens[`']?",
    )
    .expect("valid inputs plus max_new_tokens overflow pattern")
});

fn parse_output_context_overflow(message: &str) -> Option<(u64, u64)> {
    if let Some(captures) = ANTHROPIC_OUTPUT_OVERFLOW.captures(message) {
        let input = captures.get(1)?.as_str().parse::<u64>().ok()?;
        let rejected_output = captures.get(2)?.as_str().parse::<u64>().ok()?;
        let window = captures.get(3)?.as_str().parse::<u64>().ok()?;
        if input.checked_add(rejected_output)? > window {
            return Some((input, window));
        }
        return None;
    }

    if let Some(captures) = OPENAI_PARENTHETICAL_OVERFLOW.captures(message) {
        let window = captures.get(1)?.as_str().parse::<u64>().ok()?;
        let requested_total = captures.get(2)?.as_str().parse::<u64>().ok()?;
        let messages_tokens = captures.get(3)?.as_str().parse::<u64>().ok()?;
        let functions_tokens = captures
            .get(4)
            .map(|m| m.as_str().parse::<u64>().ok())
            .unwrap_or(Some(0))?;
        let completion_tokens = captures.get(5)?.as_str().parse::<u64>().ok()?;
        let summed_input = messages_tokens.checked_add(functions_tokens)?;
        let input = summed_input.max(requested_total.saturating_sub(completion_tokens));
        if input.checked_add(completion_tokens)? > window {
            return Some((input, window));
        }
        return None;
    }

    if let Some(captures) = VLLM_MAX_TOKENS_TOO_LARGE.captures(message) {
        let rejected_output = captures.get(1)?.as_str().parse::<u64>().ok()?;
        let window = captures.get(2)?.as_str().parse::<u64>().ok()?;
        let input = captures.get(3)?.as_str().parse::<u64>().ok()?;
        if input.checked_add(rejected_output)? > window {
            return Some((input, window));
        }
        return None;
    }

    if let Some(captures) = PROSE_BREAKDOWN_OVERFLOW.captures(message) {
        let window = captures.get(1)?.as_str().parse::<u64>().ok()?;
        let requested_total = captures.get(2)?.as_str().parse::<u64>().ok()?;
        let messages_tokens = captures.get(3)?.as_str().parse::<u64>().ok()?;
        let completion_tokens = captures.get(4)?.as_str().parse::<u64>().ok()?;
        let input = messages_tokens.max(requested_total.saturating_sub(completion_tokens));
        if input.checked_add(completion_tokens)? > window {
            return Some((input, window));
        }
        return None;
    }

    if let Some(captures) = INPUT_PLUS_MAX_NEW_TOKENS_OVERFLOW.captures(message) {
        let window = captures.get(1)?.as_str().parse::<u64>().ok()?;
        let input = captures.get(2)?.as_str().parse::<u64>().ok()?;
        let rejected_output = captures.get(3)?.as_str().parse::<u64>().ok()?;
        if input.checked_add(rejected_output)? > window {
            return Some((input, window));
        }
        return None;
    }

    None
}

/// Reduce only an output limit already present on the wire. A strict decrease
/// and a usable output floor prevent repeated rejections from spinning.
pub(crate) fn reduce_output_reservation(body: &mut Value, error: &RawProviderError) -> Option<u64> {
    if error.status != Some(400) {
        return None;
    }
    let (input, window) = parse_output_context_overflow(&error.message)?;
    let adjusted = window.saturating_sub(input).saturating_sub(OUTPUT_HEADROOM);
    if adjusted < MIN_OUTPUT_TOKENS {
        return None;
    }

    let mut fields = ["max_tokens", "max_completion_tokens", "max_output_tokens"]
        .into_iter()
        .filter_map(|field| {
            body.get(field)
                .and_then(Value::as_u64)
                .map(|cap| (field, cap))
        });
    let (field, current) = fields.next()?;
    if fields.next().is_some() || adjusted >= current {
        return None;
    }
    body[field] = Value::from(adjusted);
    let thinking_budget = body
        .get("thinking")
        .filter(|thinking| {
            thinking
                .get("type")
                .and_then(Value::as_str)
                .is_some_and(|kind| kind == "enabled")
        })
        .and_then(|thinking| thinking.get("budget_tokens"))
        .and_then(Value::as_u64);
    if let Some(budget) = thinking_budget {
        body["thinking"]["budget_tokens"] = Value::from(budget.min(adjusted - 1));
    }
    Some(adjusted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime_values::{runtime_json, RuntimeString};
    use serde_json::json;

    fn json_body(value: serde_json::Value) -> Value {
        runtime_json::parse(&RuntimeString::from(value.to_string())).unwrap()
    }

    fn raw_400(message: &str) -> RawProviderError {
        RawProviderError {
            status: Some(400),
            message: message.into(),
            ..Default::default()
        }
    }

    #[test]
    fn reduces_openai_vllm_sglang_and_anthropic_output_reservations() {
        let cases = [
            (
                "max_tokens",
                64_000_u64,
                "input length and `max_tokens` exceed context limit: 116000 + 64000 > 131072",
                14_072_u64,
            ),
            (
                "max_completion_tokens",
                64_000,
                "This model's maximum context length is 131072 tokens. However, you requested 180000 tokens (116000 in the messages, 64000 in the completion). Please reduce the length of the messages or completion.",
                14_072,
            ),
            (
                "max_completion_tokens",
                64_000,
                "This model's maximum context length is 128000 tokens. However, you requested 181000 tokens (102000 in the messages, 15000 in the functions, 64000 in the completion).",
                10_000,
            ),
            (
                "max_tokens",
                32_000,
                "This model's maximum context length is 131072 tokens, however you requested 150000 tokens (118000 in your prompt; 32000 for the completion).",
                12_072,
            ),
            (
                "max_completion_tokens",
                64_000,
                "'max_tokens' or 'max_completion_tokens' is too large: 64000. This model's maximum context length is 131072 tokens and your request has 116000 input tokens (64000 > 131072 - 116000).",
                14_072,
            ),
            (
                "max_output_tokens",
                64_000,
                "Requested token count exceeds the model's maximum context length of 131072 tokens. You requested a total of 180000 tokens: 116000 tokens from the input messages and 64000 tokens for the completion.",
                14_072,
            ),
            (
                "max_tokens",
                64_000,
                "Input validation error: `inputs` tokens + `max_new_tokens` must be <= 131072. Given: 116000 `inputs` tokens and 64000 `max_new_tokens`",
                14_072,
            ),
        ];

        for (field, initial, message, expected) in cases {
            let mut body = json_body(json!({
                field: initial,
                "thinking": {
                    "type": "enabled",
                    "budget_tokens": 32_000_u64
                }
            }));
            let reduced = reduce_output_reservation(&mut body, &raw_400(message));
            assert_eq!(reduced, Some(expected), "failed for message: {message}");
            assert_eq!(body[field], Value::from(expected));
            assert_eq!(body["thinking"]["budget_tokens"], Value::from(expected - 1));
        }
    }

    #[test]
    fn rejects_insufficient_headroom_pure_input_overflow_and_non_400_statuses() {
        let mut body = json_body(json!({ "max_completion_tokens": 64_000_u64 }));

        // Remaining room (131072 - 128000 - 1000 = 2072) is below MIN_OUTPUT_TOKENS (3000).
        assert_eq!(
            reduce_output_reservation(
                &mut body,
                &raw_400(
                    "This model's maximum context length is 131072 tokens. However, you requested 192000 tokens (128000 in the messages, 64000 in the completion)."
                ),
            ),
            None
        );

        // Input alone already exceeds context length.
        assert_eq!(
            reduce_output_reservation(
                &mut body,
                &raw_400(
                    "The input (140000 tokens) is longer than the model's context length (131072 tokens)."
                ),
            ),
            None
        );

        // Non-400 status is not retried as a reservation adjustment.
        let mut status_422 = raw_400(
            "This model's maximum context length is 131072 tokens. However, you requested 180000 tokens (116000 in the messages, 64000 in the completion).",
        );
        status_422.status = Some(422);
        assert_eq!(reduce_output_reservation(&mut body, &status_422), None);
        assert_eq!(body["max_completion_tokens"], Value::from(64_000_u64));
    }
}

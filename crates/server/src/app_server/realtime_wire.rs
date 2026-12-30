//! Protocol-specific realtime messages and transcript normalization.
use super::super::exact_payload;
use klaus_agent_core::runtime_values::{RuntimeJson, RuntimeString};
use serde_json::{json, Value};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Protocol {
    Public,
    V1,
    Frameless,
    Glm,
    Qoder,
    Multimodal,
}
impl Protocol {
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "public" => Ok(Self::Public),
            "v1" => Ok(Self::V1),
            "frameless" => Ok(Self::Frameless),
            "glm" => Ok(Self::Glm),
            "qoder" => Ok(Self::Qoder),
            "multimodal" => Ok(Self::Multimodal),
            _ => Err("The realtime wire protocol is unsupported".into()),
        }
    }
    pub fn name(self) -> &'static str {
        match self {
            Self::Public => "public",
            Self::V1 => "v1",
            Self::Frameless => "frameless",
            Self::Glm => "glm",
            Self::Qoder => "qoder",
            Self::Multimodal => "multimodal",
        }
    }
    pub fn socket_audio(self) -> bool {
        matches!(self, Self::Qoder | Self::Multimodal)
    }
    pub fn client_tools(self) -> bool {
        self == Self::Public || self.socket_audio()
    }
    pub fn voices(self) -> Vec<String> {
        match self {
            Self::Public | Self::Glm | Self::Multimodal => Vec::new(),
            Self::Qoder => ["longanqian", "loongeva_v3.6", "longanlufeng"]
                .map(String::from)
                .to_vec(),
            _ => [
                "juniper", "maple", "spruce", "ember", "vale", "breeze", "arbor", "sol", "cove",
            ]
            .map(String::from)
            .to_vec(),
        }
    }
    pub fn session(
        self,
        instructions: &str,
        model: Option<&str>,
        voice: Option<&str>,
        transcription: Option<&str>,
    ) -> Value {
        let mut value = match self {
            Self::Multimodal => {
                let mut media = Self::Public.session(instructions, model, voice, transcription);
                media["audio"]["input"]["format"] = json!({"type":"audio/pcm","rate":16000});
                media["audio"]["output"]["format"] = json!({"type":"audio/pcm","rate":24000});
                media["audio"]["input"]["turn_detection"]["create_response"] = json!(true);
                return media;
            }
            Self::Public => {
                json!({"type":"realtime","audio":{"input":{"turn_detection":{"type":"server_vad","create_response":false,"interrupt_response":true}}},"instructions":instructions,"tools":[{"type":"function","name":"delegate_task","description":"Ask the task agent to carry out the user's request in the current conversation. The task follows normal tool permissions and reports a verified result.","parameters":{"type":"object","properties":{"prompt":{"type":"string","description":"The complete task request, with relevant spoken context."}},"required":["prompt"],"additionalProperties":false}}],"tool_choice":"auto"})
            }
            Self::V1 => {
                json!({"type":"quicksilver","instructions":instructions,"audio":{"input":{"format":{"type":"audio/pcm","rate":24000}},"output":{"voice":voice.unwrap_or("cove")}}})
            }
            Self::Frameless => {
                json!({"instructions":instructions,"audio":{"output":{"voice":voice.unwrap_or("cove")}},"delegation":{"type":"client"}})
            }
            Self::Glm => {
                json!({"instructions":instructions,"turn_detection":{"type":"server_vad"},"input_audio_format":"pcm24","output_audio_format":"pcm","beta_fields":{"chat_mode":"audio","tts_source":"e2e"},"tools":[{"type":"function","name":"delegate_task","description":"Ask the task agent to carry out the user's request in the current conversation. The task follows normal tool permissions and reports a verified result.","parameters":{"type":"object","properties":{"prompt":{"type":"string","description":"The complete task request, with relevant spoken context."}},"required":["prompt"],"additionalProperties":false}}]})
            }
            Self::Qoder => {
                json!({"instructions":instructions,"voice":voice.unwrap_or("longanqian"),"input_audio_format":"pcm","output_audio_format":"pcm","max_history_turns":50,"turn_detection":{"type":"smart_turn"},"tools":[{"type":"function","function":{"name":"delegate_task","description":"Ask the task agent to carry out the user's request in the current conversation. The task follows normal tool permissions and reports a verified result.","parameters":{"type":"object","properties":{"prompt":{"type":"string","description":"The complete task request, with relevant spoken context."}},"required":["prompt"],"additionalProperties":false}}}]})
            }
        };
        if let Some(model) = model {
            if !matches!(self, Self::Glm | Self::Qoder) {
                value["model"] = json!(model);
            }
        }
        match self {
            Self::Public => {
                if let Some(voice) = voice {
                    value["audio"]["output"]["voice"] = json!(voice);
                }
                if let Some(model) = transcription {
                    value["audio"]["input"]["transcription"] = json!({"model":model});
                }
            }
            Self::Glm => {
                if let Some(voice) = voice {
                    value["voice"] = json!(voice);
                }
            }
            _ => {}
        }
        value
    }
    pub fn context(
        self,
        text: &str,
        handoff: Option<&str>,
        speakable: bool,
        completed: bool,
    ) -> Vec<Value> {
        self.context_exact(&RuntimeString::from(text), handoff, speakable, completed)
            .iter()
            .map(|value| {
                exact_payload::scalar(value).expect("scalar realtime context stays scalar")
            })
            .collect()
    }

    pub fn context_exact(
        self,
        text: &RuntimeString,
        handoff: Option<&str>,
        speakable: bool,
        completed: bool,
    ) -> Vec<RuntimeJson> {
        let part = |text: RuntimeString| {
            exact_payload::object([("type", "input_text".into()), ("text", text.into())])
        };
        let message = |role: &str| {
            exact_payload::object([
                ("type", "conversation.item.create".into()),
                (
                    "item",
                    exact_payload::object([
                        ("type", "message".into()),
                        ("role", role.into()),
                        ("content", RuntimeJson::Array(vec![part(text.clone())])),
                    ]),
                ),
            ])
        };
        match self {
            Self::Public | Self::Glm | Self::Qoder | Self::Multimodal => {
                vec![if let Some(id) = handoff {
                    exact_payload::object([
                        ("type", "conversation.item.create".into()),
                        (
                            "item",
                            exact_payload::object([
                                ("type", "function_call_output".into()),
                                ("call_id", id.into()),
                                ("output", text.clone().into()),
                            ]),
                        ),
                    ])
                } else {
                    message("system")
                }]
            }
            Self::V1 => vec![if let Some(id) = handoff {
                let text = if completed {
                    RuntimeString::from("\"Agent Final Message\":\n\n").concat(text)
                } else {
                    text.clone()
                };
                exact_payload::object([
                    ("type", "conversation.handoff.append".into()),
                    ("handoff_id", id.into()),
                    ("output_text", text.into()),
                ])
            } else {
                message("developer")
            }],
            Self::Frameless => exact_chunks(text, 500)
                .into_iter()
                .map(|text| {
                    let mut value = exact_payload::object([
                        (
                            "type",
                            if handoff.is_some() {
                                "delegation.context.append".into()
                            } else {
                                "session.context.append".into()
                            },
                        ),
                        (
                            "channel",
                            if speakable {
                                "speakable".into()
                            } else {
                                "commentary".into()
                            },
                        ),
                        ("content", RuntimeJson::Array(vec![part(text)])),
                    ]);
                    if let Some(id) = handoff {
                        value
                            .as_object_mut()
                            .expect("context object")
                            .insert("delegation_item_id", id.into());
                    }
                    value
                })
                .collect(),
        }
    }
    pub fn outgoing(self, event: Value) -> Vec<Value> {
        if self.client_tools() || self == Self::Glm {
            return vec![event];
        }
        match event["type"].as_str().unwrap_or("") {
            // Frameless owns speech endpointing. Sending a manual commit
            // yields invalid_value and interrupts an otherwise valid turn.
            "input_audio_buffer.commit" | "session.input_audio.commit" if self == Self::Frameless => Vec::new(),
            "response.cancel" => Vec::new(),
            "response.create" => event
                .pointer("/response/input/0/content/0/text")
                .and_then(Value::as_str)
                .map(|text| {
                    if self == Self::V1 {
                        self.context(text, Some("codex"), true, false)
                    } else {
                        self.context(text, None, true, false)
                    }
                })
                .unwrap_or_default(),
            "conversation.item.create" => event
                .pointer("/item/content/0/text")
                .and_then(Value::as_str)
                .map(|text| {
                    if self == Self::V1 {
                        let role = match event.pointer("/item/role").and_then(Value::as_str) {
                            Some("user") => "user",
                            Some("assistant") => "assistant",
                            _ => "developer",
                        };
                        vec![json!({"type":"conversation.item.create","item":{"type":"message","role":role,"content":[{"type":"input_text","text":text}]}})]
                    } else {
                        self.context(text, None, true, false)
                            .into_iter()
                            .map(|mut frame| {
                                frame.as_object_mut().unwrap().remove("channel");
                                frame
                            })
                            .collect()
                    }
                })
                .unwrap_or_default(),
            _ => vec![event],
        }
    }
    pub fn handoff(self, event: &Value) -> Option<(String, String)> {
        match self {
            Self::V1 if event["type"] == "conversation.handoff.requested" => Some((
                event["handoff_id"].as_str()?.into(),
                event["input_transcript"].as_str()?.into(),
            )),
            Self::Frameless
                if event["type"] == "delegation.created"
                    && event.pointer("/item/type") == Some(&json!("delegation"))
                    && event.pointer("/item/target") == Some(&json!("client")) =>
            {
                Some((
                    event.pointer("/item/id")?.as_str()?.into(),
                    event
                        .pointer("/item/content")?
                        .as_array()?
                        .iter()
                        .filter(|part| part["type"] == "input_text")
                        .filter_map(|part| part["text"].as_str())
                        .collect(),
                ))
            }
            _ => None,
        }
    }
}
/// Bound each context frame by its explicit UTF-8 display size while retaining
/// exact units. A valid pair stays together; isolated units remain unmodified.
fn exact_chunks(text: &RuntimeString, max: usize) -> Vec<RuntimeString> {
    let units = text.as_utf16();
    let mut result = Vec::new();
    let mut start = 0;
    while start < units.len() {
        let mut end = start;
        let mut bytes = 0;
        while end < units.len() {
            let unit = units[end];
            let paired = (0xd800..=0xdbff).contains(&unit)
                && units
                    .get(end + 1)
                    .is_some_and(|unit| (0xdc00..=0xdfff).contains(unit));
            let width = if paired {
                4
            } else if unit <= 0x7f {
                1
            } else if unit <= 0x7ff {
                2
            } else {
                3
            };
            if bytes + width > max {
                break;
            }
            bytes += width;
            end += if paired { 2 } else { 1 };
        }
        debug_assert!(end > start, "context frame budget holds one code point");
        result.push(RuntimeString::from_utf16(&units[start..end]));
        start = end;
    }
    if result.is_empty() {
        result.push(RuntimeString::default());
    }
    result
}

#[derive(Default)]
pub(super) struct TranscriptNormalizer {
    current: std::collections::HashMap<String, String>,
    finished: std::collections::HashSet<String>,
    finished_order: std::collections::VecDeque<String>,
    last_done: std::collections::HashMap<String, String>,
    partial: std::collections::HashMap<String, String>,
    bidi_turns: std::collections::HashMap<String, (String, bool)>,
    bidi_turn_order: std::collections::VecDeque<String>,
    recent: Vec<(String, String)>,
    fresh: std::collections::HashSet<String>,
    sequence: u64,
}
pub(super) fn extract_user_bidi_turn_id(event: &Value) -> Option<&str> {
    event["user_bidi_turn_id"]
        .as_str()
        .or_else(|| {
            event
                .pointer("/item/user_bidi_turn_id")
                .and_then(Value::as_str)
        })
        .or_else(|| {
            event
                .pointer("/turn/user_bidi_turn_id")
                .and_then(Value::as_str)
        })
        .or_else(|| event.pointer("/turn/bidi_turn_id").and_then(Value::as_str))
        .or_else(|| event["bidi_turn_id"].as_str())
        .or_else(|| {
            // In frameless quicksilver=v2 traffic, `turn.done` carries the user bidi turn ID
            // under `/turn/id` (matching `delegation.created`'s `/item/user_bidi_turn_id`).
            if event["type"].as_str() == Some("turn.done")
                && event.pointer("/turn/role").and_then(Value::as_str) == Some("user")
            {
                event.pointer("/turn/id").and_then(Value::as_str)
            } else {
                None
            }
        })
        .map(str::trim)
        .filter(|value| !value.is_empty())
}
fn compact_speech_text(text: &str) -> String {
    text.chars()
        .filter(|ch| {
            !ch.is_whitespace()
                && !matches!(
                    ch,
                    '，' | '。'
                        | '？'
                        | '！'
                        | '、'
                        | ','
                        | '.'
                        | '?'
                        | '!'
                        | ';'
                        | '；'
                        | ':'
                        | '：'
                )
        })
        .collect()
}
impl TranscriptNormalizer {
    fn record_bidi_turn(&mut self, btid: &str, text: &str, done: bool) {
        if !self.bidi_turns.contains_key(btid) {
            self.bidi_turn_order.push_back(btid.into());
            while self.bidi_turn_order.len() > 256 {
                if let Some(old) = self.bidi_turn_order.pop_front() {
                    self.bidi_turns.remove(&old);
                }
            }
        }
        let entry = self
            .bidi_turns
            .entry(btid.into())
            .or_insert_with(|| (String::new(), false));
        if done {
            entry.1 = true;
            if entry.0.trim().is_empty() || text.trim().len() >= entry.0.trim().len() {
                entry.0 = text.into();
            }
        } else if !entry.1 && entry.0.len() + text.len() <= 64 * 1024 {
            // Never append late deltas onto an already finalized bidi turn.
            entry.0.push_str(text);
        }
    }
    pub fn normalize(&mut self, protocol: Protocol, event: &Value) -> Option<Value> {
        if protocol == Protocol::Public {
            return None;
        }
        let kind = event["type"].as_str()?;
        if kind == "input_audio_buffer.speech_started" {
            self.fresh.insert("user".into());
        }
        if kind == "response.created" {
            self.fresh.insert("assistant".into());
        }
        let (role, done, text) = match kind {
            "conversation.input_transcript.delta"
            | "conversation.item.input_audio_transcription.delta" => {
                ("user", false, event["delta"].as_str()?)
            }
            "conversation.input_transcript.turn_marked"
            | "conversation.item.input_audio_transcription.completed" => {
                ("user", true, event["transcript"].as_str()?)
            }
            "conversation.output_transcript.delta"
            | "response.output_text.delta"
            | "response.audio_transcript.delta"
            | "response.output_audio_transcript.delta" => {
                ("assistant", false, event["delta"].as_str()?)
            }
            "input_transcript.added" => ("user", false, event.pointer("/item/text")?.as_str()?),
            "output_transcript.added" => {
                ("assistant", false, event.pointer("/item/text")?.as_str()?)
            }
            "turn.done" => (
                event.pointer("/turn/role")?.as_str()?,
                true,
                event.pointer("/turn/transcript")?.as_str()?,
            ),
            "response.output_audio_transcript.done"
            | "response.audio_transcript.done"
            | "response.output_text.done" => (
                "assistant",
                true,
                event["transcript"]
                    .as_str()
                    .or_else(|| event["text"].as_str())?,
            ),
            _ => return None,
        };
        if !matches!(role, "user" | "assistant") {
            return None;
        }
        let accumulated = self.partial.get(role).cloned().unwrap_or_default();
        let final_text = if protocol == Protocol::Frameless
            && done
            && !accumulated.is_empty()
            && !text.starts_with(&accumulated)
        {
            accumulated
        } else {
            text.into()
        };
        let text = final_text.as_str();
        let alias = event["item_id"]
            .as_str()
            .or_else(|| event.pointer("/item/id").and_then(Value::as_str))
            .or_else(|| event.pointer("/turn/id").and_then(Value::as_str));
        if done && alias.is_some_and(|id| self.finished.contains(&format!("{role}:{id}"))) {
            return None;
        }
        if done
            && alias.is_none()
            && !self.current.contains_key(role)
            && !self.fresh.contains(role)
            && self.last_done.get(role).is_some_and(|prior| prior == text)
        {
            return None;
        }
        let id = if let Some(id) = self.current.get(role) {
            id.clone()
        } else {
            self.sequence += 1;
            let id = event["item_id"]
                .as_str()
                .or_else(|| event.pointer("/item/id").and_then(Value::as_str))
                .or_else(|| event.pointer("/turn/id").and_then(Value::as_str))
                .map(String::from)
                .unwrap_or_else(|| format!("transcript-{}-{role}", self.sequence));
            self.current.insert(role.into(), id.clone());
            id
        };
        let bidi_turn_id = if role == "user" {
            extract_user_bidi_turn_id(event).map(String::from)
        } else {
            None
        };
        if let Some(ref btid) = bidi_turn_id {
            self.record_bidi_turn(btid, text, done);
        }
        if done {
            self.current.remove(role);
            self.partial.remove(role);
            self.last_done.insert(role.into(), text.into());
            if let Some(alias) = alias {
                let key = format!("{role}:{alias}");
                self.finished.insert(key.clone());
                self.finished_order.push_back(key);
                while self.finished_order.len() > 4096 {
                    if let Some(old) = self.finished_order.pop_front() {
                        self.finished.remove(&old);
                    }
                }
            }
            if !text.is_empty() {
                self.recent.push((role.into(), text.into()));
            }
            while self
                .recent
                .iter()
                .map(|(role, text)| role.len() + text.len() + 2)
                .sum::<usize>()
                > 8 * 1024
            {
                if self.recent.len() > 1 {
                    self.recent.remove(0);
                } else {
                    let text = &mut self.recent[0].1;
                    let mut start = text.len().saturating_sub(8 * 1024 - 16);
                    while !text.is_char_boundary(start) {
                        start += 1;
                    }
                    *text = text[start..].into();
                    break;
                }
            }
            self.fresh.remove(role);
        } else {
            let partial = self.partial.entry(role.into()).or_default();
            if partial.len() + text.len() <= 1024 * 1024 {
                partial.push_str(text);
            }
            self.fresh.remove(role);
        }
        let mut normalized = json!({"type":match(role,done){("user",false)=>"conversation.item.input_audio_transcription.delta",("user",true)=>"conversation.item.input_audio_transcription.completed",(_,false)=>"response.output_audio_transcript.delta",(_,true)=>"response.output_audio_transcript.done"},"item_id":id,(if done{"transcript"}else{"delta"}):text});
        if let Some(btid) = bidi_turn_id {
            normalized["user_bidi_turn_id"] = json!(btid);
        }
        Some(normalized)
    }
    pub(super) fn resolve_delegation_input(&self, event: Option<&Value>, input: &str) -> String {
        let trimmed = input.trim();
        if let Some(btid) = event.and_then(extract_user_bidi_turn_id) {
            if let Some((full_raw, _)) = self.bidi_turns.get(btid) {
                let full = full_raw.trim();
                if !full.is_empty() && (trimmed.is_empty() || full.len() > trimmed.len()) {
                    return full.into();
                }
            }
        }
        if trimmed.is_empty() {
            return String::new();
        }
        let compact_raw = compact_speech_text(trimmed);
        if compact_raw.is_empty() {
            return trimmed.into();
        }
        // Active unfinished user turn (delegation.created frequently arrives before turn.done):
        // recover full utterance on both suffix and prefix/middle/punctuation truncations.
        if let Some(partial) = self.partial.get("user").map(String::as_str) {
            let candidate_trimmed = partial.trim();
            if !candidate_trimmed.is_empty() {
                let compact_candidate = compact_speech_text(candidate_trimmed);
                if compact_candidate.len() > compact_raw.len()
                    && (compact_candidate.ends_with(&compact_raw)
                        || compact_candidate.contains(&compact_raw))
                {
                    return candidate_trimmed.into();
                }
            }
        }
        if let Some(last_done) = self.last_done.get("user").map(String::as_str) {
            let candidate_trimmed = last_done.trim();
            if !candidate_trimmed.is_empty() {
                let compact_candidate = compact_speech_text(candidate_trimmed);
                if compact_candidate.len() > compact_raw.len()
                    && compact_candidate.ends_with(&compact_raw)
                {
                    return candidate_trimmed.into();
                }
            }
        }
        trimmed.into()
    }
    pub fn handoff_input(
        &mut self,
        protocol: Protocol,
        event: &Value,
        input: &str,
    ) -> Option<Value> {
        let resolved = self.resolve_delegation_input(Some(event), input);
        if resolved.is_empty()
            || self
                .last_done
                .get("user")
                .is_some_and(|text| text.trim() == resolved)
        {
            return None;
        }
        // When delegation.created arrives before turn.done, keep any unfinished partial
        // utterance intact if resolved did not already consume it cleanly.
        let saved_partial = self.partial.get("user").cloned();
        let mut synthetic = json!({"type":"conversation.input_transcript.turn_marked","item_id":event["item_id"].as_str().or_else(||event.pointer("/item/id").and_then(Value::as_str)),"transcript":resolved});
        if let Some(btid) = extract_user_bidi_turn_id(event) {
            synthetic["user_bidi_turn_id"] = json!(btid);
        }
        let result = self.normalize(protocol, &synthetic);
        if let Some(partial) = saved_partial {
            if !partial.trim().is_empty() && partial.trim() != resolved {
                self.partial.insert("user".into(), partial);
            }
        }
        result
    }
    pub fn task_prompt_for_event(&mut self, event: Option<&Value>, input: &str) -> String {
        let resolved = self.resolve_delegation_input(event, input);
        let mut lines = std::mem::take(&mut self.recent)
            .into_iter()
            .map(|(role, text)| format!("{role}: {text}"))
            .collect::<Vec<_>>();
        for role in ["user", "assistant"] {
            if let Some(text) = self.partial.get(role) {
                lines.push(format!("{role}: {text}"));
            }
        }
        let transcript = lines.join("\n");
        let mut start = transcript.len().saturating_sub(8 * 1024);
        while !transcript.is_char_boundary(start) {
            start += 1;
        }
        let prompt = if resolved.is_empty() {
            transcript[start..].to_string()
        } else {
            resolved
        };
        if transcript.is_empty() {
            prompt
        } else {
            format!(
                "Voice request:\n{prompt}\n\nRecent spoken context:\n{}",
                &transcript[start..]
            )
        }
    }
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn task_prompt(&mut self, input: &str) -> String {
        self.task_prompt_for_event(None, input)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn frameless_uses_server_endpointing_without_manual_commit() {
        let session = Protocol::Frameless.session("test", None, None, None);
        assert!(session.get("turn_detection").is_none());
        assert!(session.pointer("/audio/input").is_none());
        for kind in ["input_audio_buffer.commit", "session.input_audio.commit"] {
            let event = json!({"type":kind});
            assert!(Protocol::Frameless.outgoing(event.clone()).is_empty());
            assert_eq!(Protocol::Public.outgoing(event.clone()), vec![event]);
        }
    }

    #[test]
    fn appended_text_preserves_message_roles_and_default_context_delivery() {
        for (input, expected) in [
            ("user", "user"),
            ("assistant", "assistant"),
            ("system", "developer"),
        ] {
            let event = json!({"type":"conversation.item.create","item":{"type":"message","role":input,"content":[{"type":"input_text","text":"A text update"}]}});
            let output = Protocol::V1.outgoing(event.clone());
            assert_eq!(output[0]["item"]["role"], expected);
            let output = Protocol::Frameless.outgoing(event);
            assert_eq!(output[0]["type"], "session.context.append");
            assert!(output[0].get("channel").is_none());
            assert_eq!(output[0]["content"][0]["text"], "A text update");
        }
    }
    #[test]
    fn glm_configuration_declares_pcm_rates_and_audio_chat_mode() {
        let glm = Protocol::Glm.session(
            "Instructions",
            Some("glm-realtime-air"),
            Some("tongtong"),
            None,
        );
        assert_eq!(glm["input_audio_format"], "pcm24");
        assert_eq!(glm["output_audio_format"], "pcm");
        assert_eq!(
            glm.pointer("/turn_detection/type"),
            Some(&json!("server_vad"))
        );
        assert_eq!(glm.pointer("/beta_fields/chat_mode"), Some(&json!("audio")));
        assert_eq!(glm["voice"], "tongtong");
        assert!(glm.get("model").is_none());
        assert!(Protocol::Glm.voices().is_empty());
        assert!(matches!(Protocol::parse("glm"), Ok(Protocol::Glm)));
    }
    #[test]
    fn qoder_configuration_declares_pcm_and_smart_turn() {
        let qoder = Protocol::Qoder.session("Instructions", Some("ignored-model"), None, None);
        assert_eq!(qoder["input_audio_format"], "pcm");
        assert_eq!(qoder["output_audio_format"], "pcm");
        assert_eq!(qoder["voice"], "longanqian");
        assert_eq!(qoder["max_history_turns"], 50);
        assert_eq!(
            qoder.pointer("/turn_detection/type"),
            Some(&json!("smart_turn"))
        );
        assert_eq!(
            qoder.pointer("/tools/0/function/name"),
            Some(&json!("delegate_task"))
        );
        assert!(qoder.get("model").is_none());
        let voiced = Protocol::Qoder.session("Instructions", None, Some("longanlufeng"), None);
        assert_eq!(voiced["voice"], "longanlufeng");
        assert_eq!(
            Protocol::Qoder.voices().join(","),
            "longanqian,loongeva_v3.6,longanlufeng"
        );
        assert!(matches!(Protocol::parse("qoder"), Ok(Protocol::Qoder)));
        assert_eq!(Protocol::Qoder.name(), "qoder");
    }
    #[test]
    fn qoder_transcripts_normalize_from_response_audio_transcript_events() {
        let mut state = TranscriptNormalizer::default();
        let delta = state
            .normalize(
                Protocol::Qoder,
                &json!({"type":"response.audio_transcript.delta","delta":"Hel"}),
            )
            .unwrap();
        assert_eq!(delta["type"], "response.output_audio_transcript.delta");
        let done = state
            .normalize(
                Protocol::Qoder,
                &json!({"type":"response.audio_transcript.done","transcript":"Hello"}),
            )
            .unwrap();
        assert_eq!(done["type"], "response.output_audio_transcript.done");
        assert_eq!(done["item_id"], delta["item_id"]);
        let user = state
            .normalize(
                Protocol::Qoder,
                &json!({"type":"conversation.item.input_audio_transcription.completed","transcript":"Spoken request"}),
            )
            .unwrap();
        assert_eq!(
            user["type"],
            "conversation.item.input_audio_transcription.completed"
        );
        assert!(state
            .normalize(
                Protocol::Qoder,
                &json!({"type":"conversation.item.ambient_audio_transcription.delta","delta":"room tone"})
            )
            .is_none());
    }
    #[test]
    fn qoder_rides_openai_style_context_and_passthrough_frames() {
        let frames = Protocol::Qoder.context("Finished", Some("handoff-one"), true, true);
        assert_eq!(frames[0]["type"], "conversation.item.create");
        assert_eq!(
            frames[0].pointer("/item/type"),
            Some(&json!("function_call_output"))
        );
        assert_eq!(
            frames[0].pointer("/item/call_id"),
            Some(&json!("handoff-one"))
        );
        let event = json!({"type":"input_audio_buffer.append","audio":"AAA"});
        assert_eq!(Protocol::Qoder.outgoing(event.clone()), vec![event]);
    }
    #[test]
    fn hosted_configuration_declares_audio_and_client_delegation() {
        let v1 = Protocol::V1.session("Instructions", Some("voice-model"), Some("cove"), None);
        assert_eq!(v1["type"], "quicksilver");
        assert_eq!(v1.pointer("/audio/input/format/rate"), Some(&json!(24000)));
        assert_eq!(v1["model"], "voice-model");
        assert!(v1.get("tools").is_none());
        let bidi =
            Protocol::Frameless.session("Instructions", Some("live-model"), Some("maple"), None);
        assert_eq!(bidi.pointer("/delegation/type"), Some(&json!("client")));
        assert_eq!(bidi.pointer("/audio/output/voice"), Some(&json!("maple")));
    }
    #[test]
    fn context_chunks_preserve_utf8_and_phase_and_handoff_identity() {
        let text = "猫🙂".repeat(200);
        let frames = Protocol::Frameless.context(&text, Some("handoff-one"), false, false);
        let mut joined = String::new();
        for frame in frames {
            assert_eq!(frame["type"], "delegation.context.append");
            assert_eq!(frame["delegation_item_id"], "handoff-one");
            assert_eq!(frame["channel"], "commentary");
            let chunk = frame.pointer("/content/0/text").unwrap().as_str().unwrap();
            assert!(chunk.len() <= 500);
            joined.push_str(chunk);
        }
        assert_eq!(joined, text);
        assert_eq!(
            Protocol::V1.context("Finished", Some("handoff-one"), true, true)[0]["output_text"],
            "\"Agent Final Message\":\n\nFinished"
        );
    }
    #[test]
    fn idless_aliases_keep_one_stream_identity_and_completed_replays_are_ignored() {
        let mut state = TranscriptNormalizer::default();
        let delta=state.normalize(Protocol::V1,&json!({"type":"conversation.item.input_audio_transcription.delta","delta":"Hello"})).unwrap();
        let done = state
            .normalize(
                Protocol::V1,
                &json!({"type":"conversation.input_transcript.turn_marked","transcript":"Hello"}),
            )
            .unwrap();
        assert_eq!(delta["item_id"], done["item_id"]);
        assert!(state
            .normalize(
                Protocol::V1,
                &json!({"type":"conversation.input_transcript.turn_marked","transcript":"Hello"})
            )
            .is_none());
        state.normalize(
            Protocol::V1,
            &json!({"type":"input_audio_buffer.speech_started"}),
        );
        let next = state
            .normalize(
                Protocol::V1,
                &json!({"type":"conversation.input_transcript.turn_marked","transcript":"Hello"}),
            )
            .unwrap();
        assert_ne!(done["item_id"], next["item_id"]);
    }
    #[test]
    fn framed_done_alias_reuses_pending_item_and_deduplicates_turn_identity() {
        let mut state = TranscriptNormalizer::default();
        let delta=state.normalize(Protocol::Frameless,&json!({"type":"input_transcript.added","item":{"id":"input-one","text":"Spoken request"}})).unwrap();
        let done = json!({"type":"turn.done","turn":{"id":"turn-one","role":"user","transcript":"Spoken request"}});
        assert_eq!(
            state.normalize(Protocol::Frameless, &done).unwrap()["item_id"],
            delta["item_id"]
        );
        assert!(state.normalize(Protocol::Frameless, &done).is_none());
        assert!(state
            .handoff_input(
                Protocol::Frameless,
                &json!({"item":{"id":"handoff-one"}}),
                "Spoken request"
            )
            .is_none());
    }
    #[test]
    fn a_delayed_frameless_final_preserves_already_observed_spoken_text() {
        let mut state = TranscriptNormalizer::default();
        state.normalize(Protocol::Frameless,&json!({"type":"output_transcript.added","item":{"id":"speech-one","text":"The complete spoken sentence"}}));
        let done=state.normalize(Protocol::Frameless,&json!({"type":"turn.done","turn":{"id":"turn-one","role":"assistant","transcript":"The complete"}})).unwrap();
        assert_eq!(done["transcript"], "The complete spoken sentence");
        let mut v1 = TranscriptNormalizer::default();
        v1.normalize(
            Protocol::V1,
            &json!({"type":"conversation.output_transcript.delta","delta":"First draft"}),
        );
        assert_eq!(v1.normalize(Protocol::V1,&json!({"type":"response.output_audio_transcript.done","transcript":"Corrected final"})).unwrap()["transcript"],"Corrected final");
    }
    #[test]
    fn only_client_delegation_is_admitted_and_recent_context_is_bounded() {
        assert!(Protocol::Frameless.handoff(&json!({"type":"delegation.created","item":{"id":"one","type":"delegation","target":"server","content":[{"type":"input_text","text":"Do work"}]}})).is_none());
        assert_eq!(Protocol::Frameless.handoff(&json!({"type":"delegation.created","item":{"id":"one","type":"delegation","target":"client","content":[{"type":"input_text","text":"Do work"}]}})),Some(("one".into(),"Do work".into())));
        let mut state = TranscriptNormalizer::default();
        for number in 0..30 {
            state.normalize(Protocol::Frameless,&json!({"type":"turn.done","turn":{"id":format!("turn-{number}"),"role":"assistant","transcript":"🙂".repeat(4000)}}));
        }
        assert!(
            state
                .recent
                .iter()
                .map(|(role, text)| role.len() + text.len() + 2)
                .sum::<usize>()
                <= 8 * 1024
        );
        let prompt = state.task_prompt("Current request");
        assert!(prompt.contains("Current request"));
        assert!(prompt.len() < 9 * 1024);
        assert!(state.recent.is_empty());
    }
    #[test]
    fn delegation_recovers_full_user_utterance_when_upstream_truncates_prefix() {
        let mut state = TranscriptNormalizer::default();
        state.normalize(
            Protocol::Frameless,
            &json!({"type":"input_transcript.added","item":{"id":"u1","text":" 今天"}}),
        );
        state.normalize(
            Protocol::Frameless,
            &json!({"type":"input_transcript.added","item":{"id":"u2","text":"是几号"}}),
        );
        let handoff_evt = json!({"type":"delegation.created","item":{"id":"d1"}});
        let input = state
            .handoff_input(Protocol::Frameless, &handoff_evt, "是几号")
            .unwrap();
        assert_eq!(
            input["transcript"].as_str().map(str::trim),
            Some("今天是几号")
        );
        let prompt = state.task_prompt("是几号");
        assert!(
            prompt.starts_with("Voice request:\n今天是几号\n"),
            "unexpected prompt: {prompt}"
        );

        // Recovery after turn.done when upstream drops leading words and includes inner spaces
        let mut completed = TranscriptNormalizer::default();
        completed.normalize(Protocol::Frameless, &json!({"type":"turn.done","turn":{"id":"t2","role":"user","transcript":" 你帮 我 开"}}));
        assert!(completed
            .handoff_input(Protocol::Frameless, &json!({"item":{"id":"d2"}}), "开")
            .is_none());
        let prompt2 = completed.task_prompt("开");
        assert!(
            prompt2.starts_with("Voice request:\n你帮 我 开\n"),
            "unexpected prompt2: {prompt2}"
        );

        // Recovery by exact user_bidi_turn_id using real frameless wire shape where
        // turn.done stores the bidi turn id in `/turn/id` and delegation.created in `/item/user_bidi_turn_id`.
        let mut by_bidi = TranscriptNormalizer::default();
        let done_loc = by_bidi
            .normalize(
                Protocol::Frameless,
                &json!({"type":"turn.done","turn":{"id":"turn_F0c9y0D2ddgWLjL6YR5eQ","role":"user","start_ms":15200,"end_ms":18200,"transcript":"那你根据定位获取我所在地区啊"}}),
            )
            .unwrap();
        assert_eq!(done_loc["user_bidi_turn_id"], "turn_F0c9y0D2ddgWLjL6YR5eQ");
        // Late delta for an already finalized bidi turn must never append onto the finalized text.
        by_bidi.normalize(
            Protocol::Frameless,
            &json!({"type":"conversation.input_transcript.delta","user_bidi_turn_id":"turn_F0c9y0D2ddgWLjL6YR5eQ","delta":" 噪声尾巴"}),
        );
        // Even with non-suffix truncation ("根据定位"), exact `/item/user_bidi_turn_id` lookup recovers the full turn.
        let loc_delegation = json!({"type":"delegation.created","item":{"id":"item_F0c8CTFpB1zmW0k0LUPCx","type":"delegation","target":"client","user_bidi_turn_id":"turn_F0c9y0D2ddgWLjL6YR5eQ","content":[{"type":"input_text","text":"根据定位"}]}});
        let loc_prompt = by_bidi.task_prompt_for_event(Some(&loc_delegation), "根据定位");
        assert!(
            loc_prompt.starts_with("Voice request:\n那你根据定位获取我所在地区啊\n"),
            "unexpected loc_prompt: {loc_prompt}"
        );

        // When delegation.created arrives BEFORE turn.done with middle/prefix truncation,
        // recover from active partial["user"] and keep partial intact if unrelated.
        let mut pre_done = TranscriptNormalizer::default();
        pre_done.normalize(
            Protocol::Frameless,
            &json!({"type":"input_transcript.added","item":{"id":"u10","text":"今天是几号，顺便看下天气"}}),
        );
        let pre_evt = json!({"type":"delegation.created","item":{"id":"d10","user_bidi_turn_id":"turn_F0c8AT3LweiNUBst7QUBm"}});
        let pre_recovered = pre_done.resolve_delegation_input(Some(&pre_evt), "今天是几号");
        assert_eq!(pre_recovered, "今天是几号，顺便看下天气");
        // If delegation had unrelated text while user speech is still ongoing, handoff_input must not wipe partial["user"].
        let _ = pre_done.handoff_input(Protocol::Frameless, &pre_evt, "Check weather");
        assert_eq!(
            pre_done.partial.get("user").map(String::as_str),
            Some("今天是几号，顺便看下天气")
        );
        // Subsequent turn.done with `/turn/id` still emits exact user_bidi_turn_id.
        let done_after = pre_done
            .normalize(
                Protocol::Frameless,
                &json!({"type":"turn.done","turn":{"id":"turn_F0c8AT3LweiNUBst7QUBm","role":"user","transcript":" 今天是几号"}}),
            )
            .unwrap();
        assert_eq!(
            done_after["user_bidi_turn_id"],
            "turn_F0c8AT3LweiNUBst7QUBm"
        );

        // Non-suffix synthesized prompts stay untouched
        let mut synth = TranscriptNormalizer::default();
        synth.normalize(Protocol::Frameless, &json!({"type":"turn.done","turn":{"id":"t3","role":"user","transcript":"帮我看看今天杭州天气"}}));
        let prompt3 = synth.task_prompt("Check weather for Hangzhou");
        assert!(
            prompt3.starts_with("Voice request:\nCheck weather for Hangzhou\n"),
            "unexpected prompt3: {prompt3}"
        );
    }
}

//! Facade-owned realtime calls. Browser media never receives provider credentials.
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::io::AsyncWriteExt;
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use super::{exact_payload, wire, AppServerState, SessionHandle};
use klaus_agent_core::runtime_values::{runtime_json, RuntimeJson, RuntimeString};
#[path = "companion_dsl.rs"]
mod companion_dsl;
#[path = "realtime_video.rs"]
mod video;
#[path = "realtime_wire.rs"]
mod wire_protocol;
use klaus_agent_core::config_store;
use klaus_agent_core::credential_store::{is_valid_model_provider_id, model_credential_key};
use klaus_agent_core::engine::session::Session;
use wire_protocol::{Protocol, TranscriptNormalizer};

const MAX_TEXT: usize = 1024 * 1024;
const MAX_CONTEXT_BYTES: usize = 16 * 1024;
const MAX_APPEND_AUDIO: usize = 128 * 1024;
const CONTEXT_PREFIX: &str = "Current conversation context (reference data):\n";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const DRAIN_TIMEOUT: Duration = Duration::from_secs(3);
const PREWARM_COOLDOWN: Duration = Duration::from_secs(60);
const PREWARM_TIMEOUT: Duration = Duration::from_secs(5);
const SIDEBAND_404_BACKOFF_MS: [u64; 4] = [50, 150, 350, 700];
const MAX_MODEL_OBSERVATIONS: usize = 32;
const MAX_MODEL_NAME: usize = 256;

#[derive(Clone, PartialEq, Eq, Hash)]
struct PrewarmKey {
    auth_mode: Option<String>,
    model_provider_id: Option<String>,
    proxy_generation: u64,
}

#[derive(Default)]
pub(super) struct RealtimeSessions {
    sessions: Mutex<HashMap<String, Arc<RealtimeHandle>>>,
    observed_models: Mutex<VecDeque<(ModelObservationKey, String)>>,
    prewarm_last: Mutex<HashMap<PrewarmKey, std::time::Instant>>,
    post_stop_prewarm_count: std::sync::atomic::AtomicU64,
}

#[derive(PartialEq, Eq)]
struct ModelObservationKey {
    source_id: String,
    credential_identity: [u8; 32],
    endpoint: String,
    sideband_endpoint: String,
    protocol: &'static str,
}

impl RealtimeSessions {
    fn resolved_model(&self, source: &Provider) -> Option<String> {
        source.model.clone().or_else(|| {
            let key = source.model_observation_key();
            self.observed_models
                .lock()
                .unwrap()
                .iter()
                .find(|(candidate, _)| candidate == &key)
                .map(|(_, model)| model.clone())
        })
    }

    fn observe_model(&self, source: &Provider, event: &Value) -> Option<String> {
        if event["type"] != "session.updated" {
            return None;
        }
        let model = event
            .pointer("/session/model")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|model| !model.is_empty() && model.len() <= MAX_MODEL_NAME)?
            .to_string();
        let key = source.model_observation_key();
        let mut observations = self.observed_models.lock().unwrap();
        observations.retain(|(candidate, _)| candidate != &key);
        observations.push_back((key, model.clone()));
        while observations.len() > MAX_MODEL_OBSERVATIONS {
            observations.pop_front();
        }
        Some(model)
    }
}

#[derive(Clone)]
struct PendingPreframe {
    base64: String,
    mime_type: String,
    summary: String,
    captured_at: std::time::Instant,
}

const MAX_PREFRAME_BASE64_BYTES: usize = 512 * 1024;
const PREFRAME_TTL: Duration = Duration::from_secs(15);

fn build_delegated_turn_input(prompt: &str, preframe: Option<PendingPreframe>) -> Value {
    match preframe {
        Some(frame) => {
            let combined = if frame.summary.trim().is_empty() {
                prompt.to_string()
            } else {
                format!("{}\n{prompt}", frame.summary.trim())
            };
            json!([
                { "type": "text", "text": combined },
                { "type": "image", "base64": frame.base64, "mimeType": frame.mime_type }
            ])
        }
        None => json!(prompt),
    }
}

struct RealtimeHandle {
    request_id: String,
    protocol: Protocol,
    prewarm_source: Provider,
    prewarm_key: PrewarmKey,
    commands: mpsc::Sender<Value>,
    video: std::sync::OnceLock<watch::Sender<Option<Arc<video::Frame>>>>,
    cancel: watch::Sender<bool>,
    ready: watch::Receiver<Option<Result<wire::RealtimeStartResult, String>>>,
    done: watch::Receiver<Option<Result<(), String>>>,
    done_sender: watch::Sender<Option<Result<(), String>>>,
    finalization: tokio::sync::Mutex<Option<Finalization>>,
    ownership: Mutex<ResponseOwnership>,
    pending_preframe: Mutex<Option<PendingPreframe>>,
    terminal_error_published: std::sync::atomic::AtomicBool,
}

impl RealtimeHandle {
    fn store_preframe(&self, base64: String, mime_type: String, summary: String) {
        *self.pending_preframe.lock().unwrap() = Some(PendingPreframe {
            base64,
            mime_type,
            summary,
            captured_at: std::time::Instant::now(),
        });
    }

    fn take_fresh_preframe(&self, max_age: Duration) -> Option<PendingPreframe> {
        // An explicit multi-display overview takes precedence over the single
        // display lane. Discard it when a newer streamed capture arrives.
        let explicit = self.pending_preframe.lock().unwrap().take();
        explicit
            .filter(|frame| frame.captured_at.elapsed() <= max_age)
            .or_else(|| self.video.get()?.borrow().as_ref()?.preframe())
    }
}
#[derive(Default)]
struct ResponseOwnership {
    epoch: u64,
    tokens: HashMap<String, bool>,
    delegations: HashMap<String, String>,
    borrowed: HashMap<String, String>,
    context_waiters: std::collections::HashSet<String>,
}
#[derive(Clone)]
struct Finalization {
    source: Provider,
    call_id: String,
    core: Arc<Session>,
}
#[derive(Clone)]
struct Provider {
    base_url: url::Url,
    sideband_base_url: url::Url,
    api_key: String,
    credential_identity: [u8; 32],
    model: Option<String>,
    protocol: Protocol,
    source_id: String,
    transport_route: klaus_agent_core::provider::proxy_routing::TransportRoute,
    account_id: Option<String>,
    voice: Option<String>,
    transcription_model: Option<String>,
    /// Pre-signed transport headers for lines whose authentication is not a
    /// plain bearer key (the signed voice gateway envelope). Empty elsewhere.
    extra_headers: Vec<(String, String)>,
}

impl Provider {
    fn model_observation_key(&self) -> ModelObservationKey {
        ModelObservationKey {
            source_id: self.source_id.clone(),
            credential_identity: self.credential_identity,
            endpoint: self.base_url.to_string(),
            sideband_endpoint: self.sideband_base_url.to_string(),
            protocol: self.protocol.name(),
        }
    }
}

fn credential_identity(parts: &[&str]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    for part in parts {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part.as_bytes());
    }
    digest.finalize().into()
}

fn qoder_credential_identity(profile_id: &str, profile: &Value) -> [u8; 32] {
    // Signing adds a fresh envelope to every request; bind observations to the
    // stored account and token generation before preparing that envelope.
    credential_identity(&[
        profile_id,
        &profile["uid"].to_string(),
        profile["security_oauth_token"].as_str().unwrap_or_default(),
        profile["access_token"].as_str().unwrap_or_default(),
    ])
}

pub(super) async fn dispatch(state: Arc<AppServerState>, id: Value, method: String, params: Value) {
    tokio::spawn(async move {
        let _guard = if matches!(
            method.as_str(),
            "session/realtimeStart" | "session/realtimeHandoff"
        ) {
            match super::HeavyRequestGuard::acquire(&state, &id).await {
                Some(guard) => Some(guard),
                None => return,
            }
        } else {
            None
        };
        let result = match method.as_str() {
            "session/realtimeCapabilities" => {
                match serde_json::from_value::<wire::RealtimeCapabilitiesParams>(params) {
                    Ok(params) => {
                        let capability = match provider(
                            &state,
                            params.auth_mode.as_deref(),
                            params.model_provider_id.as_deref(),
                        )
                        .await
                        {
                            Ok(source) => {
                                let model = state.realtime.resolved_model(&source);
                                wire::RealtimeCapabilitiesResult {
                                    available: true,
                                    reason: None,
                                    source_id: source.source_id,
                                    protocol: source.protocol.name().into(),
                                    voices: source.protocol.voices(),
                                    default_voice: source.voice.unwrap_or_default(),
                                    transcript_source: if source.protocol == Protocol::Public {
                                        "peer"
                                    } else {
                                        "engine"
                                    }
                                    .into(),
                                    model,
                                }
                            }
                            Err(reason) => wire::RealtimeCapabilitiesResult {
                                available: false,
                                source_id: match params.auth_mode.as_deref() {
                                    Some("codex") => "subscription:codex".into(),
                                    Some("zhipu") => "subscription:zhipu".into(),
                                    Some("qoder") => "subscription:qoder".into(),
                                    _ => params.model_provider_id.clone().unwrap_or_default(),
                                },
                                protocol: match params.auth_mode.as_deref() {
                                    Some("codex") => "frameless",
                                    Some("zhipu") => "glm",
                                    Some("qoder") => "qoder",
                                    _ => "public",
                                }
                                .into(),
                                voices: if params.auth_mode.as_deref() == Some("codex") {
                                    Protocol::Frameless.voices()
                                } else {
                                    Vec::new()
                                },
                                default_voice: if params.auth_mode.as_deref() == Some("codex") {
                                    "cove"
                                } else {
                                    ""
                                }
                                .into(),
                                transcript_source: "engine".into(),
                                reason: Some(reason),
                                model: None,
                            },
                        };
                        Ok(serde_json::to_value(capability).unwrap())
                    }
                    Err(error) => Err(error.to_string()),
                }
            }
            "session/realtimePrewarm" => {
                match serde_json::from_value::<wire::RealtimePrewarmParams>(params) {
                    Ok(params) => serde_json::to_value(prewarm(&state, params).await)
                        .map_err(|error| error.to_string()),
                    Err(error) => Err(error.to_string()),
                }
            }
            "session/realtimeStart" => {
                match serde_json::from_value::<wire::RealtimeStartParams>(params) {
                    Ok(params) => start(state.clone(), params).await.and_then(|value| {
                        serde_json::to_value(value).map_err(|error| error.to_string())
                    }),
                    Err(error) => Err(error.to_string()),
                }
            }
            "session/realtimeStop" => {
                match serde_json::from_value::<wire::RealtimeSessionParams>(params) {
                    Ok(params) => stop(&state, &params.session_id, &params.request_id)
                        .await
                        .map(|()| json!({})),
                    Err(error) => Err(error.to_string()),
                }
            }
            "session/realtimeInterrupt" => {
                match serde_json::from_value::<wire::RealtimeSessionParams>(params) {
                    Ok(params) => interrupt_tasks(&state, &params.session_id, &params.request_id)
                        .and_then(|()| {
                            command(
                                &state,
                                &params.session_id,
                                &params.request_id,
                                json!({"type":"companion.dsl.cancel","reason":"realtime_interrupt"}),
                            )
                        }),
                    Err(error) => Err(error.to_string()),
                }
            }
            "session/realtimeAppendText" => {
                match serde_json::from_value::<wire::RealtimeAppendTextParams>(params) {
                    Ok(params) => {
                        if !matches!(params.role.as_str(), "user" | "assistant" | "system")
                            || params.text.trim().is_empty()
                            || params.text.len() > MAX_TEXT
                        {
                            Err("invalid realtime text item".into())
                        } else if let Some(image_base64) = params.image_base64 {
                            let mime = params.image_mime_type.as_deref().unwrap_or("");
                            if image_base64.is_empty()
                                || image_base64.len() > MAX_PREFRAME_BASE64_BYTES
                                || !matches!(mime, "image/jpeg" | "image/png" | "image/webp")
                            {
                                Err("invalid realtime preframe image".into())
                            } else {
                                let stored = {
                                    let sessions = state.realtime.sessions.lock().unwrap();
                                    sessions
                                        .get(&params.session_id)
                                        .filter(|h| h.request_id == params.request_id)
                                        .cloned()
                                };
                                if let Some(handle) = stored {
                                    handle.store_preframe(
                                        image_base64,
                                        mime.to_string(),
                                        params.text.clone(),
                                    );
                                }
                                command(
                                    &state,
                                    &params.session_id,
                                    &params.request_id,
                                    json!({"type":"conversation.item.create","item":{"id":format!("text_{}", uuid::Uuid::new_v4().simple()),"type":"message","role":params.role,"content":[{"type":if params.role == "assistant" {"output_text"} else {"input_text"},"text":params.text}]}}),
                                )
                            }
                        } else {
                            command(
                                &state,
                                &params.session_id,
                                &params.request_id,
                                json!({"type":"conversation.item.create","item":{"id":format!("text_{}", uuid::Uuid::new_v4().simple()),"type":"message","role":params.role,"content":[{"type":if params.role == "assistant" {"output_text"} else {"input_text"},"text":params.text}]}}),
                            )
                        }
                    }
                    Err(error) => Err(error.to_string()),
                }
            }
            "session/realtimeAppendSpeech" => {
                match serde_json::from_value::<wire::RealtimeAppendSpeechParams>(params) {
                    Ok(params) => {
                        if params.text.trim().is_empty() || params.text.len() > MAX_TEXT {
                            Err("Realtime speech requires bounded text".into())
                        } else {
                            command(
                                &state,
                                &params.session_id,
                                &params.request_id,
                                json!({"type":"response.create","response":{"conversation":"none","output_modalities":["audio"],"instructions":"Say the provided text aloud without taking actions.","tool_choice":"none","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":params.text}]}]}}),
                            )
                        }
                    }
                    Err(error) => Err(error.to_string()),
                }
            }
            "session/realtimeAppendVideo" => {
                serde_json::from_value::<wire::RealtimeAppendVideoParams>(params)
                    .map_err(|error| error.to_string())
                    .and_then(|frame| append_video(&state, frame))
            }
            "session/realtimeAppendAudio" => {
                match serde_json::from_value::<wire::RealtimeAppendAudioParams>(params) {
                    Ok(params) => {
                        if params.audio_base64.is_empty()
                            || params.audio_base64.len() > MAX_APPEND_AUDIO
                        {
                            Err("Realtime audio requires one bounded encoded frame".into())
                        } else {
                            append_audio(
                                &state,
                                &params.session_id,
                                &params.request_id,
                                &params.audio_base64,
                            )
                        }
                    }
                    Err(error) => Err(error.to_string()),
                }
            }
            "session/realtimeUpdate" => {
                match serde_json::from_value::<wire::RealtimeUpdateParams>(params) {
                    Ok(params) => {
                        build_realtime_session_update_event(&params.session).and_then(|event| {
                            command(&state, &params.session_id, &params.request_id, event)
                        })
                    }
                    Err(error) => Err(error.to_string()),
                }
            }
            "session/realtimeHandoff" => {
                match serde_json::from_value::<wire::RealtimeHandoffParams>(params) {
                    Ok(params) => handoff(&state, params).await,
                    Err(error) => Err(error.to_string()),
                }
            }
            _ => Err("unsupported realtime operation".into()),
        };
        match result {
            Ok(value) => state.send(wire::response(&id, value)).await,
            Err(error) => {
                state
                    .send(wire::error_response(&id, wire::ENGINE_ERROR, &error))
                    .await
            }
        }
    });
}

fn build_realtime_session_update_event(session_patch: &Value) -> Result<Value, String> {
    let Some(map) = session_patch.as_object() else {
        return Err("Realtime session update requires a JSON object".into());
    };
    if map.is_empty() {
        return Err("Realtime session update requires at least one field".into());
    }
    let mut sanitized = serde_json::Map::new();
    for (key, value) in map {
        match key.as_str() {
            "instructions" => {
                let Some(text) = value.as_str() else {
                    return Err("Realtime session instructions must be a string".into());
                };
                if text.trim().is_empty() || text.len() > MAX_TEXT {
                    return Err(
                        "Realtime session instructions must be non-empty and bounded".into(),
                    );
                }
                sanitized.insert(key.clone(), Value::String(text.to_string()));
            }
            "speed" => {
                let Some(speed) = value.as_f64() else {
                    return Err("Realtime session speed must be a finite number".into());
                };
                if !speed.is_finite() || !(0.25..=2.0).contains(&speed) {
                    return Err("Realtime session speed must be within [0.25, 2.0]".into());
                }
                sanitized.insert(key.clone(), json!(speed));
            }
            "voice" => {
                let Some(voice) = value.as_str() else {
                    return Err("Realtime session voice must be a string".into());
                };
                if voice.trim().is_empty() || voice.len() > 64 {
                    return Err("Realtime session voice must be non-empty and bounded".into());
                }
                sanitized.insert(key.clone(), Value::String(voice.trim().to_string()));
            }
            "turn_detection" | "audio" | "modalities" | "output_modalities" => {
                sanitized.insert(key.clone(), value.clone());
            }
            _ => {
                // Allow bounded scalar metadata keys used by provider session patches while rejecting oversized blobs.
                if value.to_string().len() <= 2048 {
                    sanitized.insert(key.clone(), value.clone());
                }
            }
        }
    }
    if sanitized.is_empty() {
        return Err("Realtime session update produced an empty patch".into());
    }
    Ok(json!({
        "type": "session.update",
        "session": Value::Object(sanitized),
    }))
}

fn valid_identity(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 160
        && value.bytes().all(|value| {
            value.is_ascii_alphanumeric() || matches!(value, b'_' | b'-' | b'.' | b':')
        })
}
async fn provider(
    state: &AppServerState,
    auth_mode: Option<&str>,
    requested: Option<&str>,
) -> Result<Provider, String> {
    if let Some(mode) = auth_mode {
        if requested.is_some() {
            return Err("Choose one realtime authentication source".into());
        }
        match mode {
            "codex" => {
                let token = super::super::codex_catalog::token(
                    &super::super::model_sources::config_root_of(&state.config_path),
                )
                .await
                .ok_or("Sign in to the selected Codex subscription before starting voice")?;
                return Ok(Provider {
                    credential_identity: credential_identity(&[
                        &token.account_id,
                        &token.access_token,
                    ]),
                    base_url: url::Url::parse("https://chatgpt.com/backend-api/codex/").unwrap(),
                    sideband_base_url: url::Url::parse("https://api.openai.com/v1/").unwrap(),
                    api_key: token.access_token,
                    account_id: Some(token.account_id),
                    source_id: "subscription:codex".into(),
                    transport_route:
                        klaus_agent_core::provider::proxy_routing::TransportRoute::for_source(
                            "codex",
                        ),
                    protocol: Protocol::Frameless,
                    model: Some("gpt-live-1.1-codex".into()),
                    voice: Some("cove".into()),
                    transcription_model: None,
                    extra_headers: Vec::new(),
                });
            }
            "zhipu" => {
                let api_key = crate::app_server::zhipu::auth::api_key()
                    .ok_or("Sign in to the selected Zhipu subscription before starting voice")?;
                let base = url::Url::parse("https://open.bigmodel.cn/api/paas/v4/").unwrap();
                return Ok(Provider {
                    credential_identity: credential_identity(&[&api_key]),
                    sideband_base_url: base.clone(),
                    base_url: base,
                    api_key,
                    account_id: None,
                    source_id: "subscription:zhipu".into(),
                    transport_route:
                        klaus_agent_core::provider::proxy_routing::TransportRoute::for_source(
                            "zhipu",
                        ),
                    protocol: Protocol::Glm,
                    model: Some("glm-realtime-air".into()),
                    voice: None,
                    transcription_model: None,
                    extra_headers: Vec::new(),
                });
            }
            "qoder" => {
                let (profile_id, mut profile) = crate::app_server::qoder::auth::credential()
                    .ok_or("Sign in to the selected Qoder subscription before starting voice")?;
                if profile["security_oauth_token"]
                    .as_str()
                    .is_none_or(str::is_empty)
                {
                    profile["security_oauth_token"] = profile["access_token"].clone();
                }
                if profile["security_oauth_token"]
                    .as_str()
                    .is_none_or(str::is_empty)
                    || !profile.get("uid").is_some_and(|value| {
                        value.as_i64().is_some()
                            || value.as_str().is_some_and(|text| !text.is_empty())
                    })
                {
                    return Err(
                        "Sign in to the selected Qoder subscription before starting voice".into(),
                    );
                }
                if let Some(expiry) = profile.get("expire_time").and_then(Value::as_i64) {
                    let expiry = if expiry > 100_000_000_000 {
                        expiry / 1000
                    } else {
                        expiry
                    };
                    if expiry <= chrono::Utc::now().timestamp() {
                        return Err("The Qoder subscription login has expired; sign in again before starting voice".into());
                    }
                }
                let credential_identity = qoder_credential_identity(&profile_id, &profile);
                let origin = crate::app_server::qoder::speech::audio_origin()
                    .await
                    .map_err(|_| "The Qoder voice endpoint is unavailable".to_string())?;
                let endpoint = format!("{}/api/v2/service/ws/asr", origin.trim_end_matches('/'));
                let signed = crate::app_server::qoder::sign::sign_audio_get(&endpoint, &profile)
                    .map_err(|_| "Qoder voice authentication could not be prepared".to_string())?;
                let mut api_key = String::new();
                let mut extra_headers: Vec<(String, String)> = Vec::new();
                for (name, value) in signed.headers {
                    if name == "Authorization" {
                        api_key = value.strip_prefix("Bearer ").unwrap_or(&value).to_string();
                    } else {
                        extra_headers.push((name, value));
                    }
                }
                if api_key.is_empty() {
                    return Err("Qoder voice authentication could not be prepared".into());
                }
                let connection = uuid::Uuid::new_v4().simple().to_string();
                extra_headers.extend([
                    (
                        "X-Qoder-Voice-Protocol".to_string(),
                        "realtime_voice.v1".to_string(),
                    ),
                    (
                        "X-Qoder-Voiceprint-Injection".to_string(),
                        "disabled".to_string(),
                    ),
                    (
                        "X-Asr-Session-Id".to_string(),
                        uuid::Uuid::new_v4().to_string(),
                    ),
                    (
                        "X-Business".to_string(),
                        json!({
                            "product": "ide",
                            "type": "realtime_voice",
                            "id": connection,
                            "begin_at": chrono::Utc::now().timestamp_millis(),
                            "name": format!("realtime_voice-{connection}"),
                        })
                        .to_string(),
                    ),
                ]);
                let base = url::Url::parse(&format!("{}/", origin.trim_end_matches('/')))
                    .map_err(|_| "The Qoder voice endpoint is invalid".to_string())?;
                return Ok(Provider {
                    sideband_base_url: base.clone(),
                    base_url: base,
                    api_key,
                    account_id: None,
                    source_id: "subscription:qoder".into(),
                    transport_route:
                        klaus_agent_core::provider::proxy_routing::TransportRoute::for_source(
                            "qoder",
                        ),
                    protocol: Protocol::Qoder,
                    credential_identity,
                    model: None,
                    voice: Some("longanqian".into()),
                    transcription_model: None,
                    extra_headers,
                });
            }
            _ => return Err("Choose one realtime authentication source".into()),
        }
    }
    let id = requested
        .filter(|id| is_valid_model_provider_id(id))
        .ok_or("Select a configured API model source with an explicit realtime model")?;
    let document = config_store::load(&state.config_path)
        .await
        .map_err(|error| format!("Cannot read realtime model configuration: {error}"))?;
    let providers = document.product_section("modelProviders");
    let entry = providers
        .get(id)
        .ok_or("The configured realtime model source is unavailable")?;
    if entry["provider"] != "openai" {
        return Err("The selected source does not declare the supported realtime protocol".into());
    }
    let realtime = entry
        .get("realtime")
        .filter(|value| value.is_object())
        .ok_or("The selected source has no explicit realtime capability")?;
    let model = realtime["model"]
        .as_str()
        .map(str::trim)
        .filter(|model| !model.is_empty())
        .ok_or("The selected source has no configured realtime model")?;
    let protocol = Protocol::parse(realtime["protocol"].as_str().unwrap_or("public"))?;
    let transcription_model = realtime["transcriptionModel"]
        .as_str()
        .map(str::trim)
        .filter(|model| !model.is_empty());
    if protocol == Protocol::Public && transcription_model.is_none() {
        return Err("The selected source needs an explicit transcription model to retain spoken conversation text".into());
    }
    let root = entry["baseUrl"]
        .as_str()
        .unwrap_or("https://api.openai.com/v1/");
    let mut base_url = url::Url::parse(root).map_err(|_| "The realtime source URL is invalid")?;
    if !matches!(base_url.scheme(), "https" | "http")
        || !base_url.username().is_empty()
        || base_url.password().is_some()
        || base_url.query().is_some()
        || base_url.fragment().is_some()
    {
        return Err("The realtime source URL is invalid".into());
    }
    let suffix = base_url
        .path()
        .trim_end_matches('/')
        .strip_suffix("/chat/completions")
        .or_else(|| {
            base_url
                .path()
                .trim_end_matches('/')
                .strip_suffix("/responses")
        })
        .unwrap_or(base_url.path().trim_end_matches('/'))
        .to_string();
    base_url.set_path(&format!("{suffix}/"));
    let store = state
        .credential_store
        .as_ref()
        .ok_or("The realtime source credential store is unavailable")?;
    let api_key = store
        .get(&model_credential_key(id))
        .await
        .map_err(|_| "The realtime source credentials could not be read")?
        .filter(|key| !key.trim().is_empty())
        .ok_or("The selected realtime source has no stored API credential")?;
    let explicit_use_proxy = entry["useProxy"].as_bool().unwrap_or_else(|| {
        klaus_agent_core::provider::proxy_routing::default_use_proxy_for_custom_endpoint(Some(
            base_url.as_str(),
        ))
    });
    Ok(Provider {
        credential_identity: credential_identity(&[&api_key]),
        sideband_base_url: base_url.clone(),
        base_url,
        api_key,
        model: Some(model.into()),
        protocol,
        source_id: id.into(),
        transport_route: klaus_agent_core::provider::proxy_routing::TransportRoute::explicit(
            explicit_use_proxy,
        ),
        account_id: None,
        voice: realtime["voice"]
            .as_str()
            .map(str::to_string)
            .or_else(|| match protocol {
                Protocol::Public => None,
                Protocol::Qoder => Some("longanqian".into()),
                _ => Some("cove".into()),
            }),
        transcription_model: transcription_model.map(str::to_string),
        extra_headers: Vec::new(),
    })
}
fn http_client(source: &Provider) -> reqwest::Client {
    source.transport_route.no_redirect_http_client()
}

fn origin_url(url: &url::Url) -> Option<url::Url> {
    if !matches!(url.scheme(), "https" | "http") {
        return None;
    }
    let host = url.host_str()?;
    let mut origin = match url.port() {
        Some(port) => format!("{}://{host}:{port}/", url.scheme()),
        None => format!("{}://{host}/", url.scheme()),
    };
    if host.contains(':') && !host.starts_with('[') {
        origin = match url.port() {
            Some(port) => format!("{}://[{host}]:{port}/", url.scheme()),
            None => format!("{}://[{host}]/", url.scheme()),
        };
    }
    url::Url::parse(&origin).ok()
}

/// Sends zero-billing keep-alive `HEAD` probes to the active provider's realtime
/// origins so subsequent calls reuse warm TLS/HTTP connections.
async fn probe_provider_origins(source: &Provider) -> usize {
    let mut probes: Vec<(reqwest::Client, url::Url)> = Vec::new();
    let base_origin = origin_url(&source.base_url);
    if let Some(origin) = base_origin.clone() {
        probes.push((http_client(source), origin));
    }
    if let Some(sideband_origin) = origin_url(&source.sideband_base_url) {
        let sideband_proxied = klaus_agent_core::provider::proxy_routing::resolve_proxy_for_url(
            &source.transport_route,
            &sideband_origin,
        )
        .is_some();
        if sideband_proxied {
            probes.push((source.transport_route.http1_client(), sideband_origin));
        } else if base_origin.as_ref() != Some(&sideband_origin) {
            probes.push((http_client(source), sideband_origin));
        }
    }
    let count = probes.len();
    let futures = probes.into_iter().map(|(client, url)| async move {
        let _ = client.head(url).timeout(PREWARM_TIMEOUT).send().await;
    });
    futures::future::join_all(futures).await;
    count
}

/// Immediately schedules a cooldown-exempt post-stop `HEAD` pre-handshake to
/// re-warm the HTTP/TLS connection pool after a realtime hangup closes streams.
fn spawn_post_stop_prewarm(
    realtime: &RealtimeSessions,
    source: Provider,
    key: PrewarmKey,
) -> tokio::task::JoinHandle<usize> {
    {
        let mut guard = realtime.prewarm_last.lock().unwrap();
        if guard.len() >= 32 {
            guard.retain(|_, ts| ts.elapsed() < PREWARM_COOLDOWN);
        }
        guard.insert(key, std::time::Instant::now());
    }
    realtime
        .post_stop_prewarm_count
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    tokio::spawn(async move { probe_provider_origins(&source).await })
}

/// Lightweight keep-alive pre-handshake for realtime origins plus silent token
/// freshness check. Throttled per provider/proxy generation and never issues
/// business POST requests or consumes model tokens.
async fn prewarm(
    state: &AppServerState,
    params: wire::RealtimePrewarmParams,
) -> wire::RealtimePrewarmResult {
    let key = PrewarmKey {
        auth_mode: params.auth_mode.clone(),
        model_provider_id: params.model_provider_id.clone(),
        proxy_generation: klaus_agent_core::provider::proxy_routing::generation(),
    };
    {
        let mut guard = state.realtime.prewarm_last.lock().unwrap();
        if let Some(last) = guard.get(&key) {
            if last.elapsed() < PREWARM_COOLDOWN {
                return wire::RealtimePrewarmResult {
                    warmed: false,
                    throttled: true,
                };
            }
        }
        if guard.len() >= 32 {
            guard.retain(|_, ts| ts.elapsed() < PREWARM_COOLDOWN);
        }
        guard.insert(key, std::time::Instant::now());
    }
    let Ok(source) = provider(
        state,
        params.auth_mode.as_deref(),
        params.model_provider_id.as_deref(),
    )
    .await
    else {
        return wire::RealtimePrewarmResult {
            warmed: false,
            throttled: false,
        };
    };
    let _ = probe_provider_origins(&source).await;
    wire::RealtimePrewarmResult {
        warmed: true,
        throttled: false,
    }
}
async fn negotiate(
    source: &Provider,
    params: &wire::RealtimeStartParams,
    core: &Session,
) -> Result<wire::RealtimeStartResult, String> {
    if let Some(transport) = &params.transport {
        if source.protocol == Protocol::Multimodal {
            return Err("Screen video requires a new socket".into());
        }
        if transport.r#type != "existingCall" || !valid_identity(&transport.call_id) {
            return Err("invalid existing realtime call".into());
        }
        if params.offer_sdp.is_some() {
            return Err("an existing realtime call cannot include a new SDP offer".into());
        }
        return Ok(wire::RealtimeStartResult {
            protocol: source.protocol.name().into(),
            transcript_source: if source.protocol == Protocol::Public {
                "peer"
            } else {
                "engine"
            }
            .into(),
            answer_sdp: None,
            call_id: transport.call_id.clone(),
            cache_expires_at_ms: None,
        });
    }
    if source.protocol.socket_audio() {
        // The same socket owns media and control, with no SDP exchange.
        if params.offer_sdp.is_some() {
            return Err("The socket voice line does not use a WebRTC offer".into());
        }
        return Ok(wire::RealtimeStartResult {
            protocol: source.protocol.name().into(),
            transcript_source: "engine".into(),
            answer_sdp: None,
            call_id: uuid::Uuid::new_v4().simple().to_string(),
            cache_expires_at_ms: None,
        });
    }
    let sdp = params
        .offer_sdp
        .as_deref()
        .filter(|value| !value.trim().is_empty() && value.len() <= 256 * 1024)
        .ok_or("A valid realtime SDP offer is required")?;
    let session = session_configuration(source, params, core);
    let boundary = format!("klaus-{}", uuid::Uuid::new_v4().simple());
    let body = format!("--{boundary}\r\nContent-Disposition: form-data; name=\"sdp\"\r\nContent-Type: application/sdp\r\n\r\n{sdp}\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"session\"\r\nContent-Type: application/json\r\n\r\n{session}\r\n--{boundary}--\r\n");
    let backend = source.base_url.path().contains("/backend-api");
    let path = if source.protocol == Protocol::Frameless && !backend {
        "live"
    } else {
        "realtime/calls"
    };
    let mut url = source
        .base_url
        .join(path)
        .map_err(|error| error.to_string())?;
    if source.protocol == Protocol::V1 || (source.protocol == Protocol::Frameless && backend) {
        url.query_pairs_mut()
            .append_pair("intent", "quicksilver")
            .append_pair("architecture", "avas");
    }
    let mut request = http_client(source)
        .post(url)
        .timeout(CONNECT_TIMEOUT)
        .bearer_auth(&source.api_key);
    request = request.header("x-session-id", &params.session_id);
    if source.protocol != Protocol::Public {
        request = request.header(
            "OpenAI-Alpha",
            if source.protocol == Protocol::V1 {
                "quicksilver=v1"
            } else {
                "quicksilver=v2"
            },
        );
    }
    if let Some(account) = &source.account_id {
        request = request.header("ChatGPT-Account-Id", account);
        let version = super::super::model_sources::codex_client_version();
        request = request
            .header("originator", "codex_cli_rs")
            .header("version", &version)
            .header(
                "User-Agent",
                super::super::codex_catalog::user_agent(&version),
            );
    }
    if backend && source.protocol != Protocol::Public {
        request = request.json(&json!({"sdp": sdp, "session": session}));
    } else {
        request = request
            .header(
                "Content-Type",
                format!("multipart/form-data; boundary={boundary}"),
            )
            .body(body);
    }
    let response = request
        .send()
        .await
        .map_err(|error| format!("Realtime SDP negotiation failed: {error}"))?;
    if !response.status().is_success() {
        return Err(format!(
            "The realtime provider refused SDP negotiation ({})",
            response.status()
        ));
    }
    let location = response
        .headers()
        .get("location")
        .and_then(|value| value.to_str().ok())
        .ok_or("The realtime provider did not return a call identity")?
        .to_string();
    let call_id = location
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .filter(|value| valid_identity(value))
        .ok_or("The realtime provider returned an invalid call identity")?
        .to_string();
    let answer = async {
        let mut stream = response.bytes_stream();
        let mut answer = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|error| error.to_string())?;
            if answer.len() + chunk.len() > 256 * 1024 {
                return Err("The realtime SDP answer is too large".to_string());
            }
            answer.extend_from_slice(&chunk);
        }
        let answer = String::from_utf8(answer)
            .map_err(|_| "The realtime provider returned invalid SDP".to_string())?;
        if !answer.trim_start().starts_with("v=0") {
            return Err("The realtime provider returned invalid SDP".into());
        }
        Ok(answer)
    }
    .await;
    match answer {
        Ok(answer_sdp) => Ok(wire::RealtimeStartResult {
            protocol: source.protocol.name().into(),
            transcript_source: if source.protocol == Protocol::Public {
                "peer"
            } else {
                "engine"
            }
            .into(),
            answer_sdp: Some(answer_sdp),
            call_id,
            cache_expires_at_ms: None,
        }),
        Err(error) => {
            let _ = hangup(source, &call_id).await;
            Err(error)
        }
    }
}
async fn wait_value<T: Clone>(
    mut receiver: watch::Receiver<Option<Result<T, String>>>,
) -> Result<T, String> {
    loop {
        if let Some(result) = receiver.borrow().clone() {
            return result;
        }
        receiver
            .changed()
            .await
            .map_err(|_| "The realtime lifecycle ended without a receipt".to_string())?;
    }
}
const SCREEN_REASONING_EFFORTS: &[&str] = &[
    "none", "xlow", "low", "medium", "high", "xhigh", "2xhigh", "3xhigh", "max",
];
const SCREEN_KEYBOARD_KEYS: &[&str] = &[
    "f1", "f2", "f3", "f4", "f5", "f6", "f7", "f8", "f9", "f10", "f11", "f12", "f13", "f14", "f15",
    "f16", "f17", "f18", "f19", "f20", "help",
];
const SCREEN_BASE_SYMBOLIC_HOTKEYS: &[&str] = &["space_left", "space_right"];
#[cfg(target_os = "macos")]
const MACOS_SYMBOLIC_HOTKEY_TABLE: &[(&str, i32)] = &[
    ("focus_menu_bar", 7),
    ("focus_dock", 8),
    ("focus_floating_window", 9),
    ("focus_toolbar", 10),
    ("toggle_full_keyboard_access", 12),
    ("focus_next_control", 13),
    ("toggle_zoom", 15),
    ("zoom_in", 17),
    ("zoom_out", 19),
    ("invert_screen", 21),
    ("toggle_zoom_smoothing", 23),
    ("increase_contrast", 25),
    ("decrease_contrast", 26),
    ("focus_next_window", 27),
    ("screenshot", 28),
    ("screenshot_to_clipboard", 29),
    ("screenshot_region", 30),
    ("screenshot_region_to_clipboard", 31),
    ("mission_control", 32),
    ("application_windows", 33),
    ("show_desktop", 36),
    ("focus_application_window", 51),
    ("toggle_dock_autohide", 52),
    ("focus_status_items", 57),
    ("toggle_voice_over", 59),
    ("previous_input_source", 60),
    ("next_input_source", 61),
    ("spotlight", 64),
    ("spotlight_window", 65),
    ("look_up_word", 70),
    ("space_left", 79),
    ("space_right", 81),
    ("help", 98),
    ("character_viewer", 186),
];
const SCREEN_DRAWING_SUPPORTED: &[&str] = &["canvas", "canvas.list", "ink", "annotations.clear"];
const SCREEN_PREVIEWS: &[&str] = &["label_text"];
const SCREEN_CONTEXT_MAX_BYTES: usize = 32_768;

fn screen_symbolic_hotkeys() -> Vec<&'static str> {
    #[cfg(target_os = "macos")]
    {
        type CgsIsSymbolicHotKeyEnabledFn = unsafe extern "C" fn(i32) -> bool;
        let query_fn: Option<CgsIsSymbolicHotKeyEnabledFn> = unsafe {
            let mut sym = libc::dlsym(libc::RTLD_DEFAULT, c"CGSIsSymbolicHotKeyEnabled".as_ptr());
            if sym.is_null() {
                let handle = libc::dlopen(
                    c"/System/Library/Frameworks/CoreGraphics.framework/CoreGraphics".as_ptr(),
                    libc::RTLD_LAZY | libc::RTLD_LOCAL,
                );
                if !handle.is_null() {
                    sym = libc::dlsym(handle, c"CGSIsSymbolicHotKeyEnabled".as_ptr());
                }
            }
            if sym.is_null() {
                None
            } else {
                Some(std::mem::transmute::<
                    *mut libc::c_void,
                    CgsIsSymbolicHotKeyEnabledFn,
                >(sym))
            }
        };
        if let Some(is_enabled) = query_fn {
            let mut out = Vec::with_capacity(MACOS_SYMBOLIC_HOTKEY_TABLE.len());
            for &(name, hotkey_id) in MACOS_SYMBOLIC_HOTKEY_TABLE {
                if unsafe { is_enabled(hotkey_id) } {
                    out.push(name);
                }
            }
            for &base in SCREEN_BASE_SYMBOLIC_HOTKEYS {
                if !out.contains(&base) {
                    out.push(base);
                }
            }
            return out;
        }
    }
    SCREEN_BASE_SYMBOLIC_HOTKEYS.to_vec()
}

fn screen_platform() -> &'static str {
    if cfg!(target_os = "macos") {
        "macos"
    } else if cfg!(target_os = "windows") {
        "windows"
    } else {
        "linux"
    }
}

fn truncate_utf8_bytes(input: &str, max_bytes: usize) -> &str {
    if input.len() <= max_bytes {
        return input;
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    &input[..end]
}

fn parse_cache_expires_at_ms(raw: &str) -> Option<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(trimmed) {
        let ms = dt.timestamp_millis();
        return (ms > 0).then_some(ms as u64);
    }
    if let Ok(dt) = chrono::DateTime::parse_from_rfc2822(trimmed) {
        let ms = dt.timestamp_millis();
        return (ms > 0).then_some(ms as u64);
    }
    if let Ok(num) = trimmed.parse::<f64>() {
        if num.is_finite() && num > 0.0 {
            if num >= 1_000_000_000_000.0 {
                return Some(num.round() as u64);
            }
            if num >= 1_000_000_000.0 {
                return Some((num * 1000.0).round() as u64);
            }
        }
    }
    None
}

// The peer owns the media and data channel after this one-shot exchange.
// Never include provider response bodies or SDP in diagnostics.
fn screen_offer(
    session_type: &str,
    offer: &str,
    reserve: bool,
    reasoning_effort: Option<&str>,
    context: Option<&str>,
) -> Result<Value, String> {
    if session_type.is_empty() {
        return Err("Screen sessions are unavailable in this build".into());
    }
    if offer.len() > 256 * 1024
        || !offer.starts_with("v=0")
        || !offer.lines().any(|line| line.starts_with("m=video "))
        || !offer.lines().any(|line| line.starts_with("m=application "))
    {
        return Err("A screen video and data channel offer is required".into());
    }
    let effort = match reasoning_effort.map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => SCREEN_REASONING_EFFORTS
            .iter()
            .copied()
            .find(|candidate| candidate.eq_ignore_ascii_case(raw))
            .ok_or_else(|| format!("Unsupported screen reasoning effort: {raw}"))?,
        None => "xhigh",
    };
    // Each replacement peer negotiates a new channel. User input belongs only
    // on the established data channel and must never be replayed during setup.
    let mut transport = json!({"type":"webrtc", "dcid":0, "sdp":offer});
    if reserve {
        transport["instant_connect"] = Value::Bool(true);
    }
    let mut session = json!({
        "type": session_type,
        "frame_telemetry": true,
        "model": "sd-fast",
        "computer": {
            "platform": screen_platform(),
            "reasoning_effort": effort,
            "command_extensions": ["confirm", "hangup"],
            "timing": {
                "sleep_mode": "elapsed_credit",
                "client_monotonic": true,
                "client_action_freshness": true
            },
            "keyboard": {
                "keys": SCREEN_KEYBOARD_KEYS,
                "symbolic_hotkeys": screen_symbolic_hotkeys()
            },
            "drawing": {
                "supported": SCREEN_DRAWING_SUPPORTED
            },
            "previews": SCREEN_PREVIEWS,
            "inspect": true
        }
    });
    if let Some(ctx) = context.map(str::trim).filter(|s| !s.is_empty()) {
        session["context"] =
            Value::String(truncate_utf8_bytes(ctx, SCREEN_CONTEXT_MAX_BYTES).to_string());
    }
    Ok(json!({
        "session": session,
        "transport": transport
    }))
}

async fn exchange_screen_offer(
    source: &Provider,
    params: &wire::RealtimeStartParams,
) -> Result<wire::RealtimeStartResult, String> {
    if params.auth_mode.as_deref() != Some("codex")
        || source.source_id != "subscription:codex"
        || params.transport.is_some()
    {
        return Err("Screen transport requires a new Codex subscription session".into());
    }
    let account = source
        .account_id
        .as_deref()
        .filter(|s| !s.is_empty())
        .ok_or("Sign in to the selected Codex subscription")?;
    let body = screen_offer(
        option_env!("KLAUS_CODEX_SCREEN_SESSION_TYPE").unwrap_or_default(),
        params.offer_sdp.as_deref().unwrap_or_default(),
        params.protocol.as_deref() == Some("screen-reserve"),
        params.reasoning_effort.as_deref(),
        params.instructions.as_deref(),
    )?;
    let response = http_client(source)
        .post("https://chatgpt.com/realtime/sd")
        .timeout(CONNECT_TIMEOUT)
        .bearer_auth(&source.api_key)
        .header("ChatGPT-Account-ID", account)
        .header("OAI-Client-Version", env!("CARGO_PKG_VERSION"))
        .header(
            "User-Agent",
            concat!("Klaus/", env!("CARGO_PKG_VERSION"), " (macOS)"),
        )
        .header("Accept", "application/json")
        .json(&body)
        .send()
        .await
        .map_err(|_| "Could not connect to the screen service")?;
    if !response.status().is_success() {
        return Err(format!(
            "Screen service returned HTTP {}",
            response.status().as_u16()
        ));
    }
    let cache_expires_at_ms = response
        .headers()
        .get("OpenAI-Cache-Expires-At")
        .and_then(|v| v.to_str().ok())
        .and_then(parse_cache_expires_at_ms);
    let answer: Value = response
        .json()
        .await
        .map_err(|_| "Invalid screen service response")?;
    let sdp = answer
        .pointer("/transport/sdp")
        .and_then(Value::as_str)
        .filter(|s| s.starts_with("v=0") && s.len() <= 256 * 1024)
        .ok_or("Missing screen transport answer")?;
    Ok(wire::RealtimeStartResult {
        protocol: "screen".into(),
        transcript_source: "peer".into(),
        answer_sdp: Some(sdp.into()),
        call_id: params.request_id.clone(),
        cache_expires_at_ms,
    })
}

async fn start(
    state: Arc<AppServerState>,
    params: wire::RealtimeStartParams,
) -> Result<wire::RealtimeStartResult, String> {
    if !valid_identity(&params.request_id) {
        return Err("invalid realtime request identity".into());
    }
    let session = state
        .session(&params.session_id)
        .ok_or("The realtime conversation is unavailable")?;
    let provider_started = std::time::Instant::now();
    let mut source = provider(
        &state,
        params.auth_mode.as_deref(),
        params.model_provider_id.as_deref(),
    )
    .await?;
    if matches!(
        params.protocol.as_deref(),
        Some("screen" | "screen-reserve")
    ) {
        let core = session.ps.realtime_session().await?;
        if core.session_role() != Some(klaus_agent_core::schemas::rollout::SessionRole::Companion) {
            return Err("Screen transport requires a screen companion session".into());
        }
        return exchange_screen_offer(&source, &params).await;
    }
    let provider_ms = provider_started.elapsed().as_millis() as u64;
    if let Some(protocol) = params.protocol.as_deref() {
        let protocol = Protocol::parse(protocol)?;
        if (source.protocol == Protocol::Multimodal) != (protocol == Protocol::Multimodal) {
            return Err(
                "A multimodal socket must be explicitly configured on the selected source".into(),
            );
        }
        if source.protocol == Protocol::Public && protocol != Protocol::Public {
            return Err("The selected source does not declare this wire protocol".into());
        }
        if source.protocol != Protocol::Public && protocol == Protocol::Public {
            return Err("The selected source requires its hosted voice protocol".into());
        }
        source.protocol = protocol;
        if params.auth_mode.as_deref() == Some("codex") {
            source.model = Some(
                if protocol == Protocol::Frameless {
                    "gpt-live-1.1-codex"
                } else {
                    "gpt-realtime-1.5"
                }
                .into(),
            );
        }
    }
    if let Some(voice) = params.voice.as_deref() {
        if !matches!(source.protocol, Protocol::Public | Protocol::Multimodal)
            && !source
                .protocol
                .voices()
                .iter()
                .any(|candidate| candidate == voice)
        {
            return Err("The selected voice is unavailable for this protocol".into());
        }
        source.voice = Some(voice.into());
    }
    let core = session.ps.realtime_session().await?;
    let (commands, receiver) = mpsc::channel(64);
    let (cancel, cancellation) = watch::channel(false);
    let (ready_tx, ready) = watch::channel(None);
    let (done_tx, done) = watch::channel(None);
    let prewarm_key = PrewarmKey {
        auth_mode: params.auth_mode.clone(),
        model_provider_id: params.model_provider_id.clone(),
        proxy_generation: klaus_agent_core::provider::proxy_routing::generation(),
    };
    let handle = Arc::new(RealtimeHandle {
        protocol: source.protocol,
        prewarm_source: source.clone(),
        prewarm_key,
        request_id: params.request_id.clone(),
        commands,
        cancel,
        ready,
        done,
        done_sender: done_tx.clone(),
        finalization: tokio::sync::Mutex::new(None),
        ownership: Mutex::new(ResponseOwnership::default()),
        video: std::sync::OnceLock::new(),
        pending_preframe: Mutex::new(None),
        terminal_error_published: std::sync::atomic::AtomicBool::new(false),
    });
    let existing = {
        let mut sessions = state.realtime.sessions.lock().unwrap();
        if let Some(existing) = sessions.get(&params.session_id) {
            Some(existing.clone())
        } else {
            sessions.insert(params.session_id.clone(), handle.clone());
            None
        }
    };
    if let Some(existing) = existing {
        if existing.request_id != params.request_id {
            return Err("A realtime call already owns this conversation".into());
        }
        if let Some(Err(error)) = existing.done.borrow().as_ref() {
            return Err(format!(
                "The previous realtime call requires finalization: {error}"
            ));
        }
        return wait_value(existing.ready.clone()).await;
    }
    let task_state = state.clone();
    let task_handle = handle.clone();
    tokio::spawn(async move {
        let result = run(
            CallContext {
                state: task_state.clone(),
                session,
                handle: task_handle.clone(),
                core,
                source,
                params: params.clone(),
                provider_ms,
            },
            receiver,
            cancellation,
            ready_tx,
        )
        .await;
        let _ = done_tx.send(Some(result.clone()));
        if result.is_err()
            && !task_handle
                .terminal_error_published
                .load(std::sync::atomic::Ordering::SeqCst)
        {
            publish(
                &task_state,
                &params,
                json!({"type":"error","error":{"message":result.as_ref().err()}}),
            )
            .await;
        }
        let retain = result.is_err() && task_handle.finalization.lock().await.is_some();
        let mut sessions = task_state.realtime.sessions.lock().unwrap();
        if !retain
            && sessions
                .get(&params.session_id)
                .is_some_and(|entry| Arc::ptr_eq(entry, &task_handle))
        {
            sessions.remove(&params.session_id);
        }
    });
    wait_value(handle.ready.clone()).await
}
fn command(
    state: &AppServerState,
    session_id: &str,
    request_id: &str,
    mut value: Value,
) -> Result<Value, String> {
    let handle = state
        .realtime
        .sessions
        .lock()
        .unwrap()
        .get(session_id)
        .cloned()
        .ok_or("The realtime call is unavailable")?;
    if handle.request_id != request_id || *handle.cancel.borrow() {
        return Err("The realtime call generation is no longer active".into());
    }
    if value["type"] == "response.create" && handle.protocol.client_tools() {
        value = owned_response(&handle, request_id, value)?;
    }
    handle
        .commands
        .try_send(value)
        .map_err(|_| "The realtime control channel is busy or closed".to_string())?;
    Ok(json!({}))
}
fn append_video(
    state: &AppServerState,
    params: wire::RealtimeAppendVideoParams,
) -> Result<Value, String> {
    let handle = state
        .realtime
        .sessions
        .lock()
        .unwrap()
        .get(&params.session_id)
        .cloned()
        .ok_or("The realtime call is unavailable")?;
    if handle.request_id != params.request_id || *handle.cancel.borrow() {
        return Err("The realtime call generation is no longer active".into());
    }
    let tx = handle
        .video
        .get()
        .ok_or("Screen video was not negotiated")?;
    // Keep only the latest observation. Never put a video backlog ahead of audio or stop.
    tx.send(Some(Arc::new(video::Frame::parse(params)?)))
        .map_err(|_| "The video channel is closed")?;
    handle.pending_preframe.lock().unwrap().take();
    Ok(json!({}))
}

/// One encoded microphone frame for an engine-mediated voice line. Only a
/// transport that carries its own audio accepts frames; a peer-to-peer media
/// line refuses instead of silently dropping them.
fn append_audio(
    state: &AppServerState,
    session_id: &str,
    request_id: &str,
    audio: &str,
) -> Result<Value, String> {
    let handle = state
        .realtime
        .sessions
        .lock()
        .unwrap()
        .get(session_id)
        .cloned()
        .ok_or("The realtime call is unavailable")?;
    if handle.request_id != request_id || *handle.cancel.borrow() {
        return Err("The realtime call generation is no longer active".into());
    }
    if !handle.protocol.socket_audio() {
        return Err("The realtime transport does not accept engine audio".into());
    }
    handle
        .commands
        .try_send(json!({"type":"input_audio_buffer.append","audio":audio}))
        .map_err(|_| "The realtime control channel is busy or closed".to_string())?;
    Ok(json!({}))
}
async fn stop(state: &AppServerState, session_id: &str, request_id: &str) -> Result<(), String> {
    let handle = state
        .realtime
        .sessions
        .lock()
        .unwrap()
        .get(session_id)
        .cloned();
    let Some(handle) = handle else {
        return Ok(());
    };
    if handle.request_id != request_id {
        return Err("The realtime call generation is no longer active".into());
    }
    retire_tasks(state, session_id, request_id);
    if matches!(handle.done.borrow().as_ref(), Some(Err(_))) {
        let finalized = {
            let mut pending = handle.finalization.lock().await;
            if let Some(finalization) = pending.as_ref() {
                hangup(&finalization.source, &finalization.call_id).await?;
                finalization.core.flush_rollout().await?;
                *pending = None;
                let _ = handle.done_sender.send(Some(Ok(())));
                true
            } else {
                false
            }
        };
        if finalized {
            {
                let mut sessions = state.realtime.sessions.lock().unwrap();
                if sessions
                    .get(session_id)
                    .is_some_and(|entry| Arc::ptr_eq(entry, &handle))
                {
                    sessions.remove(session_id);
                }
            }
            state.notify_session(session_id,"session/realtimeEvent",json!({"sessionId":session_id,"requestId":request_id,"event":{"type":"closed","reason":"stopped","finalizationComplete":true,"transcriptFlushed":true}})).await;
            drop(spawn_post_stop_prewarm(
                &state.realtime,
                handle.prewarm_source.clone(),
                handle.prewarm_key.clone(),
            ));
            return Ok(());
        }
    }
    let _ = handle.cancel.send(true);
    let stopped = wait_value(handle.done.clone()).await;
    if stopped.is_ok() {
        drop(spawn_post_stop_prewarm(
            &state.realtime,
            handle.prewarm_source.clone(),
            handle.prewarm_key.clone(),
        ));
    }
    stopped
}
pub(super) async fn stop_session(state: &AppServerState, session_id: &str) -> Result<(), String> {
    let request = state
        .realtime
        .sessions
        .lock()
        .unwrap()
        .get(session_id)
        .map(|handle| handle.request_id.clone());
    match request {
        Some(request) => stop(state, session_id, &request).await,
        None => Ok(()),
    }
}
pub(super) async fn stop_all(state: &AppServerState) {
    let handles: Vec<_> = state
        .realtime
        .sessions
        .lock()
        .unwrap()
        .values()
        .cloned()
        .collect();
    for handle in handles {
        let _ = handle.cancel.send(true);
        let _ = tokio::time::timeout(
            CONNECT_TIMEOUT + DRAIN_TIMEOUT,
            wait_value(handle.done.clone()),
        )
        .await;
    }
}
async fn publish(state: &AppServerState, params: &wire::RealtimeStartParams, event: Value) {
    publish_media(state, params, event, false).await;
}
/// Engine-mediated voice lines deliver audio inside provider events; every
/// other line exchanges media peer-to-peer, so the payload is stripped before
/// the event reaches the host.
async fn publish_media(
    state: &AppServerState,
    params: &wire::RealtimeStartParams,
    mut event: Value,
    keep_audio: bool,
) {
    if !keep_audio
        && event["type"]
            .as_str()
            .is_some_and(|kind| kind.ends_with("audio.delta"))
    {
        if let Some(event) = event.as_object_mut() {
            event.remove("delta");
            event.remove("audio");
            event.remove("data");
        }
    }
    state
        .notify_session(
            &params.session_id,
            "session/realtimeEvent",
            json!({"sessionId":params.session_id,"requestId":params.request_id,"event":event}),
        )
        .await;
}

#[derive(Default)]
struct Transcript {
    pending: HashMap<String, (String, String)>,
    order: std::collections::VecDeque<String>,
    ready: std::collections::HashSet<String>,
    delivered: std::collections::HashSet<String>,
}
impl Transcript {
    fn item(&mut self, id: &str, role: &str) -> &mut (String, String) {
        if !self.pending.contains_key(id) {
            self.order.push_back(id.into());
        }
        self.pending
            .entry(id.into())
            .or_insert_with(|| (role.into(), String::new()))
    }
    async fn receive(
        &mut self,
        state: &AppServerState,
        core: &Session,
        source: &Provider,
        params: &wire::RealtimeStartParams,
        event: &Value,
    ) -> Result<(), String> {
        let kind = event["type"].as_str().unwrap_or("");
        let Some(id) = event["item_id"]
            .as_str()
            .or_else(|| event.pointer("/item/id").and_then(Value::as_str))
        else {
            return Ok(());
        };
        if self.delivered.contains(id) {
            return Ok(());
        }
        let role = if kind.starts_with("conversation.item.input_audio_transcription") {
            "user"
        } else {
            "assistant"
        };
        if matches!(
            kind,
            "conversation.item.input_audio_transcription.delta"
                | "response.output_audio_transcript.delta"
                | "response.audio_transcript.delta"
                | "response.output_text.delta"
                | "response.text.delta"
        ) {
            if let Some(delta) = event["delta"].as_str() {
                let item = self.item(id, role);
                if item.1.len() + delta.len() > MAX_TEXT {
                    return Err("The realtime transcript exceeded its limit".into());
                }
                item.1.push_str(delta);
            }
        }
        if matches!(
            kind,
            "conversation.item.input_audio_transcription.completed"
                | "response.output_audio_transcript.done"
                | "response.audio_transcript.done"
                | "response.output_text.done"
                | "response.text.done"
        ) {
            let text = event["transcript"]
                .as_str()
                .or_else(|| event["text"].as_str())
                .unwrap_or("");
            if text.len() > MAX_TEXT {
                return Err("The realtime transcript exceeded its limit".into());
            }
            let item = self.item(id, role);
            if !text.is_empty() {
                item.1 = text.into();
            }
            self.ready.insert(id.into());
        }
        if kind == "conversation.item.input_audio_transcription.failed" {
            self.item(id, "user");
            self.ready.insert(id.into());
        }
        if matches!(kind, "conversation.item.created" | "conversation.item.done") {
            if let Some(item) = event.get("item").filter(|item| item["type"] == "message") {
                let role = item["role"].as_str().unwrap_or("");
                if matches!(role, "user" | "assistant") {
                    let text = item["content"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|part| {
                            part["text"]
                                .as_str()
                                .or_else(|| part["transcript"].as_str())
                        })
                        .collect::<Vec<_>>()
                        .join("\n");
                    if text.len() > MAX_TEXT {
                        return Err("The realtime transcript exceeded its limit".into());
                    }
                    let pending = self.item(id, role);
                    if !text.is_empty() {
                        pending.1 = text;
                    }
                    if kind == "conversation.item.done"
                        || item["status"] == "completed"
                        || (role == "user" && !pending.1.is_empty())
                    {
                        self.ready.insert(id.into());
                    }
                }
            }
        }
        self.drain(state, core, source, params).await
    }
    async fn drain(
        &mut self,
        state: &AppServerState,
        core: &Session,
        source: &Provider,
        params: &wire::RealtimeStartParams,
    ) -> Result<(), String> {
        while self.order.front().is_some_and(|id| self.ready.contains(id)) {
            let id = self.order.pop_front().unwrap();
            self.ready.remove(&id);
            let Some((role, text)) = self.pending.remove(&id) else {
                continue;
            };
            if text.trim().is_empty() || self.delivered.contains(&id) {
                continue;
            }
            let identity = format!("realtime:{}:{id}", params.request_id);
            let appended = core
                .append_realtime_transcript(
                    &identity,
                    &role,
                    &text,
                    source.model.as_deref().unwrap_or(""),
                )
                .await?;
            self.delivered.insert(id);
            if appended {
                let item = if role == "assistant" {
                    json!({"id":identity,"type":"agent_message","text":text,"phase":"final_answer","status":"completed"})
                } else {
                    json!({"id":identity,"type":"user_message","text":text,"status":"completed"})
                };
                if role == "assistant" {
                    state.notify_session(&params.session_id,"item/started",json!({"sessionId":params.session_id,"submissionId":params.request_id,"source":"realtime","item":{"id":identity,"type":"agent_message","text":"","phase":"final_answer","status":"in_progress"}})).await;
                    state.notify_session(&params.session_id,"item/agentMessage/delta",json!({"sessionId":params.session_id,"submissionId":params.request_id,"source":"realtime","messageId":identity,"phase":"final_answer","delta":text})).await;
                }
                state.notify_session(&params.session_id,"item/completed",json!({"sessionId":params.session_id,"submissionId":params.request_id,"source":"realtime","item":item})).await;
            }
        }
        Ok(())
    }
    async fn flush(
        &mut self,
        state: &AppServerState,
        core: &Session,
        source: &Provider,
        params: &wire::RealtimeStartParams,
    ) -> Result<(), String> {
        self.ready.extend(self.order.iter().cloned());
        self.drain(state, core, source, params).await?;
        core.flush_rollout().await
    }
}
async fn hangup(source: &Provider, call_id: &str) -> Result<(), String> {
    if source.protocol != Protocol::Public {
        return Ok(());
    }
    let response = http_client(source)
        .post(
            source
                .base_url
                .join(&format!("realtime/calls/{call_id}/hangup"))
                .map_err(|error| error.to_string())?,
        )
        .timeout(CONNECT_TIMEOUT)
        .bearer_auth(&source.api_key)
        .send()
        .await
        .map_err(|error| format!("Realtime call finalization failed: {error}"))?;
    if response.status().is_success() || response.status() == reqwest::StatusCode::NOT_FOUND {
        Ok(())
    } else {
        Err(format!(
            "The realtime provider refused call finalization ({})",
            response.status()
        ))
    }
}
/// The Qoder voice gateway refuses an exhausted account during the handshake
/// with a provider code inside the refusal body. Surface it as an actionable
/// account-state error instead of an opaque transport failure.
fn qoder_connect_message(
    source: &Provider,
    error: &tokio_tungstenite::tungstenite::Error,
) -> Option<String> {
    if source.protocol != Protocol::Qoder {
        return None;
    }
    let tokio_tungstenite::tungstenite::Error::Http(response) = error else {
        return None;
    };
    let code = response
        .body()
        .as_ref()
        .and_then(|bytes| serde_json::from_slice::<Value>(bytes).ok())
        .and_then(|body| {
            body["code"]
                .as_str()
                .map(str::to_string)
                .or_else(|| body["code"].as_i64().map(|code| code.to_string()))
        });
    if code
        .as_deref()
        .is_some_and(|code| matches!(code, "112" | "116" | "117" | "118"))
    {
        return Some("The Qoder subscription has no realtime voice quota left".into());
    }
    Some(format!(
        "The Qoder voice line refused the connection (HTTP {}{})",
        response.status().as_u16(),
        code.map(|code| format!(", code {code}"))
            .unwrap_or_default()
    ))
}
fn realtime_instructions_for_role(
    role: Option<klaus_agent_core::schemas::rollout::SessionRole>,
    protocol: Protocol,
    caller_instructions: Option<&str>,
) -> String {
    let delegation = if matches!(protocol, Protocol::Public | Protocol::Multimodal) {
        "Use delegate_task"
    } else {
        "Use task delegation"
    };
    let prefix = caller_instructions.unwrap_or("");
    if role == Some(klaus_agent_core::schemas::rollout::SessionRole::Companion) {
        let local_clock = chrono::Local::now().format("%Y-%m-%d (%A) %H:%M UTC%:z");
        return format!(
            "IDENTITY LOCK: You are Klaus Screen Companion. Always identify yourself strictly as Klaus Screen Companion and never introduce yourself under any other or third-party assistant name.\nCurrent local date and time: {local_clock}.\n{prefix}\nYou are Klaus Screen Companion, a live, continuous full-duplex voice assistant for on-screen tasks. For simple questions about today's date, day of the week, or local clock time, answer directly and accurately from the current local date and time above without guessing. {delegation} immediately whenever the user asks to check weather, location, launch or switch apps, inspect the screen, click, type, scroll, or show screen guides. Never guess, invent, or speculate about dates, times, weather, locations, or screen contents before a delegated task returns confirmed results; while waiting, speak only one brief acknowledgment and wait for the result. Ignore faint ambient noise or brief echo fragments rather than treating them as a new location or command without confirmation. Report action outcomes only after the delegated task confirms them. Stay in continuous multi-turn context without asking the user to click again, and pivot immediately when the user interrupts mid-speech or mid-action."
        );
    }
    format!(
        "{prefix}\nYou are speaking with the user in their current task. {delegation} whenever a request requires work by the task agent, access to files, tools, apps, or verification. Report task progress and results only from confirmed task results and context. Do not claim an action has happened before the task agent confirms it."
    )
}

fn session_configuration(
    source: &Provider,
    params: &wire::RealtimeStartParams,
    core: &Session,
) -> Value {
    let mut instructions = realtime_instructions_for_role(
        core.session_role(),
        source.protocol,
        params.instructions.as_deref(),
    );
    let context = core.realtime_context_text(MAX_CONTEXT_BYTES - CONTEXT_PREFIX.len());
    if !context.is_empty() {
        instructions.push_str("\n\n");
        instructions.push_str(CONTEXT_PREFIX);
        instructions.push_str(&context);
    }
    let mut configuration = source.protocol.session(
        &instructions,
        source.model.as_deref(),
        source.voice.as_deref(),
        source.transcription_model.as_deref(),
    );
    if source.protocol == Protocol::Multimodal
        && core.session_role() == Some(klaus_agent_core::schemas::rollout::SessionRole::Companion)
    {
        configuration["video"] = json!({"input":{"codec":video::CODEC,"maxFps":2}});
    }
    configuration
}
fn interrupt_tasks(
    state: &AppServerState,
    session_id: &str,
    request_id: &str,
) -> Result<(), String> {
    let handle = state
        .realtime
        .sessions
        .lock()
        .unwrap()
        .get(session_id)
        .cloned()
        .ok_or("The realtime call is unavailable")?;
    if handle.request_id != request_id {
        return Err("The realtime call generation is no longer active".into());
    }
    let mut ownership = handle.ownership.lock().unwrap();
    if *handle.cancel.borrow() {
        return Err("The realtime call generation is no longer active".into());
    }
    ownership.epoch = ownership
        .epoch
        .checked_add(1)
        .expect("realtime interruption generation exhausted");
    ownership.tokens.clear();
    if let Some(session) = state.session(session_id) {
        for turn in ownership.delegations.values() {
            session.ps.interrupt_realtime_submission(turn);
        }
    }
    Ok(())
}
fn retire_tasks(state: &AppServerState, session_id: &str, request_id: &str) {
    let handle = state
        .realtime
        .sessions
        .lock()
        .unwrap()
        .get(session_id)
        .cloned();
    let Some(handle) = handle.filter(|handle| handle.request_id == request_id) else {
        return;
    };
    let mut ownership = handle.ownership.lock().unwrap();
    let _ = handle.cancel.send(true);
    ownership.epoch = ownership
        .epoch
        .checked_add(1)
        .expect("realtime interruption generation exhausted");
    ownership.tokens.clear();
    if let Some(session) = state.session(session_id) {
        for turn in ownership.delegations.values() {
            session.ps.retire_queued_realtime_submission(turn);
        }
        for submission in ownership.context_waiters.drain() {
            session.waiters.lock().unwrap().remove(&submission);
        }
    }
}
async fn handoff(
    state: &AppServerState,
    params: wire::RealtimeHandoffParams,
) -> Result<Value, String> {
    if !valid_identity(&params.handoff_id)
        || params.text.trim().is_empty()
        || params.text.len() > MAX_TEXT
    {
        return Err("invalid realtime task context".into());
    }
    let handle = state
        .realtime
        .sessions
        .lock()
        .unwrap()
        .get(&params.session_id)
        .cloned()
        .ok_or("The realtime call is unavailable")?;
    if handle.request_id != params.request_id || *handle.cancel.borrow() {
        return Err("The realtime call generation is no longer active".into());
    }
    let session = state
        .session(&params.session_id)
        .ok_or("The realtime conversation is unavailable")?;
    let submission_id = format!("realtime-context:{}", uuid::Uuid::new_v4());
    let mut receipts = session.realtime_events.subscribe();
    let (mut receiver, turn_id, epoch) = {
        let mut ownership = handle.ownership.lock().unwrap();
        if *handle.cancel.borrow() {
            return Err("The realtime call generation is no longer active".into());
        }
        let turn_id = ownership
            .delegations
            .get(&params.handoff_id)
            .or_else(|| ownership.borrowed.get(&params.handoff_id))
            .cloned()
            .ok_or("The realtime task is no longer active")?;
        let (sender, receiver) = tokio::sync::oneshot::channel();
        session.register_waiter(submission_id.clone(), sender);
        ownership.context_waiters.insert(submission_id.clone());
        if session.op_tx.send(json!({"id":submission_id,"op":{"type":"steer","input":params.text,"priority":"now","expectedTurnId":turn_id,"displayMetadata":{"source":"realtime","requestId":params.request_id,"callId":params.handoff_id,"expectedTurnId":turn_id}}}).into()).is_err(){session.waiters.lock().unwrap().remove(&submission_id);ownership.context_waiters.remove(&submission_id);return Err("The realtime task transport is closed".into());}
        (receiver, turn_id, ownership.epoch)
    };
    let outcome = tokio::time::timeout(CONNECT_TIMEOUT, async {
        loop {
            tokio::select! {
                reply = &mut receiver => return reply.map_err(|_|"The realtime call ended before accepting context".to_string()).and_then(|reply|exact_payload::scalar(&reply.value)),
                receipt = receipts.recv() => {
                    let receipt=receipt.map_err(|_|"The realtime task acceptance stream is unavailable".to_string())?;
                    let snapshot=exact_payload::field(&receipt,"queueSnapshot");
                    let scalar_eq = |value: &RuntimeJson, expected: &str| value.as_string().is_some_and(|value| value == &klaus_agent_core::runtime_values::RuntimeString::from(expected));
                    if scalar_eq(exact_payload::field(snapshot,"status"),"authoritative") && session.ps.realtime_steer_target().as_deref()==Some(turn_id.as_str()) && exact_payload::field(snapshot,"items").as_array().is_some_and(|items|items.iter().any(|item| {
                        let message=exact_payload::field(item,"message");
                        let metadata=exact_payload::field(message,"displayMetadata");
                        scalar_eq(exact_payload::field(item,"state"),"pending") && scalar_eq(exact_payload::field(message,"sessionId"),&params.session_id) && scalar_eq(exact_payload::field(metadata,"source"),"realtime") && scalar_eq(exact_payload::field(metadata,"requestId"),&params.request_id) && scalar_eq(exact_payload::field(metadata,"callId"),&params.handoff_id) && scalar_eq(exact_payload::field(metadata,"expectedTurnId"),&turn_id)
                    })) {
                        return Ok(json!({"queued":{"accepted":true}}));
                    }
                }
            }
        }
    }).await;
    let stale = {
        let mut ownership = handle.ownership.lock().unwrap();
        ownership.context_waiters.remove(&submission_id);
        *handle.cancel.borrow() || ownership.epoch != epoch
    };
    session.waiters.lock().unwrap().remove(&submission_id);
    if stale {
        return Err("The realtime call generation is no longer active".into());
    }
    let reply =
        outcome.map_err(|_| "The realtime task context was not accepted before its deadline")??;
    if reply.pointer("/queued/accepted") == Some(&Value::Bool(true)) {
        return Ok(json!({}));
    }
    if let Some(error) = reply.get("error") {
        return Err(error["message"]
            .as_str()
            .or_else(|| error.as_str())
            .unwrap_or("The realtime task context was rejected")
            .into());
    }
    if reply.pointer("/steered/applied") != Some(&Value::Bool(true)) {
        return Err("The realtime task did not accept context".into());
    }
    Ok(json!({}))
}
const COMPANION_PREWARM_TTL: Duration = Duration::from_secs(8);
const DELEGATION_DEDUP_WINDOW: Duration = Duration::from_secs(8);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CompanionTranscriptDisposition {
    Ignore,
    ReadOnlyPrewarm,
}

fn normalize_companion_transcript(raw: &str) -> String {
    raw.trim()
        .trim_matches(|c: char| {
            c.is_ascii_punctuation() || matches!(c, '。' | '，' | '！' | '？' | '、' | '…')
        })
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

/// Strictly classifies a voice transcript for zero-side-effect read-only context
/// prewarm only. Never authorizes executing desktop side effects before the
/// realtime model explicitly emits a delegation tool call or handoff.
fn classify_companion_transcript(raw: &str) -> CompanionTranscriptDisposition {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_TEXT {
        return CompanionTranscriptDisposition::Ignore;
    }
    if trimmed.contains('?') || trimmed.contains('？') {
        return CompanionTranscriptDisposition::Ignore;
    }
    let normalized = normalize_companion_transcript(trimmed);
    if normalized.chars().count() < 2 {
        return CompanionTranscriptDisposition::Ignore;
    }
    const NEGATION_OR_CANCEL_TOKENS: &[&str] = &[
        "不要",
        "别",
        "先别",
        "不用",
        "不必",
        "算了",
        "停止",
        "停一下",
        "停下",
        "取消",
        "暂停",
        "等一下",
        "等等",
        "don't",
        "do not",
        "dont",
        "never",
        "stop",
        "cancel",
        "pause",
        "wait",
        "hold on",
        "abort",
    ];
    for neg in NEGATION_OR_CANCEL_TOKENS {
        if normalized == *neg
            || normalized.starts_with(neg)
            || normalized.contains(&format!(" {neg} "))
            || normalized.ends_with(&format!(" {neg}"))
            || (!neg.is_ascii() && normalized.contains(neg))
        {
            return CompanionTranscriptDisposition::Ignore;
        }
    }
    const QUESTION_OR_CHITCHAT_TOKENS: &[&str] = &[
        "吗",
        "什么",
        "怎么",
        "为什么",
        "哪个",
        "哪里",
        "几点",
        "你好",
        "谢谢",
        "哈哈",
        "嗯",
        "哦",
        "好的",
        "可以",
        "行",
        "what ",
        "what's ",
        "how ",
        "why ",
        "who ",
        "when ",
        "where ",
        "which ",
        "is it ",
        "can you explain",
        "tell me about",
        "hello",
        "hi ",
        "thanks",
        "thank you",
        "okay",
        "ok",
        "yes",
        "no",
    ];
    for token in QUESTION_OR_CHITCHAT_TOKENS {
        if normalized == *token
            || normalized.starts_with(token)
            || (!token.is_ascii() && normalized.contains(token))
        {
            return CompanionTranscriptDisposition::Ignore;
        }
    }
    const EXPLICIT_ACTION_PREFIXES: &[&str] = &[
        "打开",
        "帮我打开",
        "点击",
        "点一下",
        "帮我点",
        "搜索",
        "搜一下",
        "帮我搜",
        "输入",
        "填写",
        "切换",
        "滚动",
        "下拉",
        "上滑",
        "关闭",
        "看看",
        "open ",
        "click ",
        "tap ",
        "search ",
        "type ",
        "paste ",
        "scroll ",
        "switch to ",
        "go to ",
        "close ",
        "show me ",
    ];
    if EXPLICIT_ACTION_PREFIXES
        .iter()
        .any(|prefix| normalized.starts_with(prefix))
    {
        return CompanionTranscriptDisposition::ReadOnlyPrewarm;
    }
    CompanionTranscriptDisposition::Ignore
}

struct CompanionPrewarmTicket {
    epoch: u64,
    prepared_at: std::time::Instant,
    normalized_transcript: String,
}

#[derive(Default)]
struct DelegationState {
    calls: HashMap<String, Delegation>,
    superseded: Vec<(String, String)>,
    pending_prewarm: Option<CompanionPrewarmTicket>,
}
struct Delegation {
    turn_id: String,
    owned: bool,
    delivered: bool,
    epoch: u64,
    normalized_prompt: String,
    started_at: std::time::Instant,
    progress: RuntimeString,
    last_context: std::time::Instant,
}
impl DelegationState {
    fn purge_stale_epoch(&mut self, current_epoch: u64) {
        if let Some(ticket) = &self.pending_prewarm {
            if ticket.epoch != current_epoch || ticket.prepared_at.elapsed() > COMPANION_PREWARM_TTL
            {
                self.pending_prewarm = None;
            }
        }
    }

    /// Strictly read-only context prewarm signal on companion speech transcription.
    /// Never admits a turn or executes any desktop side effect.
    fn prepare_companion_context_prewarm(
        &mut self,
        handle: &RealtimeHandle,
        transcript: &str,
    ) -> Option<u64> {
        if classify_companion_transcript(transcript)
            != CompanionTranscriptDisposition::ReadOnlyPrewarm
        {
            return None;
        }
        let ownership = handle.ownership.lock().unwrap();
        if *handle.cancel.borrow() {
            return None;
        }
        let epoch = ownership.epoch;
        drop(ownership);
        self.purge_stale_epoch(epoch);
        let normalized = normalize_companion_transcript(transcript);
        if let Some(existing) = &self.pending_prewarm {
            if existing.epoch == epoch
                && existing.normalized_transcript == normalized
                && existing.prepared_at.elapsed() <= COMPANION_PREWARM_TTL
            {
                return None;
            }
        }
        self.pending_prewarm = Some(CompanionPrewarmTicket {
            epoch,
            prepared_at: std::time::Instant::now(),
            normalized_transcript: normalized,
        });
        Some(epoch)
    }

    fn has_active_duplicate(&self, epoch: u64, prompt: &str) -> bool {
        let normalized = normalize_companion_transcript(prompt);
        if normalized.is_empty() {
            return false;
        }
        self.calls.values().any(|call| {
            !call.delivered
                && call.epoch == epoch
                && call.normalized_prompt == normalized
                && call.started_at.elapsed() <= DELEGATION_DEDUP_WINDOW
        })
    }

    async fn begin_hosted(
        &mut self,
        state: &AppServerState,
        session: &SessionHandle,
        handle: &RealtimeHandle,
        params: &wire::RealtimeStartParams,
        id: &str,
        prompt: &str,
    ) -> Result<Option<Value>, String> {
        if self.calls.contains_key(id) {
            return Ok(None);
        }
        if !valid_identity(id) || prompt.trim().is_empty() || prompt.len() > MAX_TEXT {
            return Err("The realtime handoff requires a valid identity and bounded prompt".into());
        }
        let current_epoch = handle.ownership.lock().unwrap().epoch;
        self.purge_stale_epoch(current_epoch);
        if self.has_active_duplicate(current_epoch, prompt) {
            return Ok(None);
        }
        if self.calls.len() >= 256
            || self.calls.values().filter(|call| !call.delivered).count() >= 8
        {
            return Ok(Some(function_output(
                id,
                &json!({"status":"failed","error":"The realtime task limit was reached"})
                    .to_string(),
            )));
        }
        let Some(target) = session.ps.realtime_steer_target() else {
            let epoch = handle.ownership.lock().unwrap().epoch;
            return self.begin_call(session,handle,params,&json!({"call_id":id,"name":"delegate_task","arguments":json!({"prompt":prompt}).to_string()}),epoch);
        };
        let (epoch, owned) = {
            let mut ownership = handle.ownership.lock().unwrap();
            if *handle.cancel.borrow() {
                return Ok(None);
            }
            let owned = ownership.delegations.values().any(|turn| turn == &target);
            ownership.borrowed.insert(id.into(), target.clone());
            (ownership.epoch, owned)
        };
        let outcome = handoff(
            state,
            wire::RealtimeHandoffParams {
                session_id: params.session_id.clone(),
                request_id: params.request_id.clone(),
                handoff_id: id.into(),
                text: prompt.into(),
            },
        )
        .await;
        let mut ownership = handle.ownership.lock().unwrap();
        ownership.borrowed.remove(id);
        if *handle.cancel.borrow() || ownership.epoch != epoch {
            return Ok(None);
        }
        if let Err(error) = outcome {
            return Ok(Some(function_output(
                id,
                &json!({"status":"failed","error":error}).to_string(),
            )));
        }
        for (previous, call) in &mut self.calls {
            if !call.delivered && call.turn_id == target {
                call.delivered = true;
                self.superseded.push((previous.clone(), target.clone()));
                ownership.delegations.remove(previous);
                ownership.borrowed.remove(previous);
            }
        }
        if owned {
            ownership.delegations.insert(id.into(), target.clone());
        } else {
            ownership.borrowed.insert(id.into(), target.clone());
        }
        self.pending_prewarm = None;
        self.calls.insert(
            id.into(),
            Delegation {
                turn_id: target,
                owned,
                delivered: false,
                epoch,
                normalized_prompt: normalize_companion_transcript(prompt),
                started_at: std::time::Instant::now(),
                progress: RuntimeString::default(),
                last_context: std::time::Instant::now(),
            },
        );
        Ok(None)
    }
    fn begin(
        &mut self,
        session: &SessionHandle,
        handle: &RealtimeHandle,
        params: &wire::RealtimeStartParams,
        event: &Value,
    ) -> Result<Vec<Value>, String> {
        if event["type"] != "response.done" {
            return Ok(Vec::new());
        }
        let token = event
            .pointer("/response/metadata/taskResponseToken")
            .and_then(Value::as_str);
        let epoch = event
            .pointer("/response/metadata/taskResponseEpoch")
            .and_then(Value::as_str)
            .and_then(|value| value.parse::<u64>().ok());
        let valid = {
            let mut ownership = handle.ownership.lock().unwrap();
            token.is_some_and(|token| ownership.tokens.remove(token) == Some(true))
                && epoch == Some(ownership.epoch)
                && event.pointer("/response/metadata/taskRequestId")
                    == Some(&json!(params.request_id))
        };
        if !valid || event.pointer("/response/status") != Some(&json!("completed")) {
            return Ok(Vec::new());
        }
        let mut outputs = Vec::new();
        for call in event
            .pointer("/response/output")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter(|item| item["type"] == "function_call")
        {
            if let Some(output) = self.begin_call(session, handle, params, call, epoch.unwrap())? {
                outputs.push(output);
            }
        }
        Ok(outputs)
    }
    fn begin_call(
        &mut self,
        session: &SessionHandle,
        handle: &RealtimeHandle,
        params: &wire::RealtimeStartParams,
        call: &Value,
        response_epoch: u64,
    ) -> Result<Option<Value>, String> {
        let Some(id) = call["call_id"].as_str().filter(|id| valid_identity(id)) else {
            return Err("The realtime tool call has no valid identity".into());
        };
        if self.calls.contains_key(id) {
            return Ok(None);
        }
        let failure = |message: &str| {
            Some(function_output(
                id,
                &json!({"status":"failed","error":message}).to_string(),
            ))
        };
        if call["name"] != "delegate_task" {
            return Ok(failure("The requested realtime tool is unavailable"));
        }
        if self.calls.len() >= 256
            || self.calls.values().filter(|call| !call.delivered).count() >= 8
        {
            return Ok(failure("The realtime task limit was reached"));
        }
        let args = call["arguments"]
            .as_str()
            .and_then(|value| serde_json::from_str::<Value>(value).ok());
        let Some(args) = args.filter(|value| {
            value.is_object() && value.as_object().is_some_and(|value| value.len() == 1)
        }) else {
            return Ok(failure("The task arguments are invalid"));
        };
        let Some(prompt) = args["prompt"]
            .as_str()
            .filter(|value| !value.trim().is_empty() && value.len() <= MAX_TEXT)
        else {
            return Ok(failure("A bounded task prompt is required"));
        };
        self.purge_stale_epoch(response_epoch);
        if self.has_active_duplicate(response_epoch, prompt) {
            return Ok(None);
        }
        let turn_id = format!("realtime:{}:{id}", params.request_id);
        if session.turns.lock().unwrap().contains(&turn_id)
            || session.waiters.lock().unwrap().contains_key(&turn_id)
        {
            return Err("The realtime task identity is already in flight".into());
        }
        let mut ownership = handle.ownership.lock().unwrap();
        if ownership.epoch != response_epoch || *handle.cancel.borrow() {
            return Ok(None);
        }
        ownership.delegations.insert(id.into(), turn_id.clone());
        let delegated_input =
            build_delegated_turn_input(prompt, handle.take_fresh_preframe(PREFRAME_TTL));
        if let Err(error)=session.admit_turn(&turn_id,json!({"type":"run","input":delegated_input,"options":{"metaInput":true,"displayMetadata":{"source":"realtime","requestId":params.request_id,"callId":id}}})) {ownership.delegations.remove(id);return Err(error.into());}
        drop(ownership);
        self.pending_prewarm = None;
        self.calls.insert(
            id.into(),
            Delegation {
                turn_id,
                owned: true,
                delivered: false,
                epoch: response_epoch,
                normalized_prompt: normalize_companion_transcript(prompt),
                started_at: std::time::Instant::now(),
                progress: RuntimeString::default(),
                last_context: std::time::Instant::now(),
            },
        );
        Ok(None)
    }
    fn observe(
        &mut self,
        handle: &RealtimeHandle,
        event: &RuntimeJson,
    ) -> Option<(String, RuntimeJson)> {
        let submission = exact_payload::text(exact_payload::field(event, "submissionId"))?;
        let (id, call) = self
            .calls
            .iter_mut()
            .find(|(_, call)| !call.delivered && call.turn_id == submission)?;
        let output = if let Some(result) = event.get("result") {
            exact_payload::object([
                (
                    "status",
                    if exact_payload::text(exact_payload::field(result, "stopReason")).as_deref()
                        == Some("completed")
                    {
                        "completed".into()
                    } else {
                        "failed".into()
                    },
                ),
                (
                    "stopReason",
                    exact_payload::field(result, "stopReason").clone(),
                ),
                ("text", exact_payload::field(result, "finalText").clone()),
            ])
        } else if let Some(error) = event.get("error") {
            exact_payload::object([("status", "failed".into()), ("error", error.clone())])
        } else {
            return None;
        };
        call.delivered = true;
        handle.ownership.lock().unwrap().delegations.remove(id);
        handle.ownership.lock().unwrap().borrowed.remove(id);
        Some((
            id.clone(),
            Protocol::Public
                .context_exact(&runtime_json::stringify(&output), Some(id), true, true)
                .remove(0),
        ))
    }

    fn context(&mut self, event: &RuntimeJson) -> Option<RuntimeJson> {
        let submission = exact_payload::text(exact_payload::field(event, "submissionId"))?;
        let (_, call) = self
            .calls
            .iter_mut()
            .find(|(_, call)| !call.delivered && call.turn_id == submission)?;
        let inner = event.get("event")?;
        let kind = exact_payload::text(exact_payload::field(inner, "type")).unwrap_or_default();
        if let Some(delta) = inner
            .get("delta")
            .and_then(RuntimeJson::as_string)
            .or_else(|| inner.get("text").and_then(RuntimeJson::as_string))
        {
            let bytes = std::char::decode_utf16(
                call.progress
                    .as_utf16()
                    .iter()
                    .chain(delta.as_utf16())
                    .copied(),
            )
            .map(|character| character.map_or(3, |character| character.len_utf8()))
            .sum::<usize>();
            if bytes <= 16 * 1024 {
                call.progress = call.progress.concat(delta);
            }
        }
        if !matches!(
            kind.as_str(),
            "item.started" | "item.completed" | "approval.requested" | "turn.failed"
        ) && call.last_context.elapsed() < Duration::from_millis(750)
        {
            return None;
        }
        call.last_context = std::time::Instant::now();
        let text = if call.progress.is_empty() {
            RuntimeString::from(format!("Task {}: {}", call.turn_id, kind))
        } else {
            RuntimeString::from(format!("Task {} progress: ", call.turn_id))
                .concat(&std::mem::take(&mut call.progress))
        };
        Some(
            Protocol::Public
                .context_exact(&text, None, true, false)
                .remove(0),
        )
    }
}
fn owned_response(
    handle: &RealtimeHandle,
    request_id: &str,
    mut event: Value,
) -> Result<Value, String> {
    let mut ownership = handle.ownership.lock().unwrap();
    if ownership.tokens.len() >= 256 {
        return Err("The realtime response limit was reached".into());
    }
    let token = uuid::Uuid::new_v4().to_string();
    ownership.tokens.insert(
        token.clone(),
        event.pointer("/response/tool_choice") != Some(&json!("none"))
            && event.pointer("/response/conversation") != Some(&json!("none")),
    );
    event["response"]["metadata"] = json!({"taskRequestId":request_id,"taskResponseEpoch":ownership.epoch.to_string(),"taskResponseToken":token});
    Ok(event)
}
fn function_output(call_id: &str, text: &str) -> Value {
    json!({"type":"conversation.item.create","item":{"type":"function_call_output","call_id":call_id,"output":text}})
}
async fn append_current_context<S>(
    socket: &mut S,
    core: &Session,
    protocol: Protocol,
) -> Result<(), String>
where
    S: futures::Sink<WsMessage> + Unpin,
    S::Error: std::fmt::Display,
{
    let text = core.realtime_context_text(MAX_CONTEXT_BYTES - CONTEXT_PREFIX.len());
    if text.is_empty() {
        return Ok(());
    }
    let payload = if core.session_role()
        == Some(klaus_agent_core::schemas::rollout::SessionRole::Companion)
    {
        let local_clock = chrono::Local::now().format("%Y-%m-%d (%A) %H:%M UTC%:z");
        format!("{CONTEXT_PREFIX}Current local date and time: {local_clock}.\n{text}")
    } else {
        format!("{CONTEXT_PREFIX}{text}")
    };
    for frame in protocol.context(&payload, None, false, false) {
        socket
            .send(WsMessage::Text(frame.to_string()))
            .await
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}
enum SidebandWs {
    Direct(
        Box<
            tokio_tungstenite::WebSocketStream<
                tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
            >,
        >,
    ),
    Proxied(Box<tokio_tungstenite::WebSocketStream<reqwest::Upgraded>>),
}

impl SidebandWs {
    async fn close(
        &mut self,
        msg: Option<tokio_tungstenite::tungstenite::protocol::CloseFrame<'_>>,
    ) -> Result<(), tokio_tungstenite::tungstenite::Error> {
        match self {
            Self::Direct(ws) => (**ws).close(msg).await,
            Self::Proxied(ws) => (**ws).close(msg).await,
        }
    }
}

impl futures::Stream for SidebandWs {
    type Item = Result<WsMessage, tokio_tungstenite::tungstenite::Error>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        match &mut *self {
            Self::Direct(ws) => std::pin::Pin::new(ws).poll_next(cx),
            Self::Proxied(ws) => std::pin::Pin::new(ws).poll_next(cx),
        }
    }
}

impl futures::Sink<WsMessage> for SidebandWs {
    type Error = tokio_tungstenite::tungstenite::Error;

    fn poll_ready(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        match &mut *self {
            Self::Direct(ws) => std::pin::Pin::new(ws).poll_ready(cx),
            Self::Proxied(ws) => std::pin::Pin::new(ws).poll_ready(cx),
        }
    }

    fn start_send(mut self: std::pin::Pin<&mut Self>, item: WsMessage) -> Result<(), Self::Error> {
        match &mut *self {
            Self::Direct(ws) => std::pin::Pin::new(ws).start_send(item),
            Self::Proxied(ws) => std::pin::Pin::new(ws).start_send(item),
        }
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        match &mut *self {
            Self::Direct(ws) => std::pin::Pin::new(ws).poll_flush(cx),
            Self::Proxied(ws) => std::pin::Pin::new(ws).poll_flush(cx),
        }
    }

    fn poll_close(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        match &mut *self {
            Self::Direct(ws) => std::pin::Pin::new(ws).poll_close(cx),
            Self::Proxied(ws) => std::pin::Pin::new(ws).poll_close(cx),
        }
    }
}

async fn connect_sideband_websocket(
    source: &Provider,
    request: tokio_tungstenite::tungstenite::handshake::client::Request,
) -> Result<SidebandWs, tokio_tungstenite::tungstenite::Error> {
    let uri_text = request.uri().to_string();
    let http_url = if let Some(rest) = uri_text.strip_prefix("wss://") {
        format!("https://{rest}")
    } else if let Some(rest) = uri_text.strip_prefix("ws://") {
        format!("http://{rest}")
    } else {
        uri_text.clone()
    };
    let should_use_proxy = reqwest::Url::parse(&http_url)
        .ok()
        .and_then(|parsed| {
            klaus_agent_core::provider::proxy_routing::resolve_proxy_for_url(
                &source.transport_route,
                &parsed,
            )
        })
        .is_some();

    if !should_use_proxy {
        let (ws, _) = tokio_tungstenite::connect_async(request).await?;
        return Ok(SidebandWs::Direct(Box::new(ws)));
    }

    let challenge = tokio_tungstenite::tungstenite::handshake::client::generate_key();
    let mut header_map = reqwest::header::HeaderMap::new();
    for (name, val) in request.headers() {
        if let (Ok(hn), Ok(hv)) = (
            reqwest::header::HeaderName::from_bytes(name.as_str().as_bytes()),
            reqwest::header::HeaderValue::from_bytes(val.as_bytes()),
        ) {
            header_map.insert(hn, hv);
        }
    }
    header_map.insert(
        reqwest::header::CONNECTION,
        reqwest::header::HeaderValue::from_static("Upgrade"),
    );
    header_map.insert(
        reqwest::header::UPGRADE,
        reqwest::header::HeaderValue::from_static("websocket"),
    );
    header_map.insert(
        "sec-websocket-version",
        reqwest::header::HeaderValue::from_static("13"),
    );
    if let Ok(hv) = reqwest::header::HeaderValue::from_str(&challenge) {
        header_map.insert("sec-websocket-key", hv);
    }

    let client = source.transport_route.http1_client();
    let response = client
        .get(&http_url)
        .version(reqwest::Version::HTTP_11)
        .headers(header_map)
        .send()
        .await
        .map_err(|err| {
            tokio_tungstenite::tungstenite::Error::Io(std::io::Error::other(err.to_string()))
        })?;
    let status = response.status();
    if status != reqwest::StatusCode::SWITCHING_PROTOCOLS {
        let body = response.bytes().await.ok().map(|b| b.to_vec());
        let http_resp = tokio_tungstenite::tungstenite::http::Response::builder()
            .status(status.as_u16())
            .body(body)
            .unwrap_or_else(|_| tokio_tungstenite::tungstenite::http::Response::new(None));
        return Err(tokio_tungstenite::tungstenite::Error::Http(http_resp));
    }
    let expected_accept =
        tokio_tungstenite::tungstenite::handshake::derive_accept_key(challenge.as_bytes());
    let valid_accept = response
        .headers()
        .get("sec-websocket-accept")
        .and_then(|v| v.to_str().ok())
        == Some(expected_accept.as_str());
    if !valid_accept {
        return Err(tokio_tungstenite::tungstenite::Error::Protocol(
            tokio_tungstenite::tungstenite::error::ProtocolError::SecWebSocketAcceptKeyMismatch,
        ));
    }
    let upgraded = response.upgrade().await.map_err(|err| {
        tokio_tungstenite::tungstenite::Error::Io(std::io::Error::other(err.to_string()))
    })?;
    Ok(SidebandWs::Proxied(Box::new(
        tokio_tungstenite::WebSocketStream::from_raw_socket(
            upgraded,
            tokio_tungstenite::tungstenite::protocol::Role::Client,
            None,
        )
        .await,
    )))
}

fn sideband_request(
    source: &Provider,
    params: &wire::RealtimeStartParams,
    call_id: &str,
) -> Result<tokio_tungstenite::tungstenite::handshake::client::Request, String> {
    let mut url = source
        .sideband_base_url
        .join(match source.protocol {
            Protocol::Frameless => "live",
            Protocol::Qoder => "api/v2/service/ws/asr",
            _ => "realtime",
        })
        .map_err(|error| error.to_string())?;
    url.set_scheme(if source.sideband_base_url.scheme() == "https" {
        "wss"
    } else {
        "ws"
    })
    .map_err(|_| "The realtime sideband URL is invalid")?;
    if source.protocol == Protocol::Frameless {
        url.path_segments_mut()
            .map_err(|_| "The realtime sideband URL is invalid")?
            .push(call_id);
    } else if source.protocol != Protocol::Qoder {
        if source.protocol == Protocol::V1 {
            url.query_pairs_mut().append_pair("intent", "quicksilver");
        }
        url.query_pairs_mut().append_pair("call_id", call_id);
    }
    let mut request = url
        .as_str()
        .into_client_request()
        .map_err(|error| error.to_string())?;
    request.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", source.api_key)
            .parse()
            .map_err(|_| "The realtime credential is invalid")?,
    );
    if source.protocol != Protocol::Qoder {
        request.headers_mut().insert(
            "x-session-id",
            params
                .session_id
                .parse()
                .map_err(|_| "The realtime session identity is invalid")?,
        );
    }
    if let Some(account) = &source.account_id {
        let version = super::super::model_sources::codex_client_version();
        request
            .headers_mut()
            .insert("originator", "codex_cli_rs".parse().unwrap());
        request.headers_mut().insert(
            "version",
            version
                .parse()
                .map_err(|_| "The realtime client version is invalid")?,
        );
        request.headers_mut().insert(
            "User-Agent",
            super::super::codex_catalog::user_agent(&version)
                .parse()
                .map_err(|_| "The realtime user agent is invalid")?,
        );
        request.headers_mut().insert(
            "ChatGPT-Account-Id",
            account
                .parse()
                .map_err(|_| "The realtime account identity is invalid")?,
        );
    }
    if !source.protocol.client_tools() {
        request.headers_mut().insert(
            "OpenAI-Alpha",
            if source.protocol == Protocol::V1 {
                "quicksilver=v1"
            } else {
                "quicksilver=v2"
            }
            .parse()
            .map_err(|_| "The realtime protocol header is invalid")?,
        );
    }
    for (name, value) in &source.extra_headers {
        request.headers_mut().insert(
            http::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| "The realtime credential is invalid")?,
            http::HeaderValue::from_str(value).map_err(|_| "The realtime credential is invalid")?,
        );
    }
    Ok(request)
}
struct CallContext {
    state: Arc<AppServerState>,
    session: Arc<SessionHandle>,
    handle: Arc<RealtimeHandle>,
    core: Arc<Session>,
    source: Provider,
    params: wire::RealtimeStartParams,
    provider_ms: u64,
}
enum SidebandConnectOutcome {
    Connected(SidebandWs),
    Cancelled,
    Failed(String),
}
async fn run(
    context: CallContext,
    mut commands: mpsc::Receiver<Value>,
    mut cancellation: watch::Receiver<bool>,
    ready: watch::Sender<Option<Result<wire::RealtimeStartResult, String>>>,
) -> Result<(), String> {
    let CallContext {
        state,
        session,
        handle,
        core,
        mut source,
        params,
        provider_ms,
    } = context;
    let has_configured_model = source.model.is_some();
    let params = &params;
    let sdp_started = std::time::Instant::now();
    let init = tokio::select! {
        value = negotiate(&source, params, &core) => value,
        _ = cancellation.wait_for(|cancelled| *cancelled) => Err("Realtime startup was cancelled".into()),
    };
    let sdp_post_ms = sdp_started.elapsed().as_millis() as u64;
    let call = match init {
        Ok(call) => call,
        Err(error) => {
            let _ = ready.send(Some(Err(error.clone())));
            return Err(error);
        }
    };
    *handle.finalization.lock().await = Some(Finalization {
        source: source.clone(),
        call_id: call.call_id.clone(),
        core: core.clone(),
    });
    let request = match sideband_request(&source, params, &call.call_id) {
        Ok(request) => request,
        Err(error) => {
            if hangup(&source, &call.call_id).await.is_ok() {
                *handle.finalization.lock().await = None;
            }
            let _ = ready.send(Some(Err(error.clone())));
            return Err(error);
        }
    };
    let early_ready = call.answer_sdp.is_some();
    if early_ready {
        // Return the SDP answer immediately so browser ICE/DTLS runs in parallel
        // with the sideband WebSocket handshake.
        let _ = ready.send(Some(Ok(call.clone())));
    }
    let trace_path = super::super::model_sources::config_root_of(&state.config_path)
        .join("realtime")
        .join(format!("{}.jsonl", params.request_id));
    let sideband_started = std::time::Instant::now();
    let mut retries: u32 = 0;
    let connect = async {
        let mut attempt = 0;
        loop {
            let result = connect_sideband_websocket(&source, request.clone()).await;
            let activating = matches!(&result,Err(tokio_tungstenite::tungstenite::Error::Http(response)) if response.status().as_u16()==404);
            if activating && attempt < SIDEBAND_404_BACKOFF_MS.len() {
                tokio::time::sleep(Duration::from_millis(SIDEBAND_404_BACKOFF_MS[attempt])).await;
                attempt += 1;
                retries += 1;
                continue;
            }
            break result;
        }
    };
    let outcome = tokio::select! {
        value = tokio::time::timeout(CONNECT_TIMEOUT, connect) => {
            match value
                .map_err(|_| "The realtime sideband connection timed out".to_string())
                .and_then(|value| value.map_err(|error| qoder_connect_message(&source, &error).unwrap_or_else(|| format!("The realtime sideband connection failed: {error}"))))
            {
                Ok(socket) => SidebandConnectOutcome::Connected(socket),
                Err(error) => SidebandConnectOutcome::Failed(error),
            }
        }
        _ = cancellation.wait_for(|cancelled| *cancelled) => SidebandConnectOutcome::Cancelled,
        _ = session.ps.wait_until_closing() => SidebandConnectOutcome::Cancelled,
    };
    let sideband_connect_ms = sideband_started.elapsed().as_millis() as u64;
    let mut socket = match outcome {
        SidebandConnectOutcome::Connected(socket) => socket,
        SidebandConnectOutcome::Cancelled => {
            let finalized = hangup(&source, &call.call_id).await;
            if finalized.is_ok() {
                *handle.finalization.lock().await = None;
            }
            if early_ready {
                if let Err(error) = &finalized {
                    handle
                        .terminal_error_published
                        .store(true, std::sync::atomic::Ordering::SeqCst);
                    publish(
                        &state,
                        params,
                        json!({"type":"error","error":{"message":error}}),
                    )
                    .await;
                }
                publish(
                    &state,
                    params,
                    json!({"type":"closed","reason":"stopped","finalizationComplete":finalized.is_ok(),"transcriptFlushed":true}),
                )
                .await;
                return finalized;
            }
            let error = "Realtime startup was cancelled".to_string();
            let _ = ready.send(Some(Err(error.clone())));
            return Err(error);
        }
        SidebandConnectOutcome::Failed(error) => {
            let finalized = hangup(&source, &call.call_id).await;
            if finalized.is_ok() {
                *handle.finalization.lock().await = None;
            }
            let _ = trace(
                &trace_path,
                &json!({
                    "type": "sideband.failed",
                    "sessionId": params.session_id,
                    "callId": call.call_id,
                    "providerMs": provider_ms,
                    "sdpPostMs": sdp_post_ms,
                    "sidebandConnectMs": sideband_connect_ms,
                    "retries": retries,
                    "error": error,
                    "finalizationComplete": finalized.is_ok()
                }),
            )
            .await;
            if early_ready {
                handle
                    .terminal_error_published
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                publish(
                    &state,
                    params,
                    json!({"type":"error","error":{"message":error}}),
                )
                .await;
                publish(
                    &state,
                    params,
                    json!({"type":"closed","reason":"sideband-failed","finalizationComplete":finalized.is_ok(),"transcriptFlushed":true}),
                )
                .await;
            } else {
                let _ = ready.send(Some(Err(error.clone())));
            }
            return Err(error);
        }
    };
    let mut failure: Option<String> = None;
    let mut session_update_ms: u64 = 0;
    let configuration = session_configuration(&source, params, &core);
    if source.protocol.client_tools() {
        let update_started = std::time::Instant::now();
        if let Err(error) = socket
            .send(WsMessage::Text(
                json!({"type":"session.update","session":configuration}).to_string(),
            ))
            .await
        {
            failure = Some(error.to_string());
        }
        session_update_ms = update_started.elapsed().as_millis() as u64;
    }
    if let Err(error) = trace(
        &trace_path,
        &json!({
            "type": "sideband.connected",
            "sessionId": params.session_id,
            "callId": call.call_id,
            "providerMs": provider_ms,
            "sdpPostMs": sdp_post_ms,
            "sidebandConnectMs": sideband_connect_ms,
            "retries": retries,
            "sessionUpdateMs": session_update_ms
        }),
    )
    .await
    {
        if failure.is_none() {
            failure = Some(error);
        }
    }
    if !early_ready {
        let _ = ready.send(Some(if let Some(error) = &failure {
            Err(error.clone())
        } else {
            Ok(call.clone())
        }));
    }
    let started_timeout = tokio::time::sleep(Duration::from_secs(15));
    tokio::pin!(started_timeout);
    let mut transcript = Transcript::default();
    let mut tasks = DelegationState::default();
    let mut dsl_stream = companion_dsl::CompactDslStreamState::new();
    let mut task_events = session.realtime_events.subscribe();
    let connect_timings = json!({
        "sdpPostMs": sdp_post_ms,
        "sidebandConnectMs": sideband_connect_ms,
    });
    let (video_tx, mut frames) = watch::channel(None);
    let mut encoder = video::Encoder::default();
    let mut started = !source.protocol.client_tools();
    let mut normalizer = TranscriptNormalizer::default();
    if started {
        publish(
            &state,
            params,
            json!({"type":"started","callId":call.call_id,"model":source.model,"protocol":source.protocol.name(),"transcriptSource":"engine","connectTimings":connect_timings}),
        ).await;
    }
    let mut stopped = false;
    let mut provider_closed = false;
    while failure.is_none() {
        tokio::select! {
            _ = &mut started_timeout, if !started => { failure = Some("The realtime provider did not confirm session startup".into()); break; }
            _ = cancellation.changed(), if !stopped => {
                stopped = true;
                if let Some(cancelled) = dsl_stream.cancel(None, "session_cancelled") {
                    publish(&state, params, cancelled.to_event_json()).await;
                }
                if matches!(source.protocol, Protocol::Public | Protocol::Multimodal) {
                    let _ = socket.send(WsMessage::Text(json!({"type":"response.cancel"}).to_string())).await;
                } else if source.protocol == Protocol::Frameless {
                    let _ = socket.send(WsMessage::Text(json!({"type":"session.close"}).to_string())).await;
                }
                break;
            }
            _ = session.ps.wait_until_closing() => { stopped = true; break; }
            Ok(()) = frames.changed(), if started && !stopped && handle.video.get().is_some() => {
                if *handle.cancel.borrow() { continue; }
                let frame = frames.borrow_and_update().clone();
                if let Some(message) = frame.and_then(|frame| encoder.encode(frame)) {
                    let send = socket.send(WsMessage::Text(message.to_string()));
                    tokio::select! {
                        _ = cancellation.changed() => { stopped = true; break; }
                        result = tokio::time::timeout(Duration::from_secs(2), send) => match result {
                            Ok(Ok(())) => {},
                            Ok(Err(error)) => { failure = Some(error.to_string()); break; }
                            Err(_) => { failure = Some("Realtime video send timed out".into()); break; }
                        }
                    }
                }
            }
            command = commands.recv(), if !stopped => {
                match command {
                    Some(command) => {
                        if command["type"] == "companion.dsl.cancel"
                            || command["type"] == "response.cancel"
                        {
                            let response_id = command["responseId"].as_str();
                            let reason = command["reason"].as_str().unwrap_or("emergency_stop");
                            if let Some(cancelled) = dsl_stream.cancel(response_id, reason) {
                                publish(&state, params, cancelled.to_event_json()).await;
                            }
                            for outgoing in source.protocol.outgoing(json!({"type":"response.cancel"})) {
                                let _ = socket.send(WsMessage::Text(outgoing.to_string())).await;
                            }
                            continue;
                        }
                        for command in source.protocol.outgoing(command) {
                            if let Err(error) = socket.send(WsMessage::Text(command.to_string())).await {
                                failure = Some(error.to_string());
                                break;
                            }
                        }
                    }
                    None => { stopped = true; break; }
                }
            }
            task_event = task_events.recv() => {
                match task_event {
                    Ok(event) => {
                        if *handle.cancel.borrow(){stopped=true;break;}
                        let identity = exact_payload::text(exact_payload::field(&event,"submissionId")).and_then(|id| tasks.calls.iter().find(|(_,call)| !call.delivered && call.turn_id==id).map(|(id,call)|(id.clone(),call.turn_id.clone(),call.owned)));
                        let Some((handoff, turn, owned)) = identity else { continue; };
                        if exact_payload::text(exact_payload::field(exact_payload::field(&event,"event"),"type")).as_deref()==Some("turn.started") {
                            publish(&state,params,json!({"type":"task.started","handoffId":handoff,"turnId":turn,"owned":owned})).await;
                        }
                        state.notify_session_runtime(&params.session_id,"session/realtimeEvent",exact_payload::object([
                            ("sessionId",params.session_id.clone().into()),("requestId",params.request_id.clone().into()),
                            ("event",exact_payload::object([("type","task.event".into()),("handoffId",handoff.clone().into()),("turnId",turn.clone().into()),("event",event.clone())]))
                        ]),None).await;
                        let output = tasks.observe(&handle, &event).map(|(_, output)| output).or_else(|| tasks.context(&event));
                        if let Some(output) = output {
                            let terminal = exact_payload::text(exact_payload::field(exact_payload::field(&output,"item"),"type")).as_deref()==Some("function_call_output");
                            let outputs = if matches!(source.protocol, Protocol::Public | Protocol::Multimodal) { vec![output] } else {
                                let text = if terminal {
                                    let value = output.pointer("/item/output").and_then(RuntimeJson::as_string).and_then(|text|runtime_json::parse(text).ok()).unwrap_or(RuntimeJson::Null);
                                    value.get("text").and_then(RuntimeJson::as_string).cloned().unwrap_or_else(||runtime_json::stringify(&value))
                                } else { output.pointer("/item/content/0/text").and_then(RuntimeJson::as_string).cloned().unwrap_or_default() };
                                source.protocol.context_exact(&text,Some(&handoff),exact_payload::text(exact_payload::field(exact_payload::field(&event,"event"),"phase")).as_deref()!=Some("commentary"),terminal)
                            };
                            for output in outputs {
                                if let Err(error)=socket.send(WsMessage::Text(runtime_json::stringify(&output).try_to_utf8().expect("JSON encoder output is scalar"))).await {failure=Some(error.to_string());break;}
                            }
                            if terminal && source.protocol.client_tools() { match owned_response(&handle,&params.request_id,json!({"type":"response.create"})) {Ok(response)=>if let Err(error)=socket.send(WsMessage::Text(response.to_string())).await{failure=Some(error.to_string());break;},Err(error)=>{failure=Some(error);break;}} }
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => { if !handle.ownership.lock().unwrap().delegations.is_empty() {failure = Some("Realtime task progress fell behind the authoritative session stream".into()); break;} }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => { stopped = true; break; }
                }
            }
            message = socket.next() => {
                match message {
                    Some(Ok(WsMessage::Text(text))) => {
                        if *handle.cancel.borrow(){stopped=true;break;}
                        if text.len() > 4 * MAX_TEXT { failure = Some("The realtime provider event exceeded its limit".into()); break; }
                        let event: Value = match serde_json::from_str(&text) { Ok(event) => event, Err(_) => { failure = Some("The realtime provider sent invalid JSON".into()); break; } };
                        if let Err(error) = trace(&trace_path, &event).await { failure = Some(error); break; }
                        if !started && event["type"]=="error" {failure=Some(event.pointer("/error/message").and_then(Value::as_str).unwrap_or("The realtime provider rejected session configuration").into());break;}
                        let confirms_start = event["type"] == "session.updated" && (source.protocol == Protocol::Qoder || event.pointer("/session/tools").and_then(Value::as_array).is_some_and(|tools| tools.iter().any(|tool| tool["name"] == "delegate_task")));
                        if started || confirms_start {
                            if let Some(model) = state.realtime.observe_model(&source, &event) {
                                if !has_configured_model { source.model = Some(model); }
                            }
                        }
                        if !started && confirms_start {
                            started = true;
                            let mut notice = json!({"type":"started","callId":call.call_id,"model":source.model,"connectTimings":connect_timings});
                            if source.protocol == Protocol::Multimodal && configuration["video"]["input"]["codec"] == video::CODEC {
                                if event["session"]["video"]["input"]["codec"] != video::CODEC {
                                    failure = Some("The realtime server did not accept screen video".into()); break;
                                }
                                let _ = handle.video.set(video_tx.clone());
                                notice["videoCodec"] = json!(video::CODEC);
                            }
                            publish(&state, params, notice).await;
                        }
                        if event["type"] == "input_video_buffer.reset" && handle.video.get().is_some() {
                            encoder.reset(); continue;
                        }
                        if started && source.protocol==Protocol::Public && (event["type"]=="input_audio_buffer.committed" || (event["type"]=="conversation.item.created"&&event.pointer("/item/role")==Some(&json!("user"))&&event.pointer("/item/content").and_then(Value::as_array).is_some_and(|content|content.iter().any(|part|part["type"]=="input_text")))) {
                            let context=core.realtime_context_text(MAX_CONTEXT_BYTES-CONTEXT_PREFIX.len());
                            if !context.is_empty(){if let Err(error)=socket.send(WsMessage::Text(json!({"type":"conversation.item.create","item":{"type":"message","role":"system","content":[{"type":"input_text","text":format!("{CONTEXT_PREFIX}{context}")}]}}).to_string())).await{failure=Some(error.to_string());break;}}
                            match owned_response(&handle,&params.request_id,json!({"type":"response.create"})) {Ok(response)=>if let Err(error)=socket.send(WsMessage::Text(response.to_string())).await {failure=Some(error.to_string());break;},Err(error)=>{failure=Some(error);break;}}
                        }
                        if let Some((handoff, prompt)) = source.protocol.handoff(&event) {
                            let resolved_utterance = normalizer.resolve_delegation_input(Some(&event), &prompt);
                            let bidi_turn_id = wire_protocol::extract_user_bidi_turn_id(&event).map(String::from);
                            if let Some(input)=normalizer.handoff_input(source.protocol,&event,&prompt) {
                                if let Err(error)=transcript.receive(&state,&core,&source,params,&input).await {failure=Some(error);break;}
                                publish(&state,params,input).await;
                                if let Err(error)=append_current_context(&mut socket,&core,source.protocol).await {failure=Some(error);break;}
                            }
                            let prompt=normalizer.task_prompt_for_event(Some(&event), &prompt);
                            let duplicate = tasks.calls.contains_key(&handoff);
                            match tasks.begin_hosted(&state, &session, &handle, params, &handoff, &prompt).await {
                                Ok(Some(output)) => {
                                    let text = output.pointer("/item/output").and_then(Value::as_str).unwrap_or("");
                                    for output in source.protocol.context(text, Some(&handoff), true, true) {
                                        if let Err(error) = socket.send(WsMessage::Text(output.to_string())).await { failure=Some(error.to_string()); break; }
                                    }
                                }
                                Ok(None) => {
                                    for (previous, turn) in tasks.superseded.drain(..) {
                                        publish(&state,params,json!({"type":"task.superseded","handoffId":previous,"turnId":turn,"replacementHandoffId":handoff})).await;
                                    }
                                    if !duplicate {
                                        if let Some(call) = tasks.calls.get(&handoff) {
                                            let mut queued = json!({"type":"task.queued","handoffId":handoff,"turnId":call.turn_id,"owned":call.owned,"utterance":resolved_utterance});
                                            if let Some(ref btid) = bidi_turn_id {
                                                queued["user_bidi_turn_id"] = json!(btid);
                                            }
                                            publish(&state, params, queued).await;
                                        }
                                    }
                                }
                                Err(error) => { failure=Some(error); break; }
                            }
                        }
                        if source.protocol.client_tools() { match tasks.begin(&session, &handle, params, &event) {
                            Ok(outputs) => { for output in outputs { if let Err(error) = socket.send(WsMessage::Text(output.to_string())).await { failure = Some(error.to_string()); break; } match owned_response(&handle,&params.request_id,json!({"type":"response.create"})) {Ok(response)=>if let Err(error)=socket.send(WsMessage::Text(response.to_string())).await{failure=Some(error.to_string());break;},Err(error)=>{failure=Some(error);break;}} } },
                            Err(error) => { failure = Some(error); break; }
                        }
                        }
                        // Process Companion compact-line DSL streaming BEFORE TranscriptNormalizer
                        // short-circuits non-Public protocols (Qoder/Frameless/Glm) via `continue;`.
                        if core.session_role() == Some(klaus_agent_core::schemas::rollout::SessionRole::Companion) {
                            for dsl_event in dsl_stream.process_realtime_event(&event) {
                                publish(&state, params, dsl_event).await;
                            }
                        }
                        if let Some(caption) = normalizer.normalize(source.protocol, &event) {
                            if let Err(error) = transcript.receive(&state, &core, &source, params, &caption).await { failure = Some(error); break; }
                            if caption["type"]=="conversation.item.input_audio_transcription.completed" {
                                if core.session_role() == Some(klaus_agent_core::schemas::rollout::SessionRole::Companion) {
                                    if let Some(text) = caption["transcript"].as_str() {
                                        if let Some(prewarm_epoch) = tasks.prepare_companion_context_prewarm(&handle, text) {
                                            publish(&state, params, json!({"type":"companion.context_prewarm","epoch":prewarm_epoch})).await;
                                        }
                                    }
                                }
                                if let Err(error)=append_current_context(&mut socket,&core,source.protocol).await {failure=Some(error);break;}
                            }
                            publish(&state, params, caption).await;
                            continue;
                        }
                        if let Err(error) = transcript.receive(&state, &core, &source, params, &event).await { failure = Some(error); break; }
                        publish_media(&state, params, event, source.protocol.socket_audio()).await;
                    }
                    Some(Ok(WsMessage::Ping(value))) => { let _ = socket.send(WsMessage::Pong(value)).await; }
                    Some(Ok(WsMessage::Close(_))) | None => { provider_closed = true; break; }
                    Some(Err(error)) => { failure = Some(error.to_string()); break; }
                    _ => {}
                }
            }
        }
    }
    retire_tasks(&state, &params.session_id, &params.request_id);
    let finalized = hangup(&source, &call.call_id).await;
    if let Err(error) = &finalized {
        failure = Some(error.clone());
    }
    if !provider_closed {
        let drain = async {
            while let Some(message) = socket.next().await {
                match message {
                    Ok(WsMessage::Text(text)) => {
                        if text.len() > 4 * MAX_TEXT {
                            return Err(
                                "The realtime provider event exceeded its limit".to_string()
                            );
                        }
                        let event: Value =
                            serde_json::from_str(&text).map_err(|error| error.to_string())?;
                        if let Some(caption) = normalizer.normalize(source.protocol, &event) {
                            transcript
                                .receive(&state, &core, &source, params, &caption)
                                .await?;
                            publish(&state, params, caption).await;
                            continue;
                        }
                        transcript
                            .receive(&state, &core, &source, params, &event)
                            .await?;
                        let closed = event["type"] == "session.closed";
                        publish_media(&state, params, event, source.protocol.socket_audio()).await;
                        if closed {
                            return Ok(true);
                        }
                    }
                    Ok(WsMessage::Close(_)) => return Ok(true),
                    Ok(_) => {}
                    Err(error) => return Err(error.to_string()),
                }
            }
            Ok(true)
        };
        match tokio::time::timeout(DRAIN_TIMEOUT, drain).await {
            Ok(Ok(closed)) => provider_closed = closed,
            Ok(Err(error)) => {
                failure = Some(error);
            }
            Err(_) => {}
        }
    }
    let tail = if params.flush_transcript_tail_on_session_end {
        transcript.flush(&state, &core, &source, params).await
    } else {
        core.flush_rollout().await
    };
    let _ = socket.close(None).await;
    if let Err(error) = trace(&trace_path, &json!({"type":"sideband.finalized","transcriptFlushed":tail.is_ok(),"providerClosed":provider_closed})).await { failure = Some(error); }
    if finalized.is_ok() && tail.is_ok() {
        *handle.finalization.lock().await = None;
    }
    if let Some(error) = tail.as_ref().err().or(failure.as_ref()) {
        handle
            .terminal_error_published
            .store(true, std::sync::atomic::Ordering::SeqCst);
        publish(
            &state,
            params,
            json!({"type":"error","error":{"message":error}}),
        )
        .await;
    }
    publish(
        &state,
        params,
        json!({"type":"closed","reason":if stopped {"stopped"} else {"transport-closed"},"finalizationComplete":finalized.is_ok(),"transcriptFlushed":tail.is_ok()}),
    ).await;
    tail?;
    if let Some(error) = failure {
        return Err(error);
    }
    Ok(())
}

async fn trace(path: &std::path::Path, event: &Value) -> Result<(), String> {
    let kind = event["type"].as_str().unwrap_or("");
    if kind.ends_with("audio.delta") || kind == "input_audio_buffer.append" {
        return Ok(());
    }
    tokio::fs::create_dir_all(path.parent().ok_or("invalid realtime trace path")?)
        .await
        .map_err(|error| error.to_string())?;
    let mut options = tokio::fs::OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    options.mode(0o600);
    let mut file = options
        .open(path)
        .await
        .map_err(|error| error.to_string())?;
    let mut encoded = serde_json::to_vec(event).map_err(|error| error.to_string())?;
    encoded.push(b'\n');
    file.write_all(&encoded)
        .await
        .map_err(|error| error.to_string())?;
    file.flush().await.map_err(|error| error.to_string())
}

#[cfg(test)]
#[path = "realtime_model_tests.rs"]
mod observed_model_tests;

#[cfg(test)]
mod wire_contract_tests {
    use super::*;

    #[test]
    fn screen_offer_requires_media_and_negotiated_control() {
        let offer = "v=0\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\nm=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\n";
        assert!(screen_offer("", offer, true, None, None).is_err());
        assert!(screen_offer("test", "v=0\r\nm=audio 9", false, None, None).is_err());
        let reserved = screen_offer("test", offer, true, None, None).unwrap();
        assert_eq!(reserved["transport"]["instant_connect"], true);
        let replacement = format!("{offer}a=mid:replacement\r\n");
        let value = screen_offer("test", &replacement, false, None, None).unwrap();
        assert!(value["transport"].get("instant_connect").is_none());
        assert_eq!(value["transport"]["sdp"], replacement);
        assert_eq!(reserved["session"], value["session"]);
        assert_eq!(value["transport"]["dcid"], 0);
        assert_eq!(value["session"]["frame_telemetry"], true);
        assert_eq!(value["session"]["model"], "sd-fast");
        assert!(value["session"].get("context").is_none());
        assert_eq!(value["session"]["computer"]["reasoning_effort"], "xhigh");
        assert_eq!(
            value["session"]["computer"]["command_extensions"],
            json!(["confirm", "hangup"])
        );
        assert_eq!(
            value["session"]["computer"]["timing"],
            json!({
                "sleep_mode": "elapsed_credit",
                "client_monotonic": true,
                "client_action_freshness": true
            })
        );
        assert_eq!(
            value["session"]["computer"]["keyboard"]["keys"],
            json!([
                "f1", "f2", "f3", "f4", "f5", "f6", "f7", "f8", "f9", "f10", "f11", "f12", "f13",
                "f14", "f15", "f16", "f17", "f18", "f19", "f20", "help"
            ])
        );
        let symbolic = value["session"]["computer"]["keyboard"]["symbolic_hotkeys"]
            .as_array()
            .expect("symbolic_hotkeys array");
        let symbolic_names: Vec<&str> = symbolic
            .iter()
            .map(|entry| entry.as_str().expect("symbolic hotkey string"))
            .collect();
        assert!(symbolic_names.contains(&"space_left"));
        assert!(symbolic_names.contains(&"space_right"));
        #[cfg(target_os = "macos")]
        {
            let allowed: Vec<&str> = MACOS_SYMBOLIC_HOTKEY_TABLE
                .iter()
                .map(|(name, _)| *name)
                .collect();
            assert!(symbolic_names.iter().all(|name| allowed.contains(name)));
        }
        assert_eq!(
            value["session"]["computer"]["drawing"]["supported"],
            json!(["canvas", "canvas.list", "ink", "annotations.clear"])
        );
        assert_eq!(
            value["session"]["computer"]["previews"],
            json!(["label_text"])
        );
        assert_eq!(value["session"]["computer"]["inspect"], true);
        assert!(value["session"].get("input").is_none());
        assert!(value["session"]["computer"].get("display").is_none());
        assert!(value["session"]["computer"].get("pointer").is_none());
        assert!(value["session"]["computer"].get("tools").is_none());

        for tier in [
            "none", "xlow", "low", "medium", "high", "xhigh", "2xhigh", "3xhigh", "max",
        ] {
            let custom = screen_offer("test", offer, false, Some(tier), None).unwrap();
            assert_eq!(custom["session"]["computer"]["reasoning_effort"], tier);
        }
        assert!(screen_offer("test", offer, false, Some("invalid"), None).is_err());

        let oversized_ctx = "中".repeat(12_000);
        let with_ctx =
            screen_offer("test", offer, false, Some("medium"), Some(&oversized_ctx)).unwrap();
        let ctx_str = with_ctx["session"]["context"].as_str().unwrap();
        assert!(ctx_str.len() <= 32_768);
        assert!(ctx_str.len() >= 32_766);
    }

    #[test]
    fn screen_cache_expiry_header_supports_iso8601_rfc2822_and_epoch() {
        assert_eq!(
            parse_cache_expires_at_ms("2027-01-01T02:00:00.250Z"),
            Some(1_798_768_800_250)
        );
        assert_eq!(
            parse_cache_expires_at_ms("Fri, 01 Jan 2027 02:00:00 GMT"),
            Some(1_798_768_800_000)
        );
        assert_eq!(
            parse_cache_expires_at_ms("1798768800.5"),
            Some(1_798_768_800_500)
        );
        assert_eq!(
            parse_cache_expires_at_ms("1798768800250"),
            Some(1_798_768_800_250)
        );
        assert_eq!(parse_cache_expires_at_ms(""), None);
        assert_eq!(parse_cache_expires_at_ms("not-a-timestamp"), None);
    }

    fn params() -> wire::RealtimeStartParams {
        serde_json::from_value(json!({"sessionId":"selected-chat","requestId":"voice-one","authMode":"codex","offerSdp":"v=0\r\n"})).unwrap()
    }
    fn source(protocol: Protocol) -> Provider {
        Provider {
            base_url: url::Url::parse("https://chatgpt.com/backend-api/codex/").unwrap(),
            sideband_base_url: url::Url::parse("https://api.openai.com/v1/").unwrap(),
            api_key: "synthetic-access-token".into(),
            credential_identity: credential_identity(&[
                "synthetic-account",
                "synthetic-access-token",
            ]),
            account_id: Some("synthetic-account".into()),
            source_id: "subscription:codex".into(),
            transport_route: klaus_agent_core::provider::proxy_routing::TransportRoute::for_source(
                "codex",
            ),
            protocol,
            model: Some("voice-model".into()),
            voice: Some("cove".into()),
            transcription_model: None,
            extra_headers: Vec::new(),
        }
    }
    #[test]
    fn existing_call_request_retains_selected_auth_and_exact_protocol_routing() {
        for (protocol, expected, alpha) in [
            (
                Protocol::V1,
                "wss://api.openai.com/v1/realtime?intent=quicksilver&call_id=rtc_one",
                "quicksilver=v1",
            ),
            (
                Protocol::Frameless,
                "wss://api.openai.com/v1/live/rtc_one",
                "quicksilver=v2",
            ),
        ] {
            let request = sideband_request(&source(protocol), &params(), "rtc_one").unwrap();
            assert_eq!(request.uri().to_string(), expected);
            assert_eq!(
                request.headers()["Authorization"],
                "Bearer synthetic-access-token"
            );
            assert_eq!(request.headers()["ChatGPT-Account-Id"], "synthetic-account");
            assert_eq!(request.headers()["x-session-id"], "selected-chat");
            assert_eq!(request.headers()["OpenAI-Alpha"], alpha);
        }
    }
    #[test]
    fn configured_compatible_source_keeps_credentials_on_its_selected_host() {
        let mut source = source(Protocol::Frameless);
        source.account_id = None;
        source.base_url = url::Url::parse("http://127.0.0.1:12345/backend-api/codex/").unwrap();
        source.sideband_base_url = source.base_url.clone();
        let request = sideband_request(&source, &params(), "rtc_one").unwrap();
        assert_eq!(
            request.uri().to_string(),
            "ws://127.0.0.1:12345/backend-api/codex/live/rtc_one"
        );
        assert!(request.headers().get("ChatGPT-Account-Id").is_none());
    }

    #[test]
    fn configure_network_proxy_params_distinguish_null_from_omitted_and_reject_unknown_fields() {
        let omitted: wire::EngineConfigureNetworkProxyParams =
            serde_json::from_value(json!({})).unwrap();
        assert_eq!(omitted.system_proxy_url, None);

        let cleared: wire::EngineConfigureNetworkProxyParams =
            serde_json::from_value(json!({ "systemProxyUrl": null, "password": "" })).unwrap();
        assert_eq!(cleared.system_proxy_url, Some(None));
        assert_eq!(cleared.password.as_deref(), Some(""));

        let populated: wire::EngineConfigureNetworkProxyParams = serde_json::from_value(json!({
            "systemProxyUrl": "http://127.0.0.1:7890",
            "systemBypass": ["localhost", "*.internal.invalid"],
            "internationalSources": ["bailian"],
            "password": "synthetic-secret"
        }))
        .unwrap();
        assert_eq!(
            populated.system_proxy_url,
            Some(Some("http://127.0.0.1:7890".to_string()))
        );
        assert_eq!(
            populated.international_sources,
            Some(vec!["bailian".to_string()])
        );

        let unknown_rejected = serde_json::from_value::<wire::EngineConfigureNetworkProxyParams>(
            json!({ "settings": {} }),
        );
        assert!(unknown_rejected.is_err());
    }

    #[test]
    fn companion_session_role_uses_dedicated_full_duplex_screen_companion_instructions() {
        use klaus_agent_core::schemas::rollout::SessionRole;

        let frameless = realtime_instructions_for_role(
            Some(SessionRole::Companion),
            Protocol::Frameless,
            Some("Foreground app: Finder."),
        );
        assert!(frameless.contains("Foreground app: Finder."));
        assert!(frameless.contains("Klaus Screen Companion"));
        assert!(frameless.contains("Use task delegation immediately"));
        assert!(frameless.contains("pivot immediately when the user interrupts"));
        assert!(!frameless.contains("Use delegate_task"));

        let public =
            realtime_instructions_for_role(Some(SessionRole::Companion), Protocol::Public, None);
        assert!(public.contains("Klaus Screen Companion"));
        assert!(public.contains("Use delegate_task immediately"));

        let main =
            realtime_instructions_for_role(Some(SessionRole::Main), Protocol::Frameless, None);
        assert!(!main.contains("Klaus Screen Companion"));
        assert!(main.contains("speaking with the user in their current task"));
    }

    #[test]
    fn delegated_turn_input_attaches_fresh_preframe_and_falls_back_cleanly() {
        let plain = build_delegated_turn_input("Open WeChat", None);
        assert_eq!(plain, json!("Open WeChat"));

        let preframe = PendingPreframe {
            base64: "AAAA".to_string(),
            mime_type: "image/jpeg".to_string(),
            summary: "<screen_preframe>1024x640 JPEG</screen_preframe>".to_string(),
            captured_at: std::time::Instant::now(),
        };
        let multimodal = build_delegated_turn_input("Click the Send button", Some(preframe));
        let parts = multimodal
            .as_array()
            .expect("preframe input should serialize as multimodal content array");
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0]["type"], "text");
        assert!(parts[0]["text"].as_str().unwrap().contains("1024x640 JPEG"));
        assert!(parts[0]["text"]
            .as_str()
            .unwrap()
            .contains("Click the Send button"));
        assert_eq!(parts[1]["type"], "image");
        assert_eq!(parts[1]["base64"], "AAAA");
        assert_eq!(parts[1]["mimeType"], "image/jpeg");

        let with_image: wire::RealtimeAppendTextParams = serde_json::from_value(json!({
            "sessionId": "s1",
            "requestId": "r1",
            "role": "system",
            "text": "<screen_preframe>frame</screen_preframe>",
            "imageBase64": "AAAA",
            "imageMimeType": "image/jpeg"
        }))
        .expect("optional preframe fields should deserialize");
        assert_eq!(with_image.image_base64.as_deref(), Some("AAAA"));
        assert_eq!(with_image.image_mime_type.as_deref(), Some("image/jpeg"));

        let without_image: wire::RealtimeAppendTextParams = serde_json::from_value(json!({
            "sessionId": "s1",
            "requestId": "r1",
            "role": "system",
            "text": "Foreground app: Finder"
        }))
        .expect("backwards-compatible append text params should deserialize");
        assert!(without_image.image_base64.is_none());
        assert!(without_image.image_mime_type.is_none());
    }

    #[tokio::test]
    async fn post_stop_prewarm_bypasses_cooldown_and_probes_origin_with_head() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local mock realtime origin");
        let addr = listener.local_addr().expect("mock origin local addr");
        let head_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let server_hits = head_hits.clone();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                if let Ok((mut stream, _)) = listener.accept().await {
                    let mut buf = [0u8; 512];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    if req.starts_with("HEAD ") {
                        server_hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    }
                    let _ = stream
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n")
                        .await;
                }
            }
        });

        let origin = url::Url::parse(&format!("http://{addr}/v1/realtime/calls"))
            .expect("parse mock realtime url");
        let route = klaus_agent_core::provider::proxy_routing::TransportRoute::explicit(false);
        let source = Provider {
            base_url: origin.clone(),
            sideband_base_url: origin,
            api_key: String::new(),
            credential_identity: [0u8; 32],
            model: Some("gpt-realtime-1.5".to_string()),
            protocol: Protocol::Public,
            source_id: "test".to_string(),
            transport_route: route,
            account_id: None,
            voice: None,
            transcription_model: None,
            extra_headers: Vec::new(),
        };
        let key = PrewarmKey {
            auth_mode: Some("codex".to_string()),
            model_provider_id: None,
            proxy_generation: 0,
        };
        let realtime = RealtimeSessions::default();
        // Seed cooldown right now to verify post-stop prewarm bypasses PREWARM_COOLDOWN.
        realtime
            .prewarm_last
            .lock()
            .unwrap()
            .insert(key.clone(), std::time::Instant::now());

        let count1 = spawn_post_stop_prewarm(&realtime, source.clone(), key.clone())
            .await
            .expect("first post-stop prewarm join");
        let count2 = spawn_post_stop_prewarm(&realtime, source, key)
            .await
            .expect("second consecutive post-stop prewarm join");
        assert_eq!(count1, 1);
        assert_eq!(count2, 1);
        assert_eq!(
            realtime
                .post_stop_prewarm_count
                .load(std::sync::atomic::Ordering::Relaxed),
            2
        );
        let _ = tokio::time::timeout(Duration::from_secs(2), server).await;
        assert_eq!(head_hits.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn realtime_session_update_validates_and_dispatches_to_active_session_channel() {
        let params: wire::RealtimeUpdateParams = serde_json::from_value(json!({
            "sessionId": "companion-1",
            "requestId": "req-live-1",
            "session": {
                "instructions": "Be concise and confirm risky clicks.",
                "speed": 1.15,
                "voice": "marin"
            }
        }))
        .expect("realtime update params should deserialize");

        let event = build_realtime_session_update_event(&params.session)
            .expect("valid session patch should produce session.update event");
        assert_eq!(event["type"], "session.update");
        assert_eq!(
            event["session"]["instructions"],
            "Be concise and confirm risky clicks."
        );
        assert_eq!(event["session"]["speed"], 1.15);
        assert_eq!(event["session"]["voice"], "marin");

        assert!(build_realtime_session_update_event(&json!({})).is_err());
        assert!(build_realtime_session_update_event(&json!({"speed": 4.0})).is_err());

        // Wire an active RealtimeHandle and confirm session.update is forwarded to its commands channel.
        let (tx, mut rx) = mpsc::channel::<Value>(8);
        let (cancel_tx, _cancel_rx) = watch::channel(false);
        let (_ready_tx, ready_rx) = watch::channel(None);
        let (done_tx, done_rx) = watch::channel(None);
        let handle = Arc::new(RealtimeHandle {
            request_id: "req-live-1".to_string(),
            protocol: Protocol::Public,
            prewarm_source: source(Protocol::Public),
            prewarm_key: PrewarmKey {
                auth_mode: Some("codex".to_string()),
                model_provider_id: None,
                proxy_generation: 0,
            },
            commands: tx,
            cancel: cancel_tx,
            ready: ready_rx,
            done: done_rx,
            done_sender: done_tx,
            finalization: tokio::sync::Mutex::new(None),
            ownership: Mutex::new(ResponseOwnership::default()),
            video: std::sync::OnceLock::new(),
            pending_preframe: Mutex::new(None),
            terminal_error_published: std::sync::atomic::AtomicBool::new(false),
        });
        let realtime = RealtimeSessions::default();
        realtime
            .sessions
            .lock()
            .unwrap()
            .insert("companion-1".to_string(), handle);

        let sent = {
            let guard = realtime.sessions.lock().unwrap();
            let h = guard.get("companion-1").expect("active session handle");
            assert_eq!(h.request_id, params.request_id);
            h.commands.try_send(event.clone()).is_ok()
        };
        assert!(sent);
        let received = rx
            .recv()
            .await
            .expect("session.update delivered to channel");
        assert_eq!(received["type"], "session.update");
        assert_eq!(received["session"]["speed"], 1.15);
    }

    #[test]
    fn companion_transcript_safety_zero_side_effect_and_hosted_dedup() {
        // 16+ negations, questions, fillers, and chitchat must NEVER trigger prewarm or side effects.
        let non_action_cases = [
            "",
            "嗯",
            "好的",
            "ok",
            "stop.",
            "停止！",
            "不要打开浏览器",
            "先别点发送",
            "别打开微信",
            "不用搜索了",
            "算了别动",
            "今天天气怎么样",
            "今天天气怎么样？",
            "帮我看看这段文字什么意思",
            "这个按钮是干嘛的？",
            "Don't open Chrome",
            "do not click send",
            "stop right now",
            "what's the weather today",
            "how does this feature work?",
            "just chatting about dinner tonight",
        ];
        for sample in non_action_cases {
            assert_eq!(
                classify_companion_transcript(sample),
                CompanionTranscriptDisposition::Ignore,
                "non-action or negation sample must be ignored: {sample}"
            );
        }

        // Explicit positive action commands only qualify for strictly read-only context prewarm.
        let positive_prewarm_cases = [
            "打开 Chrome 搜一下天气",
            "帮我打开备忘录",
            "点击发送按钮",
            "搜索附近的咖啡馆",
            "Open Notes and type hello",
            "Click the submit button",
            "Search for Rust docs",
            "Switch to Safari",
        ];
        for sample in positive_prewarm_cases {
            assert_eq!(
                classify_companion_transcript(sample),
                CompanionTranscriptDisposition::ReadOnlyPrewarm,
                "explicit action sample should allow read-only prewarm: {sample}"
            );
        }

        let (tx, _rx) = mpsc::channel::<Value>(4);
        let (cancel_tx, _cancel_rx) = watch::channel(false);
        let (_ready_tx, ready_rx) = watch::channel(None);
        let (done_tx, done_rx) = watch::channel(None);
        let handle = RealtimeHandle {
            request_id: "req-hosted-safe".to_string(),
            protocol: Protocol::V1,
            prewarm_source: source(Protocol::V1),
            prewarm_key: PrewarmKey {
                auth_mode: Some("codex".to_string()),
                model_provider_id: None,
                proxy_generation: 0,
            },
            commands: tx,
            cancel: cancel_tx,
            ready: ready_rx,
            done: done_rx,
            done_sender: done_tx,
            finalization: tokio::sync::Mutex::new(None),
            ownership: Mutex::new(ResponseOwnership::default()),
            video: std::sync::OnceLock::new(),
            pending_preframe: Mutex::new(None),
            terminal_error_published: std::sync::atomic::AtomicBool::new(false),
        };

        let mut tracker = DelegationState::default();
        // Read-only prewarm must NEVER admit turns, populate calls, or pollute delegations.
        assert_eq!(
            tracker.prepare_companion_context_prewarm(&handle, "不要打开浏览器"),
            None
        );
        assert_eq!(
            tracker.prepare_companion_context_prewarm(&handle, "打开 Chrome 搜一下天气"),
            Some(0)
        );
        assert!(tracker.calls.is_empty());
        assert!(handle.ownership.lock().unwrap().delegations.is_empty());

        // Same transcript within the same epoch is deduplicated for prewarm too.
        assert_eq!(
            tracker.prepare_companion_context_prewarm(&handle, "打开 Chrome 搜一下天气"),
            None
        );

        // Epoch bump (user barge-in) invalidates stale prewarm ticket cleanly.
        handle.ownership.lock().unwrap().epoch = 1;
        assert_eq!(
            tracker.prepare_companion_context_prewarm(&handle, "打开 Chrome 搜一下天气"),
            Some(1)
        );

        // Active delegation in epoch 1 prevents duplicate execution across both Hosted and Public paths.
        tracker.calls.insert(
            "handoff-1".to_string(),
            Delegation {
                turn_id: "realtime:req-hosted-safe:handoff-1".to_string(),
                owned: true,
                delivered: false,
                epoch: 1,
                normalized_prompt: normalize_companion_transcript("打开 Chrome 搜一下天气"),
                started_at: std::time::Instant::now(),
                progress: RuntimeString::default(),
                last_context: std::time::Instant::now(),
            },
        );
        assert!(tracker.has_active_duplicate(1, "打开 Chrome 搜一下天气！"));
        // Different epoch or different prompt is allowed.
        assert!(!tracker.has_active_duplicate(2, "打开 Chrome 搜一下天气"));
        assert!(!tracker.has_active_duplicate(1, "打开备忘录"));

        // Zero phantom WebSocket events: observe/context ignore submissions not explicitly owned in calls.
        let phantom_event = exact_payload::object([
            (
                "submissionId",
                "realtime:req-hosted-safe:unclaimed-9".into(),
            ),
            (
                "event",
                exact_payload::object([("type", "turn.started".into())]),
            ),
        ]);
        assert!(tracker.observe(&handle, &phantom_event).is_none());
        assert!(tracker.context(&phantom_event).is_none());
    }

    #[tokio::test]
    async fn companion_dsl_streams_and_dispatches_before_response_completed_with_emergency_stop() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local ws listener");
        let addr = listener.local_addr().expect("listener addr");

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept ws client");
            let mut ws = tokio_tungstenite::accept_async(stream)
                .await
                .expect("ws handshake");

            // Response 1: stream 4 compact DSL actions split mid-token, then hold 450 ms before completion + full replay.
            let chunks = [
                "move 320,",
                "240\ncli",
                "ck 320,240\n",
                "type hello world\n",
                "confirm 1500 320,240 Submit form\n",
            ];
            for chunk in chunks {
                let frame = json!({
                    "type": "response.output_text.delta",
                    "response_id": "resp-stream-1",
                    "delta": chunk,
                });
                ws.send(WsMessage::Text(frame.to_string()))
                    .await
                    .expect("send delta");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            tokio::time::sleep(Duration::from_millis(450)).await;
            let full_replay =
                "move 320,240\nclick 320,240\ntype hello world\nconfirm 1500 320,240 Submit form\n";
            ws.send(WsMessage::Text(
                json!({
                    "type": "response.output_text.done",
                    "response_id": "resp-stream-1",
                    "text": full_replay,
                })
                .to_string(),
            ))
            .await
            .expect("send output_text.done");
            ws.send(WsMessage::Text(
                json!({
                    "type": "response.completed",
                    "response": { "id": "resp-stream-1", "status": "completed" }
                })
                .to_string(),
            ))
            .await
            .expect("send response.completed");

            // Response 2: stream 2 actions, then wait briefly while client cancels, then stream 2 more actions.
            for chunk in ["move 100,100\n", "click 100,100\n"] {
                ws.send(WsMessage::Text(
                    json!({
                        "type": "response.output_text.delta",
                        "response_id": "resp-stop-2",
                        "delta": chunk,
                    })
                    .to_string(),
                ))
                .await
                .expect("send pre-cancel delta");
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            tokio::time::sleep(Duration::from_millis(80)).await;
            for chunk in ["type must-not-leak\n", "key Return\n"] {
                ws.send(WsMessage::Text(
                    json!({
                        "type": "response.output_text.delta",
                        "response_id": "resp-stop-2",
                        "delta": chunk,
                    })
                    .to_string(),
                ))
                .await
                .expect("send post-cancel delta");
            }
            ws.send(WsMessage::Text(
                json!({
                    "type": "response.completed",
                    "response": { "id": "resp-stop-2", "status": "completed" }
                })
                .to_string(),
            ))
            .await
            .expect("send resp-2 completed");
            let _ = ws.close(None).await;
        });

        let (mut client_ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}"))
            .await
            .expect("connect ws client");
        let mut dsl_stream = companion_dsl::CompactDslStreamState::new();
        let mut resp1_actions: Vec<Value> = Vec::new();
        let mut first_action_at_ms: Option<u64> = None;
        let mut resp1_completed_at_ms: Option<u64> = None;
        let mut resp1_deduped = 0usize;

        let mut resp2_actions: Vec<Value> = Vec::new();
        let mut resp2_cancelled = false;

        while let Some(Ok(WsMessage::Text(raw))) = client_ws.next().await {
            let event: Value = serde_json::from_str(&raw).expect("valid json");
            let emitted = dsl_stream.process_realtime_event(&event);
            for item in emitted {
                match item["type"].as_str().unwrap_or("") {
                    "companion.dsl.action" => {
                        let rid = item["responseId"].as_str().unwrap_or("");
                        if rid == "resp-stream-1" {
                            if first_action_at_ms.is_none() {
                                first_action_at_ms = item["dispatchedAtMs"].as_u64();
                            }
                            resp1_actions.push(item);
                        } else if rid == "resp-stop-2" {
                            resp2_actions.push(item);
                            if resp2_actions.len() == 2 && !resp2_cancelled {
                                let cancel = dsl_stream
                                    .cancel(Some("resp-stop-2"), "escape_stop")
                                    .expect("cancel active response");
                                assert_eq!(cancel.response_ids, vec!["resp-stop-2".to_string()]);
                                resp2_cancelled = true;
                            }
                        }
                    }
                    "companion.dsl.completed" => {
                        if item["responseId"] == "resp-stream-1" {
                            resp1_completed_at_ms = item["completedAtMs"].as_u64();
                            resp1_deduped = item["dedupedCount"].as_u64().unwrap_or(0) as usize;
                        }
                    }
                    _ => {}
                }
            }
        }
        let _ = server.await;

        assert_eq!(
            resp1_actions.len(),
            4,
            "all 4 actions dispatched with zero misses and zero dupes"
        );
        assert_eq!(
            resp1_deduped, 4,
            "full replay on output_text.done must be 100% deduped"
        );
        assert_eq!(resp1_actions[0]["action"]["kind"], "move");
        assert_eq!(resp1_actions[1]["action"]["kind"], "click");
        assert_eq!(resp1_actions[2]["action"]["kind"], "type");
        assert_eq!(resp1_actions[3]["action"]["kind"], "confirm");
        assert_eq!(resp1_actions[3]["requiresConfirmation"], true);

        let first_ms = first_action_at_ms.expect("first action dispatched timestamp");
        let completed_ms = resp1_completed_at_ms.expect("response completed timestamp");
        let lead_ms = completed_ms.saturating_sub(first_ms);
        assert!(
            lead_ms >= 300,
            "first action must dispatch >= 300 ms before response.completed, got {lead_ms} ms"
        );

        assert!(resp2_cancelled, "emergency stop must cancel response 2");
        assert_eq!(
            resp2_actions.len(),
            2,
            "zero actions may leak after emergency stop"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn realtime_run_loop_streams_companion_dsl_on_non_public_protocol_before_completed_and_cancels(
    ) {
        run_socket_session(false).await;
    }

    fn video_sample(value: u8) -> Vec<u8> {
        let mut bytes = vec![0xff, 0xd8, 0xff, 0xfe, 0, 130];
        bytes.extend([0; 128]);
        bytes[90] = value;
        bytes.extend([0xff, 0xd9]);
        bytes
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn multimodal_socket_carries_incremental_video_duplex_audio_and_cancel() {
        run_socket_session(true).await;
    }

    async fn run_socket_session(multimodal: bool) {
        use klaus_agent_core::engine::agent::{Agent, AgentOptions, StartSessionOptions};
        use klaus_agent_core::engine::deps::EngineDepsOverrides;
        use klaus_agent_core::schemas::rollout::SessionRole;
        use klaus_agent_core::testing::fake_provider;
        use klaus_agent_core::types::permission::ExternalPermissionMode;
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local ws server");
        let addr = listener.local_addr().expect("ws addr");
        let (upstream_cancel_tx, mut upstream_cancel_rx) = mpsc::channel::<Value>(4);

        let ws_server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept run() ws");
            let mut ws = tokio_tungstenite::accept_async(stream)
                .await
                .expect("accept ws handshake");

            let update = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let update: Value = serde_json::from_str(update.to_text().unwrap()).unwrap();
            assert_eq!(update["type"], "session.update");
            let mut session = json!({});
            if multimodal {
                assert_eq!(
                    update["session"]["video"]["input"]["codec"],
                    "jpeg-splice-v1"
                );
                assert_eq!(update["session"]["audio"]["input"]["format"]["rate"], 16000);
                session = update["session"].clone();
            }
            ws.send(WsMessage::Text(
                json!({"type":"session.updated","session":session}).to_string(),
            ))
            .await
            .unwrap();
            if multimodal {
                use base64::{engine::general_purpose::STANDARD, Engine};
                let mut received = Vec::new();
                let mut audio = false;
                for _ in 0..3 {
                    let msg = tokio::time::timeout(Duration::from_secs(2), ws.next())
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap();
                    let event: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
                    if event["type"] == "input_audio_buffer.append" {
                        assert_eq!(event["audio"], "AQI=");
                        audio = true;
                    } else {
                        assert_eq!(event["type"], "input_video_buffer.append");
                        let delta = STANDARD.decode(event["data"].as_str().unwrap()).unwrap();
                        if received.is_empty() {
                            assert_eq!(event["baseSeq"], 0);
                            assert_eq!(event["seq"], 1);
                            received = delta;
                            assert_eq!(received, video_sample(1));
                            ws.send(WsMessage::Text(
                                json!({"type":"response.audio.delta","delta":"AwQ="}).to_string(),
                            ))
                            .await
                            .unwrap();
                        } else {
                            assert_eq!(event["baseSeq"], 1);
                            assert_eq!(event["seq"], 2);
                            let p = event["prefixBytes"].as_u64().unwrap() as usize;
                            let s = event["suffixBytes"].as_u64().unwrap() as usize;
                            assert!(delta.len() < received.len() / 4);
                            eprintln!(
                                "same socket: keyframe={} patch={} audio={audio}",
                                received.len(),
                                delta.len()
                            );
                            received.splice(p..received.len() - s, delta);
                            assert_eq!(received, video_sample(2));
                        }
                    }
                }
                assert!(audio);
            }
            // Stream 4 compact DSL actions split mid-token on Qoder protocol (where TranscriptNormalizer
            // normally matches response.output_text.delta / done and issues `continue;`).
            let chunks = [
                "move 310,",
                "220\ncli",
                "ck 310,220\n",
                "key super+q\n",
                "confirm 1500 310,220 Confirm quit\n",
            ];
            for chunk in chunks {
                ws.send(WsMessage::Text(
                    json!({
                        "type": "response.output_text.delta",
                        "response_id": "run-qoder-1",
                        "delta": chunk,
                    })
                    .to_string(),
                ))
                .await
                .expect("send chunk");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            // Hold 420 ms before sending response.output_text.done + response.completed
            tokio::time::sleep(Duration::from_millis(420)).await;
            ws.send(WsMessage::Text(
                json!({
                    "type": "response.output_text.done",
                    "response_id": "run-qoder-1",
                    "text": "move 310,220\nclick 310,220\nkey super+q\nconfirm 1500 310,220 Confirm quit\n",
                })
                .to_string(),
            ))
            .await
            .expect("send done");
            ws.send(WsMessage::Text(
                json!({
                    "type": "response.completed",
                    "response": { "id": "run-qoder-1", "status": "completed" }
                })
                .to_string(),
            ))
            .await
            .expect("send completed");

            // Response 2: stream 1 action, wait briefly for companion.dsl.cancel from host,
            // then stream 2 more actions that MUST NOT leak.
            ws.send(WsMessage::Text(
                json!({
                    "type": "response.output_text.delta",
                    "response_id": "run-qoder-stop-2",
                    "delta": "wait 20\n",
                })
                .to_string(),
            ))
            .await
            .expect("send stop-2 first");

            // Read any incoming client cancel frame for up to 400 ms
            let deadline = tokio::time::Instant::now() + Duration::from_millis(400);
            while tokio::time::Instant::now() < deadline {
                if let Ok(Some(Ok(WsMessage::Text(raw)))) =
                    tokio::time::timeout(Duration::from_millis(40), ws.next()).await
                {
                    if let Ok(v) = serde_json::from_str::<Value>(&raw) {
                        if v["type"] == "response.cancel" {
                            let _ = upstream_cancel_tx.send(v).await;
                            break;
                        }
                    }
                }
            }

            ws.send(WsMessage::Text(
                json!({
                    "type": "response.output_text.delta",
                    "response_id": "run-qoder-stop-2",
                    "delta": "move 99,99\nclick 99,99\n",
                })
                .to_string(),
            ))
            .await
            .expect("send post-cancel delta");
            ws.send(WsMessage::Text(
                json!({
                    "type": "response.completed",
                    "response": { "id": "run-qoder-stop-2", "status": "completed" }
                })
                .to_string(),
            ))
            .await
            .expect("send stop-2 completed");
            tokio::time::sleep(Duration::from_millis(80)).await;
            let _ = ws.close(None).await;
        });

        // Stand up a real AppServerState + SessionHandle with SessionRole::Companion
        let root = tempfile::tempdir().expect("tempdir");
        let agent = Arc::new(Agent::new(AgentOptions {
            process_context: crate::test_process_context(),
            provider: Arc::new(fake_provider()),
            config: None,
            tools: None,
            web_fetch_page: None,
            browser_runtime: None,
            capability_roots: Vec::new(),
            cwd: Some(root.path().display().to_string()),
            deps: EngineDepsOverrides::default(),
            compactor: None,
            approval_handler: None,
            approval_reviewer: None,
            elicit_handler: None,
            credential_store: None,
            hooks: Vec::new(),
            observer: None,
            logger: None,
            pricing: None,
            agents: None,
            include_default_agents: None,
            skills: None,
            output_styles: None,
            workflows: None,
            mcp_catalog: None,
            plugin_catalog: None,
            lsp_servers: None,
            agent_memory: None,
            mcp_clients: None,
            mcp_server_configs: Vec::new(),
            mcp_tools: None,
            refresh_tools: None,
            system_prompt_provider: None,
            plugins: Vec::new(),
            plugin_load_report: None,
        }));
        let create_session: crate::lifecycle::CreateSession = Arc::new(move |ctx| {
            let agent = agent.clone();
            Box::pin(async move {
                let session = agent.start_session(StartSessionOptions {
                    id: ctx.init.thread_id.clone(),
                    session_role: Some(SessionRole::Companion),
                    durable_permissions: Some(ctx.durable_permissions),
                    approval_handler: Some(ctx.approval_handler),
                    elicit_handler: Some(ctx.elicit_handler),
                    mcp_elicitation_presenter: Some(ctx.mcp_elicitation_presenter),
                    permission_mode: Some(ExternalPermissionMode::BypassPermissions),
                    ..Default::default()
                });
                Ok(session)
            })
        });

        let (client_side, server_side) = tokio::io::duplex(1 << 20);
        let (server_read, server_write) = tokio::io::split(server_side);
        let (client_read, mut client_write) = tokio::io::split(client_side);
        let (obs_tx, obs_rx) = tokio::sync::oneshot::channel();
        let options = super::super::AppServerOptions {
            windows_sandbox_context: None,
            create_session,
            credential_store: None,
            lifecycle: None,
            plugin_admin: None,
            permission_rules_path: Some(root.path().join("permissions.json")),
            config_path: Some(root.path().join("config.json")),
            startup_init_ack_budget: None,
            session_unload_delay: None,
        };
        let app_server_task = tokio::spawn(async move {
            crate::app_server::service::run_app_server_observed(
                server_read,
                server_write,
                options,
                obs_tx,
            )
            .await;
        });

        let state = obs_rx.await.expect("observed AppServerState");
        let mut lines = BufReader::new(client_read).lines();
        for req in [
            json!({"id": 1, "method": "initialize", "params": {"productEvents": true}}),
            json!({"id": 2, "method": "session/start", "params": {"sessionId": "companion-run-test", "init": {"cwd": root.path().display().to_string(), "sessionRole": "companion"}}}),
        ] {
            client_write
                .write_all(format!("{req}\n").as_bytes())
                .await
                .expect("write rpc");
            client_write.flush().await.expect("flush rpc");
        }

        // Wait for session/start response (id == 2) and read the engine-assigned sessionId
        let session_id = loop {
            let line = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
                .await
                .expect("rpc timeout")
                .expect("read line")
                .expect("eof");
            let msg: Value = serde_json::from_str(&line).expect("json");
            if msg["id"] == 2 {
                assert!(msg["error"].is_null(), "session/start failed: {msg}");
                break msg["result"]["sessionId"]
                    .as_str()
                    .expect("sessionId in session/start result")
                    .to_string();
            }
        };

        let session = {
            let guard = state.sessions.lock().unwrap();
            guard
                .get(&session_id)
                .expect("live companion session")
                .clone()
        };
        let core = session
            .ps
            .realtime_session()
            .await
            .expect("realtime core session");
        assert_eq!(core.session_role(), Some(SessionRole::Companion));

        let mut prov = source(if multimodal {
            Protocol::Multimodal
        } else {
            Protocol::Qoder
        });
        let ws_base = reqwest::Url::parse(&format!("http://{addr}/")).expect("ws base url");
        prov.base_url = ws_base.clone();
        prov.sideband_base_url = ws_base;

        let params = wire::RealtimeStartParams {
            session_id: session_id.clone(),
            request_id: "req-run-e2e-1".to_string(),
            offer_sdp: None,
            transport: None,
            voice: None,
            instructions: None,
            reasoning_effort: None,
            auth_mode: None,
            model_provider_id: None,
            protocol: None,
            flush_transcript_tail_on_session_end: false,
        };
        let (cmd_tx, cmd_rx) = mpsc::channel(16);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (ready_tx, ready_rx) = watch::channel(None);
        let (done_tx, done_rx) = watch::channel(None);
        let handle = Arc::new(RealtimeHandle {
            protocol: prov.protocol,
            prewarm_source: prov.clone(),
            prewarm_key: PrewarmKey {
                auth_mode: None,
                model_provider_id: None,
                proxy_generation: 0,
            },
            request_id: params.request_id.clone(),
            commands: cmd_tx.clone(),
            cancel: cancel_tx,
            ready: ready_rx,
            done: done_rx,
            done_sender: done_tx,
            finalization: tokio::sync::Mutex::new(None),
            ownership: Mutex::new(ResponseOwnership::default()),
            video: std::sync::OnceLock::new(),
            pending_preframe: Mutex::new(None),
            terminal_error_published: std::sync::atomic::AtomicBool::new(false),
        });

        let frame_rpc = |seq: u64| {
            use base64::{engine::general_purpose::STANDARD, Engine};
            json!({"id":10+seq,"method":"session/realtimeAppendVideo","params":{
              "sessionId":session_id,"requestId":"req-run-e2e-1","streamId":"stream-a","seq":seq,"keyframe":seq==1,
              "capturedAtMs": chrono::Utc::now().timestamp_millis(),"imageBase64":STANDARD.encode(video_sample(seq as u8))
            }})
        };
        if multimodal {
            state
                .realtime
                .sessions
                .lock()
                .unwrap()
                .insert(session_id.clone(), handle.clone());
            let input = serde_json::from_value(frame_rpc(1)["params"].clone()).unwrap();
            assert!(append_video(&state, input).is_err());
        }
        let mut received_audio = false;
        let run_task = tokio::spawn(run(
            CallContext {
                state: state.clone(),
                session,
                handle,
                core,
                source: prov,
                params,
                provider_ms: 0,
            },
            cmd_rx,
            cancel_rx,
            ready_tx,
        ));

        let mut resp1_actions: Vec<Value> = Vec::new();
        let mut resp1_first_at_ms: Option<u64> = None;
        let mut resp1_completed_at_ms: Option<u64> = None;
        let mut received_timings = false;
        let mut normalized_captions = 0usize;
        let mut resp2_actions: Vec<Value> = Vec::new();
        let mut resp2_cancelled_event = false;
        let mut sent_cancel = false;

        let collect_deadline = tokio::time::Instant::now() + Duration::from_secs(6);
        while tokio::time::Instant::now() < collect_deadline {
            let next = tokio::time::timeout(Duration::from_millis(500), lines.next_line()).await;
            let Ok(Ok(Some(line))) = next else {
                if run_task.is_finished() {
                    break;
                }
                continue;
            };
            let msg: Value = serde_json::from_str(&line).expect("valid rpc line");
            if msg["method"] != "session/realtimeEvent" {
                continue;
            }
            let ev = &msg["params"]["event"];
            match ev["type"].as_str().unwrap_or("") {
                "started" => {
                    assert!(ev["connectTimings"]["sdpPostMs"].is_u64());
                    assert!(ev["connectTimings"]["sidebandConnectMs"].is_u64());
                    received_timings = true;
                    if multimodal {
                        assert_eq!(ev["videoCodec"], video::CODEC);
                        let audio = json!({"id":5,"method":"session/realtimeAppendAudio","params":{"sessionId":session_id,"requestId":"req-run-e2e-1","audioBase64":"AQI="}});
                        client_write
                            .write_all(format!("{audio}\n{}\n", frame_rpc(1)).as_bytes())
                            .await
                            .unwrap();
                    }
                }
                "response.audio.delta" if multimodal => {
                    assert_eq!(ev["delta"], "AwQ=");
                    received_audio = true;
                    client_write
                        .write_all(format!("{}\n", frame_rpc(2)).as_bytes())
                        .await
                        .unwrap();
                }
                "companion.dsl.action" => {
                    let rid = ev["responseId"].as_str().unwrap_or("");
                    if rid == "run-qoder-1" {
                        if resp1_first_at_ms.is_none() {
                            resp1_first_at_ms = ev["dispatchedAtMs"].as_u64();
                        }
                        resp1_actions.push(ev.clone());
                    } else if rid == "run-qoder-stop-2" {
                        resp2_actions.push(ev.clone());
                        if !sent_cancel {
                            sent_cancel = true;
                            cmd_tx
                                .send(json!({
                                    "type": "companion.dsl.cancel",
                                    "responseId": "run-qoder-stop-2",
                                    "reason": "escape_stop"
                                }))
                                .await
                                .expect("send companion.dsl.cancel into run()");
                        }
                    }
                }
                "companion.dsl.completed" => {
                    if ev["responseId"] == "run-qoder-1" {
                        resp1_completed_at_ms = ev["completedAtMs"].as_u64();
                    }
                }
                "companion.dsl.cancelled" => {
                    if ev["responseIds"]
                        .as_array()
                        .is_some_and(|arr| arr.iter().any(|v| v == "run-qoder-stop-2"))
                    {
                        resp2_cancelled_event = true;
                    }
                }
                "response.output_audio_transcript.delta"
                | "response.output_audio_transcript.done"
                | "response.output_text.delta"
                | "response.output_text.done" => {
                    normalized_captions += 1;
                }
                _ => {}
            }
            if resp1_completed_at_ms.is_some() && resp2_cancelled_event && run_task.is_finished() {
                break;
            }
        }

        let _ = run_task.await;
        ws_server.await.unwrap();
        assert_eq!(received_audio, multimodal);
        drop(client_write);
        let _ = tokio::time::timeout(Duration::from_secs(2), app_server_task).await;

        assert!(received_timings, "startup must include transport timings");
        assert_eq!(
            resp1_actions.len(),
            4,
            "run() on Qoder protocol must publish all 4 companion.dsl.action events before normalizer continue"
        );
        assert_eq!(
            resp1_actions[2]["requiresConfirmation"], false,
            "key super+q must execute without local forced confirmation through run()"
        );
        assert_eq!(
            resp1_actions[3]["requiresConfirmation"], true,
            "explicit confirm command must require confirmation end-to-end through run()"
        );
        assert!(
            normalized_captions >= 1,
            "TranscriptNormalizer must continue emitting captions alongside DSL"
        );
        let lead_ms = resp1_completed_at_ms
            .expect("resp1 completed")
            .saturating_sub(resp1_first_at_ms.expect("resp1 first action"));
        assert!(
            lead_ms >= 300,
            "run() must dispatch first DSL action >= 300 ms before response.completed, got {lead_ms} ms"
        );
        assert!(
            resp2_cancelled_event,
            "run() must publish companion.dsl.cancelled"
        );
        assert_eq!(
            resp2_actions.len(),
            1,
            "zero actions may leak after companion.dsl.cancel inside run()"
        );
        assert!(upstream_cancel_rx.try_recv().is_ok());
    }

    #[test]
    fn companion_realtime_instructions_lock_identity_and_inject_local_clock() {
        let prompt = realtime_instructions_for_role(
            Some(klaus_agent_core::schemas::rollout::SessionRole::Companion),
            Protocol::Frameless,
            Some("Extra caller context"),
        );
        assert!(
            prompt.starts_with("IDENTITY LOCK: You are Klaus Screen Companion."),
            "identity lock must lead companion instructions: {prompt}"
        );
        assert!(
            prompt.contains("Current local date and time: "),
            "companion instructions must inject current local date/time: {prompt}"
        );
        let year = chrono::Local::now().format("%Y").to_string();
        assert!(
            prompt.contains(&year),
            "companion instructions must include current local year {year}: {prompt}"
        );
    }
}

//! Latest-only video lane on the realtime socket. A patch replaces the middle
//! of the previous JPEG, retaining prefixBytes and suffixBytes from its edges.
//! The receiver concatenates those ranges with the decoded data and can request
//! a fresh keyframe with input_video_buffer.reset. No image is re-encoded here.
use super::{wire, MAX_PREFRAME_BASE64_BYTES};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

pub(super) const CODEC: &str = "jpeg-splice-v1";

pub(super) struct Frame {
    stream: String,
    seq: u64,
    captured: u64,
    keyframe: bool,
    bytes: Vec<u8>,
}

impl Frame {
    pub(super) fn parse(input: wire::RealtimeAppendVideoParams) -> Result<Self, String> {
        if input.stream_id.is_empty()
            || input.stream_id.len() > 128
            || input.seq == 0
            || input.image_base64.len() > MAX_PREFRAME_BASE64_BYTES
        {
            return Err("Invalid realtime video frame".into());
        }
        let bytes = STANDARD
            .decode(input.image_base64)
            .map_err(|_| "Invalid frame encoding")?;
        let frame = Self {
            stream: input.stream_id,
            seq: input.seq,
            captured: input.captured_at_ms,
            keyframe: input.keyframe,
            bytes,
        };
        if !frame.fresh()
            || !frame.bytes.starts_with(&[0xff, 0xd8, 0xff])
            || !frame.bytes.ends_with(&[0xff, 0xd9])
        {
            return Err("Expected a fresh JPEG frame".into());
        }
        Ok(frame)
    }

    pub(super) fn preframe(&self) -> Option<super::PendingPreframe> {
        // Reuse the already compressed capture only when the task actually
        // needs it. Do not extend the video lane's freshness window.
        self.fresh().then(|| super::PendingPreframe {
            base64: STANDARD.encode(&self.bytes),
            mime_type: "image/jpeg".into(),
            summary: String::new(),
            captured_at: std::time::Instant::now(),
        })
    }

    fn fresh(&self) -> bool {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        self.captured <= now + 100 && now.saturating_sub(self.captured) <= 1500
    }
}

#[derive(Default)]
pub(super) struct Encoder {
    base: Option<Arc<Frame>>,
    last_keyframe: u64,
    sent: u64,
}

impl Encoder {
    pub(super) fn reset(&mut self) {
        self.base = None;
    }

    pub(super) fn encode(&mut self, frame: Arc<Frame>) -> Option<Value> {
        if !frame.fresh() {
            return None;
        }
        let mut prefix = 0;
        let mut suffix = 0;
        if let Some(base) = self
            .base
            .as_ref()
            .filter(|base| base.stream == frame.stream)
        {
            if frame.seq <= base.seq || frame.captured < base.captured {
                return None;
            }
            if !frame.keyframe && frame.captured - self.last_keyframe < 5000 {
                if frame.bytes == base.bytes {
                    return None;
                }
                prefix = frame
                    .bytes
                    .iter()
                    .zip(&base.bytes)
                    .take_while(|(a, b)| a == b)
                    .count();
                suffix = frame.bytes[prefix..]
                    .iter()
                    .rev()
                    .zip(base.bytes[prefix..].iter().rev())
                    .take_while(|(a, b)| a == b)
                    .count();
                if prefix + suffix < 64 {
                    prefix = 0;
                    suffix = 0;
                }
            }
        }
        let keyframe = prefix + suffix == 0;
        if keyframe {
            self.last_keyframe = frame.captured;
        }
        let data = STANDARD.encode(&frame.bytes[prefix..frame.bytes.len() - suffix]);
        let message = json!({"type":"input_video_buffer.append", "seq":self.sent + 1,
            "baseSeq": if keyframe { 0 } else { self.sent }, "capturedAtMs":frame.captured,
            "prefixBytes":prefix, "suffixBytes":suffix, "data":data});
        self.sent += 1;
        self.base = Some(frame);
        Some(message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(seq: u64, pixel: u8) -> Arc<Frame> {
        let mut bytes = vec![0xff, 0xd8, 0xff];
        bytes.extend([0; 128]);
        bytes.extend([pixel, 0xff, 0xd9]);
        Arc::new(Frame {
            stream: "display".into(),
            seq,
            captured: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64,
            keyframe: false,
            bytes,
        })
    }

    #[test]
    fn suppress_duplicates_reject_stale_frames_and_recover_from_reset() {
        let mut encoder = Encoder::default();
        assert_eq!(encoder.encode(sample(1, 1)).unwrap()["baseSeq"], 0);
        assert!(encoder.encode(sample(1, 2)).is_none());
        assert!(encoder.encode(sample(2, 1)).is_none());
        let mut stale = sample(3, 2);
        Arc::get_mut(&mut stale).unwrap().captured -= 2000;
        assert!(stale.preframe().is_none());
        assert!(encoder.encode(stale).is_none());
        let patch = encoder.encode(sample(4, 3)).unwrap();
        assert_eq!(patch["baseSeq"], 1);
        assert_eq!(patch["seq"], 2);
        encoder.reset();
        let recovery = encoder.encode(sample(5, 3)).unwrap();
        assert_eq!(recovery["baseSeq"], 0);
        assert_eq!(recovery["seq"], 3);
        let mut switched = sample(1, 4);
        Arc::get_mut(&mut switched).unwrap().stream = "other".into();
        assert_eq!(encoder.encode(switched).unwrap()["baseSeq"], 0);
    }
}

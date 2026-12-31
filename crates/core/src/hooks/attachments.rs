//! Per-dispatch files owned by the hook input, including background clones.
use crate::runtime_values::{
    runtime_codec, RuntimeCodecError, RuntimeDecode, RuntimeEncode, RuntimeEncoder, RuntimeJson,
    RuntimeObjectEncoder, RuntimeString,
};
use crate::schemas::content::ContentBlock;
use crate::store::media_pool;
use std::sync::Arc;
use tempfile::TempDir;

#[derive(Clone, Debug)]
pub struct HookAttachment {
    pub kind: RuntimeString,
    pub mime_type: RuntimeString,
    pub path: Option<RuntimeString>,
    _lease: Option<Arc<TempDir>>,
}

impl PartialEq for HookAttachment {
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind && self.mime_type == other.mime_type && self.path == other.path
    }
}

impl RuntimeEncode for HookAttachment {
    fn encode_runtime(&self, out: &mut RuntimeEncoder) -> Result<(), RuntimeCodecError> {
        let mut object = RuntimeObjectEncoder::new();
        object.field("type", &self.kind)?;
        object.field("mimeType", &self.mime_type)?;
        if let Some(path) = &self.path {
            object.field("path", path)?;
        } else {
            object.field("unavailable", &true)?;
        }
        out.emit(RuntimeJson::Object(object.finish()))
    }
}

impl RuntimeDecode for HookAttachment {
    fn decode_runtime(value: &RuntimeJson) -> Result<Self, RuntimeCodecError> {
        runtime_codec::decode_object(value, false, |object| {
            let _: Option<bool> = object.optional("unavailable", &[])?;
            Ok(Self {
                kind: object.required("type", &[])?,
                mime_type: object.required("mimeType", &[])?,
                path: object.optional("path", &[])?,
                _lease: None,
            })
        })
    }
}

pub(crate) async fn prepare(blocks: Vec<ContentBlock>) -> Vec<HookAttachment> {
    tokio::task::spawn_blocking(move || {
        let mut builder = tempfile::Builder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            builder.permissions(std::fs::Permissions::from_mode(0o700));
        }
        let dir = builder.tempdir().ok().map(Arc::new);
        let mut items = Vec::new();
        for (index, block) in blocks.into_iter().enumerate() {
            let (kind, mime_type, encoded) = match block {
                ContentBlock::Image(image) => ("image", image.mime_type, image.base64),
                ContentBlock::Document(doc) => ("document", doc.mime_type, doc.base64),
                _ => continue,
            };
            let path = dir.as_ref().and_then(|dir| {
                let data = encoded.try_to_utf8().ok()?;
                if kind == "image" {
                    let mime = mime_type.try_to_utf8().ok()?;
                    let image = media_pool::pool_base64_image_in(dir.path(), &data, Some(&mime))?;
                    return Some(image.path.into());
                }
                let bytes = media_pool::decode_base64_payload(&data)?;
                let file = dir.path().join(format!("document-{index}.pdf"));
                std::fs::write(&file, bytes).ok()?;
                Some(file.to_str()?.into())
            });
            items.push(HookAttachment {
                kind: kind.into(),
                mime_type,
                path,
                _lease: dir.clone(),
            });
        }
        items
    })
    .await
    .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schemas::content::DocumentBlock;

    #[tokio::test]
    async fn user_prompt_submit_background_lease_and_invalid_payload() {
        let document = |data: &str| {
            ContentBlock::Document(DocumentBlock {
                mime_type: "application/pdf".into(),
                base64: data.into(),
                filename: None,
                source_path: None,
            })
        };
        let items = prepare(vec![document("JVBERi0xLjQK"), document("!")]).await;
        let path = items[0].path.as_ref().unwrap().try_to_utf8().unwrap();
        let encoded = runtime_codec::encode_value(&items).unwrap();
        assert_eq!(encoded[1]["unavailable"], RuntimeJson::Bool(true));
        assert!(encoded[1].get("path").is_none());
        assert_eq!(
            runtime_codec::decode_value::<Vec<HookAttachment>>(&encoded).unwrap(),
            items
        );
        let background = items.clone();
        drop(items);
        assert_eq!(std::fs::read(&path).unwrap(), b"%PDF-1.4\n");
        drop(background);
        assert!(!std::path::Path::new(&path).exists());
    }
}

//! Validate the entire turn before reserving a session or touching its checkpoint.
use super::{invalid, AppState, Error, ProviderModelRef};
use agent_client_protocol::v1::schema::{
    ContentBlock, EmbeddedResourceResource, SystemPrompt, SystemPromptMode,
};
use bamboo_domain::{ImageUrlRef, MessagePart, Session};
use base64::Engine;
use image::{ImageFormat, ImageReader, Limits};
use std::io::Cursor;

/// Only an explicit connection grant can introduce instructions. Content
/// blocks on ordinary turns always stay on the user-input path.
pub(super) fn instructions(
    prompt: Option<SystemPrompt>,
    allowed: bool,
) -> Result<Option<std::sync::Arc<str>>, Error> {
    const LIMIT: usize = 8192;
    let Some(prompt) = prompt else {
        return Ok(None);
    };
    if !allowed || prompt.mode != SystemPromptMode::Append {
        return Err(invalid("ACP system prompt mode is unavailable"));
    }
    if !(1..=16).contains(&prompt.content.len()) {
        return Err(invalid("expected 1 to 16 instruction blocks"));
    }
    let mut text = String::new();
    for block in prompt.content {
        let ContentBlock::Text(block) = block else {
            return Err(invalid("ACP instructions require plain text"));
        };
        if !text.is_empty() {
            text.push('\n');
        }
        if block.text.len() > LIMIT.saturating_sub(text.len())
            || block.text.trim().is_empty()
            || block
                .text
                .chars()
                .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
        {
            return Err(invalid("invalid ACP instructions or over 8192 UTF-8 bytes"));
        }
        text.push_str(&block.text);
    }
    Ok(Some(text.into()))
}

const MAX_TEXT: usize = 1024 * 1024;
const MAX_ENCODED_IMAGES: usize = 8 * 1024 * 1024;
const MAX_IMAGES: usize = 4;
const MAX_BLOCKS: usize = 128;

// The general chat path can project images to a fallback model. ACP advertises
// native image delivery only for a positive declaration on the pinned route.
pub(super) async fn accepts_images(state: &AppState, target: &ProviderModelRef) -> bool {
    let Ok(provider) = state.provider_registry.provider_for_model(target) else {
        return false;
    };
    provider.vision_support_override(&target.model).await == Some(true)
        && provider.supports_vision(&target.model).await
}

pub(crate) enum Part {
    Text(String),
    Image { data: String, mime: &'static str },
}

fn validate_uri(uri: &str) -> Result<(), Error> {
    if uri.len() > 4096 || uri.chars().any(char::is_control) || url::Url::parse(uri).is_err() {
        return Err(invalid("invalid ACP resource URI"));
    }
    Ok(())
}

fn resource_text(resource: EmbeddedResourceResource) -> Result<String, Error> {
    let EmbeddedResourceResource::TextResourceContents(value) = resource else {
        return Err(invalid("ACP embedded resources must contain UTF-8 text"));
    };
    validate_uri(&value.uri)?;
    if let Some(raw) = value.mime_type {
        if raw.len() > 256 {
            return Err(invalid("oversized ACP resource MIME type"));
        }
        let mime = raw
            .parse::<mime::Mime>()
            .map_err(|_| invalid("invalid ACP resource MIME type"))?;
        if !(mime.type_() == mime::TEXT && mime.subtype() != mime::STAR
            || mime.essence_str() == "application/json")
            || mime
                .params()
                .any(|(name, value)| name != mime::CHARSET || value != mime::UTF_8)
        {
            return Err(invalid(
                "ACP resources require UTF-8 text/* or application/json",
            ));
        }
    }
    if value.text.contains('\0') || value.text.trim().is_empty() {
        return Err(invalid("empty or binary ACP text resource"));
    }
    // The URI is descriptive only. Never open it or forward it as a file reference.
    Ok(value.text)
}

fn check_image(data: &str, format: ImageFormat) -> Result<(), Error> {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(data)
        .map_err(|_| invalid("invalid base64 ACP image"))?;
    let mut reader = ImageReader::with_format(Cursor::new(bytes), format);
    let mut limits = Limits::default();
    limits.max_image_width = Some(4096);
    limits.max_image_height = Some(4096);
    limits.max_alloc = Some(64 * 1024 * 1024);
    reader.limits(limits);
    reader
        .decode()
        .map_err(|_| invalid("invalid or oversized ACP image for declared MIME type"))?;
    Ok(())
}

pub(super) async fn parse(
    blocks: Vec<ContentBlock>,
    images: bool,
) -> Result<(String, Vec<Part>), Error> {
    if blocks
        .iter()
        .any(|block| matches!(block, ContentBlock::Image(_)))
    {
        if !images {
            return Err(invalid(
                "native image input is unavailable for this ACP model",
            ));
        }
        // Keep decoding off the ACP event loop.
        return tokio::task::spawn_blocking(move || parse_blocks(blocks))
            .await
            .map_err(|_| Error::internal_error())?;
    }
    parse_blocks(blocks)
}

fn parse_blocks(blocks: Vec<ContentBlock>) -> Result<(String, Vec<Part>), Error> {
    let extended = blocks
        .iter()
        .any(|b| matches!(b, ContentBlock::Resource(_) | ContentBlock::Image(_)));
    if extended && blocks.len() > MAX_BLOCKS {
        return Err(invalid("ACP prompt exceeds 128 blocks"));
    }
    let multimodal = blocks.iter().any(|b| matches!(b, ContentBlock::Image(_)));
    let mut text = String::new();
    let mut has_text = false;
    let mut parts = Vec::new();
    let mut images = 0;
    let mut remaining = MAX_ENCODED_IMAGES;
    for part in blocks {
        let value = match part {
            ContentBlock::Text(text) => text.text,
            ContentBlock::ResourceLink(link) => format!("{} ({})", link.name, link.uri),
            ContentBlock::Resource(resource) => resource_text(resource.resource)?,
            ContentBlock::Image(image) => {
                images += 1;
                if images > MAX_IMAGES || image.data.len() > remaining {
                    return Err(invalid(
                        "ACP prompt exceeds 4 images or 8 MiB of base64 image data",
                    ));
                }
                remaining -= image.data.len();
                if let Some(uri) = &image.uri {
                    validate_uri(uri)?;
                }
                let (mime, format) = match image.mime_type.as_str() {
                    "image/png" => ("image/png", ImageFormat::Png),
                    "image/jpeg" => ("image/jpeg", ImageFormat::Jpeg),
                    _ => return Err(invalid("ACP images require image/png or image/jpeg")),
                };
                check_image(&image.data, format)?;
                parts.push(Part::Image {
                    data: image.data,
                    mime,
                });
                continue;
            }
            ContentBlock::Audio(_) => return Err(invalid("Bamboo ACP does not support audio")),
            _ => return Err(invalid("unsupported ACP content block")),
        };
        if has_text {
            text.push('\n');
        }
        if extended && text.len().saturating_add(value.len()) > MAX_TEXT {
            return Err(invalid("ACP prompt text exceeds 1 MiB"));
        }
        text.push_str(&value);
        has_text = true;
        if !multimodal {
            continue;
        }
        if let Some(Part::Text(previous)) = parts.last_mut() {
            previous.push('\n');
            previous.push_str(&value);
        } else {
            parts.push(Part::Text(value));
        }
    }
    if images == 0 && text.trim().is_empty() {
        return Err(invalid("empty ACP prompt"));
    }
    Ok((text, parts))
}

// Use the same attachment store for fresh turns and follow-ups through the Inbox.
pub(crate) async fn store_parts(
    state: &AppState,
    session: &Session,
    parts: &[Part],
) -> Result<Vec<MessagePart>, String> {
    let mut stored = Vec::with_capacity(parts.len());
    for part in parts {
        stored.push(match part {
            Part::Text(text) => MessagePart::Text { text: text.clone() },
            Part::Image { data, mime } => {
                let (_, url) = state
                    .session_store
                    .write_image_attachment(session, data, Some(mime))
                    .await
                    .map_err(|_| "could not store ACP image attachment")?;
                MessagePart::ImageUrl {
                    image_url: ImageUrlRef { url, detail: None },
                }
            }
        });
    }
    Ok(stored)
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_client_protocol::v1::schema::{ImageContent, TextContent};
    use serde_json::json;

    fn resource(mime: &str, text: &str) -> ContentBlock {
        serde_json::from_value(json!({"type":"resource","resource":{
            "uri":"urn:test:selection","mimeType":mime,"text":text
        }}))
        .unwrap()
    }

    #[test]
    fn bounded_text_preserves_whitespace_and_rejects_invalid_resources() {
        let selection = resource("text/markdown", "  unsaved\n");
        let (text, parts) = parse_blocks(vec![
            selection.clone(),
            ContentBlock::Text(TextContent::new("why?")),
        ])
        .unwrap();
        assert_eq!(text, "  unsaved\n\nwhy?");
        assert!(parts.is_empty());
        assert!(parse_blocks(vec![resource("text/plain", &"a".repeat(MAX_TEXT))]).is_ok());
        assert!(parse_blocks(vec![
            selection.clone(),
            resource("text/plain", &"a".repeat(MAX_TEXT))
        ])
        .is_err());
        assert!(parse_blocks(vec![selection; MAX_BLOCKS + 1]).is_err());
        for item in [
            resource("text/plain; charset=latin1", "bad encoding"),
            resource("not-mime", "invalid"),
            resource("text/plain", "binary\0data"),
            resource("text/plain", " "),
        ] {
            assert!(parse_blocks(vec![item]).is_err());
        }
    }

    #[test]
    fn images_require_valid_encoding_mime_dimensions_and_budget() {
        let jpeg = |width| {
            let mut bytes = Cursor::new(Vec::new());
            image::RgbImage::new(width, 1)
                .write_to(&mut bytes, ImageFormat::Jpeg)
                .unwrap();
            ContentBlock::Image(ImageContent::new(
                base64::engine::general_purpose::STANDARD.encode(bytes.into_inner()),
                "image/jpeg",
            ))
        };
        assert!(parse_blocks(vec![jpeg(1); MAX_IMAGES]).is_ok());
        assert!(parse_blocks(vec![jpeg(1); MAX_IMAGES + 1]).is_err());
        assert!(parse_blocks(vec![jpeg(4097)]).is_err());
        assert!(parse_blocks(vec![ContentBlock::Image(ImageContent::new(
            "a".repeat(MAX_ENCODED_IMAGES + 1),
            "image/jpeg"
        ))])
        .is_err());
        assert!(parse_blocks(vec![ContentBlock::Image(ImageContent::new(
            "YWJj",
            "image/png"
        ))])
        .is_err());
    }
}

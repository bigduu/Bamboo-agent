mod cache;
#[cfg(windows)]
mod line_extraction;
#[cfg(windows)]
mod reader;
#[cfg(windows)]
mod rewrite;

pub(super) use cache::ensure_session_image_ocr_cached;

#[cfg(windows)]
pub(super) use rewrite::rewrite_parts_to_ocr_text;

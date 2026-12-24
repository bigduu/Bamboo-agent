//! Pure classification and bounded decoding for authorized preview bytes.
//! Neither ZIP paths nor document relationships are resolved on the filesystem.
use std::collections::BTreeMap;
use std::io::{Cursor, Read};

use zip::ZipArchive;

const MIB: u64 = 1024 * 1024;
pub(crate) const MAX_TEXT: u64 = 2 * MIB;
pub(crate) const MAX_BINARY: u64 = 12 * MIB;
const MAX_PARTS: usize = 256;
const MAX_XML: u64 = 6 * MIB;
const WORD_MAIN: &str =
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml";
const OFFICE: &str = "application/vnd.lotus.office+json";

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Error {
    Unsupported,
    TooLarge,
}
use Error::{TooLarge, Unsupported};

type Preview = Result<(&'static str, Vec<u8>), Error>;
type Package = ZipArchive<Cursor<Vec<u8>>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Format {
    Text,
    Binary(&'static str),
    Word,
    Workbook,
    Slides,
    OpenDocument,
    Zip,
}

pub(crate) fn classify(ext: &str) -> Option<Format> {
    use Format::*;
    let mime = match ext {
        "docx" => return Some(Word),
        "xlsx" => return Some(Workbook),
        "pptx" => return Some(Slides),
        "odt" | "ods" | "odp" => return Some(OpenDocument),
        "zip" => return Some(Zip),
        "doc" => "application/msword",
        "ppt" => "application/vnd.ms-powerpoint",
        "xls" => "application/vnd.ms-excel",
        "pdf" => "application/pdf",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "bmp" => "image/bmp",
        "ico" => "image/x-icon",
        "avif" => "image/avif",
        "mp4" | "m4v" => "video/mp4",
        "mov" => "video/quicktime",
        "webm" => "video/webm",
        "ogv" => "video/ogg",
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "ogg" => "audio/ogg",
        "m4a" => "audio/mp4",
        "flac" => "audio/flac",
        "txt" | "md" | "mdx" | "markdown" | "rst" | "log" | "csv" | "tsv" | "json" | "jsonl"
        | "toml" | "yaml" | "yml" | "xml" | "sql" | "rs" | "py" | "ts" | "tsx" | "js" | "jsx"
        | "mjs" | "cjs" | "css" | "scss" | "go" | "swift" | "sh" | "bash" | "zsh" | "fish"
        | "c" | "h" | "cpp" | "hpp" | "cs" | "java" | "kt" | "rb" | "php" | "lua" | "vue"
        | "svelte" | "dart" | "diff" | "patch" | "htm" | "html" | "svg" => return Some(Text),
        _ => return None,
    };
    Some(Binary(mime))
}

impl Format {
    pub(crate) fn limit(self) -> u64 {
        match self {
            Self::Text => MAX_TEXT,
            Self::Binary(mime) if mime.starts_with("video/") => 48 * MIB,
            Self::Binary(mime) if mime.starts_with("audio/") => 24 * MIB,
            _ => MAX_BINARY,
        }
    }

    pub(crate) fn validate(self, bytes: Vec<u8>) -> Preview {
        if bytes.len() as u64 > self.limit() {
            return Err(TooLarge);
        }
        match self {
            Self::Text if !bytes.contains(&0) && std::str::from_utf8(&bytes).is_ok() => {
                Ok(("text/plain", bytes))
            }
            Self::Binary(mime) if matches_signature(mime, &bytes) => Ok((mime, bytes)),
            Self::Binary(_) | Self::Text => Err(Unsupported),
            _ => package_preview(self, bytes),
        }
    }
}

fn matches_signature(mime: &str, bytes: &[u8]) -> bool {
    let ftyp = bytes.len() >= 12 && bytes.get(4..8) == Some(b"ftyp");
    match mime {
        "application/msword" | "application/vnd.ms-powerpoint" | "application/vnd.ms-excel" => {
            bytes.starts_with(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1")
        }
        "application/pdf" => bytes.starts_with(b"%PDF-"),
        "image/png" => bytes.starts_with(b"\x89PNG\r\n\x1a\n"),
        "image/jpeg" => bytes.starts_with(b"\xff\xd8\xff"),
        "image/gif" => bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a"),
        "image/webp" => bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP"),
        "image/bmp" => bytes.starts_with(b"BM"),
        "image/x-icon" => bytes.starts_with(b"\0\0\x01\0"),
        "image/avif" => ftyp && matches!(bytes.get(8..12), Some(b"avif" | b"avis")),
        "video/mp4" | "audio/mp4" | "video/quicktime" => ftyp,
        "video/webm" => bytes.starts_with(b"\x1a\x45\xdf\xa3"),
        "video/ogg" | "audio/ogg" => bytes.starts_with(b"OggS"),
        "audio/mpeg" => bytes.starts_with(b"ID3") || matches!(bytes, [0xff, 0xe0..=0xff, ..]),
        "audio/wav" => bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WAVE"),
        "audio/flac" => bytes.starts_with(b"fLaC"),
        _ => false,
    }
}

fn package_preview(format: Format, bytes: Vec<u8>) -> Preview {
    let mut zip = ZipArchive::new(Cursor::new(bytes)).map_err(|_| Unsupported)?;
    if zip.len() > MAX_PARTS {
        return Err(TooLarge);
    }
    if format == Format::Zip {
        let mut names = String::new();
        for name in zip.file_names() {
            let name = name.map_err(|_| Unsupported)?;
            if name.contains(char::is_control) {
                return Err(Unsupported);
            }
            names.push_str(&name);
            names.push('\n');
            if names.len() as u64 > MAX_TEXT {
                return Err(TooLarge);
            }
        }
        return Ok(("text/plain", names.into_bytes()));
    }
    if format != Format::OpenDocument && zip.index_for_name("[Content_Types].xml").is_none() {
        return Err(Unsupported);
    }
    let mut remaining = MAX_XML;
    let mut parts = BTreeMap::new();
    let main = match format {
        Format::Word => {
            let mut limit = MAX_TEXT;
            let xml = read_xml(&mut zip, "word/document.xml", &mut limit)?;
            if !xml.contains("http://schemas.openxmlformats.org/wordprocessingml/2006/main")
                && !xml.contains("http://purl.oclc.org/ooxml/wordprocessingml/main")
            {
                return Err(Unsupported);
            }
            return Ok((WORD_MAIN, xml.into_bytes()));
        }
        Format::OpenDocument => "content.xml",
        Format::Workbook => "xl/workbook.xml",
        Format::Slides => "ppt/presentation.xml",
        _ => return Err(Unsupported),
    };
    let names: Vec<String> = zip
        .file_names_raw()
        .filter_map(|raw| std::str::from_utf8(raw).ok())
        .filter(|&name| {
            name == main
                || match format {
                    Format::Workbook => {
                        matches!(name, "xl/_rels/workbook.xml.rels" | "xl/sharedStrings.xml")
                            || numbered_xml(name, "xl/worksheets/sheet")
                    }
                    Format::Slides => {
                        name == "ppt/_rels/presentation.xml.rels"
                            || numbered_xml(name, "ppt/slides/slide")
                    }
                    _ => false,
                }
        })
        .map(str::to_owned)
        .collect();
    for name in names {
        let xml = read_xml(&mut zip, &name, &mut remaining)?;
        parts.insert(name, xml);
    }
    if !parts.contains_key(main) {
        return Err(Unsupported);
    }
    Ok((OFFICE, serde_json::to_vec(&parts).map_err(|_| Unsupported)?))
}

fn numbered_xml(name: &str, prefix: &str) -> bool {
    name.strip_prefix(prefix)
        .and_then(|n| n.strip_suffix(".xml"))
        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

fn read_xml(zip: &mut Package, name: &str, remaining: &mut u64) -> Result<String, Error> {
    let entry = zip.by_name(name).map_err(|_| Unsupported)?;
    if !entry.is_file() || entry.encrypted() || entry.name_raw() != name.as_bytes() {
        return Err(Unsupported);
    }
    let size = entry.size();
    if size > *remaining {
        return Err(TooLarge);
    }
    let mut xml = String::new();
    entry
        .take(*remaining + 1)
        .read_to_string(&mut xml)
        .map_err(|_| Unsupported)?;
    if xml.len() as u64 > *remaining {
        return Err(TooLarge);
    }
    if xml.len() as u64 != size
        || !xml
            .trim_start_matches('\u{feff}')
            .trim_start()
            .starts_with('<')
        || xml.contains('\0')
        || xml.contains("<!DOCTYPE")
        || xml.contains("<!ENTITY")
    {
        return Err(Unsupported);
    }
    *remaining -= size;
    Ok(xml)
}

#[cfg(test)]
mod tests;

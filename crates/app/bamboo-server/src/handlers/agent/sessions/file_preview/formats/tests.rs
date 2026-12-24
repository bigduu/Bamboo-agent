use super::*;
use std::io::Write;

fn preview(ext: &str, bytes: &[u8]) -> Preview {
    classify(ext).unwrap().validate(bytes.to_vec())
}

fn package(parts: &[(&str, &str)]) -> Vec<u8> {
    let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
    for &(name, xml) in parts {
        writer
            .start_file(name, zip::write::SimpleFileOptions::default())
            .unwrap();
        writer.write_all(xml.as_bytes()).unwrap();
    }
    writer.finish().unwrap().into_inner()
}

#[test]
fn active_sources_are_only_plain_utf8_text() {
    for extension in [
        "html", "svg", "xml", "js", "tsv", "csv", "json", "yml", "log",
    ] {
        let source = b"<script>hello</script>";
        assert_eq!(
            preview(extension, source),
            Ok(("text/plain", source.to_vec()))
        );
        assert_eq!(preview(extension, &[0xff]), Err(Unsupported));
        assert_eq!(preview(extension, b"x\0y"), Err(Unsupported));
    }
    assert!(classify("exe").is_none());
}

#[test]
fn media_and_legacy_office_require_signatures_and_matching_limits() {
    let ole = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1".as_slice();
    let mp4 = b"\0\0\0\x18ftypisom".as_slice();
    for (ext, mime, bytes, limit) in [
        ("doc", "application/msword", ole, 12),
        ("xls", "application/vnd.ms-excel", ole, 12),
        ("ppt", "application/vnd.ms-powerpoint", ole, 12),
        ("bmp", "image/bmp", b"BM", 12),
        ("avif", "image/avif", b"\0\0\0\x18ftypavif", 12),
        ("ico", "image/x-icon", b"\0\0\x01\0", 12),
        ("mp4", "video/mp4", mp4, 48),
        ("m4v", "video/mp4", mp4, 48),
        ("mov", "video/quicktime", b"\0\0\0\x18ftypqt  ", 48),
        ("webm", "video/webm", b"\x1a\x45\xdf\xa3", 48),
        ("ogv", "video/ogg", b"OggS", 48),
        ("mp3", "audio/mpeg", b"ID3", 24),
        ("wav", "audio/wav", b"RIFF1234WAVE", 24),
        ("ogg", "audio/ogg", b"OggS", 24),
        ("m4a", "audio/mp4", b"\0\0\0\x18ftypM4A ", 24),
        ("flac", "audio/flac", b"fLaC", 24),
    ] {
        assert_eq!(preview(ext, bytes), Ok((mime, bytes.to_vec())));
        assert_eq!(preview(ext, b"renamed"), Err(Unsupported));
        assert_eq!(classify(ext).unwrap().limit(), limit * MIB);
    }
    assert_eq!(preview("wav", b"RIFF1234WEBP"), Err(Unsupported));
    assert_eq!(preview("avif", mp4), Err(Unsupported));
}

#[test]
fn office_exposes_only_the_allowlisted_parts_of_the_selected_format() {
    let zip = package(&[
        ("[Content_Types].xml", "<Types/>"),
        ("ppt/presentation.xml", "<presentation/>"),
        ("ppt/_rels/presentation.xml.rels", "<rels/>"),
        ("ppt/slides/slide12.xml", "<slide/>"),
        ("ppt/slides/slideevil.xml", "<other/>"),
        ("xl/workbook.xml", "<workbook/>"),
        ("xl/_rels/workbook.xml.rels", "<rels/>"),
        ("xl/worksheets/sheet2.xml", "<sheet/>"),
        ("xl/sharedStrings.xml", "<strings/>"),
        ("xl/worksheets/sheet2.xml.rels", "<external/>"),
        ("content.xml", "<content/>"),
        ("private.txt", "do not expose"),
    ]);
    let read = |ext| {
        let (mime, bytes) = preview(ext, &zip).unwrap();
        assert_eq!(mime, OFFICE);
        serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()
    };
    assert_eq!(
        read("pptx"),
        serde_json::json!({
            "ppt/presentation.xml": "<presentation/>",
            "ppt/_rels/presentation.xml.rels": "<rels/>",
            "ppt/slides/slide12.xml": "<slide/>"
        })
    );
    assert_eq!(
        read("xlsx"),
        serde_json::json!({
            "xl/workbook.xml": "<workbook/>",
            "xl/_rels/workbook.xml.rels": "<rels/>",
            "xl/worksheets/sheet2.xml": "<sheet/>",
            "xl/sharedStrings.xml": "<strings/>"
        })
    );
    for ext in ["odt", "ods", "odp"] {
        assert_eq!(read(ext), serde_json::json!({"content.xml":"<content/>"}));
    }
    let (mime, bytes) = preview("zip", &zip).unwrap();
    assert_eq!(mime, "text/plain");
    let listing = String::from_utf8(bytes).unwrap();
    assert!(listing.lines().any(|line| line == "private.txt"));
    assert!(!listing.contains("do not expose"));
}

#[test]
fn office_rejects_missing_parts_and_limits_total_inflation_and_entry_count() {
    let types = ("[Content_Types].xml", "<Types/>");
    assert_eq!(preview("xlsx", &package(&[types])), Err(Unsupported));
    assert_eq!(
        preview("ods", &package(&[("content.xml", "<!ENTITY a>")])),
        Err(Unsupported)
    );
    let large = "<x/>".repeat(MAX_XML as usize / 4);
    let zip = package(&[
        types,
        ("xl/workbook.xml", "<x/>"),
        ("xl/sharedStrings.xml", &large),
    ]);
    assert_eq!(preview("xlsx", &zip), Err(TooLarge));

    let names: Vec<_> = (0..=MAX_PARTS).map(|i| format!("file{i}")).collect();
    let entries: Vec<_> = names.iter().map(|name| (name.as_str(), "")).collect();
    assert_eq!(preview("zip", &package(&entries)), Err(TooLarge));
}

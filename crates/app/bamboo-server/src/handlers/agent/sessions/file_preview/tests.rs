use super::*;
use actix_web::{test as http, App};
use bamboo_domain::{Session, Storage, WorkspaceBinding};
use formats::{MAX_BINARY, MAX_TEXT};
use serde_json::{json, Value};
use std::fs;

const URI: &str = "/api/v1/sessions/preview-chat/file-preview";
const MAIN_XML: &str = r#"<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"><w:body><w:p><w:r><w:t>发布计划</w:t></w:r></w:p></w:body></w:document>"#;

fn docx(body: &[u8]) -> Vec<u8> {
    use std::io::Write;
    let mut archive = zip::ZipWriter::new(io::Cursor::new(Vec::new()));
    for (path, bytes) in [
        ("[Content_Types].xml", b"<Types/>".as_slice()),
        ("word/document.xml", body),
        ("word/comments.xml", b"private notes".as_slice()),
    ] {
        archive
            .start_file(path, zip::write::SimpleFileOptions::default())
            .unwrap();
        archive.write_all(bytes).unwrap();
    }
    archive.finish().unwrap().into_inner()
}

fn local(body: &Value) -> http::TestRequest {
    http::TestRequest::post()
        .uri(URI)
        .peer_addr("127.0.0.1:1234".parse().unwrap())
        .insert_header((header::HOST, "localhost"))
        .set_json(body)
}

#[actix_web::test]
async fn preview_uses_the_persisted_worktree_for_local_and_authenticated_remote_reads() {
    let _key = bamboo_config::encryption::set_test_encryption_key([0x37; 32]);
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path().canonicalize().unwrap();
    let state = web::Data::new(AppState::new(home.clone()).await.unwrap());
    let root = home.join("workspaces").join("original tree");
    let other = home.join("workspaces").join("other");
    for (dir, contents) in [(&root, "# 进度"), (&other, "wrong worktree")] {
        fs::create_dir_all(dir.join("reports")).unwrap();
        fs::write(dir.join("reports/本周 note.md"), contents).unwrap();
    }
    let pdf = root.join("reports/报告 1.pdf");
    fs::write(&pdf, b"%PDF-1.7\nfixture").unwrap();
    let word = root.join("reports/春季发布 1.DOCX");
    fs::write(&word, docx(MAIN_XML.as_bytes())).unwrap();
    fs::write(root.join("web.html"), "<b>html</b>").unwrap();
    fs::write(root.join("renamed.pdf"), "not a document").unwrap();
    fs::File::create(root.join("big.log"))
        .unwrap()
        .set_len(MAX_TEXT + 1)
        .unwrap();
    let mut session = Session::new("preview-chat", "model");
    let mut unbound = session.clone();
    let workspace = path_to_display_string(&root);
    session.set_workspace_path_meta(&workspace);
    state.session_store.save_session(&session).await.unwrap();
    state.workspace_resolver.publish_resolved_workspace(
        &session.id,
        other.clone(),
        "preview_fixture",
    );
    let source = home.join("sessions/preview-chat/session.json");
    let before = fs::read(&source).unwrap();

    let app = http::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::agent_routes),
    )
    .await;
    let request = json!({"expected_created_at":session.created_at,"expected_workspace":workspace,
        "path":"./reports/本周 note.md"});
    let response = http::call_service(&app, local(&request).to_request()).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get(header::CACHE_CONTROL).unwrap(),
        "no-store"
    );
    assert_eq!(
        response.headers().get(header::CONTENT_TYPE).unwrap(),
        "text/plain"
    );
    assert_eq!(
        response.headers().get(header::CONTENT_DISPOSITION).unwrap(),
        "attachment"
    );
    assert_eq!(
        http::read_body(response).await.as_ref(),
        "# 进度".as_bytes()
    );

    let mut html = request.clone();
    html["path"] = json!("web.html");
    let response = http::call_service(&app, local(&html).to_request()).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get(header::CONTENT_TYPE).unwrap(),
        "text/plain"
    );
    assert_eq!(http::read_body(response).await.as_ref(), b"<b>html</b>");

    let mut word_request = request.clone();
    word_request["path"] = json!(path_to_display_string(&word));
    let response = http::call_service(&app, local(&word_request).to_request()).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get(header::CONTENT_TYPE).unwrap(),
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"
    );
    assert_eq!(
        response.headers().get(header::CACHE_CONTROL).unwrap(),
        "no-store"
    );
    assert_eq!(
        response.headers().get(header::CONTENT_DISPOSITION).unwrap(),
        "attachment"
    );
    assert_eq!(
        http::read_body(response).await.as_ref(),
        MAIN_XML.as_bytes()
    );

    for (path, status) in [
        ("reports/missing.txt", StatusCode::NOT_FOUND),
        ("../other/reports/本周 note.md", StatusCode::FORBIDDEN),
        (".git/config.txt", StatusCode::FORBIDDEN),
        ("not-supported.exe", StatusCode::UNSUPPORTED_MEDIA_TYPE),
        ("renamed.pdf", StatusCode::UNSUPPORTED_MEDIA_TYPE),
        ("big.log", StatusCode::PAYLOAD_TOO_LARGE),
    ] {
        let mut body = request.clone();
        body["path"] = json!(path);
        let response = http::call_service(&app, local(&body).to_request()).await;
        assert_eq!(response.status(), status, "{path}");
        assert!(http::read_body(response).await.is_empty());
    }
    for (key, value, status) in [
        (
            "expected_created_at",
            json!("2020-01-01T00:00:00Z"),
            StatusCode::CONFLICT,
        ),
        (
            "expected_workspace",
            json!(path_to_display_string(&other)),
            StatusCode::CONFLICT,
        ),
        (
            "path",
            json!(path_to_display_string(&other.join("reports/本周 note.md"))),
            StatusCode::FORBIDDEN,
        ),
    ] {
        let mut body = request.clone();
        body[key] = value;
        assert_eq!(
            http::call_service(&app, local(&body).to_request())
                .await
                .status(),
            status
        );
    }
    let mut remote = request.clone();
    remote["path"] = json!(path_to_display_string(&pdf));
    let from_remote = || {
        http::TestRequest::post()
            .uri(URI)
            .peer_addr("203.0.113.9:1234".parse().unwrap())
            .insert_header((header::HOST, "bamboo.example.com"))
            .set_json(&remote)
    };
    assert_eq!(
        http::call_service(&app, from_remote().to_request())
            .await
            .status(),
        StatusCode::UNAUTHORIZED
    );

    let (device, token) = crate::handlers::settings::issue_device_token("preview-device");
    let device_id = device.device_id.clone();
    state.config.write().await.access_control = Some(bamboo_config::AccessControlConfig {
        devices: vec![device],
        ..Default::default()
    });
    let response = http::call_service(
        &app,
        from_remote()
            .insert_header((header::AUTHORIZATION, format!("Bearer {token}")))
            .insert_header(("x-device-id", device_id.as_str()))
            .to_request(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get(header::CONTENT_TYPE).unwrap(),
        "application/pdf"
    );
    assert_eq!(
        http::read_body(response).await.as_ref(),
        b"%PDF-1.7\nfixture"
    );
    assert_eq!(fs::read(source).unwrap(), before);
    assert_eq!(fs::read(&pdf).unwrap(), b"%PDF-1.7\nfixture");
    assert_eq!(
        fs::read_to_string(root.join("reports/本周 note.md")).unwrap(),
        "# 进度"
    );

    // Register the original worktree as a secondary root, leaving a
    // different file under the same relative path in the Project default.
    let project = state
        .project_store
        .create_with_project_path(
            "Reports",
            None,
            path_to_display_string(&other),
            vec![WorkspaceBinding {
                path: workspace.clone(),
                label: None,
                git_common_dir: None,
            }],
        )
        .unwrap();
    assert_eq!(
        http::call_service(&app, local(&request).to_request())
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        http::call_service(&app, local(&word_request).to_request())
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    session.set_project_id_meta(project.id.to_string());
    session.metadata_version += 1;
    state.session_store.save_session(&session).await.unwrap();
    assert_eq!(
        http::call_service(&app, local(&request).to_request())
            .await
            .status(),
        StatusCode::CONFLICT
    );
    let mut assigned = request.clone();
    assigned["expected_project_id"] = json!(project.id);
    let response = http::call_service(&app, local(&assigned).to_request()).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        http::read_body(response).await.as_ref(),
        "# 进度".as_bytes()
    );

    session.set_workspace_path_meta(path_to_display_string(&other));
    session.metadata_version += 1;
    state.session_store.save_session(&session).await.unwrap();
    assert_eq!(
        http::call_service(&app, local(&assigned).to_request())
            .await
            .status(),
        StatusCode::CONFLICT
    );
    unbound.metadata_version = session.metadata_version + 1;
    state.session_store.save_session(&unbound).await.unwrap();
    assert_eq!(
        http::call_service(&app, local(&request).to_request())
            .await
            .status(),
        StatusCode::CONFLICT
    );
}

#[test]
fn project_ownership_is_checked_at_both_the_root_and_the_file() {
    let home = tempfile::tempdir().unwrap();
    let store = ProjectStore::open(home.path()).unwrap();
    let work = tempfile::tempdir().unwrap();
    let parent = PathBuf::from(path_to_display_string(&work.path().canonicalize().unwrap()));
    let root = parent.join("nested");
    fs::create_dir(&root).unwrap();
    let project = store
        .create_with_project_path("Preview", None, root.to_string_lossy(), Vec::new())
        .unwrap();
    let path = root.join("example.rs");
    check_ownership(&store, Some(&project.id), &root, &path).unwrap();
    assert_eq!(
        check_ownership(&store, None, &parent, &path),
        Err(StatusCode::FORBIDDEN)
    );
    assert_eq!(
        check_ownership(&store, Some(&project.id), &parent, &path),
        Err(StatusCode::FORBIDDEN)
    );
}

#[test]
fn docx_rejects_invalid_packages_and_limits_both_compressed_and_expanded_data() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let path = Path::new("report.docx");
    let read = || {
        let (format, file) = open_preview(&root, path)?;
        read_preview(format, file)
    };
    for data in [
        b"renamed".to_vec(),
        docx(b"\xff"),
        docx(b"<html/>"),
        docx(format!("<!DOCTYPE document>{MAIN_XML}").as_bytes()),
    ] {
        fs::write(root.join(path), data).unwrap();
        assert_eq!(read(), Err(StatusCode::UNSUPPORTED_MEDIA_TYPE));
    }
    fs::write(root.join(path), docx(&vec![b' '; MAX_TEXT as usize + 1])).unwrap();
    assert_eq!(read(), Err(StatusCode::PAYLOAD_TOO_LARGE));
    fs::File::create(root.join(path))
        .unwrap()
        .set_len(MAX_BINARY + 1)
        .unwrap();
    assert_eq!(read(), Err(StatusCode::PAYLOAD_TOO_LARGE));
}

#[test]
fn only_bounded_regular_files_with_matching_content_are_returned() {
    fn read(root: &Path, path: &Path) -> Preview {
        let (format, file) = open_preview(root, path)?;
        read_preview(format, file)
    }
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    fs::write(root.join("image.png"), b"\x89PNG\r\n\x1a\nfixture").unwrap();
    assert_eq!(read(&root, Path::new("image.png")).unwrap().0, "image/png");
    fs::write(root.join("binary.txt"), [0, 1, 2]).unwrap();
    assert_eq!(
        read(&root, Path::new("binary.txt")),
        Err(StatusCode::UNSUPPORTED_MEDIA_TYPE)
    );
    fs::write(root.join("code.rs"), "fn main() {}").unwrap();
    fs::hard_link(root.join("code.rs"), root.join("copy.rs")).unwrap();
    assert_eq!(
        read(&root, Path::new("copy.rs")),
        Err(StatusCode::FORBIDDEN)
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let other = tempfile::tempdir().unwrap();
        fs::write(other.path().join("out.txt"), "unrelated").unwrap();
        symlink(other.path(), root.join("redirect")).unwrap();
        symlink(other.path().join("out.txt"), root.join("link.txt")).unwrap();
        assert_eq!(
            read(&root, Path::new("link.txt")),
            Err(StatusCode::FORBIDDEN)
        );
        assert_eq!(
            read(&root, Path::new("redirect/out.txt")),
            Err(StatusCode::FORBIDDEN)
        );
    }
}

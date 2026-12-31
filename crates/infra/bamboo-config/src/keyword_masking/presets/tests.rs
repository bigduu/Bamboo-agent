use super::*;

fn policy(categories: &[Category]) -> Presets {
    Presets {
        actions: categories
            .iter()
            .copied()
            .map(|c| (c, Action::Mask))
            .collect(),
        accounts: vec!["demo_user".into()],
        folder_names: vec!["示例项目".into(), "Demo Space".into()],
        ..Default::default()
    }
}

fn redact(p: &Presets, s: &str) -> String {
    let mut out = s.to_owned();
    let detections = p.detect(s).unwrap().masks;
    for hit in detections.into_iter().rev() {
        out.replace_range(hit.range, &format!("[{}]", hit.category.label()));
    }
    out
}

#[test]
fn local_path_segments_preserve_shape() {
    let p = policy(&[Category::Path]);
    for (s, expected) in [
        (
            "/Users/demo_user/work/示例项目/code.rs",
            "/Users/[PATH]/work/[PATH]/code.rs",
        ),
        ("/home/test-user/src/run.sh", "/home/[PATH]/src/run.sh"),
        (
            r"C:\Users\Demo User\Demo Space\docs\x.md",
            r"C:\Users\[PATH]\[PATH]\docs\x.md",
        ),
        (r"D:\work\示例项目\lib.rs", r"D:\work\[PATH]\lib.rs"),
        ("~/Demo Space/src/index.ts", "~/[PATH]/src/index.ts"),
        (
            "demo_user /homework/demo_user/src /srv/app/data.json",
            "demo_user /homework/demo_user/src /srv/app/data.json",
        ),
    ] {
        assert_eq!(redact(&p, s), expected);
    }
}

#[test]
fn private_folders_in_relative_file_mentions_keep_token_boundaries() {
    let mut p = policy(&[Category::Path]);
    for (text, expected) in [
        ("@Demo Space/docs/note.md", "@[PATH]/docs/note.md"),
        (r"读取 @示例项目\资料.txt", r"读取 @[PATH]\资料.txt"),
        (
            "@Demo Space/docs/示例项目/图.png",
            "@[PATH]/docs/[PATH]/图.png",
        ),
        (
            "@./Demo Space/a @docs/Demo Space/b",
            "@./[PATH]/a @docs/[PATH]/b",
        ),
        ("Demo Space 及 @Demo Space", "Demo Space 及 @Demo Space"),
        (
            "@Demo Space-other/note @示例项目二/a",
            "@Demo Space-other/note @示例项目二/a",
        ),
        ("user@示例项目/docs", "user@示例项目/docs"),
    ] {
        assert_eq!(redact(&p, text), expected, "{text}");
    }
    // The preceding prose can overlap the start of a valid reference.
    p.folder_names.push("dev @dev".into());
    assert_eq!(redact(&p, "dev @dev @dev/note.md"), "dev @[PATH]/note.md");
    for action in [Action::Warn, Action::Block] {
        p.actions.insert(Category::Path, action);
        let findings = p.detect("Read @Demo Space/a").unwrap();
        assert_eq!(findings.counts[&Category::Path], 1);
        assert!(findings.masks.is_empty());
        assert_eq!(findings.blocked, action == Action::Block);
    }
}

#[test]
fn configured_account_and_explicit_names_are_separate() {
    let p = policy(&[Category::Username]);
    assert_eq!(
        redact(&p, "demo_user demo_user2 /Users/demo_user/file"),
        "[USER] demo_user2 /Users/[USER]/file"
    );
    let p = policy(&[Category::Person]);
    assert_eq!(
        redact(&p, "姓名：林小青，Name: Test Person. May release demo_user"),
        "姓名：[PERSON]，Name: [PERSON]. May release demo_user"
    );
}

#[test]
fn contact_and_address_categories_are_independent() {
    let p = policy(&[Category::Email, Category::Phone]);
    assert_eq!(
        redact(&p, "邮箱demo+tag@example.invalid，电话 +1 (202) 555-0102"),
        "邮箱[EMAIL]，电话 [PHONE]"
    );
    assert_eq!(
        redact(&p, "订单 123456789012345678, demo@example, ref-A1234567890"),
        "订单 123456789012345678, demo@example, ref-A1234567890"
    );
    let p = policy(&[Category::Address]);
    assert_eq!(
        redact(
            &p,
            "地址：示例市测试区样例路42号；Address: 123 Example Street."
        ),
        "地址：[ADDRESS]；Address: [ADDRESS]."
    );
}

#[test]
fn generated_mainland_ids_require_real_dates_check_digits_and_boundaries() {
    let p = policy(&[Category::ChinaResidentId]);
    // Reserved synthetic county suffix 9999. Check digits computed independently.
    assert_eq!(redact(&p, "证件119999200002290015。"), "证件[CN_ID]。");
    for s in [
        "119999200002290016",
        "119999200102290012",
        "999999200002290019",
        "0119999200002290015",
        "orderA119999200002290015B",
    ] {
        assert_eq!(redact(&p, s), s);
    }
}

#[test]
fn credentials_take_precedence_and_ranges_are_non_overlapping() {
    let p = policy(&[Category::Credential, Category::Email]);
    assert_eq!(
        redact(&p, "password=\"demo@example.invalid\" token=demo-value"),
        "password=\"[CREDENTIAL]\" token=[CREDENTIAL]"
    );
    assert_eq!(
        redact(&p, "Authorization: Bearer demo_value-123"),
        "Authorization: Bearer [CREDENTIAL]"
    );
    assert_eq!(
        redact(
            &p,
            "-----BEGIN PRIVATE KEY-----\nexample\n-----END PRIVATE KEY-----"
        ),
        "[CREDENTIAL]"
    );
    assert_eq!(
        redact(&p, "plain password or token counts"),
        "plain password or token counts"
    );
    assert!(Presets::default()
        .detect("token=demo-value")
        .unwrap()
        .counts
        .is_empty());
}

use super::*;
use bamboo_domain::{ProjectSidebar, ProjectSidebarSection};

#[test]
fn owner_manages_a_discussion_without_mutating_private_roots() {
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| actix_web::rt::System::new().block_on(exercise_management()))
        .unwrap()
        .join()
        .unwrap();
}

async fn exercise_management() {
    let id = Uuid::new_v4();
    let other = Uuid::new_v4();
    let host = Host::start_with_password(
        id,
        &[("first", "private notes"), ("second", "another root")],
        Some("discussion-fixture-password"),
    )
    .await;
    let client = Client::new();
    let cookie = expect_status(
        client
            .post(format!("{}/api/v1/bamboo/access/verify", host.origin))
            .json(&json!({"password":"discussion-fixture-password"})),
        StatusCode::OK,
    )
    .await
    .headers()["set-cookie"]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned();
    let projects = &host.state.project_store;
    let project = projects.create("Placement", None).unwrap();
    let project = projects
        .update(&project.id, project.revision, |manifest| {
            manifest.sidebar = Some(ProjectSidebar {
                sections: vec![ProjectSidebarSection {
                    id: "section:1c9bb8cd-98b5-4ecc-a116-047a3118883f".into(),
                    name: "Review".into(),
                    description: None,
                }],
                ..Default::default()
            });
            Ok(())
        })
        .unwrap();
    let mut session = host
        .state
        .storage
        .load_session("first")
        .await
        .unwrap()
        .unwrap();
    session.set_project_id_meta(project.id.as_str());
    session.metadata_version += 1;
    host.state.storage.save_session(&session).await.unwrap();
    let owner = |suffix: &str| {
        client
            .post(host.owner_url(suffix))
            .header("cookie", &cookie)
    };
    let create = |group, root: &str| {
        owner("").json(&json!({
            "operation_id":group, "title":"Standup",
            "settings":{"session_id":root,"name":"Owner","role":"Lead"}
        }))
    };
    let initial = response_json(create(id, "first")).await;
    let neighbour = response_json(create(other, "second")).await;
    let modify = |revision: u64, operation: Value| {
        owner(&format!("/{id}/manage")).json(&json!({"revision":revision,"operation":operation}))
    };
    expect_status(
        modify(0, json!({"action":"rename","title":"  "})),
        StatusCode::BAD_REQUEST,
    )
    .await;
    let rename = json!({"action":"rename","title":" Design "});
    let renamed = response_json(modify(0, rename.clone())).await;
    assert_eq!(renamed["title"], "Design");
    assert_eq!(renamed["member"], initial["member"]);
    assert_eq!(response_json(modify(0, rename)).await, renamed);
    expect_status(modify(0, json!({"action":"archive"})), StatusCode::CONFLICT).await;
    let placement = json!({"project_id":project.id,"section_id":"section:1c9bb8cd-98b5-4ecc-a116-047a3118883f"});
    let move_to = |placement: Value, rev: u64| {
        modify(
            1,
            json!({"action":"move","placement":placement,"project_revision":rev}),
        )
    };
    expect_status(
        move_to(
            json!({"project_id":"other","section_id":"section:1c9bb8cd-98b5-4ecc-a116-047a3118883f"}),
            project.revision,
        ),
        StatusCode::BAD_REQUEST,
    )
    .await;
    expect_status(
        move_to(placement.clone(), project.revision - 1),
        StatusCode::CONFLICT,
    )
    .await;
    let moved = response_json(move_to(placement.clone(), project.revision)).await;
    for room in [&renamed, &moved] {
        assert_eq!(room["created_at"], initial["created_at"]);
        assert_eq!(room["last_sequence"], 0);
        assert_eq!(room["last_message_at"], Value::Null);
    }
    assert_eq!(moved["placement"], placement);
    assert_eq!(moved["local_members"], initial["local_members"]);
    assert_eq!(projects.get(&project.id).unwrap().sidebar, project.sidebar);

    let guest_url = format!("{}/api/guest/v1/discussions/{id}", host.origin);
    let issued = response_json(
        owner(&format!("/{id}/guest-invites")).json(&json!({"permissions":{"read":true}})),
    )
    .await;
    let visitor: Value = expect_status(
        client
            .post(format!("{guest_url}/join"))
            .json(&json!({"code":issued["code"],"name":"Reader","kind":"human"})),
        StatusCode::CREATED,
    )
    .await
    .json()
    .await
    .unwrap();
    let read_as_guest = || {
        client
            .get(&guest_url)
            .bearer_auth(visitor["token"].as_str().unwrap())
    };
    expect_status(read_as_guest(), StatusCode::OK).await;
    let invite = response_json(
        owner(&format!("/{id}/guest-invites"))
            .json(&json!({"permissions":{"read":true,"post":false,"invite":false}})),
    )
    .await;
    response_json(
        owner(&format!("/{id}/messages"))
            .json(&json!({"operation_id":Uuid::new_v4(),"text":"Preserve me"})),
    )
    .await;
    let binding = host.state.discussions.binding(id).await.unwrap();
    let archive = json!({"action":"archive"});
    let archived = response_json(modify(2, archive.clone())).await;
    assert_eq!(response_json(modify(2, archive)).await, archived);
    assert_eq!(archived["archived"], true);
    let get = |suffix: &str| client.get(host.owner_url(suffix)).header("cookie", &cookie);
    assert_eq!(response_json(get("/archived")).await, json!([archived]));
    assert_eq!(response_json(get("")).await, json!([neighbour]));
    assert_eq!(
        response_json(get("/activity"))
            .await
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let post = || Post {
        operation_id: Uuid::new_v4(),
        text: "Late answer".into(),
        mention: None,
        mentions: vec![],
    };
    assert!(host
        .state
        .discussions
        .publish(&binding, AuthorKind::Agent, post())
        .await
        .is_err());
    expect_status(get(&format!("/{id}")), StatusCode::NOT_FOUND).await;
    expect_status(
        owner(&format!("/{id}/guest-invites")).json(&json!({"permissions":{"read":true}})),
        StatusCode::NOT_FOUND,
    )
    .await;
    expect_status(read_as_guest(), StatusCode::UNAUTHORIZED).await;
    let restored = response_json(modify(3, json!({"action":"restore"}))).await;
    assert_eq!(restored["archived"], false);
    expect_status(read_as_guest(), StatusCode::OK).await;
    assert_eq!(restored["group_id"], initial["group_id"]);
    assert_eq!(restored["placement"], placement);
    let page = response_json(get(&format!("/{id}"))).await;
    assert_eq!(page["messages"].as_array().unwrap().len(), 1);
    for room in [&archived, &restored] {
        assert_eq!(room["created_at"], initial["created_at"]);
        assert_eq!(room["last_message_at"], page["messages"][0]["created_at"]);
        assert_eq!(room["last_sequence"], 1);
    }
    assert_eq!(page["messages"][0]["post"]["text"], "Preserve me");
    expect_status(
        client
            .post(format!(
                "{}/api/guest/v1/discussions/{id}/join",
                host.origin
            ))
            .json(&json!({"code":invite["code"],"name":"Visitor","kind":"human"})),
        StatusCode::NOT_FOUND,
    )
    .await;
    expect_status(
        modify(4, json!({"action":"delete","confirm_title":"Standup"})),
        StatusCode::CONFLICT,
    )
    .await;
    let delete = json!({"action":"delete","confirm_title":"Design"});
    assert_eq!(response_json(modify(4, delete.clone())).await, Value::Null);
    assert_eq!(response_json(modify(4, delete)).await, Value::Null);
    assert!(host
        .state
        .discussions
        .publish(&binding, AuthorKind::Agent, post())
        .await
        .is_err());
    expect_status(read_as_guest(), StatusCode::UNAUTHORIZED).await;
    expect_status(create(id, "first"), StatusCode::BAD_REQUEST).await;
    assert_eq!(response_json(get("")).await, json!([neighbour]));
    assert_eq!(response_json(get("/archived")).await, json!([]));
    let root = host
        .state
        .storage
        .load_session("first")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(root.created_at, session.created_at);
    assert_eq!(root.messages[0].content, "private notes");
    host.server.stop(false).await;
}

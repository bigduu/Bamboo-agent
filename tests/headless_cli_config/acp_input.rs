//! ACP inputs over real stdio with a private runtime and a loopback model.
use super::*;
use bamboo_infrastructure::test_support::within_secs;
use std::fs;

const PIXEL: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAAAAAA6fptVAAAACklEQVR4nGNgAAAAAgABSK+kcQAAAABJRU5ErkJggg==";

fn image() -> Value {
    json!({"type":"image","mimeType":"image/png","data":PIXEL,"uri":"urn:ignored:image"})
}

async fn submit(
    client: &mut Client,
    session: &Value,
    id: u32,
    prompt: Value,
) -> (Value, Vec<Value>) {
    client.send(json!({"id":id,"method":"session/prompt","params":{"sessionId":session,"prompt":prompt}})).await;
    client.response_frame(json!(id)).await
}

#[tokio::test]
async fn acp_native_images_survive_initial_and_inbox_turns() {
    within_secs(90, exercise(true)).await;
}

#[tokio::test]
async fn acp_text_model_accepts_selection_but_refuses_entire_image_turn() {
    within_secs(90, exercise(false)).await;
}

async fn exercise(vision: bool) {
    let fixture = tempfile::tempdir().unwrap();
    let home = fixture.path().canonicalize().unwrap();
    let workspace = home.join("project");
    let data = home.join("bamboo");
    fs::create_dir(&workspace).unwrap();
    fs::create_dir(&data).unwrap();
    let job = super::resume::private_dir(&home);
    let server = MockServer::start().await;
    mount_anthropic_catalog(&server, "/v1").await;
    Mock::given(path("/v1/messages"))
        .respond_with(anthropic_stream())
        .expect(2)
        .mount(&server)
        .await;
    let mut config = json!({
        "default_provider_instance": "anthropic",
        "provider_instances": {"anthropic":{
            "provider_type":"anthropic","api_key":KEY,"base_url":format!("{}/v1",server.uri()),
            "model":MODEL,"runtime_models":[MODEL],"model_capabilities":{(MODEL):{"supports_vision":vision}}
        }}
    });
    fs::write(data.join("config.json"), config.to_string()).unwrap();
    let launch = || {
        let mut command = bamboo(&home);
        command
            .args([
                "acp",
                "--provider",
                "anthropic",
                "--model",
                MODEL,
                "--session-dir",
            ])
            .arg(job.path());
        command
    };
    let (mut process, mut client) = connect(&mut launch()).await;
    let caps = &client.capabilities["promptCapabilities"];
    assert_eq!(caps["embeddedContext"], true);
    assert_eq!(caps["image"], vision);
    assert_eq!(caps["audio"], false);
    let session = client
        .request(2, "session/new", json!({"cwd":workspace,"mcpServers":[]}))
        .await;
    let sid = &session["sessionId"];
    let mut first = vec![
        json!({"type":"text","text":"Begin question 824"}),
        json!({"type":"resource","resource":{"uri":"urn:ignored:selection","mimeType":"text/plain; charset=utf-8","text":"Unsaved line 947"}}),
    ];
    if vision {
        first.push(image());
    }
    first.push(json!({"type":"text","text":"End question 824"}));
    let (response, _) = submit(&mut client, sid, 3, json!(first)).await;
    assert_eq!(response["result"]["stopReason"], "end_turn", "{response}");
    let record = job.path().join(format!("{}.json", sid.as_str().unwrap()));
    let saved = fs::read(&record).unwrap();

    let mut invalid = vec![
        json!({"type":"resource","resource":{"uri":"urn:note","mimeType":"image/png","text":"mismatch"}}),
        json!({"type":"resource","resource":{"uri":"urn:note","blob":"YWJj"}}),
        json!({"type":"image","mimeType":"image/png","data":"not-base64"}),
        json!({"type":"image","mimeType":"image/jpeg","data":PIXEL}),
        json!({"type":"audio","mimeType":"audio/wav","data":"YWJj"}),
    ];
    if !vision {
        invalid.push(image());
    }
    for (i, block) in invalid.into_iter().enumerate() {
        let (reply, updates) = submit(
            &mut client,
            sid,
            10 + i as u32,
            json!([{"type":"text","text":"Rejected prefix 333"},block]),
        )
        .await;
        assert_eq!(reply["error"]["code"], -32602, "{reply}");
        assert!(updates.is_empty());
        assert_eq!(fs::read(&record).unwrap(), saved);
    }
    let mut followup = vec![json!({"type":"resource_link","name":"Note","uri":"urn:fixture:note"})];
    if vision {
        followup.push(image());
    }
    followup.push(
        json!({"type":"resource","resource":{"uri":"urn:ignored:second","text":"Followup 281"}}),
    );
    let (response, _) = submit(&mut client, sid, 30, json!(followup)).await;
    assert_eq!(response["result"]["stopReason"], "end_turn", "{response}");
    drop(client.input);
    assert!(process.wait().await.unwrap().success());
    if vision {
        // A clean settings home at the same path drops the override while
        // retaining the provider, model, workspace and private runtime.
        let before = fs::read(&record).unwrap();
        let previous = home.join("previous");
        fs::rename(&data, &previous).unwrap();
        fs::create_dir(&data).unwrap();
        config["provider_instances"]["anthropic"]
            .as_object_mut()
            .unwrap()
            .remove("model_capabilities");
        fs::write(data.join("config.json"), config.to_string()).unwrap();
        let resume = json!({"sessionId":sid,"cwd":workspace,"mcpServers":[]});
        let (mut process, mut client) = connect(&mut launch()).await;
        assert_eq!(client.capabilities["promptCapabilities"]["image"], false);
        client
            .send(json!({"id":2,"method":"session/resume","params":resume}))
            .await;
        let (response, updates) = client.response_frame(json!(2)).await;
        assert_eq!(response["error"]["code"], -32002);
        assert!(updates.is_empty());
        let (response, _) = submit(
            &mut client,
            sid,
            3,
            json!([{"type":"text","text":"No replay"}]),
        )
        .await;
        assert_eq!(response["error"]["code"], -32002);
        drop(client.input);
        assert!(process.wait().await.unwrap().success());
        assert_eq!(fs::read(&record).unwrap(), before);

        fs::rename(&data, home.join("without-vision")).unwrap();
        fs::rename(previous, &data).unwrap();
        let (mut process, mut client) = connect(&mut launch()).await;
        client.request(2, "session/resume", resume).await;
        drop(client.input);
        assert!(process.wait().await.unwrap().success());
    }
    let bodies: Vec<_> = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|req| req.url.path() == "/v1/messages")
        .map(|req| serde_json::from_slice::<Value>(&req.body).unwrap())
        .collect();
    assert_eq!(bodies.len(), 2);
    for (index, body) in bodies.iter().enumerate() {
        let all = body.to_string();
        assert!(!all.contains("Rejected prefix 333"));
        assert!(!all.contains("urn:ignored:"));
        assert_eq!(all.matches("Unsaved line 947").count(), 1);
        let user = body["messages"].as_array().unwrap().last().unwrap();
        assert_eq!(user["role"], "user");
        let text = user["content"].to_string();
        let (before, after) = if index == 0 {
            assert!(
                text.find("Begin question 824").unwrap() < text.find("Unsaved line 947").unwrap()
            );
            ("Unsaved line 947", "End question 824")
        } else {
            ("Note (urn:fixture:note)", "Followup 281")
        };
        assert!(text.find(before).unwrap() < text.find(after).unwrap());
        if vision {
            let parts = user["content"].as_array().unwrap();
            let block = parts.iter().find(|part| part["type"] == "image").unwrap();
            assert_eq!(block["source"]["media_type"], "image/png");
            assert_eq!(block["source"]["data"], PIXEL);
            let image = text.find(PIXEL).unwrap();
            assert!(text.find(before).unwrap() < image && image < text.find(after).unwrap());
        } else {
            assert!(!all.contains(PIXEL));
        }
    }
}

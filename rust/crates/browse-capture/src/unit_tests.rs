//! Capture tools against a scripted CDP connection: cross-session requests, closed tabs, console filtering.

use serde_json::{Value, json};

use crate::testing::{FakeCdp, call, context, read_only_context, settle};

fn tool(name: &str) -> std::sync::Arc<dyn browse_core::Tool> {
    crate::tools().into_iter().find(|tool| tool.spec().name == name).unwrap()
}

fn private_root(name: &str) -> std::path::PathBuf {
    let root = std::env::temp_dir().join(format!("browse-capture-unit-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    std::fs::canonicalize(root).unwrap()
}

#[tokio::test]
async fn out_of_process_iframe_documents_complete_across_sessions() {
    let cdp = FakeCdp::new();
    cdp.reply("Network.getResponseBody", json!({ "body": "{\"ok\":true}", "base64Encoded": false }));
    let ctx = context(cdp.clone(), vec![]);
    let network = tool("network");
    let (error, _) = call(&ctx, network.as_ref(), json!({ "action": "start" })).await;
    assert!(!error);
    // The iframe's document is requested on the parent's session and answered on the iframe's own session.
    cdp.emit(
        "Network.requestWillBeSent",
        json!({ "requestId": "LOADER1", "type": "Document", "request": { "url": "https://other.test/frame", "method": "GET", "headers": {} } }),
        None,
    );
    cdp.emit(
        "Target.attachedToTarget",
        json!({ "sessionId": "child", "targetInfo": { "type": "iframe", "url": "https://other.test/frame" } }),
        None,
    );
    let html = json!({ "status": 200, "statusText": "OK", "headers": { "content-type": "text/html" }, "mimeType": "text/html" });
    cdp.emit("Network.responseReceived", json!({ "requestId": "LOADER1", "response": html }), Some("child"));
    cdp.emit("Network.dataReceived", json!({ "requestId": "LOADER1", "dataLength": 1234 }), Some("child"));
    cdp.emit("Network.loadingFinished", json!({ "requestId": "LOADER1", "encodedDataLength": 900 }), Some("child"));
    // A JSON request inside the iframe: its body is fetched from the iframe's session.
    cdp.emit(
        "Network.requestWillBeSent",
        json!({ "requestId": "7.1", "type": "Fetch", "request": { "url": "https://other.test/api", "method": "GET", "headers": {} } }),
        Some("child"),
    );
    let api = json!({ "status": 200, "statusText": "OK", "headers": { "content-type": "application/json" }, "mimeType": "application/json" });
    cdp.emit("Network.responseReceived", json!({ "requestId": "7.1", "response": api }), Some("child"));
    cdp.emit("Network.loadingFinished", json!({ "requestId": "7.1" }), Some("child"));
    settle().await;
    let (error, status) = call(&ctx, network.as_ref(), json!({ "action": "status" })).await;
    assert!(!error);
    assert_eq!(status["pendingCount"], json!(0), "{status}");
    let (error, stopped) = call(&ctx, network.as_ref(), json!({ "action": "stop" })).await;
    assert!(!error, "{stopped}");
    let exchanges = stopped["exchanges"].as_array().unwrap();
    assert_eq!(exchanges.len(), 2, "{stopped}");
    let document = &exchanges[0];
    assert_eq!(document["response"]["status"], json!(200), "{document}");
    assert!(document.get("failure").is_none(), "{document}");
    // HTML isn't returned, so it is never fetched and doesn't count against the body budget.
    assert_eq!(document["response"]["body"]["size"], json!(1234));
    assert_eq!(document["response"]["body"]["truncated"], json!(false));
    assert!(document["response"]["body"]["omitted"].as_str().unwrap().starts_with("not returned"));
    assert_eq!(exchanges[1]["response"]["body"]["text"], json!("{\"ok\":true}"));
    let fetched = cdp.calls("Network.getResponseBody");
    assert_eq!(fetched.len(), 1, "{fetched:?}");
    assert_eq!(fetched[0].1.as_deref(), Some("child"));
    assert_eq!(stopped["capturedBodyBytes"], json!(11));
    assert_eq!(cdp.calls("Network.enable").iter().filter(|(_, session)| session.as_deref() == Some("child")).count(), 1);
}

/// Through chrome.debugger an iframe's session attaches without waiting for the debugger, so its loadingFinished (and
/// sometimes its responseReceived) is lost before Network is enabled there. The document still completes, with the
/// status from the parent's responseReceived or the raw headers (ExtraInfo).
#[tokio::test]
async fn iframe_documents_complete_when_their_own_events_are_lost() {
    let cdp = FakeCdp::new();
    let ctx = context(cdp.clone(), vec![]);
    let network = tool("network");
    assert!(!call(&ctx, network.as_ref(), json!({ "action": "start" })).await.0);
    let request = |id: &str, frame: &str, url: &str| {
        json!({ "requestId": id, "frameId": frame, "type": "Document", "request": { "url": url, "method": "GET", "headers": {} } })
    };
    // Seen on the parent: the request and its response, then the iframe attaches and nothing more arrives.
    cdp.emit("Network.requestWillBeSent", request("L1", "F1", "https://a.test/frame"), None);
    let html = json!({ "status": 200, "statusText": "OK", "headers": { "content-type": "text/html" }, "mimeType": "text/html" });
    cdp.emit("Network.responseReceived", json!({ "requestId": "L1", "response": html }), None);
    cdp.emit("Target.attachedToTarget", json!({ "sessionId": "s1", "targetInfo": { "targetId": "F1", "type": "iframe" } }), None);
    // Only the raw headers: the capture stops before the grace period is over.
    cdp.emit("Network.requestWillBeSent", request("L2", "F2", "https://b.test/frame?name=sandboxed"), None);
    cdp.emit(
        "Network.responseReceivedExtraInfo",
        json!({ "requestId": "L2", "statusCode": 404, "headers": { "content-type": "text/html; charset=utf-8" } }),
        Some("s2"),
    );
    cdp.emit("Target.attachedToTarget", json!({ "sessionId": "s2", "targetInfo": { "targetId": "F2", "type": "iframe" } }), None);
    settle().await;
    tokio::time::sleep(std::time::Duration::from_millis(1_200)).await;
    let (_, status) = call(&ctx, network.as_ref(), json!({ "action": "status" })).await;
    assert_eq!(status["pendingCount"], json!(0), "{status}");
    let (_, stopped) = call(&ctx, network.as_ref(), json!({ "action": "stop" })).await;
    let exchanges = stopped["exchanges"].as_array().unwrap();
    assert_eq!(exchanges.len(), 2, "{stopped}");
    assert_eq!(exchanges[0]["response"]["status"], json!(200), "{stopped}");
    assert_eq!(exchanges[1]["response"]["status"], json!(404), "{stopped}");
    assert!(exchanges.iter().all(|exchange| exchange.get("failure").is_none()), "{stopped}");
    // At stop, before the grace period, a committed iframe document with a known status completes too.
    assert!(!call(&ctx, network.as_ref(), json!({ "action": "start" })).await.0);
    cdp.emit("Network.requestWillBeSent", request("L3", "F3", "https://c.test/"), None);
    cdp.emit("Network.responseReceivedExtraInfo", json!({ "requestId": "L3", "statusCode": 200, "headers": {} }), None);
    cdp.emit("Target.attachedToTarget", json!({ "sessionId": "s3", "targetInfo": { "targetId": "F3", "type": "iframe" } }), None);
    settle().await;
    let (_, stopped) = call(&ctx, network.as_ref(), json!({ "action": "stop" })).await;
    assert_eq!(stopped["exchanges"][0]["response"]["status"], json!(200), "{stopped}");
}

#[tokio::test]
async fn captures_end_when_their_tab_closes() {
    let cdp = FakeCdp::new();
    let root = private_root("closed");
    let ctx = context(cdp.clone(), vec![root.clone()]);
    let (network, console, recording) = (tool("network"), tool("console"), tool("recording"));
    assert!(!call(&ctx, network.as_ref(), json!({ "action": "start" })).await.0);
    assert!(!call(&ctx, console.as_ref(), json!({ "action": "start" })).await.0);
    let (error, started) = call(&ctx, recording.as_ref(), json!({ "action": "start", "path": "rec/x.mkv" })).await;
    assert!(!error, "{started}");
    assert!(root.join("rec").is_dir());
    cdp.emit(
        "Network.requestWillBeSent",
        json!({ "requestId": "1", "type": "XHR", "request": { "url": "https://a.test/", "method": "GET", "headers": {} } }),
        None,
    );
    settle().await;
    cdp.close();
    settle().await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    let (_, status) = call(&ctx, network.as_ref(), json!({ "action": "status" })).await;
    assert_eq!(status["active"], json!(false), "{status}");
    assert!(status["ended"].as_str().unwrap().contains("tab closed"), "{status}");
    let (error, stopped) = call(&ctx, network.as_ref(), json!({ "action": "stop" })).await;
    assert!(!error, "{stopped}");
    assert!(stopped["endedBecause"].as_str().unwrap().contains("tab closed"));
    assert_eq!(stopped["exchanges"][0]["failure"].as_str().map(|f| f.contains("tab closed")), Some(true), "{stopped}");

    let (error, read) = call(&ctx, console.as_ref(), json!({ "action": "read" })).await;
    assert!(!error, "{read}");
    assert!(read["ended"].as_str().unwrap().contains("tab closed"), "{read}");

    let (_, status) = call(&ctx, recording.as_ref(), json!({ "action": "status" })).await;
    assert!(status["endedBecause"].as_str().unwrap().contains("tab closed"), "{status}");
    // No frame was ever captured: the partial file and the folder made for it are gone.
    assert!(!root.join("rec").exists());
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn recording_cancel_removes_the_folder_it_made() {
    let cdp = FakeCdp::new();
    let root = private_root("cancel");
    let ctx = context(cdp.clone(), vec![root.clone()]);
    let recording = tool("recording");
    let (error, started) = call(&ctx, recording.as_ref(), json!({ "action": "start", "path": "a/b/x.mkv" })).await;
    assert!(!error, "{started}");
    assert_eq!(started["width"], json!(1280));
    assert!(root.join("a/b").is_dir());
    let (_, cancelled) = call(&ctx, recording.as_ref(), json!({ "action": "cancel" })).await;
    assert_eq!(cancelled["cancelled"], json!(true));
    assert!(!root.join("a").exists());
    std::fs::remove_dir_all(root).unwrap();
}

fn log(text: &str, context: i64) -> Value {
    json!({ "type": "log", "args": [{ "type": "string", "value": text }], "executionContextId": context })
}

#[tokio::test]
async fn console_reads_clear_only_what_they_return() {
    let cdp = FakeCdp::new();
    let ctx = context(cdp.clone(), vec![]);
    let console = tool("console");
    assert!(!call(&ctx, console.as_ref(), json!({ "action": "start" })).await.0);
    // browse's own isolated world: its messages are left out.
    cdp.emit("Runtime.executionContextCreated", json!({ "context": { "id": 5, "auxData": { "isDefault": false, "type": "isolated" } } }), None);
    cdp.emit("Runtime.consoleAPICalled", log("browse internal", 5), None);
    cdp.emit("Runtime.consoleAPICalled", log("first", 1), None);
    cdp.emit(
        "Runtime.consoleAPICalled",
        json!({ "type": "error", "args": [{ "type": "string", "value": "bad" }], "executionContextId": 1 }),
        None,
    );
    cdp.emit(
        "Log.entryAdded",
        json!({ "entry": { "source": "network", "level": "error", "text": "Failed to load resource: 404", "url": "https://a.test/x.png" } }),
        None,
    );
    cdp.emit("Log.entryAdded", json!({ "entry": { "source": "violation", "level": "verbose", "text": "[Violation] slow" } }), None);
    cdp.emit("Target.attachedToTarget", json!({ "sessionId": "c1", "targetInfo": { "type": "iframe", "url": "https://b.test/" } }), None);
    cdp.emit("Runtime.consoleAPICalled", log("from iframe", 1), Some("c1"));
    settle().await;
    assert!(cdp.calls("Runtime.enable").iter().any(|(_, session)| session.as_deref() == Some("c1")));
    assert!(cdp.calls("Log.enable").iter().any(|(_, session)| session.is_none()));

    let (_, errors) = call(&ctx, console.as_ref(), json!({ "action": "read", "errorsOnly": true })).await;
    let texts: Vec<&str> = errors["entries"].as_array().unwrap().iter().map(|entry| entry["text"].as_str().unwrap()).collect();
    assert_eq!(texts, ["bad", "Failed to load resource: 404"], "{errors}");
    assert_eq!(errors["entries"][1]["source"], json!("network"));
    let (_, rest) = call(&ctx, console.as_ref(), json!({ "action": "read" })).await;
    let entries = rest["entries"].as_array().unwrap();
    let texts: Vec<&str> = entries.iter().map(|entry| entry["text"].as_str().unwrap()).collect();
    assert_eq!(texts, ["first", "from iframe"], "{rest}");
    assert_eq!(entries[1]["target"], json!("iframe"));
    let (_, empty) = call(&ctx, console.as_ref(), json!({ "action": "read" })).await;
    assert_eq!(empty["entries"], json!([]));
}

#[tokio::test]
async fn every_capture_needs_a_tab() {
    let cdp = FakeCdp::new();
    let ctx = context(cdp, vec![std::env::temp_dir()]);
    for tool in crate::tools() {
        let name = tool.spec().name;
        let required = tool.spec().input_schema["required"].clone();
        assert!(required.as_array().is_some_and(|r| r.contains(&json!("tab"))), "{name} requires tab in its schema");
        let action = if name == "console" { "read" } else { "status" };
        let (error, text) = call(&ctx, tool.as_ref(), json!({ "action": action, "baseline": "x.png", "tab": null })).await;
        assert!(error, "{name}");
        assert!(text.as_str().is_some_and(|t| t.contains("Pass `tab`")), "{name}: {text}");
    }
}

#[tokio::test]
async fn network_mock_fulfills_aborts_continues_tracks_hits_and_cleans_up() {
    use base64::Engine;

    let cdp = FakeCdp::new();
    let ctx = context(cdp.clone(), vec![]);
    let network = tool("network");

    // Add a fulfill rule with contentType shortcut + custom header
    let (error, fulfill_rule) = call(
        &ctx,
        network.as_ref(),
        json!({
            "action": "mock",
            "urlPattern": "*/api/users*",
            "method": "get",
            "resourceTypes": ["Fetch"],
            "status": 201,
            "contentType": "application/json",
            "headers": { "X-Mock": "yes" },
            "body": "{\"users\":[]}"
        }),
    )
    .await;
    assert!(!error, "{fulfill_rule}");
    let fulfill_id = fulfill_rule["id"].as_str().unwrap().to_string();
    assert_eq!(fulfill_rule["method"], json!("GET"));
    assert_eq!(fulfill_rule["actionKind"], json!("fulfill"));
    assert_eq!(fulfill_rule["status"], json!(201));
    assert_eq!(fulfill_rule["bodyBytes"], json!(12));
    assert_eq!(cdp.calls("Fetch.enable").len(), 1);

    // Add an abort rule
    let (error, abort_rule) = call(
        &ctx,
        network.as_ref(),
        json!({
            "action": "mock",
            "urlPattern": "analytics.example",
            "abort": "timedout"
        }),
    )
    .await;
    assert!(!error, "{abort_rule}");
    assert_eq!(abort_rule["actionKind"], json!("abort"));
    assert_eq!(abort_rule["abortReason"], json!("timedout"));
    // Still only one Fetch.enable
    assert_eq!(cdp.calls("Fetch.enable").len(), 1);

    // Emit matching fulfill request
    cdp.emit(
        "Fetch.requestPaused",
        json!({
            "requestId": "p-fulfill",
            "resourceType": "Fetch",
            "request": { "url": "https://app.test/api/users?page=1", "method": "GET" }
        }),
        None,
    );
    // Emit matching abort request
    cdp.emit(
        "Fetch.requestPaused",
        json!({
            "requestId": "p-abort",
            "resourceType": "Script",
            "request": { "url": "https://analytics.example/beacon.js", "method": "GET" }
        }),
        None,
    );
    // Emit unmatched request (wrong method for fulfill rule) -> must continueRequest
    cdp.emit(
        "Fetch.requestPaused",
        json!({
            "requestId": "p-pass",
            "resourceType": "Fetch",
            "request": { "url": "https://app.test/api/users", "method": "POST" }
        }),
        None,
    );
    settle().await;

    let fulfilled = cdp.calls("Fetch.fulfillRequest");
    assert_eq!(fulfilled.len(), 1, "{fulfilled:?}");
    assert_eq!(fulfilled[0].0["requestId"], json!("p-fulfill"));
    assert_eq!(fulfilled[0].0["responseCode"], json!(201));
    assert_eq!(
        fulfilled[0].0["body"],
        json!(base64::engine::general_purpose::STANDARD.encode("{\"users\":[]}"))
    );
    let headers = fulfilled[0].0["responseHeaders"].as_array().unwrap();
    assert!(headers.iter().any(|h| h["name"] == "X-Mock" && h["value"] == "yes"), "{headers:?}");
    assert!(
        headers.iter().any(|h| h["name"] == "Content-Type" && h["value"] == "application/json"),
        "{headers:?}"
    );

    let failed = cdp.calls("Fetch.failRequest");
    assert_eq!(failed.len(), 1, "{failed:?}");
    assert_eq!(failed[0].0["requestId"], json!("p-abort"));
    assert_eq!(failed[0].0["errorReason"], json!("TimedOut"));

    let continued = cdp.calls("Fetch.continueRequest");
    assert_eq!(continued.len(), 1, "{continued:?}");
    assert_eq!(continued[0].0["requestId"], json!("p-pass"));

    // Verify mocks listing and hit counts
    let (error, listed) = call(&ctx, network.as_ref(), json!({ "action": "mocks" })).await;
    assert!(!error, "{listed}");
    let mocks = listed["mocks"].as_array().unwrap();
    assert_eq!(mocks.len(), 2, "{listed}");
    assert_eq!(mocks[0]["hits"], json!(1));
    assert_eq!(mocks[1]["hits"], json!(1));

    // Remove by id -> Fetch stays enabled while one rule remains
    let (error, unmocked) = call(&ctx, network.as_ref(), json!({ "action": "unmock", "id": fulfill_id })).await;
    assert!(!error, "{unmocked}");
    assert_eq!(unmocked["removed"], json!(1));
    assert_eq!(unmocked["remaining"], json!(1));
    assert!(cdp.calls("Fetch.disable").is_empty());

    // Remove by urlPattern -> last rule gone -> Fetch.disable sent
    let (error, unmocked) = call(
        &ctx,
        network.as_ref(),
        json!({ "action": "unmock", "urlPattern": "analytics.example" }),
    )
    .await;
    assert!(!error, "{unmocked}");
    assert_eq!(unmocked["removed"], json!(1));
    assert_eq!(unmocked["remaining"], json!(0));
    assert_eq!(cdp.calls("Fetch.disable").len(), 1);

    // Add two rules then clear-all via unmock with no id/urlPattern
    assert!(!call(&ctx, network.as_ref(), json!({ "action": "mock", "urlPattern": "a.test", "abort": true })).await.0);
    assert!(!call(&ctx, network.as_ref(), json!({ "action": "mock", "urlPattern": "b.test", "status": 204 })).await.0);
    let (error, cleared) = call(&ctx, network.as_ref(), json!({ "action": "unmock" })).await;
    assert!(!error, "{cleared}");
    assert_eq!(cleared["removed"], json!(2));
    assert_eq!(cleared["remaining"], json!(0));
    assert_eq!(cdp.calls("Fetch.disable").len(), 2);
}

#[tokio::test]
async fn network_mock_validation_and_read_only_refusal() {
    let cdp = FakeCdp::new();
    let ctx = context(cdp.clone(), vec![]);
    let network = tool("network");

    // Invalid status
    let (error, msg) = call(&ctx, network.as_ref(), json!({ "action": "mock", "urlPattern": "/api", "status": 999 })).await;
    assert!(error, "{msg}");

    // Oversized body (> 1 MB)
    let huge = "a".repeat(1_048_577);
    let (error, msg) = call(&ctx, network.as_ref(), json!({ "action": "mock", "urlPattern": "/api", "body": huge })).await;
    assert!(error && msg.as_str().unwrap_or("").contains("1 MB"), "{msg}");

    // Combining abort with fulfill parameters
    let (error, msg) = call(&ctx, network.as_ref(), json!({ "action": "mock", "urlPattern": "/api", "abort": true, "body": "x" })).await;
    assert!(error && msg.as_str().unwrap_or("").contains("cannot be combined"), "{msg}");

    // Invalid abort reason
    let (error, msg) = call(&ctx, network.as_ref(), json!({ "action": "mock", "urlPattern": "/api", "abort": "bogus" })).await;
    assert!(error && msg.as_str().unwrap_or("").contains("unknown abort reason"), "{msg}");

    // Empty urlPattern
    let (error, msg) = call(&ctx, network.as_ref(), json!({ "action": "mock", "urlPattern": "   " })).await;
    assert!(error, "{msg}");

    // No Fetch.enable should have been sent on validation errors
    assert!(cdp.calls("Fetch.enable").is_empty());

    // Read-only tab refuses mock and unmock, while allowing mocks listing
    let ro_cdp = FakeCdp::new();
    let ro_ctx = read_only_context(ro_cdp.clone());
    let (error, msg) = call(&ro_ctx, network.as_ref(), json!({ "action": "mock", "urlPattern": "/api", "status": 200 })).await;
    assert!(error && msg.as_str().unwrap_or("").contains("read-only"), "{msg}");
    let (error, msg) = call(&ro_ctx, network.as_ref(), json!({ "action": "unmock" })).await;
    assert!(error && msg.as_str().unwrap_or("").contains("read-only"), "{msg}");
    assert!(ro_cdp.calls("Fetch.enable").is_empty());
    let (error, listed) = call(&ro_ctx, network.as_ref(), json!({ "action": "mocks" })).await;
    assert!(!error, "{listed}");
    assert_eq!(listed["mocks"], json!([]));
}

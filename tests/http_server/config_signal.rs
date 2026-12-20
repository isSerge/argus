use crate::helpers::*;

/// Asserts the write succeeded and signalled a config reload, returning the response
/// so callers can still read the body (e.g. the created action's id).
async fn assert_signals(
    server: &mut TestServer,
    label: &str,
    resp: reqwest::Response,
) -> reqwest::Response {
    assert!(resp.status().is_success(), "{label}: {}", resp.status());
    assert!(server.config_has_pending_signal(), "{label} must signal a config reload");
    resp
}

#[tokio::test]
async fn every_monitor_and_action_write_signals_a_config_reload() {
    let (mut server, _repo) = TestServer::new_with_test_monitors().await;
    assert!(!server.config_has_pending_signal(), "startup must not signal");

    let new_monitor = serde_json::json!({
        "name": "New Monitor",
        "network": "testnet",
        "address": serde_json::Value::Null,
        "abi_name": serde_json::Value::Null,
        "filter_script": "true",
        "actions": []
    });
    let resp = server
        .post("/monitors")
        .await
        .bearer_auth("test-key")
        .json(&new_monitor)
        .send()
        .await
        .unwrap();
    assert_signals(&mut server, "POST /monitors", resp).await;

    let updated_monitor = serde_json::json!({
        "name": "Updated Monitor",
        "network": "testnet",
        "address": serde_json::Value::Null,
        "abi_name": serde_json::Value::Null,
        "filter_script": "false",
        "actions": []
    });
    let resp = server
        .client
        .put(format!("http://{}/monitors/1", server.address))
        .bearer_auth("test-key")
        .json(&updated_monitor)
        .send()
        .await
        .unwrap();
    assert_signals(&mut server, "PUT /monitors/1", resp).await;

    let status_update = serde_json::json!({ "status": "paused" });
    let resp = server
        .patch("/monitors/1/status")
        .await
        .bearer_auth("test-key")
        .json(&status_update)
        .send()
        .await
        .unwrap();
    assert_signals(&mut server, "PATCH /monitors/1/status", resp).await;

    let resp = server
        .client
        .delete(format!("http://{}/monitors/1", server.address))
        .bearer_auth("test-key")
        .send()
        .await
        .unwrap();
    assert_signals(&mut server, "DELETE /monitors/1", resp).await;

    let action_json = serde_json::json!({ "name": "Signal Action", "stdout": {} });
    let resp = server
        .post("/actions")
        .await
        .bearer_auth("test-key")
        .json(&action_json)
        .send()
        .await
        .unwrap();
    let resp = assert_signals(&mut server, "POST /actions", resp).await;
    let body: serde_json::Value = resp.json().await.expect("Failed to parse JSON");
    let action_id = body["action"]["id"].as_i64().expect("created action must carry an id");

    let resp = server
        .client
        .put(format!("http://{}/actions/{action_id}", server.address))
        .bearer_auth("test-key")
        .json(&action_json)
        .send()
        .await
        .unwrap();
    assert_signals(&mut server, "PUT /actions/{action_id}", resp).await;

    let resp = server
        .client
        .delete(format!("http://{}/actions/{action_id}", server.address))
        .bearer_auth("test-key")
        .send()
        .await
        .unwrap();
    assert_signals(&mut server, "DELETE /actions/{action_id}", resp).await;

    // ABI endpoints are deliberately absent: the registry is loaded once at startup and the
    // reload only re-reads monitors, so signalling there would be inert (audit #30).

    server.cleanup();
}

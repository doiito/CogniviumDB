//! Exercise schema and document receipts across two real encrypted daemon processes.
use super::*;
use reqwest::StatusCode;

const DOC_TOKEN: &str = "semantic-document-writer";
const DOC_READER: &str = "semantic-document-reader";
const SCHEMA_READER: &str = "semantic-schema-reader";
const MARKER: &str = "private semantic daemon document marker";

async fn write(
    client: &reqwest::Client,
    base: &str,
    path: &str,
    token: &str,
    key: &str,
    body: &Value,
) -> Value {
    let res = client
        .post(format!("{base}{path}"))
        .bearer_auth(token)
        .header("idempotency-key", key)
        .json(body)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);
    assert_eq!(res.headers()["cache-control"], "private, no-store");
    res.json().await.unwrap()
}

async fn schema_lists(client: &reqwest::Client, base: &str) -> (Vec<Value>, Vec<String>) {
    let mut cursors = Vec::new();
    let mut lists = Vec::new();
    for path in ["contexts", "shapes", "ontologies", "projections"] {
        let response = client
            .get(format!("{base}/v1/schema/{path}"))
            .bearer_auth(SCHEMA_READER)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["cache-control"], "private, no-store");
        let rows: Value = response.json().await.unwrap();
        assert_eq!(rows.as_array().unwrap().len(), 2, "{path}");
        let page = client
            .get(format!("{base}/v1/schema/{path}/pages?limit=1"))
            .bearer_auth(SCHEMA_READER)
            .send()
            .await
            .unwrap();
        assert_eq!(page.status(), StatusCode::OK);
        assert_eq!(page.headers()["cache-control"], "private, no-store");
        let page: Value = page.json().await.unwrap();
        assert_eq!(page["rows"].as_array().unwrap().len(), 1);
        assert_eq!(page["examined"], 1);
        assert!(page["revision"].as_u64().unwrap() > 0);
        let resume = format!(
            "/v1/schema/{path}/pages?limit=1&continuation={}",
            page["continuation"].as_str().unwrap()
        );
        let response = client
            .get(format!("{base}{resume}"))
            .bearer_auth(SCHEMA_READER)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let last: Value = response.json().await.unwrap();
        assert_eq!(last["revision"], page["revision"]);
        assert_eq!(last["rows"].as_array().unwrap().len(), 1);
        assert!(last["continuation"].is_null());
        assert_ne!(last["rows"][0], page["rows"][0]);
        for item in [&page["rows"][0], &last["rows"][0]] {
            assert!(rows.as_array().unwrap().contains(item));
        }
        cursors.push(resume);
        assert_eq!(rows[0]["tenant_id"], "system");
        lists.push(rows);
    }
    (lists, cursors)
}

async fn read_versions(client: &reqwest::Client, base: &str) -> Vec<Value> {
    let mut records = Vec::new();
    for suffix in ["?snapshot_seq=2", ""] {
        let res = client
            .get(format!("{base}/v1/semantic/documents/daemon-doc{suffix}"))
            .bearer_auth(DOC_READER)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.headers()["cache-control"], "private, no-store");
        records.push(res.json().await.unwrap());
    }
    records
}

async fn read_exports(client: &reqwest::Client, base: &str) -> Vec<(Vec<String>, Vec<u8>)> {
    let mut exports = Vec::new();
    for (query, version, marker) in [
        ("snapshot_seq=2", "1", MARKER),
        ("format=n_quads", "2", "changed"),
    ] {
        let res = client
            .get(format!(
                "{base}/v1/semantic/documents/daemon-doc/export?{query}"
            ))
            .bearer_auth(DOC_READER)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.headers()["x-cognivium-document-version"], version);
        let headers = [
            "content-type",
            "content-length",
            "cache-control",
            "x-cognivium-export-profile",
            "x-cognivium-dataset-digest",
            "x-cognivium-content-digest",
            "x-cognivium-context-hash",
            "x-cognivium-context-generation",
            "x-cognivium-snapshot-seq",
        ]
        .map(|name| res.headers()[name].to_str().unwrap().to_owned());
        let body = res.bytes().await.unwrap();
        assert!(std::str::from_utf8(&body).unwrap().contains(marker));
        exports.push((headers.into(), body.to_vec()));
    }
    exports
}

async fn produce_results(client: &reqwest::Client, base: &str, context: &Value) {
    for operation in [
        "ontologies/people/activate",
        "projections/people/build",
        "projections/people/activate",
    ] {
        let response = client
            .post(format!("{base}/v1/schema/{operation}"))
            .bearer_auth(TOKEN)
            .header("idempotency-key", operation.replace('/', "-"))
            .json(&json!({"generation":1,"actor":"admin"}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{operation}");
    }
    for id in ["alice", "bob"] {
        let body = json!({"id":id,"context_hash":context,"ontology_id":"people","projection_set_id":"people",
            "document":{"@id":format!("urn:{id}"),"@type":"urn:Employee","name":id}});
        write(client, base, "/v1/semantic/documents", DOC_TOKEN, id, &body).await;
    }
}

async fn result_pages(client: &reqwest::Client, base: &str) -> Vec<(Value, String)> {
    let mut result = Vec::new();
    for (path, token, count) in [
        ("/v1/semantic/documents/alice/derived", DOC_READER, 1),
        ("/v1/projections/people/rows", SCHEMA_READER, 2),
    ] {
        let get = |url: String| client.get(url).bearer_auth(token).send();
        let res = get(format!("{base}{path}")).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let rows: Value = res.json().await.unwrap();
        assert_eq!(rows.as_array().unwrap().len(), count);
        let first = format!("{path}/pages?limit=1&maximum_examined=1");
        let response = get(format!("{base}{first}")).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let p: Value = response.json().await.unwrap();
        assert_eq!(p["rows"][0], rows[0]);
        let resume = format!(
            "{first}&continuation={}",
            p["continuation"].as_str().unwrap()
        );
        let response = get(format!("{base}{resume}")).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let q: Value = response.json().await.unwrap();
        assert_eq!(q["snapshot_seq"], p["snapshot_seq"]);
        assert!(q["continuation"].is_null());
        assert_eq!(
            q["rows"].as_array().unwrap().as_slice(),
            &rows.as_array().unwrap()[1..]
        );
        result.push((rows, resume));
    }
    result
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn semantic_http_receipts_survive_encrypted_daemon_restart() {
    let root = tempfile::tempdir().unwrap();
    let profile = write_profile(root.path());
    let data = root.path().join("database");
    let kms = FakeKms::start();
    let keys = format!(
        "{TOKEN}=system|allow=schema.manage+metrics.read,{DOC_TOKEN}=system|allow=semantic.write,{SCHEMA_READER}=system|allow=schema.read,{DOC_READER}=system|allow=semantic.read"
    );
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    let context = json!({"context_id":"urn:daemon:context", "document":{"@context":{"name":"urn:name"}}, "actor":"schema-admin"});
    let (daemon, base) = start_daemon_with_keys(&data, &profile, &kms, &keys).await;
    let mut schema = write(
        &client,
        &base,
        "/v1/schema/contexts",
        TOKEN,
        "context",
        &context,
    )
    .await;
    assert_eq!(schema["commit_seq"], 1);
    assert_eq!(schema["idempotent_replay"], false);
    let document = json!({"id":"daemon-doc","context_hash":schema["resource_id"],"document":{"@id":"urn:daemon:person","@type":"urn:type:Person","name":MARKER}});
    let mut doc = write(
        &client,
        &base,
        "/v1/semantic/documents",
        DOC_TOKEN,
        "document",
        &document,
    )
    .await;
    assert_eq!(doc["commit_seq"], 2);
    assert_eq!(doc["idempotent_replay"], false);
    let mut update = document.clone();
    update["expected_version"] = 1.into();
    update["document"]["name"] = "changed".into();
    let updated = write(
        &client,
        &base,
        "/v1/semantic/documents",
        DOC_TOKEN,
        "document-update",
        &update,
    )
    .await;
    assert_eq!(updated["commit_seq"], 3);
    let versions = read_versions(&client, &base).await;
    assert_eq!(versions[0]["version"], 1);
    assert_eq!(versions[0]["source_document"], document["document"]);
    assert_eq!(versions[0]["system_to"], 3);
    assert_eq!(versions[1]["version"], 2);
    assert_eq!(versions[1]["source_document"], update["document"]);
    assert_eq!(versions[1]["system_from"], 3);
    assert!(versions[1]["system_to"].is_null());
    for (collection, field, mut body) in [
        (
            "shapes",
            "shape_set_id",
            json!({"shape_set_id":"people","actor":"admin","document":{"shapes":[{"shape_id":"person","target":"entity","properties":[{"path":"name","min_count":1,"datatype":"string"}]}]}}),
        ),
        (
            "ontologies",
            "ontology_id",
            json!({"ontology_id":"people","actor":"admin","document":{"axioms":[{"kind":"subclass","subject":"urn:Employee","object":"urn:Person"}]}}),
        ),
        (
            "projections",
            "projection_set_id",
            json!({"projection_set_id":"people","actor":"admin","document":{"rules":[{"rule_id":"person","target_type":"urn:Employee","target_kind":"entity","fields":[{"source":"@id","target":"id","datatype":"iri","cardinality":"one","required":true}]}]}}),
        ),
    ] {
        write(
            &client,
            &base,
            &format!("/v1/schema/{collection}"),
            TOKEN,
            collection,
            &body,
        )
        .await;
        body[field] = "second".into();
        write(
            &client,
            &base,
            &format!("/v1/schema/{collection}"),
            TOKEN,
            &format!("second-{collection}"),
            &body,
        )
        .await;
    }
    write(&client,&base,"/v1/schema/contexts",TOKEN,"second-context",
        &json!({"context_id":"urn:daemon:second","document":{"@context":{"title":"urn:title"}},"actor":"admin"})).await;
    produce_results(&client, &base, &schema["resource_id"]).await;
    let results = result_pages(&client, &base).await;
    let exports = read_exports(&client, &base).await;
    let (catalog, catalog_cursors) = schema_lists(&client, &base).await;
    assert!(daemon.shutdown().status.success());
    assert_tree_omits(&data, MARKER.as_bytes());

    let (daemon, base) = start_daemon_with_keys(&data, &profile, &kms, &keys).await;
    let counts = || {
        (
            kms.generates.load(Ordering::SeqCst),
            kms.decrypts.load(Ordering::SeqCst),
        )
    };
    let before = counts();
    assert!(before.0 > 0 && before.1 > 0);
    schema["idempotent_replay"] = true.into();
    doc["idempotent_replay"] = true.into();
    assert_eq!(
        write(
            &client,
            &base,
            "/v1/schema/contexts",
            TOKEN,
            "context",
            &context
        )
        .await,
        schema
    );
    assert_eq!(
        write(
            &client,
            &base,
            "/v1/semantic/documents",
            DOC_TOKEN,
            "document",
            &document
        )
        .await,
        doc
    );
    assert_eq!(schema_lists(&client, &base).await.0, catalog);
    for path in catalog_cursors {
        let response = client
            .get(format!("{base}{path}"))
            .bearer_auth(SCHEMA_READER)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert_eq!(
            response.json::<Value>().await.unwrap()["code"],
            "SCHEMA_PAGE_CURSOR"
        );
    }
    assert_eq!(read_versions(&client, &base).await, versions);
    assert_eq!(read_exports(&client, &base).await, exports);
    let reopened = result_pages(&client, &base).await;
    for (((before, old), (after, _)), token) in results
        .iter()
        .zip(&reopened)
        .zip([DOC_READER, SCHEMA_READER])
    {
        assert_eq!(after, before);
        let res = client
            .get(format!("{base}{old}"))
            .bearer_auth(token)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CONFLICT);
        assert_eq!(
            res.json::<Value>().await.unwrap()["code"],
            "SEMANTIC_PAGE_CURSOR"
        );
    }
    assert_eq!(counts(), before);
    assert!(daemon.shutdown().status.success());
    assert_tree_omits(&data, MARKER.as_bytes());
}

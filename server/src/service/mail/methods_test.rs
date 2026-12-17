#![allow(clippy::unwrap_used, clippy::expect_used)]

//! The Mail methods end to end through the JMAP engine, against an in-memory
//! upstream over a real index (the flows of the Dovecot tests).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use chrono::Utc;
use http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;

use super::gomime::encode_base64;
use super::testutil::{AnyAuth, FakeUpstream, FakeUpstreams, OneAccount, s};
use super::{Cache, Options, Service};
use crate::pkg::jmapserver::{
    self, CODE_UPSTREAM_AUTH_REQUIRED, MAIL_CAPABILITY, Server, UPSTREAM_AUTH_REQUIRED,
    UpstreamError,
};
use crate::service::mailindex::Store;
use crate::service::upstream::{ErrorKind, Upstream};

const ACCT: &str = "acct1";

fn pdf_bytes() -> Vec<u8> {
    let mut b = b"%PDF-1.4\n% fake report for the gateway test\n".to_vec();
    b.extend("0123456789".repeat(40).as_bytes());
    b.extend_from_slice(b"\n%%EOF\n");
    b
}

/// Text + html alternatives and a PDF attachment.
fn multipart_sample(subject: &str) -> Vec<u8> {
    let mut b = format!(
        "From: Alice <alice@example.test>\r\nTo: bob@example.test\r\nSubject: {subject}\r\n\
         Date: Mon, 2 Feb 2026 08:00:00 +0000\r\nMessage-ID: <1.mp@example.test>\r\nList-Unsubscribe: <https://example.test/unsub>\r\n\
         MIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=\"outer\"\r\n\r\n\
         --outer\r\nContent-Type: multipart/alternative; boundary=\"inner\"\r\n\r\n\
         --inner\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Transfer-Encoding: quoted-printable\r\n\r\n\
         Hello Bob, the quarterly numbers are attached. Caf=C3=A9 tomorrow?\r\n\
         --inner\r\nContent-Type: text/html; charset=utf-8\r\n\r\n<p>Hello Bob, the <b>quarterly</b> numbers are attached.</p>\r\n\
         --inner--\r\n\
         --outer\r\nContent-Type: application/pdf; name=\"report.pdf\"\r\nContent-Disposition: attachment; filename=\"report.pdf\"\r\nContent-Transfer-Encoding: base64\r\n\r\n"
    );
    let enc = encode_base64(&pdf_bytes());
    let mut rest = enc.as_str();
    while rest.len() > 76 {
        b.push_str(&rest[..76]);
        b.push_str("\r\n");
        rest = &rest[76..];
    }
    b.push_str(rest);
    b.push_str("\r\n--outer--\r\n");
    b.into_bytes()
}

fn sample(subject: &str) -> Vec<u8> {
    format!(
        "From: Sender <sender@example.test>\r\nTo: user@example.test\r\nSubject: {subject}\r\n\
         Date: Mon, 2 Feb 2026 08:00:00 +0000\r\nContent-Type: text/plain; charset=utf-8\r\n\r\nBody of {subject}\r\n"
    )
    .into_bytes()
}

struct Env {
    router: Router,
    up: Arc<FakeUpstream>,
    ups: Arc<FakeUpstreams>,
    ids: HashMap<String, String>,
    _dir: tempfile::TempDir,
}

impl Env {
    async fn new() -> Env {
        let dir = tempfile::tempdir().unwrap();
        let idx = Arc::new(Store::open(dir.path(), ACCT).await.unwrap());
        let up = FakeUpstream::new(idx);
        let ids = up.seed_mailboxes().await;
        let ups = Arc::new(FakeUpstreams::default());
        ups.set(ACCT, Some(Arc::clone(&up) as Arc<dyn Upstream>), None);
        let srv = Server::new(jmapserver::Options {
            base_url: "http://gw.example.com".to_string(),
            data_dir: dir.path().to_path_buf(),
            auth: Arc::new(AnyAuth),
            accounts: Arc::new(OneAccount(ACCT.to_string())),
            trace_id: None,
            push_debounce: Duration::ZERO,
        })
        .unwrap();
        srv.register_capability(MAIL_CAPABILITY, &json!({}))
            .unwrap();
        let cache = Arc::new(
            Cache::new(dir.path().join("cache"), super::DEFAULT_CACHE_BYTES)
                .await
                .unwrap(),
        );
        let svc = Service::new(Options {
            upstreams: Arc::clone(&ups) as Arc<dyn super::Upstreams>,
            uploads: Some(Arc::clone(srv.uploads())),
            cache: Some(cache),
            on_new_mail: None,
        })
        .await
        .unwrap();
        svc.register(&srv).unwrap();
        Env {
            router: srv.router(),
            up,
            ups,
            ids,
            _dir: dir,
        }
    }

    /// Runs one method call and returns the response name and arguments.
    async fn call(&self, method: &str, mut args: Value) -> (String, Value) {
        if args.get("accountId").is_none() {
            args["accountId"] = json!(ACCT);
        }
        let body = json!({
            "using": ["urn:ietf:params:jmap:core", MAIL_CAPABILITY],
            "methodCalls": [[method, args, "c0"]],
        });
        let req = Request::post("/jmap/api")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let resp = self.router.clone().oneshot(req).await.unwrap();
        let raw = resp.into_body().collect().await.unwrap().to_bytes();
        let v: Value = serde_json::from_slice(&raw)
            .unwrap_or_else(|_| panic!("{method}: {}", String::from_utf8_lossy(&raw)));
        let r = &v["methodResponses"][0];
        (r[0].as_str().unwrap().to_string(), r[1].clone())
    }

    async fn ok(&self, method: &str, args: Value) -> Value {
        let (name, res) = self.call(method, args).await;
        assert_eq!(name, method, "{res}");
        res
    }

    async fn query(&self, filter: Value) -> Vec<String> {
        let r = self
            .ok(
                "Email/query",
                json!({"filter": filter, "sort": [{"property": "receivedAt", "isAscending": false}], "limit": 100}),
            )
            .await;
        ids_of(&r["ids"])
    }

    async fn state(&self) -> String {
        s(
            &self
                .ok("Email/get", json!({"ids": [], "properties": ["id"]}))
                .await,
            "state",
        )
    }

    async fn download(&self, blob_id: &str) -> (StatusCode, Vec<u8>) {
        let req = Request::get(format!(
            "/jmap/download/{ACCT}/{blob_id}/x?type=application/octet-stream"
        ))
        .body(Body::empty())
        .unwrap();
        let resp = self.router.clone().oneshot(req).await.unwrap();
        let st = resp.status();
        (
            st,
            resp.into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
    }

    async fn upload(&self, data: Vec<u8>) -> String {
        let req = Request::post(format!("/jmap/upload/{ACCT}/"))
            .header("content-type", "message/rfc822")
            .body(Body::from(data))
            .unwrap();
        let resp = self.router.clone().oneshot(req).await.unwrap();
        let raw = resp.into_body().collect().await.unwrap().to_bytes();
        let v: Value = serde_json::from_slice(&raw).unwrap();
        s(&v, "blobId")
    }
}

fn ids_of(v: &Value) -> Vec<String> {
    v.as_array()
        .unwrap()
        .iter()
        .map(|x| x.as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn mail_flow() {
    let e = Env::new().await;
    let (inbox, trash) = (e.ids["inbox"].clone(), e.ids["trash"].clone());
    let t0 = Utc::now() - chrono::Duration::minutes(5);
    let plain =
        e.up.deliver(&inbox, &sample("Plain hello"), &[], false, t0)
            .await;
    let rich =
        e.up.deliver(
            &inbox,
            &multipart_sample("Quarterly report"),
            &[],
            true,
            t0 + chrono::Duration::seconds(1),
        )
        .await;

    let boxes = e.ok("Mailbox/get", json!({})).await;
    let ib = boxes["list"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == json!(inbox))
        .unwrap()
        .clone();
    assert!(
        ib["totalEmails"] == json!(2)
            && ib["unreadEmails"] == json!(2)
            && ib["totalThreads"] == json!(2)
            && ib["myRights"]["mayReadItems"] == json!(true)
            && ib["role"] == json!("inbox"),
        "inbox {ib}"
    );

    // czlmail's bootstrap: Email/query by receivedAt, then the list properties.
    assert_eq!(
        e.query(json!({"inMailbox": inbox})).await,
        vec![rich.clone(), plain.clone()]
    );
    let got = e
        .ok(
            "Email/get",
            json!({"ids": [rich, plain], "properties": ["id", "blobId", "threadId", "mailboxIds", "keywords", "size",
                "receivedAt", "sentAt", "from", "to", "subject", "preview", "hasAttachment", "messageId", "bodyStructure"],
                "bodyProperties": ["type", "disposition", "name", "partId"]}),
        )
        .await;
    let r = &got["list"][0];
    assert!(
        r["subject"] == json!("Quarterly report")
            && r["hasAttachment"] == json!(true)
            && r["from"][0]["email"] == json!("alice@example.test")
            && r["from"][0]["name"] == json!("Alice")
            && r["mailboxIds"][&inbox] == json!(true),
        "rich {r}"
    );
    let bs = &r["bodyStructure"];
    assert!(
        bs["type"] == json!("multipart/mixed")
            && bs["subParts"].as_array().unwrap().len() == 2
            && bs["subParts"][1]["name"] == json!("report.pdf")
            && bs["partId"].is_null(),
        "bodyStructure {bs}"
    );

    // czlmail's body fetch.
    let got = e
        .ok(
            "Email/get",
            json!({"ids": [rich, plain], "properties": ["id", "bodyStructure", "textBody", "htmlBody", "bodyValues", "attachments", "headers"],
                "fetchTextBodyValues": true, "fetchHTMLBodyValues": true, "maxBodyValueBytes": 1 << 20}),
        )
        .await;
    let rb = &got["list"][0];
    let text_id = s(&rb["textBody"][0], "partId");
    let html_id = s(&rb["htmlBody"][0], "partId");
    assert_eq!(rb["textBody"][0]["type"], json!("text/plain"));
    assert!(
        s(&rb["bodyValues"][&text_id], "value").contains("Café tomorrow"),
        "{rb}"
    );
    assert!(s(&rb["bodyValues"][&html_id], "value").contains("<b>quarterly</b>"));
    assert_eq!(rb["attachments"].as_array().unwrap().len(), 1);
    assert_eq!(rb["attachments"][0]["name"], json!("report.pdf"));
    assert!(
        rb["headers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|h| h["name"] == json!("List-Unsubscribe") && s(h, "value").contains("unsub"))
    );
    let pb = &got["list"][1];
    let pid = s(&pb["textBody"][0], "partId");
    assert!(s(&pb["bodyValues"][&pid], "value").contains("Body of Plain hello"));

    // Blob downloads: the attachment decoded, the whole message as stored.
    let (st, b) = e.download(&s(&rb["attachments"][0], "blobId")).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(b, pdf_bytes());
    let (_, b) = e.download(&format!("m{rich}")).await;
    assert!(String::from_utf8_lossy(&b).contains("Subject: Quarterly report"));
    let (st, _) = e.download("mnothere").await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Server-side search for what the index cannot answer.
    assert_eq!(
        e.query(json!({"body": "quarterly"})).await,
        vec![rich.clone()]
    );
    assert_eq!(
        e.query(json!({"inMailbox": inbox, "text": "Body of Plain"}))
            .await,
        vec![plain.clone()]
    );
    assert_eq!(e.query(json!({"from": "alice"})).await, vec![rich.clone()]);
    let hour_ago = (Utc::now() - chrono::Duration::hours(1)).to_rfc3339();
    let in_an_hour = (Utc::now() + chrono::Duration::hours(1)).to_rfc3339();
    assert_eq!(
        e.query(json!({"inMailbox": inbox, "after": hour_ago, "before": in_an_hour}))
            .await
            .len(),
        2
    );
    assert!(e.query(json!({"before": hour_ago})).await.is_empty());
    assert_eq!(
        e.query(json!({"notKeyword": "$seen", "hasAttachment": true}))
            .await,
        vec![rich.clone()]
    );
    let q = e
        .ok(
            "Email/query",
            json!({"filter": {"inMailbox": inbox}, "collapseThreads": true, "calculateTotal": true,
                "sort": [{"property": "from", "isAscending": true}], "position": 1}),
        )
        .await;
    assert!(
        q["total"] == json!(2)
            && q["position"] == json!(1)
            && q["ids"].as_array().unwrap().len() == 1
            && q["canCalculateChanges"] == json!(false),
        "collapsed page {q}"
    );
    let (name, r) = e.call("Email/query", json!({"filter": {"nope": 1}})).await;
    assert!(
        name == "error" && r["type"] == json!("unsupportedFilter"),
        "{r}"
    );

    // SearchSnippet/get marks the terms.
    let sn = e
        .ok(
            "SearchSnippet/get",
            json!({"filter": {"text": "quarterly"}, "emailIds": [rich, "eunknown"]}),
        )
        .await;
    assert_eq!(
        sn["list"][0]["subject"],
        json!("<mark>Quarterly</mark> report")
    );
    assert_eq!(sn["notFound"], json!(["eunknown"]));

    // Thread/get.
    let th = s(
        &e.ok(
            "Email/get",
            json!({"ids": [plain], "properties": ["threadId"]}),
        )
        .await["list"][0],
        "threadId",
    );
    let t = e.ok("Thread/get", json!({"ids": [th, "tnone"]})).await;
    assert_eq!(t["list"][0]["emailIds"], json!([plain]));
    assert_eq!(t["notFound"], json!(["tnone"]));

    // Writes: mark read and flag, move to trash.
    let s1 = e.state().await;
    let res = e
        .ok(
            "Email/set",
            json!({"update": {
                rich.clone(): {"keywords/$seen": true, "keywords/$flagged": true},
                plain.clone(): {"mailboxIds": {trash.clone(): true}},
            }}),
        )
        .await;
    assert!(
        res["updated"].as_object().unwrap().len() == 2
            && res["notUpdated"].is_null()
            && s(&res, "newState") != s1,
        "set update {res}"
    );
    let after = e
        .ok(
            "Email/get",
            json!({"ids": [plain, rich], "properties": ["keywords", "mailboxIds"]}),
        )
        .await;
    assert_eq!(after["list"][0]["mailboxIds"], json!({trash.clone(): true}));
    assert_eq!(
        after["list"][1]["keywords"],
        json!({"$seen": true, "$flagged": true})
    );
    let ch = e.ok("Email/changes", json!({"sinceState": s1})).await;
    let mut updated = ids_of(&ch["updated"]);
    updated.sort();
    let mut want = vec![plain.clone(), rich.clone()];
    want.sort();
    assert_eq!(updated, want, "changes {ch}");

    // Destroy, with an unknown id.
    let res = e
        .ok("Email/set", json!({"destroy": [rich, "eunknown"]}))
        .await;
    assert_eq!(res["destroyed"], json!([rich]));
    assert_eq!(res["notDestroyed"]["eunknown"]["type"], json!("notFound"));

    // Bad patches are per-email errors.
    let res = e
        .ok(
            "Email/set",
            json!({"update": {plain.clone(): {"mailboxIds": {inbox.clone(): true, trash.clone(): true}}, "eunknown": {"subject": "no"}}}),
        )
        .await;
    assert_eq!(res["notUpdated"][&plain]["type"], json!("tooManyMailboxes"));
    assert_eq!(res["notUpdated"]["eunknown"]["type"], json!("notFound"));
    let res = e
        .ok(
            "Email/set",
            json!({"update": {plain.clone(): {"subject": "no"}}}),
        )
        .await;
    assert_eq!(
        res["notUpdated"][&plain]["type"],
        json!("invalidProperties")
    );
    // ifInState.
    let (name, r) = e
        .call("Email/set", json!({"ifInState": "1-0", "destroy": [plain]}))
        .await;
    assert!(
        name == "error" && r["type"] == json!("stateMismatch"),
        "{r}"
    );

    // Wrong password upstream: reads come from the index, writes fail with 40110.
    e.ups.set(
        ACCT,
        Some(Arc::clone(&e.up) as Arc<dyn Upstream>),
        Some(UpstreamError {
            status: UPSTREAM_AUTH_REQUIRED.to_string(),
            code: CODE_UPSTREAM_AUTH_REQUIRED,
        }),
    );
    assert_eq!(
        e.query(json!({"inMailbox": trash})).await,
        vec![plain.clone()]
    );
    let m = e
        .ok(
            "Email/get",
            json!({"ids": [plain], "properties": ["subject"]}),
        )
        .await;
    assert_eq!(m["list"][0]["subject"], json!("Plain hello"));
    let (name, r) = e
        .call(
            "Email/set",
            json!({"update": {plain.clone(): {"keywords/$seen": null}}}),
        )
        .await;
    assert!(
        name == "error"
            && r["type"] == json!("serverUnavailable")
            && r["czlUpstream"]["code"] == json!(40110)
            && r["czlUpstream"]["status"] == json!("authRequired"),
        "write while auth failed: {name} {r}"
    );
    let (name, r) = e
        .call(
            "Email/get",
            json!({"ids": [plain], "properties": ["bodyValues"], "fetchTextBodyValues": true}),
        )
        .await;
    assert!(
        name == "error" && r["type"] == json!("serverUnavailable"),
        "{r}"
    );
    // The whole message was cached by the body fetch; uncached parts answer 503.
    let (st, _) = e.download(&format!("m{plain}")).await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = e.download(&format!("p{plain}.9")).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (name, r) = e
        .call("Email/query", json!({"filter": {"text": "x"}}))
        .await;
    assert!(
        name == "error" && r["type"] == json!("serverUnavailable"),
        "{r}"
    );

    // No running upstream at all: every method is serverUnavailable.
    e.ups.set(ACCT, None, None);
    let (name, r) = e.call("Mailbox/get", json!({})).await;
    assert!(
        name == "error" && r["czlUpstream"]["code"] == json!(50210),
        "{r}"
    );
}

#[tokio::test]
async fn mailboxes_and_import() {
    let e = Env::new().await;
    let inbox = e.ids["inbox"].clone();

    // Create a parent and a child in one call, then rename and move.
    let res = e
        .ok(
            "Mailbox/set",
            json!({"create": {"c": {"name": "Acme", "parentId": "#p"}, "p": {"name": "Clients"}}}),
        )
        .await;
    assert!(res["notCreated"].is_null(), "{res}");
    let parent = s(&res["created"]["p"], "id");
    let child = s(&res["created"]["c"], "id");
    assert_eq!(res["created"]["c"]["myRights"]["mayRename"], json!(true));
    let res = e
        .ok(
            "Mailbox/set",
            json!({"update": {child.clone(): {"name": "Acme Corp", "parentId": null}}}),
        )
        .await;
    assert!(
        res["updated"].as_object().unwrap().contains_key(&child),
        "{res}"
    );
    let all = e.ok("Mailbox/get", json!({"ids": [child]})).await;
    assert_eq!(all["list"][0]["name"], json!("Acme Corp"));
    assert!(all["list"][0]["parentId"].is_null());
    let res = e
        .ok(
            "Mailbox/set",
            json!({"update": {parent.clone(): {"parentId": parent.clone()}, inbox.clone(): {"role": "trash"}}}),
        )
        .await;
    assert_eq!(
        res["notUpdated"][&parent]["type"],
        json!("invalidProperties")
    );
    assert_eq!(
        res["notUpdated"][&inbox]["type"],
        json!("invalidProperties")
    );
    let q = e
        .ok(
            "Mailbox/query",
            json!({"filter": {"hasAnyRole": false}, "sort": [{"property": "name"}]}),
        )
        .await;
    assert_eq!(ids_of(&q["ids"]), vec![child.clone(), parent.clone()]);
    let q = e
        .ok("Mailbox/query", json!({"filter": {"role": "inbox"}}))
        .await;
    assert_eq!(ids_of(&q["ids"]), vec![inbox.clone()]);

    // Import a message into the child; destroying it then needs onDestroyRemoveEmails.
    let blob = e.upload(sample("Imported note")).await;
    let imp = e
        .ok(
            "Email/import",
            json!({"emails": {"n": {"blobId": blob, "mailboxIds": {child.clone(): true}, "keywords": {"$seen": true}}}}),
        )
        .await;
    let created = &imp["created"]["n"];
    assert!(
        !s(created, "id").is_empty() && !s(created, "threadId").is_empty(),
        "{imp}"
    );
    let id = s(created, "id");
    let m = e
        .ok(
            "Email/get",
            json!({"ids": [id], "properties": ["subject", "mailboxIds", "keywords"]}),
        )
        .await;
    assert_eq!(m["list"][0]["subject"], json!("Imported note"));
    assert_eq!(m["list"][0]["keywords"], json!({"$seen": true}));
    let imp = e
        .ok(
            "Email/import",
            json!({"emails": {"x": {"blobId": "unothere0000000000000000000", "mailboxIds": {child.clone(): true}}}}),
        )
        .await;
    assert_eq!(imp["notCreated"]["x"]["type"], json!("blobNotFound"));

    let res = e
        .ok("Mailbox/set", json!({"destroy": [child, inbox]}))
        .await;
    assert_eq!(
        res["notDestroyed"][&child]["type"],
        json!("mailboxHasEmail")
    );
    assert_eq!(res["notDestroyed"][&inbox]["type"], json!("forbidden"));
    let res = e
        .ok(
            "Mailbox/set",
            json!({"destroy": [child, parent], "onDestroyRemoveEmails": true}),
        )
        .await;
    assert_eq!(res["destroyed"].as_array().unwrap().len(), 2, "{res}");

    // Email/set create builds the message from its properties.
    let res = e
        .ok(
            "Email/set",
            json!({"create": {"d": {
                "mailboxIds": {e.ids["drafts"].clone(): true},
                "keywords": {"$draft": true},
                "from": [{"name": "Me", "email": "me@example.test"}],
                "to": [{"email": "you@example.test"}],
                "subject": "Draft über",
                "header:X-Custom:asText": "Grüße",
                "textBody": [{"partId": "t", "type": "text/plain"}],
                "bodyValues": {"t": {"value": "Draft text\n"}},
            }}}),
        )
        .await;
    let d = s(&res["created"]["d"], "id");
    assert!(!d.is_empty(), "{res}");
    let m = e
        .ok(
            "Email/get",
            json!({"ids": [d], "properties": ["subject", "textBody", "bodyValues", "header:X-Custom:asText", "keywords"], "fetchTextBodyValues": true}),
        )
        .await;
    let l = &m["list"][0];
    assert_eq!(l["subject"], json!("Draft über"));
    assert_eq!(l["header:X-Custom:asText"], json!("Grüße"));
    let pid = s(&l["textBody"][0], "partId");
    assert!(s(&l["bodyValues"][&pid], "value").contains("Draft text"));
    let res = e
        .ok(
            "Email/set",
            json!({"create": {"b": {"mailboxIds": {inbox.clone(): true}, "bodyStructure": {}}}}),
        )
        .await;
    assert_eq!(res["notCreated"]["b"]["type"], json!("invalidProperties"));

    // queryChanges is never calculable.
    let (name, r) = e
        .call("Email/queryChanges", json!({"sinceQueryState": "x"}))
        .await;
    assert!(
        name == "error" && r["type"] == json!("cannotCalculateChanges"),
        "{r}"
    );
    let (name, r) = e
        .call("Email/changes", json!({"sinceState": "garbage"}))
        .await;
    assert!(
        name == "error" && r["type"] == json!("cannotCalculateChanges"),
        "{r}"
    );
}

#[tokio::test]
async fn upstream_refusals() {
    let e = Env::new().await;
    let inbox = e.ids["inbox"].clone();
    let a =
        e.up.deliver(&inbox, &sample("one"), &[], false, Utc::now())
            .await;
    // The server refusing a write is a SetError; an outage before anything
    // was written fails the call.
    e.up.faults.lock().unwrap().writes = Some(ErrorKind::Rejected);
    let res = e
        .ok(
            "Email/set",
            json!({"update": {a.clone(): {"keywords/$seen": true}}}),
        )
        .await;
    assert_eq!(res["notUpdated"][&a]["type"], json!("forbidden"));
    assert!(
        res["updated"].as_object().is_none_or(|u| u.is_empty()),
        "{res}"
    );
    e.up.faults.lock().unwrap().writes = Some(ErrorKind::Unreachable);
    let (name, r) = e.call("Email/set", json!({"destroy": [a]})).await;
    assert!(
        name == "error" && r["czlUpstream"]["code"] == json!(50210),
        "{r}"
    );
    e.up.faults.lock().unwrap().writes = None;
    // A message gone from the server is notFound on Email/get.
    e.up.raws.lock().unwrap().clear();
    let m = e
        .ok(
            "Email/get",
            json!({"ids": [a], "properties": ["bodyValues"], "fetchAllBodyValues": true}),
        )
        .await;
    assert_eq!(m["notFound"], json!([a]));
}

/// "novak" finds "Nováková": a text condition also matches the index's
/// addresses and subject without regard to accents, and when the server
/// cannot run the search (Exchange with accented text) the index answers alone.
#[tokio::test]
async fn query_ignores_accents() {
    let e = Env::new().await;
    let inbox = e.ids["inbox"].clone();
    let raw = "From: =?UTF-8?Q?Jana_Nov=C3=A1kov=C3=A1?= <jana@example.test>\r\n\
               To: user@example.test\r\nSubject: =?UTF-8?Q?Smlouva_Ji=C4=8D=C3=ADn?=\r\n\
               Date: Mon, 2 Feb 2026 08:00:00 +0000\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n\
               Dobry den\r\n";
    let id =
        e.up.deliver(&inbox, raw.as_bytes(), &[], false, Utc::now())
            .await;
    e.up.deliver(&inbox, &sample("Plain"), &[], false, Utc::now())
        .await;

    for text in ["novak", "NOVÁKOVÁ", "nováková", "jicin", "Jičín"] {
        assert_eq!(
            e.query(json!({"text": text})).await,
            vec![id.clone()],
            "{text}"
        );
    }
    assert_eq!(e.query(json!({"from": "novakova"})).await, vec![id.clone()]);
    assert_eq!(e.query(json!({"subject": "JIČÍN"})).await, vec![id.clone()]);
    // Two letters are too short for the index: a scan, exact about accents.
    assert_eq!(e.query(json!({"subject": "ČÍ"})).await, vec![id.clone()]);
    assert!(e.query(json!({"subject": "ci"})).await.is_empty());
    // The index holds names and addresses, not the JSON they are stored in.
    for key in ["mail", "name", "email"] {
        assert!(e.query(json!({"text": key})).await.is_empty(), "{key}");
        assert!(e.query(json!({"from": key})).await.is_empty(), "{key}");
    }
    assert_eq!(
        e.query(json!({"from": "jana@example"})).await,
        vec![id.clone()]
    );
    // The server still answers what the index lacks (the body).
    assert_eq!(e.query(json!({"text": "dobry"})).await, vec![id.clone()]);
    assert!(e.query(json!({"text": "novy"})).await.is_empty());

    e.up.faults.lock().unwrap().searches = Some(ErrorKind::Rejected);
    assert_eq!(e.query(json!({"text": "novak"})).await, vec![id.clone()]);
    assert!(e.query(json!({"text": "dobry"})).await.is_empty());
    let (name, r) = e
        .call("Email/query", json!({"filter": {"body": "dobry"}}))
        .await;
    assert!(
        name == "error" && r["type"] == json!("unsupportedFilter"),
        "{r}"
    );
}

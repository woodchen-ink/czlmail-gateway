//! On-disk compatibility with index files written by the Go gateway.
//!
//! The fixtures under testdata/mailindex were produced by driving the former Go
//! implementation's index package (do not regenerate): `schema.json` is its
//! sqlite_master, `go_index.sqlite` the file it left after the script below,
//! `go_result.json` its states, hook calls, reads, /changes answers and table
//! dumps. The same script runs here and must give the same answers and rows
//! (wall-clock columns aside; thread ids are random and compared through the
//! email that created them).

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Duration, SecondsFormat, TimeZone, Utc};
use czlmail_gateway::service::mailindex::{
    Error, IndexEmail, IndexMailbox, Keywords, States, Store, TYPES, Tx, flags_to_keywords,
    parse_state,
};
use serde_json::{Value, json};
use sqlx::Row;

fn testdata() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/testdata/mailindex")
}

fn load(name: &str) -> Value {
    serde_json::from_slice(&std::fs::read(testdata().join(name)).unwrap()).unwrap()
}

fn t0() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap()
}

fn t1() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 3, 4, 5, 6, 7).unwrap() + Duration::nanoseconds(123_456_789)
}

fn em(id: &str, msg_id: &str, size: i64) -> IndexEmail {
    IndexEmail {
        id: id.into(),
        message_id: msg_id.into(),
        size,
        received_at: t0(),
        keywords: "{}".into(),
        from: r#"[{"name":"A","email":"a@example.com"}]"#.into(),
        to: "[]".into(),
        cc: "[]".into(),
        bcc: "[]".into(),
        sender: "[]".into(),
        reply_to: "[]".into(),
        in_reply_to: "[]".into(),
        references: "[]".into(),
        subject: format!("S {id}"),
        preview: format!("p {id}"),
        body_structure: r#"{"type":"text/plain"}"#.into(),
        ..Default::default()
    }
}

fn strs(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| (*s).to_owned()).collect()
}

fn seqs(st: &Option<States>) -> Value {
    match st {
        None => Value::Null,
        Some(m) => Value::Object(
            m.iter()
                .map(|(k, v)| (k.clone(), json!(parse_state(v).unwrap().1)))
                .collect(),
        ),
    }
}

#[derive(Default)]
struct Run {
    steps: Vec<Value>,
    returned: Vec<Value>,
    reads: BTreeMap<String, Value>,
    thread_of: BTreeMap<String, String>,
}

async fn create(
    tx: &mut Tx,
    thread_of: &mut BTreeMap<String, String>,
    mut e: IndexEmail,
    refs: &[&str],
    mb: &str,
    uid: u32,
    ms: u64,
) -> Result<(), Error> {
    let r = tx.create_email(&mut e, &strs(refs), mb, uid, ms).await;
    thread_of.insert(e.id.clone(), e.thread_id.clone());
    r
}

fn orphan_json(o: &czlmail_gateway::service::mailindex::Orphan) -> Value {
    json!({"ID": o.id, "UpstreamID": o.upstream_id, "MessageID": o.message_id, "Size": o.size,
        "ReceivedAt": o.received_at.to_rfc3339_opts(SecondsFormat::AutoSi, true), "From": o.from})
}

impl Run {
    async fn step(
        &mut self,
        s: &Store,
        f: impl AsyncFnOnce(&mut Tx, &mut Self) -> Result<(), Error>,
    ) {
        let st = s.write(async |tx| f(tx, self).await).await.unwrap();
        self.returned.push(seqs(&st));
        let m = s.meta();
        self.steps.push(json!({"Mailbox": m.mailbox_seq, "Email": m.email_seq, "Thread": m.thread_seq, "Seq": m.seq}));
    }
}

/// The script the fixtures were generated with, step for step.
async fn script(s: &Store) -> Run {
    let mut r = Run::default();
    r.step(s, async |tx, r| {
        for mut m in [
            IndexMailbox {
                id: "minbox".into(),
                name: "INBOX".into(),
                delimiter: "/".into(),
                role: "inbox".into(),
                attrs: r#"["\\HasNoChildren"]"#.into(),
                subscribed: true,
                uid_validity: 1,
                uid_next: 10,
                highest_mod_seq: 3,
                messages: 1,
                synced_at: Some(t1()),
                ..Default::default()
            },
            IndexMailbox {
                id: "marchive".into(),
                name: "Archive".into(),
                delimiter: "/".into(),
                role: "archive".into(),
                attrs: "[]".into(),
                sort_order: 2,
                ..Default::default()
            },
            IndexMailbox {
                id: "mall".into(),
                name: "[Gmail]/All Mail".into(),
                attrs: "[]".into(),
                hidden: true,
                upstream_id: "F1".into(),
                ..Default::default()
            },
            IndexMailbox {
                id: "mlabel".into(),
                name: "Work".into(),
                attrs: "[]".into(),
                virtual_: true,
                label: "Work".into(),
                parent_id: "minbox".into(),
                ..Default::default()
            },
            IndexMailbox {
                id: "mtrash".into(),
                name: "Trash".into(),
                attrs: "[]".into(),
                role: "trash".into(),
                ..Default::default()
            },
        ] {
            tx.create_mailbox(&mut m).await?;
        }
        let mut e = em("e1", "1@x", 100);
        e.sent_at = Some(t1());
        e.has_attachment = true;
        tx.delivered("e1");
        tx.set_last_full_sync(t1());
        create(tx, &mut r.thread_of, e, &[], "minbox", 1, 0).await
    })
    .await;
    r.step(s, async |tx, _| {
        tx.set_ready();
        Ok(())
    })
    .await;
    r.step(s, async |tx, r| {
        create(
            tx,
            &mut r.thread_of,
            em("e2", "2@x", 200),
            &["1@x"],
            "minbox",
            2,
            0,
        )
        .await?;
        tx.delivered("e2");
        create(
            tx,
            &mut r.thread_of,
            em("e3", "3@x", 300),
            &["p@x", "p@x", ""],
            "minbox",
            3,
            0,
        )
        .await?;
        create(
            tx,
            &mut r.thread_of,
            em("ep", "p@x", 400),
            &[],
            "minbox",
            4,
            0,
        )
        .await?;
        let mut e4 = em("e4", "4@x", 500);
        e4.upstream_id = "oid:A".into();
        e4.upstream_thread_id = "gm1".into();
        create(tx, &mut r.thread_of, e4, &[], "mall", 1, 2).await?;
        let mut e5 = em("e5", "5@x", 600);
        e5.upstream_thread_id = "gm1".into();
        create(tx, &mut r.thread_of, e5, &[], "mall", 2, 2).await?;
        tx.delivered("e5");
        tx.set_virtual("e4", 1, &strs(&["mlabel"])).await
    })
    .await;
    r.step(s, async |tx, _| {
        tx.set_keywords(
            "minbox",
            1,
            &flags_to_keywords(&["\\Seen", "Work", "$HasAttachment"]),
            5,
        )
        .await?;
        tx.set_keywords("minbox", 1, &Keywords::default(), 4)
            .await?;
        tx.set_keywords("mall", 1, &flags_to_keywords(&["\\Seen"]), 7)
            .await?;
        tx.set_keywords("mall", 2, &flags_to_keywords(&["\\Flagged"]), 0)
            .await?;
        tx.set_keywords("minbox", 99, &Keywords::default(), 1).await
    })
    .await;
    r.step(s, async |tx, _| {
        for mut m in tx.mailboxes().await? {
            match m.id.as_str() {
                "marchive" => {
                    m.name = "Archive2".into();
                    tx.update_mailbox(&m, true).await?;
                }
                "minbox" => {
                    m.uid_next = 20;
                    m.changed_at = Some(t0());
                    tx.update_mailbox(&m, false).await?;
                }
                _ => {}
            }
        }
        Ok(())
    })
    .await;
    r.step(s, async |tx, r| {
        tx.detach("minbox", &[2, 3]).await?;
        let mut orphans = tx.orphans().await?;
        orphans.sort_by(|a, b| a.id.cmp(&b.id));
        r.reads.insert(
            "orphans5".into(),
            Value::Array(orphans.iter().map(orphan_json).collect()),
        );
        for o in &orphans {
            if o.id == "e2" {
                tx.attach(o, "marchive", 7, 3).await?;
            }
        }
        let n = tx.merge_orphans().await?;
        r.reads.insert("merged5".into(), json!(n));
        let n = tx.destroy_orphans().await?;
        r.reads.insert("destroyed5".into(), json!(n));
        Ok(())
    })
    .await;
    r.step(s, async |tx, _| {
        tx.detach_all("marchive").await?;
        for o in tx.orphans().await? {
            tx.attach(&o, "marchive", 1, 0).await?;
        }
        tx.destroy_orphans().await.map(|_| ())
    })
    .await;
    r.step(s, async |tx, r| {
        let draft = Keywords([("$draft".to_owned(), true)].into_iter().collect());
        tx.set_keywords("minbox", 1, &draft, 0).await?;
        tx.rebind("e1", "minbox", 1, "marchive", 9).await?;
        let has = tx.has_uid("marchive", 9).await?;
        r.reads.insert("has9".into(), json!(has));
        tx.remove_uids("marchive", &[9]).await
    })
    .await;
    r.step(s, async |tx, r| {
        tx.set_trash_labels("e4", Some(&strs(&["Work", "\\Important"])))
            .await?;
        tx.set_trash_labels("e5", None).await?;
        let mut b = em("ignored", "", 410);
        b.upstream_id = "oid:B".into();
        b.keywords = r#"{"$seen":true,"$answered":true}"#.into();
        b.received_at = t1();
        tx.bind("ep", &b, "mtrash", 3, 9).await?;
        let mut rc = em("ignored2", "r@x", 610);
        rc.subject = "replaced".into();
        rc.upstream_thread_id = "gm1".into();
        rc.upstream_id = "oid:C".into();
        let vm = tx.virtual_mailboxes("e4").await?;
        r.reads.insert("virtual8".into(), json!(vm));
        tx.replace_content("e5", &mut rc, &strs(&["p@x", "4@x"]), "mall", 5, 11)
            .await
    })
    .await;
    r.step(s, async |tx, r| {
        create(
            tx,
            &mut r.thread_of,
            em("e6", "m@x", 50),
            &[],
            "minbox",
            10,
            0,
        )
        .await
    })
    .await;
    r.step(s, async |tx, r| {
        let mut e = em("e7", "m@x", 50);
        e.keywords = r#"{"$flagged":true}"#.into();
        e.flagged = true;
        create(tx, &mut r.thread_of, e, &[], "marchive", 11, 0).await
    })
    .await;
    r.step(s, async |tx, r| {
        tx.detach("minbox", &[10]).await?;
        let n = tx.merge_orphans().await?;
        r.reads.insert("merged11".into(), json!(n));
        let n = tx.destroy_orphans().await?;
        r.reads.insert("destroyed11".into(), json!(n));
        Ok(())
    })
    .await;
    r.step(s, async |tx, r| {
        tx.destroy_mailbox("mlabel").await?;
        tx.remove_mailbox("mtrash").await?;
        let mut m = IndexMailbox {
            id: "mnew".into(),
            name: "New".into(),
            attrs: "[]".into(),
            ..Default::default()
        };
        tx.create_mailbox(&mut m).await?;
        tx.destroy_mailbox("mnew").await?;
        let n = tx.destroy_orphans().await?;
        r.reads.insert("destroyed12".into(), json!(n));
        Ok(())
    })
    .await;
    r.step(s, async |tx, _| tx.destroy_email("e4").await).await;
    r.step(s, async |_, _| Ok(())).await;

    let fu = s.folder_uids("marchive").await.unwrap();
    r.reads.insert(
        "folderUIDs".into(),
        Value::Object(
            fu.iter()
                .map(|(k, v)| {
                    (
                        k.to_string(),
                        json!({"EmailID": v.email_id, "ModSeq": v.mod_seq, "Keywords": v.keywords}),
                    )
                })
                .collect(),
        ),
    );
    let mut mu = Value::Null;
    s.write(async |tx| {
        let m = tx.mailbox_uids("mall").await?;
        mu = Value::Object(
            m.iter()
                .map(|(k, v)| {
                    (
                        k.to_string(),
                        json!({"MailboxID": v.mailbox_id, "UID": v.uid, "EmailID": v.email_id, "ModSeq": v.mod_seq}),
                    )
                })
                .collect(),
        );
        Ok::<(), Error>(())
    })
    .await
    .unwrap();
    r.reads.insert("mailboxUIDs".into(), mu);
    let dd = s.deleted_draft("e1").await;
    r.reads.insert(
        "deletedDraft".into(),
        json!([dd.clone().unwrap_or_default(), dd.is_some()]),
    );
    r
}

async fn changes_of(s: &Store, steps: &[Value]) -> Vec<Value> {
    let generation = s.meta().generation;
    let mut res = Vec::new();
    for (i, st) in steps.iter().enumerate() {
        for typ in TYPES {
            for mx in [0usize, 1, 2] {
                let since = format!("{generation}-{}", st[typ].as_i64().unwrap());
                let mut r = json!({"step": i, "type": typ, "max": mx});
                match s.changes(typ, &since, mx).await {
                    Err(Error::CannotCalculateChanges) => {
                        r["error"] = json!("cannotCalculateChanges")
                    }
                    Err(e) => r["error"] = json!(e.to_string()),
                    Ok(ch) => {
                        r["old"] = json!(parse_state(&ch.old_state).unwrap().1);
                        r["new"] = json!(parse_state(&ch.new_state).unwrap().1);
                        r["more"] = json!(ch.has_more_changes);
                        r["created"] = json!(ch.created);
                        r["updated"] = json!(ch.updated);
                        r["destroyed"] = json!(ch.destroyed);
                        r["countsOnly"] = json!(ch.counts_only);
                    }
                }
                res.push(r);
            }
        }
    }
    res
}

const TABLES: [&str; 8] = [
    "index_meta",
    "mailboxes",
    "emails",
    "memberships",
    "email_refs",
    "changelog",
    "deleted_drafts",
    "sqlite_sequence",
];

/// Every row of every table as SQLite's quote() of each column.
async fn dump(s: &Store) -> Value {
    let mut out = serde_json::Map::new();
    for t in TABLES {
        let cols: Vec<String> =
            sqlx::query_scalar("SELECT name FROM pragma_table_info(?) ORDER BY cid")
                .bind(t)
                .fetch_all(s.db())
                .await
                .unwrap();
        let q: Vec<String> = cols.iter().map(|c| format!("quote(\"{c}\")")).collect();
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {} FROM {t} ORDER BY 1, 2",
            q.join(",")
        )))
        .fetch_all(s.db())
        .await
        .unwrap();
        let mut v = vec![json!(cols)];
        for r in rows {
            let vals: Vec<String> = (0..cols.len()).map(|i| r.get::<String, _>(i)).collect();
            v.push(json!(vals));
        }
        out.insert(t.to_owned(), Value::Array(v));
    }
    Value::Object(out)
}

/// Blanks the wall-clock columns (and the generation, the creation second).
fn blank_clock(tables: &mut Value) {
    let ignore: HashMap<&str, &[&str]> = HashMap::from([
        ("index_meta", &["generation", "updated_at"][..]),
        ("emails", &["created_at"][..]),
        ("changelog", &["created_at"][..]),
        ("deleted_drafts", &["deleted_at"][..]),
    ]);
    for (t, cols) in ignore {
        let rows = tables[t].as_array_mut().unwrap();
        let header: Vec<String> = serde_json::from_value(rows[0].clone()).unwrap();
        let idx: Vec<usize> = cols
            .iter()
            .map(|c| header.iter().position(|h| h == c).unwrap())
            .collect();
        for row in rows.iter_mut().skip(1) {
            for i in &idx {
                row[*i] = json!("*");
            }
        }
    }
}

/// Replaces each thread id by the id of the email whose creation gave it.
fn normalize_threads(v: &Value, thread_of: &BTreeMap<String, String>) -> Value {
    let mut label: BTreeMap<&str, String> = BTreeMap::new();
    for (eid, tid) in thread_of {
        label
            .entry(tid.as_str())
            .or_insert_with(|| format!("thread-of-{eid}"));
    }
    let mut s = v.to_string();
    for (tid, l) in label {
        s = s.replace(tid, &l);
    }
    serde_json::from_str(&s).unwrap()
}

fn assert_same(what: &str, go: &Value, rust: &Value) {
    assert!(
        go == rust,
        "{what} differs\n go:   {}\n rust: {}",
        serde_json::to_string(go).unwrap(),
        serde_json::to_string(rust).unwrap()
    );
}

#[tokio::test]
async fn schema_matches_go() {
    let dir = tempfile::tempdir().unwrap();
    let s = Store::open(dir.path(), "acc1").await.unwrap();
    // `email_text` (the search index, its triggers and FTS5's own tables) is
    // this gateway's addition; everything else is as the Go gateway wrote it.
    let rows = sqlx::query(
        "SELECT type || ' ' || name, COALESCE(sql, '') FROM sqlite_master \
         WHERE substr(name, 1, 10) <> 'email_text'",
    )
    .fetch_all(s.db())
    .await
    .unwrap();
    let got: BTreeMap<String, String> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
    let want: BTreeMap<String, String> = serde_json::from_value(load("schema.json")).unwrap();
    assert_eq!(got, want);
    let journal: String = sqlx::query_scalar("PRAGMA journal_mode")
        .fetch_one(s.db())
        .await
        .unwrap();
    assert_eq!(journal, "wal");
    s.close().await;
}

#[tokio::test]
async fn same_script_same_result() {
    let go = load("go_result.json");
    let dir = tempfile::tempdir().unwrap();
    let s = Store::open(dir.path(), "acc1").await.unwrap();
    let hooks: Arc<Mutex<Vec<Value>>> = Arc::default();
    let delivered: Arc<Mutex<Vec<Vec<String>>>> = Arc::default();
    let (h, d) = (hooks.clone(), delivered.clone());
    s.on_commit(move |st| h.lock().unwrap().push(seqs(&Some(st))));
    s.on_delivered(move |ids| d.lock().unwrap().push(ids));

    let run = script(&s).await;
    let go_threads: BTreeMap<String, String> =
        serde_json::from_value(go["reads"]["threadOf"].clone()).unwrap();
    let norm_go = |v: &Value| normalize_threads(v, &go_threads);
    let norm_rust = |v: &Value| normalize_threads(v, &run.thread_of);

    assert_same("steps", &go["steps"], &json!(run.steps));
    assert_same("returned", &go["returned"], &json!(run.returned));
    assert_same("hooks", &go["hooks"], &json!(*hooks.lock().unwrap()));
    assert_same(
        "delivered",
        &go["delivered"],
        &json!(*delivered.lock().unwrap()),
    );
    let mut reads = json!(run.reads);
    reads["threadOf"] = json!(run.thread_of);
    assert_same("reads", &norm_go(&go["reads"]), &norm_rust(&reads));

    let changes = changes_of(&s, &run.steps).await;
    assert_same(
        "changes",
        &norm_go(&go["changes"]),
        &norm_rust(&json!(changes)),
    );
    let trimmed = s.trim(Duration::days(30), 10).await.unwrap();
    assert_eq!(go["trimmed"], json!(trimmed));
    let after = changes_of(&s, &run.steps).await;
    assert_same(
        "changes after trim",
        &norm_go(&go["afterTrim"]),
        &norm_rust(&json!(after)),
    );

    let mut want = go["tables"].clone();
    let mut got = dump(&s).await;
    blank_clock(&mut want);
    blank_clock(&mut got);
    assert_same("tables", &norm_go(&want), &norm_rust(&got));
    s.close().await;

    // Leaves the file for an external check (MAILINDEX_EXPORT_DIR).
    if let Ok(out) = std::env::var("MAILINDEX_EXPORT_DIR") {
        std::fs::copy(
            dir.path().join("upstreams/acc1.sqlite"),
            Path::new(&out).join("rust_index.sqlite"),
        )
        .unwrap();
    }
}

#[tokio::test]
async fn go_file_reads_and_writes() {
    let go = load("go_result.json");
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("upstreams")).unwrap();
    std::fs::copy(
        testdata().join("go_index.sqlite"),
        dir.path().join("upstreams/acc1.sqlite"),
    )
    .unwrap();
    let s = Store::open(dir.path(), "acc1").await.unwrap();

    // Opening migrated nothing and reads every row as the fixture holds it.
    assert_same("tables", &go["tables"], &dump(&s).await);
    let meta = s.meta();
    assert!(meta.ready);
    assert_eq!(meta.min_seq, 40);
    let steps: Vec<Value> = serde_json::from_value(go["steps"].clone()).unwrap();
    assert_same(
        "changes",
        &go["afterTrim"],
        &json!(changes_of(&s, &steps).await),
    );

    // Writing continues the fixture's changelog.
    let before = s.states().unwrap();
    let st = s
        .write(async |tx| {
            let mut e = em("e9", "9@x", 90);
            tx.create_email(&mut e, &strs(&["m@x"]), "minbox", 30, 0)
                .await?;
            tx.set_keywords("marchive", 11, &flags_to_keywords(&["\\Seen"]), 4)
                .await
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(st["Email"], format!("{}-54", meta.generation));
    let ch = s.changes("Email", &before["Email"], 0).await.unwrap();
    assert_eq!((ch.created, ch.updated), (strs(&["e9"]), strs(&["e6"])));
    let th = s.changes("Thread", &before["Thread"], 0).await.unwrap();
    assert_eq!(th.updated.len(), 1, "joins e6's thread: {th:?}");
    let integrity: String = sqlx::query_scalar("PRAGMA integrity_check")
        .fetch_one(s.db())
        .await
        .unwrap();
    assert_eq!(integrity, "ok");
    s.close().await;
}

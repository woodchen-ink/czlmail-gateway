#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use super::{Options, Upstream, new_with_options};
use crate::pkg::imaptest::{self, Mailbox, Server, sample};
use crate::pkg::netx::{self, netxtest};
use crate::service::mailindex::{
    self, Changes, IndexEmail, States, Store, TYPE_EMAIL, TYPE_MAILBOX, TYPE_THREAD,
};
use crate::service::upstream::{
    self as up, CODE_PROBE_AUTH, CODE_PROBE_PROXY, Config, Endpoint, ErrorKind, Hint, KIND_IMAP,
    SyncRequest, Upstream as _,
};

pub(super) fn config(addr: &str, user: &str, pass: &str, proxy: Option<netx::Proxy>) -> Config {
    let (host, port) = netx::split_host_port(addr).unwrap();
    let mut cfg = Config::new(Arc::new(netx::new(netx::Options {
        allow_private: true,
        proxy,
        timeout: Duration::from_secs(5),
    })));
    cfg.account_id = format!(
        "a{}",
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
    );
    cfg.kind = KIND_IMAP.into();
    cfg.imap = Endpoint {
        host,
        port: port.parse().unwrap(),
        tls: crate::pkg::imapc::TLS_NONE.into(),
        username: user.into(),
        password: pass.into(),
    };
    cfg
}

struct Harness {
    up: Arc<Upstream>,
    idx: Arc<Store>,
    mbox: Mailbox,
    _dir: tempfile::TempDir,
}

async fn new_harness(srv: &Server) -> Harness {
    let user = srv.new_user();
    let mbox = user.dial().await; // also creates the mailbox
    let cfg = config(&srv.addr, &user.name, &user.password, None);
    let dir = tempfile::tempdir().unwrap();
    let idx = Arc::new(Store::open(dir.path(), &cfg.account_id).await.unwrap());
    let up = new_with_options(cfg, idx.clone(), Options::default());
    Harness {
        up,
        idx,
        mbox,
        _dir: dir,
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.up.close_all();
    }
}

impl Harness {
    async fn sync(&self, req: SyncRequest) -> States {
        let (st, res) = self.up.sync(req).await;
        res.unwrap();
        st
    }

    async fn mailbox_id(&self, name: &str) -> String {
        sqlx::query_scalar("SELECT id FROM mailboxes WHERE name = ? LIMIT 1")
            .bind(name)
            .fetch_one(self.idx.db())
            .await
            .unwrap_or_else(|e| panic!("mailbox {name}: {e}"))
    }

    /// The email id at (folder, uid).
    async fn email_in(&self, folder: &str, uid: u32) -> String {
        let mb = self.mailbox_id(folder).await;
        sqlx::query_scalar(
            "SELECT email_id FROM memberships WHERE mailbox_id = ? AND uid = ? LIMIT 1",
        )
        .bind(mb)
        .bind(i64::from(uid))
        .fetch_one(self.idx.db())
        .await
        .unwrap_or_else(|e| panic!("no email at {folder}/{uid}: {e}"))
    }

    async fn count(&self, folder: &str) -> i64 {
        let mb = self.mailbox_id(folder).await;
        sqlx::query_scalar("SELECT count(*) FROM memberships WHERE mailbox_id = ?")
            .bind(mb)
            .fetch_one(self.idx.db())
            .await
            .unwrap()
    }

    async fn email(&self, id: &str) -> IndexEmail {
        let row = sqlx::query("SELECT * FROM emails WHERE id = ? LIMIT 1")
            .bind(id)
            .fetch_one(self.idx.db())
            .await
            .unwrap_or_else(|e| panic!("email {id}: {e}"));
        IndexEmail::from_row(&row).unwrap()
    }

    async fn changes(&self, typ: &str, since: &str) -> Changes {
        self.idx
            .changes(typ, since, 0)
            .await
            .unwrap_or_else(|e| panic!("changes {typ} since {since}: {e}"))
    }

    fn state(&self, typ: &str) -> String {
        self.idx.state(typ).unwrap()
    }
}

fn mailboxes(names: &[&str]) -> SyncRequest {
    SyncRequest {
        mailboxes: names.iter().map(|s| (*s).to_owned()).collect(),
        ..SyncRequest::default()
    }
}

fn full() -> SyncRequest {
    SyncRequest {
        full: true,
        ..SyncRequest::default()
    }
}

#[tokio::test]
async fn test_dovecot_sync_full() {
    let Some(srv) = imaptest::dovecot() else {
        return;
    };
    test_sync(&srv).await;
}

#[tokio::test]
async fn test_dovecot_sync_basic() {
    let Some(srv) = imaptest::dovecot_basic() else {
        return;
    };
    test_sync(&srv).await;
}

async fn test_sync(srv: &Server) {
    let mut h = new_harness(srv).await;
    let first = h.mbox.append("INBOX", &sample("hello"), &[]).await;
    h.mbox.append_sample("INBOX", "second", &["\\Seen"]).await;
    h.mbox.append_sample("Archive", "archived", &[]).await;

    let progress: Arc<Mutex<Vec<(usize, usize)>>> = Arc::default();
    let p = progress.clone();
    h.sync(SyncRequest {
        full: true,
        progress: Some(Arc::new(move |d, n| p.lock().unwrap().push((d, n)))),
        ..SyncRequest::default()
    })
    .await;
    assert!(h.idx.ready(), "not ready after the first full round");
    let pr = progress.lock().unwrap().clone();
    assert_eq!(pr.last(), Some(&(3, 3)), "progress {pr:?}");
    assert_eq!((h.count("INBOX").await, h.count("Archive").await), (2, 1));
    let roles: Vec<String> =
        sqlx::query_scalar("SELECT role FROM mailboxes WHERE role <> '' ORDER BY role")
            .fetch_all(h.idx.db())
            .await
            .unwrap();
    assert_eq!(
        roles,
        ["archive", "drafts", "inbox", "junk", "sent", "trash"]
    );
    let e1 = h.email(&h.email_in("INBOX", first).await).await;
    assert!(
        e1.subject == "hello"
            && e1.preview == "Body of hello."
            && !e1.seen
            && mailindex::decode_addresses(&e1.from)[0].email == "sender@example.test",
        "email {e1:?}"
    );

    let email_state = h.state(TYPE_EMAIL);
    let thread_state = h.state(TYPE_THREAD);

    // New message replying to the first: created, same thread.
    let mut reply =
        format!("In-Reply-To: <{0}>\r\nReferences: <{0}>\r\n", e1.message_id).into_bytes();
    reply.extend(sample("re: hello"));
    let reply_uid = h.mbox.append("INBOX", &reply, &[]).await;
    let st = h.sync(mailboxes(&["INBOX"])).await;
    assert!(st.contains_key(TYPE_EMAIL), "no Email state change: {st:?}");
    let reply_id = h.email_in("INBOX", reply_uid).await;
    assert_eq!(
        h.email(&reply_id).await.thread_id,
        e1.thread_id,
        "reply not threaded"
    );
    let ch = h.changes(TYPE_EMAIL, &email_state).await;
    assert_eq!(
        ch.created,
        std::slice::from_ref(&reply_id),
        "created {ch:?}"
    );
    let tc = h.changes(TYPE_THREAD, &thread_state).await;
    assert_eq!(
        tc.updated,
        std::slice::from_ref(&e1.thread_id),
        "threads {tc:?}"
    );

    // Flag change elsewhere.
    let email_state = h.state(TYPE_EMAIL);
    h.mbox
        .add_flags("INBOX", first, &["\\Flagged", "\\Seen"])
        .await;
    h.sync(mailboxes(&["INBOX"])).await;
    let e = h.email(&e1.id).await;
    assert!(e.flagged && e.seen, "flags not synced: {}", e.keywords);
    let ch = h.changes(TYPE_EMAIL, &email_state).await;
    assert_eq!(
        ch.updated,
        std::slice::from_ref(&e1.id),
        "flag changes {ch:?}"
    );

    // External move: same id, now in Archive; the client sees an update only.
    let email_state = h.state(TYPE_EMAIL);
    let new_uid = h.mbox.move_to("INBOX", first, "Archive").await;
    h.sync(mailboxes(&["INBOX"])).await; // only INBOX hinted: the sweep finds Archive
    assert_eq!(
        h.email_in("Archive", new_uid).await,
        e1.id,
        "moved email id"
    );
    let ch = h.changes(TYPE_EMAIL, &email_state).await;
    assert!(
        ch.updated == [e1.id.clone()] && ch.created.is_empty() && ch.destroyed.is_empty(),
        "move changes {ch:?}"
    );

    // And back into INBOX, again with only INBOX hinted (an IDLE push): Archive
    // is checked before importing, so the message keeps its id instead of
    // appearing twice.
    let email_state = h.state(TYPE_EMAIL);
    let back_uid = h.mbox.move_to("Archive", new_uid, "INBOX").await;
    h.sync(mailboxes(&["INBOX"])).await;
    assert_eq!(h.email_in("INBOX", back_uid).await, e1.id, "moved back");
    let ch = h.changes(TYPE_EMAIL, &email_state).await;
    assert!(
        ch.updated == [e1.id.clone()] && ch.created.is_empty() && ch.destroyed.is_empty(),
        "move back changes {ch:?}"
    );

    // Expunge: destroyed.
    let email_state = h.state(TYPE_EMAIL);
    h.mbox.expunge("INBOX", reply_uid).await;
    h.sync(mailboxes(&["INBOX"])).await;
    let ch = h.changes(TYPE_EMAIL, &email_state).await;
    assert_eq!(ch.destroyed, [reply_id], "expunge changes {ch:?}");

    // Folder created and deleted elsewhere.
    let mbox_state = h.state(TYPE_MAILBOX);
    h.mbox.create("Projects").await;
    h.mbox.append_sample("Projects", "p1", &[]).await;
    h.sync(full()).await;
    assert_eq!(h.count("Projects").await, 1, "new folder not imported");
    let mc = h.changes(TYPE_MAILBOX, &mbox_state).await;
    assert_eq!(mc.created.len(), 1, "mailbox changes {mc:?}");

    // UIDVALIDITY change: the folder is rebuilt; its old message is gone.
    let email_state = h.state(TYPE_EMAIL);
    let projects = h.email_in("Projects", 1).await;
    let (before, after) = h.mbox.recreate("Projects").await;
    if before == after {
        eprintln!("Dovecot reused UIDVALIDITY {before}");
    }
    let p_uid = h.mbox.append_sample("Projects", "p2", &[]).await;
    h.sync(full()).await;
    let ch = h.changes(TYPE_EMAIL, &email_state).await;
    let p2 = h.email_in("Projects", p_uid).await;
    assert!(
        ch.destroyed == [projects] && ch.created == [p2],
        "uidvalidity changes {ch:?}"
    );

    // A round with nothing to do changes nothing.
    let before = h.idx.states().unwrap();
    h.sync(full()).await;
    let after = h.idx.states().unwrap();
    assert!(
        after[TYPE_EMAIL] == before[TYPE_EMAIL] && after[TYPE_MAILBOX] == before[TYPE_MAILBOX],
        "idle round changed states {before:?} -> {after:?}"
    );
}

#[tokio::test]
async fn test_dovecot_writes() {
    let Some(srv) = imaptest::dovecot() else {
        return;
    };
    let mut h = new_harness(&srv).await;
    let uid = h.mbox.append_sample("INBOX", "w1", &[]).await;
    h.mbox.append_sample("INBOX", "w2", &[]).await;
    h.sync(full()).await;
    let id = h.email_in("INBOX", uid).await;
    let ids = [id.clone()];

    let add: Vec<String> = ["$seen", "$flagged", "Work"].map(String::from).to_vec();
    h.up.set_keywords(&ids, &add, &[]).await.unwrap();
    // Dovecot's $HasNoAttachment is dropped.
    assert_eq!(
        h.email(&id).await.keywords,
        r#"{"$flagged":true,"$seen":true,"work":true}"#
    );
    let f = h.mbox.flags("INBOX", uid).await;
    assert!(
        f.iter().any(|x| x == "\\Flagged") && f.iter().any(|x| x == "Work"),
        "server flags {f:?}"
    );
    // The next sync sees nothing new.
    let st = h.state(TYPE_EMAIL);
    h.sync(mailboxes(&["INBOX"])).await;
    assert_eq!(
        h.state(TYPE_EMAIL),
        st,
        "own flag change echoed back as a change"
    );

    let archive = h.mailbox_id("Archive").await;
    h.up.move_emails(&ids, &archive).await.unwrap();
    assert_eq!(
        (h.count("Archive").await, h.count("INBOX").await),
        (1, 1),
        "after move"
    );
    let st = h.state(TYPE_EMAIL);
    h.sync(full()).await;
    assert_eq!(
        h.state(TYPE_EMAIL),
        st,
        "own move echoed back: {:?}",
        h.changes(TYPE_EMAIL, &st).await
    );

    let inbox = h.mailbox_id("INBOX").await;
    let (copies, _) = h.up.copy_emails(&ids, &inbox).await.unwrap();
    assert!(!copies[0].is_empty() && copies[0] != id, "copy {copies:?}");

    let raw = sample("appended");
    let drafts = h.mailbox_id("Drafts").await;
    let (new_id, _) =
        h.up.append(&drafts, &raw, &["$draft".into(), "$seen".into()], None)
            .await
            .unwrap();
    assert!(!new_id.is_empty());
    let e = h.email(&new_id).await;
    assert!(e.draft && e.subject == "appended", "appended {e:?}");
    let mut buf = Vec::new();
    h.up.fetch_raw(&new_id, &mut buf).await.unwrap();
    assert_eq!(buf, raw);
    buf.clear();
    h.up.fetch_section(&new_id, "1", &mut buf).await.unwrap();
    assert_eq!(String::from_utf8_lossy(&buf), "Body of appended.\r\n");

    h.up.destroy(std::slice::from_ref(&new_id)).await.unwrap();
    assert_eq!(h.count("Drafts").await, 0, "destroyed email still indexed");

    let (fid, _) = h.up.create_mailbox("", "Receipts").await.unwrap();
    let (child_id, _) = h.up.create_mailbox(&fid, "2026").await.unwrap();
    h.up.rename_mailbox(&fid, "", "Bills").await.unwrap();
    let child: String = sqlx::query_scalar("SELECT name FROM mailboxes WHERE id = ?")
        .bind(&child_id)
        .fetch_one(h.idx.db())
        .await
        .unwrap();
    assert!(
        child == "Bills/2026" || child == "Bills.2026",
        "child after rename {child:?}"
    );
    let st = h.state(TYPE_MAILBOX);
    h.sync(full()).await;
    assert_eq!(
        h.state(TYPE_MAILBOX),
        st,
        "own rename echoed back: {:?}",
        h.changes(TYPE_MAILBOX, &st).await
    );
    h.up.delete_mailbox(&child_id).await.unwrap();
    let err = h.up.create_mailbox("", "Bills").await.unwrap_err();
    assert_eq!(err.kind, ErrorKind::Rejected, "duplicate folder: {err}");
}

/// The fix of PR 34: a server that stores the message again under a new UID
/// right before the move (Exchange re-saving a draft) still gets it moved.
#[tokio::test]
async fn test_dovecot_move_resaved() {
    let Some(srv) = imaptest::dovecot() else {
        return;
    };
    let mut h = new_harness(&srv).await;
    let uid = h.mbox.append_sample("Drafts", "draft", &["\\Draft"]).await;
    h.sync(full()).await;
    let id = h.email_in("Drafts", uid).await;
    // Re-save: copy within Drafts (same X-GUID) and expunge the original, as
    // another client would, before the gateway's move runs.
    let resaved = h.mbox.copy("Drafts", uid, "Drafts").await;
    h.mbox.expunge("Drafts", uid).await;
    let sent = h.mailbox_id("Sent").await;
    h.up.move_emails(std::slice::from_ref(&id), &sent)
        .await
        .unwrap();
    // The setup session saw its own changes only; NOOP brings the expunges.
    h.mbox.c.noop().await.unwrap();
    assert!(
        h.mbox.uids("Drafts").await.is_empty(),
        "draft left in Drafts"
    );
    assert_eq!(h.mbox.uids("Sent").await.len(), 1);
    assert_eq!(h.count("Drafts").await, 0);
    let sent_uid = h.mbox.uids("Sent").await[0];
    assert_eq!(
        h.email_in("Sent", sent_uid).await,
        id,
        "moved draft keeps its id"
    );
    assert_ne!(resaved, uid);
}

async fn watch_case(srv: Server) {
    let mut h = new_harness(&srv).await;
    h.sync(full()).await;
    let stop = CancellationToken::new();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Hint>();
    let up = h.up.clone();
    let s = stop.clone();
    let mut done = tokio::spawn(async move {
        let hint = move |hn: Hint| {
            let _ = tx.send(hn);
        };
        up.watch(&s, &hint).await
    });
    tokio::time::sleep(Duration::from_millis(500)).await; // let NOTIFY / IDLE start
    // The initial STATUS burst from NOTIFY: drained until it stays quiet.
    while let Ok(Some(_)) = tokio::time::timeout(Duration::from_millis(300), rx.recv()).await {}
    let start = tokio::time::Instant::now();
    h.mbox.append_sample("INBOX", "pushed", &[]).await;
    tokio::select! {
        hn = rx.recv() => {
            let hn = hn.unwrap();
            assert_eq!(hn.mailbox, "INBOX", "hint {hn:?}");
            let d = start.elapsed();
            assert!(d <= Duration::from_secs(3), "push took {d:?}");
            eprintln!("push latency {d:?}");
        }
        r = &mut done => panic!("watch ended: {r:?}"),
        () = tokio::time::sleep(Duration::from_secs(5)) => panic!("no push within 5 s"),
    }
    stop.cancel();
    done.await.unwrap().unwrap();
}

#[tokio::test]
async fn test_dovecot_watch_notify() {
    let Some(srv) = imaptest::dovecot() else {
        return;
    };
    watch_case(srv).await;
}

#[tokio::test]
async fn test_dovecot_watch_idle() {
    let Some(srv) = imaptest::dovecot_basic() else {
        return;
    };
    watch_case(srv).await;
}

#[tokio::test]
async fn test_dovecot_failures() {
    let Some(srv) = imaptest::dovecot() else {
        return;
    };
    let user = srv.new_user();
    user.dial().await;

    // Wrong password: authRequired, not retried.
    let cfg = config(&srv.addr, &user.name, "wrong", None);
    let rep = up::probe(cfg.clone()).await.unwrap();
    assert!(
        !rep.imap.ok && rep.imap.code == CODE_PROBE_AUTH,
        "probe wrong password {rep:?}"
    );
    let dir = tempfile::tempdir().unwrap();
    let idx = Arc::new(Store::open(dir.path(), &cfg.account_id).await.unwrap());
    let u = new_with_options(cfg, idx, Options::default());
    let (_, res) = u.sync(full()).await;
    assert_eq!(res.unwrap_err().kind, ErrorKind::Auth);
    u.close_all();

    // Through a SOCKS5 proxy, then with the proxy gone: unreachable.
    let mut px = netxtest::start("u", "p").await.unwrap();
    let cfg = config(
        &srv.addr,
        &user.name,
        &user.password,
        Some(netx::Proxy {
            host: px.host(),
            port: px.port(),
            username: "u".into(),
            password: "p".into(),
        }),
    );
    let rep = up::probe(cfg.clone()).await.unwrap();
    let caps = rep.imap.capabilities.unwrap_or_default();
    assert!(
        rep.imap.ok && caps.qresync && caps.xguid && !caps.object_id,
        "probe via proxy {rep:?}"
    );
    assert!(px.connects() > 0, "proxy not used");
    let dir2 = tempfile::tempdir().unwrap();
    let idx2 = Arc::new(Store::open(dir2.path(), &cfg.account_id).await.unwrap());
    let up2 = new_with_options(cfg.clone(), idx2, Options::default());
    up2.sync(full()).await.1.unwrap();
    px.stop().await;
    up2.close_all(); // drop pooled connections, as a proxy outage would
    let err = up2.sync(full()).await.1.unwrap_err();
    assert!(
        err.kind == ErrorKind::Unreachable
            && super::super::errors::find_netx(&err).is_some_and(netx::Error::is_proxy),
        "sync without proxy: {err}"
    );
    let rep = up::probe(cfg).await.unwrap();
    assert_eq!(
        rep.imap.code, CODE_PROBE_PROXY,
        "probe without proxy {:?}",
        rep.imap
    );
}

/// Exchange answers `SEARCH CHARSET UTF-8` with `NO [BADCHARSET]`: the search
/// is run again with the ASCII parts of the words, and the next one skips the
/// refused form.
#[tokio::test]
async fn test_dovecot_search_badcharset() {
    use std::sync::atomic::Ordering::SeqCst;
    let Some(srv) = imaptest::dovecot() else {
        return;
    };
    let (addr, refused) = badcharset_proxy(srv.addr.clone()).await;
    let user = srv.new_user();
    let mbox = user.dial().await;
    let cfg = config(&addr, &user.name, &user.password, None);
    let dir = tempfile::tempdir().unwrap();
    let idx = Arc::new(Store::open(dir.path(), &cfg.account_id).await.unwrap());
    let up = new_with_options(cfg, idx.clone(), Options::default());
    let mut h = Harness {
        up,
        idx,
        mbox,
        _dir: dir,
    };
    let hit = h
        .mbox
        .append_sample("INBOX", "Financování AMENIT", &[])
        .await;
    h.mbox.append_sample("INBOX", "faktura", &[]).await;
    h.sync(full()).await;
    let inbox = h.mailbox_id("INBOX").await;
    let id = h.email_in("INBOX", hit).await;
    let q = |t: &str| up::SearchQuery {
        text: vec![t.to_owned()],
        ..up::SearchQuery::default()
    };

    let found = h.up.search(&inbox, &q("Financování")).await.unwrap();
    assert_eq!(found, vec![id.clone()]);
    assert_eq!(refused.load(SeqCst), 1);
    // Learned: straight to the ASCII form, case-insensitive like IMAP.
    let found = h.up.search(&inbox, &q("financování amenit")).await.unwrap();
    assert_eq!(found, vec![id.clone()]);
    assert_eq!(refused.load(SeqCst), 1, "UTF-8 sent again after BADCHARSET");
    // ASCII never needed CHARSET.
    assert_eq!(h.up.search(&inbox, &q("faktura")).await.unwrap().len(), 1);
    // No usable ASCII part: refused without asking the server.
    let err = h.up.search(&inbox, &q("čí")).await.unwrap_err();
    assert_eq!(err.kind, ErrorKind::Rejected, "{err}");
    assert_eq!(refused.load(SeqCst), 1);
}

/// A TCP proxy to `upstream` that answers every `SEARCH CHARSET UTF-8` itself
/// with `NO [BADCHARSET (US-ASCII)]`, as Exchange 2019 does; the counter
/// counts those answers.
async fn badcharset_proxy(upstream: String) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
    let ln = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = ln.local_addr().unwrap().to_string();
    let refused = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let r = refused.clone();
    tokio::spawn(async move {
        while let Ok((client, _)) = ln.accept().await {
            let server = tokio::net::TcpStream::connect(&upstream).await.unwrap();
            tokio::spawn(badcharset_relay(client, server, r.clone()));
        }
    });
    (addr, refused)
}

async fn badcharset_relay(
    client: tokio::net::TcpStream,
    server: tokio::net::TcpStream,
    refused: Arc<std::sync::atomic::AtomicUsize>,
) {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    let (cr, cw) = client.into_split();
    let (mut sr, mut sw) = server.into_split();
    let cw = Arc::new(tokio::sync::Mutex::new(cw));
    let down = cw.clone();
    tokio::spawn(async move {
        let mut buf = vec![0u8; 16 << 10];
        while let Ok(n) = sr.read(&mut buf).await {
            if n == 0 || down.lock().await.write_all(&buf[..n]).await.is_err() {
                break;
            }
        }
        let _ = down.lock().await.shutdown().await;
    });
    let mut cr = BufReader::new(cr);
    // The tag of the command being answered here instead of by the server.
    let mut refusing: Option<String> = None;
    loop {
        let mut line = Vec::new();
        if cr.read_until(b'\n', &mut line).await.unwrap_or(0) == 0 {
            break;
        }
        let text = String::from_utf8_lossy(&line).into_owned();
        if refusing.is_none() && text.to_ascii_uppercase().contains(" SEARCH CHARSET UTF-8") {
            refusing = Some(text.split(' ').next().unwrap_or("*").to_owned());
        }
        if refusing.is_none() && sw.write_all(&line).await.is_err() {
            break;
        }
        if let Some((n, sync)) = literal_of(&text) {
            if refusing.is_some() && sync {
                let _ = cw.lock().await.write_all(b"+ go ahead\r\n").await;
            }
            let mut lit = vec![0u8; n];
            if cr.read_exact(&mut lit).await.is_err() {
                break;
            }
            if refusing.is_none() && sw.write_all(&lit).await.is_err() {
                break;
            }
            continue; // the command goes on after the literal
        }
        if let Some(tag) = refusing.take() {
            refused.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let no = format!(
                "{tag} NO [BADCHARSET (US-ASCII)] The specified charset is not supported.\r\n"
            );
            let _ = cw.lock().await.write_all(no.as_bytes()).await;
        }
    }
}

/// The length of the literal announced at the end of `line` (`{n}`, `{n+}`,
/// `{n-}`) and whether it waits for a continuation.
fn literal_of(line: &str) -> Option<(usize, bool)> {
    let body = line.trim_end_matches(['\r', '\n']).strip_suffix('}')?;
    let spec = &body[body.rfind('{')? + 1..];
    let (num, sync) = match spec.strip_suffix(['+', '-']) {
        Some(n) => (n, false),
        None => (spec, true),
    };
    Some((num.parse().ok()?, sync))
}

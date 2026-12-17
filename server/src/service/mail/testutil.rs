#![allow(clippy::unwrap_used, clippy::expect_used)]

//! An in-memory upstream over a real index, standing in for the IMAP upstream
//! in the Mail method tests.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio_util::sync::CancellationToken;

use super::headers::{decode_words, header_fields, msg_ids, parse_addresses, unfold};
use super::mime_raw::parse_raw_message;
use super::{Handle, Upstreams};
use crate::pkg::jmapserver::{
    AccountSource, AuthError, Authenticated, Authenticator, BoxError, BoxFuture, UpstreamError,
    UserSession,
};
use crate::service::mailindex::{
    self, Address, IndexEmail, IndexMailbox, States, Store, encode_json, flags_to_keywords,
    parse_keywords,
};
use crate::service::upstream::{
    self, Capabilities, Error, ErrorKind, Hint, SearchQuery, SyncOutcome, SyncRequest, Upstream,
};

fn idx_err(op: &str) -> impl Fn(mailindex::Error) -> Error + '_ {
    move |e| upstream::classify(op, e)
}

/// Upstream behaviour a test can switch.
#[derive(Default)]
pub(super) struct Faults {
    /// Every write fails with this kind.
    pub(super) writes: Option<ErrorKind>,
    /// Every fetch fails with this kind.
    pub(super) fetches: Option<ErrorKind>,
    /// Every search fails with this kind.
    pub(super) searches: Option<ErrorKind>,
}

/// An upstream whose server is a map of raw messages; writes go to the index
/// as the IMAP upstream's do.
pub(super) struct FakeUpstream {
    pub(super) idx: Arc<Store>,
    pub(super) raws: Mutex<HashMap<String, Vec<u8>>>,
    pub(super) fetches: AtomicUsize,
    pub(super) searches: AtomicUsize,
    pub(super) faults: Mutex<Faults>,
    next_uid: AtomicU32,
}

fn fault(kind: Option<ErrorKind>, op: &str) -> Result<(), Error> {
    match kind {
        Some(k) => Err(Error::new(k, op, "injected failure")),
        None => Ok(()),
    }
}

impl FakeUpstream {
    pub(super) fn new(idx: Arc<Store>) -> Arc<Self> {
        Arc::new(FakeUpstream {
            idx,
            raws: Mutex::default(),
            fetches: AtomicUsize::new(0),
            searches: AtomicUsize::new(0),
            faults: Mutex::default(),
            next_uid: AtomicU32::new(1),
        })
    }

    fn write_fault(&self, op: &str) -> Result<(), Error> {
        fault(self.faults.lock().unwrap().writes, op)
    }

    /// Creates the usual folders and marks the index ready; returns role → id.
    pub(super) async fn seed_mailboxes(&self) -> HashMap<String, String> {
        let mut out = HashMap::new();
        self.idx
            .write(async |tx| {
                for (name, role) in [
                    ("INBOX", "inbox"),
                    ("Drafts", "drafts"),
                    ("Sent", "sent"),
                    ("Trash", "trash"),
                ] {
                    let mut m = IndexMailbox {
                        name: name.to_string(),
                        delimiter: "/".to_string(),
                        role: role.to_string(),
                        attrs: "[]".to_string(),
                        subscribed: true,
                        ..IndexMailbox::default()
                    };
                    tx.create_mailbox(&mut m).await?;
                    out.insert(role.to_string(), m.id);
                }
                tx.set_ready();
                Ok::<(), mailindex::Error>(())
            })
            .await
            .unwrap();
        out
    }

    /// Stores a message as the sync engine would find it; with
    /// `with_structure` the index gets its BODYSTRUCTURE, else none (as from
    /// a server without it).
    pub(super) async fn deliver(
        &self,
        mailbox_id: &str,
        raw: &[u8],
        flags: &[&str],
        with_structure: bool,
        received_at: DateTime<Utc>,
    ) -> String {
        let kw: Vec<String> = flags_to_keywords(flags).0.into_keys().collect();
        let (id, _) = self
            .store(
                mailbox_id,
                raw,
                &kw,
                Some(received_at),
                with_structure,
                true,
            )
            .await
            .unwrap();
        id
    }

    async fn store(
        &self,
        mailbox_id: &str,
        raw: &[u8],
        keywords: &[String],
        received_at: Option<DateTime<Utc>>,
        with_structure: bool,
        delivered: bool,
    ) -> Result<(String, States), Error> {
        let rm = parse_raw_message(raw);
        let fields = header_fields(&rm.sections["HEADER"]);
        let get = |name: &str| {
            fields
                .iter()
                .find(|f| f.name.eq_ignore_ascii_case(name))
                .map(|f| f.value.clone())
                .unwrap_or_default()
        };
        let addrs = |name: &str| -> String {
            let list: Vec<Address> = parse_addresses(&get(name))
                .into_iter()
                .map(|a| Address {
                    name: a.name.unwrap_or_default(),
                    email: a.email,
                })
                .collect();
            encode_json(&list)
        };
        let mut kw = mailindex::Keywords::default();
        for k in keywords {
            kw.set(k.to_lowercase());
        }
        let has_attachment = !super::body::build_body(Some(rm.root.clone()))
            .attachments
            .is_empty();
        let mut e = IndexEmail {
            message_id: msg_ids(&unfold(&get("Message-ID")))
                .into_iter()
                .next()
                .unwrap_or_default(),
            subject: decode_words(&unfold(&get("Subject"))).trim().to_string(),
            from: addrs("From"),
            sender: addrs("Sender"),
            reply_to: addrs("Reply-To"),
            to: addrs("To"),
            cc: addrs("Cc"),
            bcc: addrs("Bcc"),
            in_reply_to: encode_json(&msg_ids(&unfold(&get("In-Reply-To")))),
            references: encode_json(&msg_ids(&unfold(&get("References")))),
            received_at: received_at.unwrap_or_else(Utc::now),
            size: raw.len() as i64,
            preview: String::new(),
            has_attachment,
            keywords: kw.json(),
            seen: kw.has("$seen"),
            flagged: kw.has("$flagged"),
            draft: kw.has("$draft"),
            answered: kw.has("$answered"),
            body_structure: if with_structure {
                serde_json::to_string(&rm.root).unwrap()
            } else {
                String::new()
            },
            created_at: Utc::now(),
            ..IndexEmail::default()
        };
        let uid = self.next_uid.fetch_add(1, Ordering::SeqCst);
        let states = self
            .idx
            .write(async |tx| {
                tx.create_email(&mut e, &[], mailbox_id, uid, 0).await?;
                if delivered {
                    tx.delivered(&e.id);
                }
                Ok::<(), mailindex::Error>(())
            })
            .await
            .map_err(idx_err("append"))?;
        self.raws.lock().unwrap().insert(e.id.clone(), raw.to_vec());
        Ok((e.id, states.unwrap_or_default()))
    }

    fn raw(&self, email_id: &str) -> Result<Vec<u8>, Error> {
        self.raws
            .lock()
            .unwrap()
            .get(email_id)
            .cloned()
            .ok_or_else(|| Error::not_found("fetch"))
    }

    async fn memberships(&self, email_id: &str) -> Vec<(String, u32)> {
        sqlx::query_as::<_, (String, i64)>(
            "SELECT mailbox_id, uid FROM memberships WHERE email_id = ?",
        )
        .bind(email_id)
        .fetch_all(self.idx.db())
        .await
        .unwrap()
        .into_iter()
        .map(|(m, u)| (m, u as u32))
        .collect()
    }
}

#[async_trait]
impl Upstream for FakeUpstream {
    async fn probe(&self) -> Result<Capabilities, Error> {
        Ok(Capabilities::default())
    }

    async fn sync(&self, _req: SyncRequest) -> SyncOutcome {
        (States::new(), Ok(()))
    }

    async fn watch(
        &self,
        stop: &CancellationToken,
        _hint: &(dyn Fn(Hint) + Send + Sync),
    ) -> Result<(), Error> {
        stop.cancelled().await;
        Ok(())
    }

    fn index(&self) -> &Arc<Store> {
        &self.idx
    }

    async fn fetch_raw(
        &self,
        email_id: &str,
        w: &mut (dyn AsyncWrite + Unpin + Send),
    ) -> Result<(), Error> {
        fault(self.faults.lock().unwrap().fetches, "fetch")?;
        self.fetches.fetch_add(1, Ordering::SeqCst);
        let raw = self.raw(email_id)?;
        w.write_all(&raw)
            .await
            .map_err(|e| upstream::classify("fetch", e))
    }

    async fn fetch_section(
        &self,
        email_id: &str,
        section: &str,
        w: &mut (dyn AsyncWrite + Unpin + Send),
    ) -> Result<(), Error> {
        fault(self.faults.lock().unwrap().fetches, "fetch")?;
        self.fetches.fetch_add(1, Ordering::SeqCst);
        let raw = self.raw(email_id)?;
        let rm = parse_raw_message(&raw);
        let data = rm.sections.get(section).cloned().unwrap_or_default();
        w.write_all(&data)
            .await
            .map_err(|e| upstream::classify("fetch", e))
    }

    async fn search(&self, mailbox_id: &str, q: &SearchQuery) -> Result<Vec<String>, Error> {
        self.searches.fetch_add(1, Ordering::SeqCst);
        fault(self.faults.lock().unwrap().searches, "search")?;
        let ids: Vec<String> =
            sqlx::query_scalar("SELECT email_id FROM memberships WHERE mailbox_id = ?")
                .bind(mailbox_id)
                .fetch_all(self.idx.db())
                .await
                .map_err(|e| upstream::classify("search", e))?;
        let raws = self.raws.lock().unwrap();
        Ok(ids
            .into_iter()
            .filter(|id| {
                let Some(raw) = raws.get(id) else {
                    return false;
                };
                let rm = parse_raw_message(raw);
                let all = String::from_utf8_lossy(raw).to_lowercase();
                let body: String = rm
                    .sections
                    .iter()
                    .filter(|(k, _)| !k.contains("HEADER") && !k.contains("MIME"))
                    .map(|(_, v)| String::from_utf8_lossy(v).to_lowercase())
                    .collect::<Vec<_>>()
                    .join("\n");
                q.text.iter().all(|t| all.contains(&t.to_lowercase()))
                    && q.body.iter().all(|t| body.contains(&t.to_lowercase()))
            })
            .collect())
    }

    async fn set_keywords(
        &self,
        email_ids: &[String],
        add: &[String],
        remove: &[String],
    ) -> Result<States, Error> {
        self.write_fault("store")?;
        let mut plan = Vec::new();
        for id in email_ids {
            let js: String = sqlx::query_scalar("SELECT keywords FROM emails WHERE id = ?")
                .bind(id)
                .fetch_optional(self.idx.db())
                .await
                .map_err(|e| upstream::classify("store", e))?
                .ok_or_else(|| Error::not_found("store"))?;
            let mut kw = parse_keywords(&js);
            for k in add {
                kw.set(k.clone());
            }
            for k in remove {
                kw.0.remove(k);
            }
            for (mb, uid) in self.memberships(id).await {
                plan.push((mb, uid, kw.clone()));
            }
        }
        let st = self
            .idx
            .write(async |tx| {
                for (mb, uid, kw) in &plan {
                    tx.set_keywords(mb, *uid, kw, 0).await?;
                }
                Ok::<(), mailindex::Error>(())
            })
            .await
            .map_err(idx_err("store"))?;
        Ok(st.unwrap_or_default())
    }

    async fn move_emails(
        &self,
        email_ids: &[String],
        to_mailbox_id: &str,
    ) -> Result<States, Error> {
        self.write_fault("move")?;
        let exists: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM mailboxes WHERE id = ?")
            .bind(to_mailbox_id)
            .fetch_one(self.idx.db())
            .await
            .map_err(|e| upstream::classify("move", e))?;
        if exists == 0 {
            return Err(Error::not_found("move"));
        }
        let mut plan = Vec::new();
        for id in email_ids {
            for (mb, uid) in self.memberships(id).await {
                plan.push((
                    id.clone(),
                    mb,
                    uid,
                    self.next_uid.fetch_add(1, Ordering::SeqCst),
                ));
            }
        }
        let st = self
            .idx
            .write(async |tx| {
                for (id, mb, uid, to_uid) in &plan {
                    tx.rebind(id, mb, *uid, to_mailbox_id, *to_uid).await?;
                }
                Ok::<(), mailindex::Error>(())
            })
            .await
            .map_err(idx_err("move"))?;
        Ok(st.unwrap_or_default())
    }

    async fn copy_emails(
        &self,
        _email_ids: &[String],
        _to_mailbox_id: &str,
    ) -> Result<(Vec<String>, States), Error> {
        Err(Error::new(ErrorKind::Rejected, "copy", "not supported"))
    }

    async fn append(
        &self,
        mailbox_id: &str,
        raw: &[u8],
        keywords: &[String],
        received_at: Option<DateTime<Utc>>,
    ) -> Result<(String, States), Error> {
        self.write_fault("append")?;
        self.store(mailbox_id, raw, keywords, received_at, false, false)
            .await
    }

    async fn destroy(&self, email_ids: &[String]) -> Result<States, Error> {
        self.write_fault("expunge")?;
        let st = self
            .idx
            .write(async |tx| {
                for id in email_ids {
                    tx.destroy_email(id).await?;
                }
                Ok::<(), mailindex::Error>(())
            })
            .await
            .map_err(idx_err("expunge"))?;
        let mut raws = self.raws.lock().unwrap();
        for id in email_ids {
            raws.remove(id);
        }
        Ok(st.unwrap_or_default())
    }

    async fn create_mailbox(&self, parent_id: &str, name: &str) -> Result<(String, States), Error> {
        self.write_fault("create")?;
        let mut full = name.to_string();
        if !parent_id.is_empty() {
            let pname: String = sqlx::query_scalar("SELECT name FROM mailboxes WHERE id = ?")
                .bind(parent_id)
                .fetch_one(self.idx.db())
                .await
                .map_err(|e| upstream::classify("create", e))?;
            full = format!("{pname}/{name}");
        }
        let mut m = IndexMailbox {
            name: full,
            delimiter: "/".to_string(),
            parent_id: parent_id.to_string(),
            attrs: "[]".to_string(),
            subscribed: true,
            ..IndexMailbox::default()
        };
        let st = self
            .idx
            .write(async |tx| tx.create_mailbox(&mut m).await)
            .await
            .map_err(idx_err("create"))?;
        Ok((m.id, st.unwrap_or_default()))
    }

    async fn rename_mailbox(
        &self,
        mailbox_id: &str,
        parent_id: &str,
        name: &str,
    ) -> Result<States, Error> {
        self.write_fault("rename")?;
        let st = self
            .idx
            .write(async |tx| {
                let boxes = tx.mailboxes().await?;
                let parent_name = boxes
                    .iter()
                    .find(|b| b.id == parent_id)
                    .map(|b| b.name.clone());
                if let Some(mut m) = boxes.into_iter().find(|b| b.id == mailbox_id) {
                    m.name = match parent_name {
                        Some(p) => format!("{p}/{name}"),
                        None => name.to_string(),
                    };
                    m.parent_id = parent_id.to_string();
                    tx.update_mailbox(&m, true).await?;
                }
                Ok::<(), mailindex::Error>(())
            })
            .await
            .map_err(idx_err("rename"))?;
        Ok(st.unwrap_or_default())
    }

    async fn delete_mailbox(&self, mailbox_id: &str) -> Result<States, Error> {
        self.write_fault("delete")?;
        let st = self
            .idx
            .write(async |tx| tx.destroy_mailbox(mailbox_id).await)
            .await
            .map_err(idx_err("delete"))?;
        Ok(st.unwrap_or_default())
    }

    fn close(&self) {}
}

/// What a lookup answers.
type Lookup = (Option<Handle>, Option<UpstreamError>);

/// The test's upstream manager: one account, its upstream and status.
#[derive(Default)]
pub(super) struct FakeUpstreams {
    pub(super) map: Mutex<HashMap<String, Lookup>>,
}

impl FakeUpstreams {
    pub(super) fn set(
        &self,
        account: &str,
        up: Option<Arc<dyn Upstream>>,
        down: Option<UpstreamError>,
    ) {
        self.map.lock().unwrap().insert(
            account.to_string(),
            (up.map(|upstream| Handle { upstream }), down),
        );
    }
}

impl Upstreams for FakeUpstreams {
    fn lookup(&self, account_id: &str) -> (Option<Handle>, Option<UpstreamError>) {
        self.map
            .lock()
            .unwrap()
            .get(account_id)
            .cloned()
            .unwrap_or((None, None))
    }
}

/// Accepts every request as user "u1".
pub(super) struct AnyAuth;

impl Authenticator for AnyAuth {
    fn authenticate<'a>(
        &'a self,
        _req: &'a http::request::Parts,
    ) -> BoxFuture<'a, Result<Authenticated, AuthError>> {
        Box::pin(async {
            Ok(Authenticated {
                user_id: "u1".to_string(),
                credential_id: String::new(),
            })
        })
    }
}

/// User u1 with one mail account.
pub(super) struct OneAccount(pub(super) String);

impl AccountSource for OneAccount {
    fn user_session<'a>(
        &'a self,
        _user_id: &'a str,
    ) -> BoxFuture<'a, Result<UserSession, BoxError>> {
        Box::pin(async move {
            let mut caps = BTreeMap::new();
            caps.insert(
                crate::pkg::jmapserver::MAIL_CAPABILITY.to_string(),
                serde_json::value::to_raw_value(&serde_json::json!({})).unwrap(),
            );
            let mut accounts = BTreeMap::new();
            accounts.insert(
                self.0.clone(),
                crate::pkg::jmapserver::Account {
                    name: "user@example.com".to_string(),
                    is_personal: true,
                    is_read_only: false,
                    account_capabilities: caps,
                },
            );
            Ok(UserSession {
                username: "user@example.com".to_string(),
                accounts,
                ..UserSession::default()
            })
        })
    }
}

/// Reads a JSON value's string field.
pub(super) fn s(v: &Value, k: &str) -> String {
    v[k].as_str().unwrap_or_default().to_string()
}

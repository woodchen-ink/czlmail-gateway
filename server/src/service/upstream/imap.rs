//! The IMAP upstream: incremental sync in three tiers (QRESYNC, CONDSTORE,
//! plain), watching (NOTIFY, IDLE, polling), on-demand body fetches and write
//! operations, all kept in the upstream's mailindex.
//!
//! Gmail ([`new_gmail`]) and Microsoft reuse it through [`new_with_options`]
//! with their own sign-in and [`Dialect`].

/// Runs `$body` (an expression using `$c: &mut imapc::Client`; `?` ends the
/// body) on a work connection of upstream `$u`.
macro_rules! with_conn {
    ($u:expr, $c:ident, $body:expr) => {{
        let u = $u;
        let mut attempt = 0u32;
        loop {
            let mut lease = match u.lease().await {
                Ok(l) => l,
                Err(e) => break Err(e),
            };
            let res = match lease.client() {
                Some($c) => $crate::service::upstream::imap::on_conn(async { $body }).await,
                None => Err($crate::service::upstream::classify(
                    "imap",
                    $crate::pkg::imapc::Error::Closed,
                )),
            };
            match u.settle(lease, res, attempt) {
                $crate::service::upstream::imap::Settled::Retry => attempt += 1,
                $crate::service::upstream::imap::Settled::Done(r) => break r,
            }
        }
    }};
}

mod gmail;
mod gmail_api;
mod gmail_labels;
mod gmail_mailbox;
mod gmail_search;
mod gmail_send;
mod gmail_write;
mod message;
mod pool;
mod probe;
mod roles;
mod schedule;
mod search;
mod send;
mod sent_copy;
mod sync;
mod sync_folder;
mod sync_import;
mod watch;
mod write;

#[cfg(test)]
mod dovecot_test;
#[cfg(test)]
mod gmail_test;
#[cfg(test)]
mod gmail_unit_test;
#[cfg(test)]
mod move_test;
#[cfg(test)]
mod objectid_test;
#[cfg(test)]
mod send_test;
#[cfg(test)]
mod watch_test;

use std::error::Error as StdError;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures_util::future::BoxFuture;
use tokio::io::AsyncWrite;
use tokio_util::sync::CancellationToken;

use super::errors::{chain_any, find_netx, find_status};
use super::{
    Capabilities, Config, Error, ErrorKind, Hint, SearchQuery, Sender, SentCopyTester, SentFiler,
    SyncOutcome, SyncRequest, classify,
};
use crate::pkg::{imapc, netx};
use crate::service::mailindex::{States, Store};

pub(crate) use gmail::GmailState;
pub use gmail::{Gmail, factory as gmail_factory, new_gmail};
pub use gmail_api::identity_id;
pub use gmail_search::gmail_raw_query;
pub use probe::probe;
pub use send::{SmtpClient, SmtpTimeouts, dial_smtp};

use pool::{Bucket, Pool};
use schedule::Schedule;
use sent_copy::SentCopies;

/// Signs a fresh connection in.
pub type SignInFn = Arc<
    dyn for<'a> Fn(&'a mut imapc::Client, &'a Config) -> BoxFuture<'a, Result<(), Error>>
        + Send
        + Sync,
>;

/// Builds the UID SEARCH criteria for a query; the flag asks for CHARSET UTF-8.
pub type SearchCriteriaFn = Arc<dyn Fn(&SearchQuery) -> (Vec<imapc::Arg>, bool) + Send + Sync>;
/// Returns a provider key of a fetched message, "" for none.
pub type MessageKeyFn = Arc<dyn Fn(&imapc::Message) -> String + Send + Sync>;
/// Hides a folder of the LIST.
pub type SkipMailboxFn = Arc<dyn Fn(&imapc::ListEntry) -> bool + Send + Sync>;

/// Adapts the engine to a provider (Gmail: X-GM-MSGID as the stable key,
/// X-GM-THRID as the thread). The default is plain IMAP.
#[derive(Clone, Default)]
pub struct Dialect {
    /// Extra FETCH items requested with the metadata.
    pub fetch_items: Vec<String>,
    /// The provider's stable message key, "" for none.
    pub stable_key: Option<MessageKeyFn>,
    /// The provider's thread key, "" for none.
    pub thread_key: Option<MessageKeyFn>,
    /// Hides folders (Gmail's [Gmail] parent).
    pub skip_mailbox: Option<SkipMailboxFn>,
    /// The UID SEARCH criteria for a query (Gmail: one X-GM-RAW string);
    /// `None` uses the standard SEARCH keys.
    pub search_criteria: Option<SearchCriteriaFn>,
}

/// Returns the current time (tests set a clock).
pub type NowFn = Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>;

/// Configures an IMAP upstream beyond [`Config`].
#[derive(Clone, Default)]
pub struct Options {
    /// Authenticates a fresh connection. Default: XOAUTH2 when
    /// `Config::access_token` is set, else LOGIN with the IMAP username and
    /// password.
    pub sign_in: Option<SignInFn>,
    pub dialect: Dialect,
    /// Caps connections besides the watcher (default 2).
    pub work_conns: usize,
    pub now: Option<NowFn>,
    /// SMTP send timeouts; tests shorten them.
    pub smtp_timeouts: SmtpTimeouts,
}

/// What the engine uses, learned on the first connection.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct ServerCaps {
    known: bool,
    qresync: bool,
    condstore: bool,
    notify: bool,
    idle: bool,
    list_status: bool,
    object_id: bool,
    xguid: bool,
    move_: bool,
    uidplus: bool,
    /// Learned when the server answers BAD to BODYSTRUCTURE.
    no_body_structure: bool,
    /// Learned when the server answers SEARCH CHARSET UTF-8 with BADCHARSET.
    no_utf8_search: bool,
}

impl ServerCaps {
    fn tier(&self) -> &'static str {
        if self.qresync {
            "qresync"
        } else if self.condstore {
            "condstore"
        } else {
            "basic"
        }
    }
}

struct Shared {
    caps: ServerCaps,
    sched: Schedule,
}

/// One IMAP mailbox.
pub struct Upstream {
    cfg: Config,
    opts: Options,
    sign_in: SignInFn,
    idx: Arc<Store>,
    pool: Pool,
    bucket: Bucket,
    /// Serialises sync rounds and writes, so the index never interleaves a
    /// round's view of a folder with the gateway's own changes to it.
    op: tokio::sync::Mutex<()>,
    mu: Mutex<Shared>,
    /// Drafts being sent whose server copy may appear in Sent (sent_copy.rs).
    sent: SentCopies,
    /// Set for Gmail: labels are mailboxes (see gmail.rs).
    gm: Option<GmailState>,
    /// Ends background work (connection pool, late sent-copy clean-up).
    closed: CancellationToken,
    me: Weak<Upstream>,
}

/// The `upstream::Factory` of the imap kind.
pub fn factory(cfg: Config, idx: Arc<Store>) -> Result<Arc<dyn super::Upstream>, Error> {
    Ok(new_with_options(cfg, idx, Options::default()))
}

/// The `upstream::Prober` of the imap kind.
pub fn prober(cfg: Config) -> BoxFuture<'static, Result<super::ProbeReport, Error>> {
    Box::pin(async move { Ok(probe(&cfg).await) })
}

/// An IMAP upstream over `idx`.
pub fn new_with_options(cfg: Config, idx: Arc<Store>, opts: Options) -> Arc<Upstream> {
    build(cfg, idx, opts, None)
}

/// An IMAP upstream; `gm` makes it a Gmail one.
pub(crate) fn build(
    cfg: Config,
    idx: Arc<Store>,
    mut opts: Options,
    gm: Option<GmailState>,
) -> Arc<Upstream> {
    if opts.work_conns == 0 {
        opts.work_conns = 2;
    }
    let sign_in = opts.sign_in.clone().unwrap_or_else(default_sign_in);
    Arc::new_cyclic(|me| Upstream {
        pool: Pool::new(opts.work_conns),
        bucket: Bucket::new(3, std::time::Duration::from_secs(20)),
        cfg,
        opts,
        sign_in,
        idx,
        op: tokio::sync::Mutex::new(()),
        mu: Mutex::new(Shared {
            caps: ServerCaps::default(),
            sched: Schedule::default(),
        }),
        sent: SentCopies::default(),
        gm,
        closed: CancellationToken::new(),
        me: me.clone(),
    })
}

/// LOGIN, or XOAUTH2 with one token refresh when the server refuses the token.
pub fn default_sign_in() -> SignInFn {
    Arc::new(|c, cfg| Box::pin(sign_in_default(c, cfg)))
}

async fn sign_in_default(c: &mut imapc::Client, cfg: &Config) -> Result<(), Error> {
    let Some(access_token) = &cfg.access_token else {
        return c
            .login(&cfg.imap.username, &cfg.imap.password)
            .await
            .map_err(|e| classify("sign in", e));
    };
    let tok = access_token().await?;
    let res = c.login_xoauth2(&cfg.imap.username, &tok).await;
    let err = match res {
        Ok(()) => return Ok(()),
        Err(e) => classify("sign in", e),
    };
    let Some(rejected) = &cfg.token_rejected else {
        return Err(err);
    };
    if err.kind != ErrorKind::Auth {
        return Err(err);
    }
    // The token may be revoked or expired early: refresh once. A refused
    // refresh is the real answer (authRequired).
    rejected(&tok);
    let tok = access_token().await?;
    c.login_xoauth2(&cfg.imap.username, &tok)
        .await
        .map_err(|e| classify("sign in", e))
}

/// Dials, signs in and enables the extensions the engine uses.
pub(super) async fn connect(
    cfg: &Config,
    sign_in: &SignInFn,
    unsolicited: Option<Arc<imapc::UnsolicitedFn>>,
    shutdown: Option<CancellationToken>,
) -> Result<imapc::Client, Error> {
    let addr = netx::join_host_port(&cfg.imap.host, &cfg.imap.port.to_string());
    let on_command: Option<Arc<imapc::OnCommandFn>> = cfg.on_request.clone().map(|f| {
        let f: Arc<imapc::OnCommandFn> = Arc::new(move |_: &str| f());
        f
    });
    let mut c = imapc::dial(
        cfg.dialer.as_ref(),
        &addr,
        imapc::Options {
            tls: imapc::TlsMode::parse(&cfg.imap.tls),
            unsolicited,
            on_command,
            shutdown,
            ..imapc::Options::default()
        },
    )
    .await
    .map_err(|e| classify("connect", e))?;
    if let Err(e) = sign_in(&mut c, cfg).await {
        c.close();
        return Err(classify("sign in", e));
    }
    if let Err(e) = c.caps().await {
        c.close();
        return Err(classify("capability", e));
    }
    c.id("czlmail-gateway", "1").await;
    // QRESYNC implies CONDSTORE; enabling both is allowed.
    if let Err(e) = c.enable(&["QRESYNC", "CONDSTORE"]).await {
        c.close();
        return Err(classify("enable", e));
    }
    Ok(c)
}

impl Upstream {
    /// The upstream's index.
    pub fn idx(&self) -> &Arc<Store> {
        &self.idx
    }

    /// The configuration it was built with.
    pub fn config(&self) -> &Config {
        &self.cfg
    }

    fn now(&self) -> DateTime<Utc> {
        self.opts.now.as_ref().map_or_else(Utc::now, |f| f())
    }

    fn shared(&self) -> MutexGuard<'_, Shared> {
        self.mu.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Opens and signs in a new connection, waiting for the connection bucket.
    async fn dial(&self) -> Result<imapc::Client, Error> {
        self.dial_with(None).await
    }

    async fn dial_with(
        &self,
        unsolicited: Option<Arc<imapc::UnsolicitedFn>>,
    ) -> Result<imapc::Client, Error> {
        self.bucket.wait().await;
        let mut c = connect(&self.cfg, &self.sign_in, unsolicited, None).await?;
        self.learn_caps(&mut c).await;
        Ok(c)
    }

    async fn learn_caps(&self, c: &mut imapc::Client) {
        if self.shared().caps.known {
            return;
        }
        let mut sc = ServerCaps {
            known: true,
            qresync: c.has("QRESYNC") && c.enabled("QRESYNC"),
            condstore: c.has("CONDSTORE"),
            notify: c.has("NOTIFY"),
            idle: c.has("IDLE"),
            list_status: c.has("LIST-STATUS"),
            object_id: c.has("OBJECTID"),
            move_: c.has("MOVE"),
            uidplus: c.has("UIDPLUS"),
            ..ServerCaps::default()
        };
        if !sc.object_id && self.gm.is_none() {
            // Gmail's stable id is X-GM-MSGID.
            sc.xguid = probe_xguid(c).await;
        }
        {
            let mut g = self.shared();
            sc.no_body_structure = g.caps.no_body_structure;
            sc.no_utf8_search = g.caps.no_utf8_search;
            g.caps = sc;
        }
        tracing::info!(
            account = %self.cfg.account_id,
            tier = sc.tier(),
            notify = sc.notify,
            idle = sc.idle,
            objectid = sc.object_id,
            xguid = sc.xguid,
            list_status = sc.list_status,
            "upstream capabilities"
        );
    }

    fn server_caps(&self) -> ServerCaps {
        self.shared().caps
    }

    /// Takes a work connection from the pool.
    pub(in crate::service::upstream::imap) async fn lease(&self) -> Result<pool::Lease<'_>, Error> {
        self.pool.get(&self.closed, self.dial()).await
    }

    /// Returns a connection after work on it and decides whether the work is
    /// tried again: a reused connection that turns out dead (the server timed
    /// it out) is replaced once.
    pub(in crate::service::upstream::imap) fn settle<T>(
        &self,
        lease: pool::Lease<'_>,
        res: Result<T, Error>,
        attempt: u32,
    ) -> Settled<T> {
        let broken = res.as_ref().is_err_and(|e| !is_operational(e));
        let reused = lease.reused();
        lease.release(broken);
        match res {
            Err(e) if broken && reused && attempt == 0 && is_conn_loss(&e) => Settled::Retry,
            Err(e) => Settled::Done(Err(classify("imap", e))),
            Ok(v) => Settled::Done(Ok(v)),
        }
    }
}

/// What [`Upstream::settle`] decided.
pub(super) enum Settled<T> {
    Retry,
    Done(Result<T, Error>),
}

/// Pins the result type of a block run on a connection.
pub(super) async fn on_conn<T>(f: impl Future<Output = Result<T, Error>>) -> Result<T, Error> {
    f.await
}

/// Asks for Dovecot's X-GUID; other servers answer BAD for the unknown item.
async fn probe_xguid(c: &mut imapc::Client) -> bool {
    let sel = imapc::SelectOptions {
        read_only: true,
        ..imapc::SelectOptions::default()
    };
    if c.select("INBOX", sel).await.is_err() {
        return false;
    }
    let res = c
        .fetch(
            "1:*",
            &["UID", "X-GUID"],
            imapc::FetchOptions {
                uid: true,
                ..imapc::FetchOptions::default()
            },
            None,
            None,
        )
        .await;
    let _ = c.unselect().await;
    res.is_ok()
}

/// Reports errors that leave the connection usable (NO answers).
pub(super) fn is_operational(err: &Error) -> bool {
    err.kind == ErrorKind::Rejected || find_status(err).is_some_and(|se| se.status == "NO")
}

/// Reports a lost connection: BYE, closed, EOF, a network failure.
fn is_conn_loss(err: &Error) -> bool {
    if let Some(se) = find_status(err) {
        return se.status == "BYE";
    }
    if find_netx(err).is_some() {
        return true;
    }
    chain_any(err, |e: &(dyn StdError + 'static)| {
        e.downcast_ref::<imapc::Error>()
            .is_some_and(imapc::Error::is_conn_loss)
            || e.is::<std::io::Error>()
    })
}

/// The capabilities of a signed-in connection.
pub(super) async fn capabilities(c: &mut imapc::Client) -> Capabilities {
    let mut caps = Capabilities {
        cond_store: c.has("CONDSTORE"),
        qresync: c.has("QRESYNC"),
        idle: c.has("IDLE"),
        notify: c.has("NOTIFY"),
        move_: c.has("MOVE"),
        uid_plus: c.has("UIDPLUS"),
        object_id: c.has("OBJECTID"),
        special_use: c.has("SPECIAL-USE"),
        list_status: c.has("LIST-STATUS"),
        sort: c.has("SORT"),
        xguid: false,
    };
    if !caps.object_id {
        caps.xguid = probe_xguid(c).await;
    }
    caps
}

#[async_trait]
impl super::Upstream for Upstream {
    async fn probe(&self) -> Result<Capabilities, Error> {
        with_conn!(self, c, Ok(capabilities(c).await))
    }

    async fn sync(&self, req: SyncRequest) -> SyncOutcome {
        self.sync_round(req).await
    }

    async fn watch(
        &self,
        stop: &CancellationToken,
        hint: &(dyn Fn(Hint) + Send + Sync),
    ) -> Result<(), Error> {
        self.watch_changes(stop, hint).await
    }

    fn index(&self) -> &Arc<Store> {
        &self.idx
    }

    async fn fetch_raw(
        &self,
        email_id: &str,
        w: &mut (dyn AsyncWrite + Unpin + Send),
    ) -> Result<(), Error> {
        self.fetch_part(email_id, "", w).await
    }

    async fn fetch_section(
        &self,
        email_id: &str,
        section: &str,
        w: &mut (dyn AsyncWrite + Unpin + Send),
    ) -> Result<(), Error> {
        self.fetch_part(email_id, section, w).await
    }

    async fn search(&self, mailbox_id: &str, q: &SearchQuery) -> Result<Vec<String>, Error> {
        self.search_folder(mailbox_id, q).await
    }

    async fn set_keywords(
        &self,
        email_ids: &[String],
        add: &[String],
        remove: &[String],
    ) -> Result<States, Error> {
        self.store_keywords(email_ids, add, remove).await
    }

    async fn move_emails(
        &self,
        email_ids: &[String],
        to_mailbox_id: &str,
    ) -> Result<States, Error> {
        self.move_to(email_ids, to_mailbox_id).await
    }

    async fn copy_emails(
        &self,
        email_ids: &[String],
        to_mailbox_id: &str,
    ) -> Result<(Vec<String>, States), Error> {
        self.copy_to(email_ids, to_mailbox_id).await
    }

    async fn append(
        &self,
        mailbox_id: &str,
        raw: &[u8],
        keywords: &[String],
        received_at: Option<DateTime<Utc>>,
    ) -> Result<(String, States), Error> {
        self.append_message(mailbox_id, raw, keywords, received_at)
            .await
    }

    async fn destroy(&self, email_ids: &[String]) -> Result<States, Error> {
        self.destroy_emails(email_ids).await
    }

    async fn create_mailbox(&self, parent_id: &str, name: &str) -> Result<(String, States), Error> {
        self.create_folder(parent_id, name).await
    }

    async fn rename_mailbox(
        &self,
        mailbox_id: &str,
        parent_id: &str,
        name: &str,
    ) -> Result<States, Error> {
        self.rename_folder(mailbox_id, parent_id, name).await
    }

    async fn delete_mailbox(&self, mailbox_id: &str) -> Result<States, Error> {
        self.delete_folder(mailbox_id).await
    }

    fn close(&self) {
        self.close_all();
    }

    fn as_sender(&self) -> Option<&dyn Sender> {
        Some(self)
    }

    fn as_sent_filer(&self) -> Option<&dyn SentFiler> {
        Some(self)
    }

    fn as_sent_copy_tester(&self) -> Option<&dyn SentCopyTester> {
        Some(self)
    }
}

impl Upstream {
    /// Drops every connection and stops background work. Later calls dial
    /// again and fail once they have a connection.
    pub fn close_all(&self) {
        self.closed.cancel();
        self.pool.close();
    }
}

impl Drop for Upstream {
    fn drop(&mut self) {
        self.closed.cancel();
    }
}

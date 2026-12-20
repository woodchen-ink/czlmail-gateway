//! The upstream rows of gateway.sqlite: creating, changing, pausing, deleting
//! mailboxes and testing their settings. Running them is the
//! [`UpstreamManager`]'s job; every change that affects a connection restarts it.
//!
//! Assembly order (the services refer to each other):
//! 1. [`UpstreamManager::new`], [`UpstreamAccounts::new`](super::jmap_accounts::UpstreamAccounts::new)
//!    and the JMAP server with that account source;
//! 2. [`Upstreams::new`] with the manager;
//! 3. [`OAuth::new`] with the upstream service (as `UpstreamWriter`) and the
//!    manager (as `UpstreamRunner`), then [`Upstreams::set_oauth`] and
//!    [`UpstreamManager::set_oauth`] with it (tokens, revoke on delete);
//! 4. [`UpstreamManager::set_metrics`], [`UpstreamManager::on_delivered`],
//!    [`UpstreamManager::on_remove`], then [`UpstreamManager::run`];
//! 5. at shutdown [`UpstreamManager::stop`], then `OAuth::shutdown`.

use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use futures_util::future::BoxFuture;
use sqlx::{SqliteConnection, SqlitePool};

use super::account_rows::delete_account_rows;
use super::accounts::user_by_public_id;
use super::accounts_users::can_manage;
use super::app_passwords::random_b32;
use super::errors::Error;
use super::oauth_flow::{OAuth, UpstreamWriter};
use super::settings::{SETTING_ALLOW_PRIVATE_NETWORKS, Settings};
use super::upstream::{self, Capabilities, ProbeReport, Status};
use super::upstream_manager::UpstreamManager;
use crate::database;
use crate::model::{GoTime, PROXY_CUSTOM, PROXY_FOLLOW, UPSTREAM_KIND_IMAP, Upstream, User};
use crate::pkg::crypto::{Aad, Keyring, PURPOSE_PROXY_SECRET, PURPOSE_UPSTREAM_SECRET};
use crate::pkg::jmapserver::UPSTREAM_SYNCING;
use crate::pkg::netx;

/// How long the private-network check of a save may take.
const CHECK_HOSTS_TIMEOUT: Duration = Duration::from_secs(10);

/// A server as the admin enters it. `password` `None` keeps the stored one.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Endpoint {
    pub host: String,
    pub port: i64,
    pub tls: String,
    pub username: String,
    pub password: Option<String>,
}

/// An upstream's proxy setting. `password` `None` keeps the stored one.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProxyInput {
    /// `model::PROXY_FOLLOW`, `PROXY_NONE` or `PROXY_CUSTOM`.
    pub mode: String,
    /// Custom only.
    pub url: String,
    pub password: Option<String>,
}

/// Creates or replaces an IMAP upstream's settings. On update, `None` sections are
/// left as they are.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UpstreamInput {
    pub name: String,
    pub email: String,
    pub imap: Option<Endpoint>,
    pub smtp: Option<Endpoint>,
    pub proxy: Option<ProxyInput>,
    /// The sent-copy strategy (`upstream::SENT_COPY_*`); "" keeps it.
    pub sent_copy: String,
}

/// An upstream with its live status, for the admin.
#[derive(Debug, Clone)]
pub struct UpstreamDetail {
    pub row: Upstream,
    pub owner_public_id: String,
    pub live: Status,
    pub capabilities: Option<Capabilities>,
    /// The number of mailboxes (Gmail: labels) in the index; `None` while the
    /// upstream is not running or on its first sync.
    pub mailboxes: Option<i64>,
}

/// Manages the upstream rows of gateway.sqlite.
pub struct Upstreams {
    pub(super) db: SqlitePool,
    ring: Arc<Keyring>,
    pub(super) settings: Arc<Settings>,
    pub(super) mgr: Arc<UpstreamManager>,
    /// Set once by the assembly; weak because the OAuth service holds this one.
    oauth: OnceLock<Weak<OAuth>>,
}

/// A new JMAP accountId: "a" + 20 base32 characters (100 bits).
pub fn new_account_id() -> String {
    format!("a{}", random_b32(20))
}

/// The text of an optional column, "" when NULL.
pub(super) fn text(v: &Option<String>) -> &str {
    v.as_deref().unwrap_or_default()
}

impl Upstreams {
    pub fn new(
        db: SqlitePool,
        ring: Arc<Keyring>,
        settings: Arc<Settings>,
        mgr: Arc<UpstreamManager>,
    ) -> Arc<Self> {
        Arc::new(Self {
            db,
            ring,
            settings,
            mgr,
            oauth: OnceLock::new(),
        })
    }

    /// Wires the OAuth service in (revoking the grant of deleted OAuth mailboxes).
    /// Only the first call counts.
    pub fn set_oauth(&self, o: &Arc<OAuth>) {
        let _ = self.oauth.set(Arc::downgrade(o));
    }

    fn oauth(&self) -> Option<Arc<OAuth>> {
        self.oauth.get().and_then(Weak::upgrade)
    }

    /// Whose upstreams the actor is working with: themselves, or (for admins) the
    /// user named by `owner_public_id`.
    pub(super) async fn owner_of(
        &self,
        actor: &User,
        owner_public_id: &str,
    ) -> Result<User, Error> {
        if owner_public_id.is_empty() || owner_public_id == actor.public_id {
            return Ok(actor.clone());
        }
        let u = user_by_public_id(&self.db, owner_public_id).await?;
        can_manage(actor, &u)?;
        Ok(u)
    }

    /// Loads an upstream the actor may manage.
    pub(crate) async fn find_row(&self, actor: &User, public_id: &str) -> Result<Upstream, Error> {
        let up: Upstream =
            sqlx::query_as("SELECT * FROM upstreams WHERE public_id = ? ORDER BY id LIMIT 1")
                .bind(public_id)
                .fetch_optional(&self.db)
                .await?
                .ok_or(Error::UpstreamNotFound)?;
        if up.user_id == actor.id {
            return Ok(up);
        }
        let owner: Option<User> = sqlx::query_as("SELECT * FROM users WHERE id = ?")
            .bind(up.user_id)
            .fetch_optional(&self.db)
            .await?;
        match owner {
            // Do not reveal other users' upstreams.
            Some(owner) if can_manage(actor, &owner).is_ok() => Ok(up),
            _ => Err(Error::UpstreamNotFound),
        }
    }

    /// The upstreams of the actor (or of `owner_public_id`, for admins).
    pub async fn list(
        &self,
        actor: &User,
        owner_public_id: &str,
    ) -> Result<Vec<UpstreamDetail>, Error> {
        let owner = self.owner_of(actor, owner_public_id).await?;
        let rows: Vec<Upstream> =
            sqlx::query_as("SELECT * FROM upstreams WHERE user_id = ? ORDER BY id")
                .bind(owner.id)
                .fetch_all(&self.db)
                .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(self.detail(row, owner.public_id.clone()).await);
        }
        Ok(out)
    }

    /// One upstream.
    pub async fn get(&self, actor: &User, public_id: &str) -> Result<UpstreamDetail, Error> {
        let up = self.find_row(actor, public_id).await?;
        let owner: String = sqlx::query_scalar("SELECT public_id FROM users WHERE id = ?")
            .bind(up.user_id)
            .fetch_optional(&self.db)
            .await?
            .ok_or(Error::UserNotFound)?;
        Ok(self.detail(up, owner).await)
    }

    async fn detail(&self, row: Upstream, owner_public_id: String) -> UpstreamDetail {
        let live = self.mgr.status(&row);
        let mailboxes = self.mgr.mailbox_count(&row.public_id).await;
        let capabilities = match text(&row.server_caps) {
            "" => None,
            caps => serde_json::from_str(caps).ok(),
        };
        UpstreamDetail {
            row,
            owner_public_id,
            live,
            capabilities,
            mailboxes,
        }
    }

    /// Adds an IMAP + SMTP upstream for the owner and starts syncing it. The first
    /// upstream of a user becomes the default.
    pub async fn create_imap(
        &self,
        actor: &User,
        owner_public_id: &str,
        mut in_: UpstreamInput,
    ) -> Result<UpstreamDetail, Error> {
        let owner = self.owner_of(actor, owner_public_id).await?;
        let mut up = blank_upstream(new_account_id(), owner.id, UPSTREAM_KIND_IMAP.to_owned());
        up.name.clone_from(&in_.name);
        up.email.clone_from(&in_.email);
        up.status_since = Some(GoTime::now());
        self.apply(&mut up, &mut in_)?;
        self.check_hosts(&up).await?;
        self.insert_row(&owner, &mut up).await?;
        self.mgr.start(&up).await;
        Ok(self.detail(up, owner.public_id).await)
    }

    /// Saves a new upstream row; the owner's first upstream becomes the default.
    pub(super) async fn insert_row(&self, owner: &User, up: &mut Upstream) -> Result<(), Error> {
        up.user_id = owner.id;
        if up.status.is_empty() {
            up.status = UPSTREAM_SYNCING.to_owned();
            up.status_since = Some(GoTime::now());
        }
        let mut tx = database::begin_immediate(&self.db).await?;
        let n: i64 = sqlx::query_scalar("SELECT count(*) FROM upstreams WHERE user_id = ?")
            .bind(owner.id)
            .fetch_one(&mut *tx)
            .await?;
        up.is_default = n == 0;
        let now = GoTime::now();
        up.created_at = Some(now);
        up.updated_at = Some(now);
        up.id = insert_upstream(&mut tx, up).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Changes an upstream's settings. Anything that affects the connection
    /// restarts it (an authRequired upstream retries with the new password).
    pub async fn update(
        &self,
        actor: &User,
        public_id: &str,
        mut in_: UpstreamInput,
    ) -> Result<UpstreamDetail, Error> {
        let mut up = self.find_row(actor, public_id).await?;
        if up.kind != UPSTREAM_KIND_IMAP && (in_.imap.is_some() || in_.smtp.is_some()) {
            return Err(Error::UpstreamKindReadOnly);
        }
        self.apply(&mut up, &mut in_)?;
        self.check_hosts(&up).await?;
        up.updated_at = Some(GoTime::now());
        save_upstream(&self.db, &up).await?;
        if in_.imap.is_some() || in_.smtp.is_some() || in_.proxy.is_some() {
            self.mgr.restart(&up).await;
        } else {
            self.mgr.renamed(&up).await;
        }
        self.get(actor, public_id).await
    }

    /// Copies validated input onto the row, sealing secrets.
    pub(super) fn apply(&self, up: &mut Upstream, in_: &mut UpstreamInput) -> Result<(), Error> {
        if !in_.name.is_empty() {
            up.name.clone_from(&in_.name);
        }
        if !in_.email.is_empty() {
            up.email.clone_from(&in_.email);
            up.address_pending = false; // the admin knows the address
        }
        if !in_.sent_copy.is_empty() {
            up.sent_copy.clone_from(&in_.sent_copy);
        }
        let had_imap = !text(&up.password_sealed).is_empty();
        let had_smtp = !text(&up.smtp_password_sealed).is_empty() || had_imap;
        if let Some(e) = in_.imap.as_mut() {
            if e.username.is_empty() {
                e.username.clone_from(&up.email);
            }
            let moved = e.host != text(&up.imap_host)
                || e.port != up.imap_port.unwrap_or_default()
                || e.tls != text(&up.imap_tls)
                || e.username != text(&up.imap_username);
            if moved && had_imap && e.password.is_none() {
                return Err(Error::PasswordRequired);
            }
            up.imap_host = Some(e.host.clone());
            up.imap_port = Some(e.port);
            up.imap_tls = Some(e.tls.clone());
            up.imap_username = Some(e.username.clone());
            let sealed = self.seal(
                &up.public_id,
                "password_sealed",
                PURPOSE_UPSTREAM_SECRET,
                e.password.as_deref(),
            )?;
            if let Some(v) = sealed {
                up.password_sealed = Some(v);
            }
        }
        if let Some(e) = &in_.smtp {
            let moved = e.host != text(&up.smtp_host)
                || e.port != up.smtp_port.unwrap_or_default()
                || e.tls != text(&up.smtp_tls)
                || e.username != text(&up.smtp_username);
            if moved && had_smtp && !text(&up.smtp_host).is_empty() && e.password.is_none() {
                return Err(Error::PasswordRequired);
            }
            up.smtp_host = Some(e.host.clone());
            up.smtp_port = Some(e.port);
            up.smtp_tls = Some(e.tls.clone());
            up.smtp_username = Some(e.username.clone());
            let sealed = self.seal(
                &up.public_id,
                "smtp_password_sealed",
                PURPOSE_UPSTREAM_SECRET,
                e.password.as_deref(),
            )?;
            if let Some(v) = sealed {
                up.smtp_password_sealed = Some(v);
            }
        }
        if let Some(p) = &in_.proxy {
            let old_url = text(&up.proxy_url).to_owned();
            up.proxy_mode.clone_from(&p.mode);
            up.proxy_url = Some(String::new());
            if p.mode == PROXY_CUSTOM {
                if p.url != old_url && p.password.is_none() {
                    // Never send the old proxy password to a new proxy.
                    up.proxy_password_sealed = Some(String::new());
                }
                up.proxy_url = Some(p.url.clone());
                let sealed = self.seal(
                    &up.public_id,
                    "proxy_password_sealed",
                    PURPOSE_PROXY_SECRET,
                    p.password.as_deref(),
                )?;
                if let Some(v) = sealed {
                    up.proxy_password_sealed = Some(v);
                }
            } else {
                up.proxy_password_sealed = Some(String::new());
            }
        }
        Ok(())
    }

    /// The new value of a sealed column: `None` keeps it, "" clears it.
    fn seal(
        &self,
        public_id: &str,
        column: &str,
        purpose: &str,
        plain: Option<&str>,
    ) -> Result<Option<String>, Error> {
        match plain {
            None => Ok(None),
            Some("") => Ok(Some(String::new())),
            Some(p) => {
                let aad = Aad {
                    table: "upstreams",
                    row_id: public_id,
                    column,
                };
                Ok(Some(self.ring.seal(purpose, aad, p.as_bytes())?))
            }
        }
    }

    /// Refuses private-network hosts up front (the dialer refuses them at
    /// connection time too, this only reports it at once): the mail servers when
    /// connecting directly, the proxy when one is used.
    pub(super) async fn check_hosts(&self, up: &Upstream) -> Result<(), Error> {
        if self.settings.bool(SETTING_ALLOW_PRIVATE_NETWORKS) {
            return Ok(());
        }
        let hosts = match self.mgr.proxy_for(up)? {
            // The proxy resolves the mail servers.
            Some(proxy) => vec![proxy.host],
            None => vec![
                text(&up.imap_host).to_owned(),
                text(&up.smtp_host).to_owned(),
            ],
        };
        let check = async {
            for h in hosts.iter().filter(|h| !h.is_empty()) {
                // An unresolvable name is reported by the connection test, not here.
                if let Err(e) = netx::check_host(h).await
                    && e.is_private_address()
                {
                    return Err(Error::PrivateNetwork);
                }
            }
            Ok(())
        };
        tokio::time::timeout(CHECK_HOSTS_TIMEOUT, check)
            .await
            .unwrap_or(Ok(()))
    }

    /// Pauses or resumes an upstream.
    pub async fn set_paused(
        &self,
        actor: &User,
        public_id: &str,
        paused: bool,
    ) -> Result<UpstreamDetail, Error> {
        let mut up = self.find_row(actor, public_id).await?;
        if up.paused != paused {
            up.paused = paused;
            sqlx::query("UPDATE upstreams SET paused = ?, updated_at = ? WHERE id = ?")
                .bind(paused)
                .bind(GoTime::now())
                .bind(up.id)
                .execute(&self.db)
                .await?;
            self.mgr.restart(&up).await;
        }
        self.get(actor, public_id).await
    }

    /// Makes an upstream its owner's default (primary) account.
    pub async fn set_default(
        &self,
        actor: &User,
        public_id: &str,
    ) -> Result<UpstreamDetail, Error> {
        let up = self.find_row(actor, public_id).await?;
        let now = GoTime::now();
        let mut tx = database::begin_immediate(&self.db).await?;
        sqlx::query(
            "UPDATE upstreams SET is_default = ?, updated_at = ? WHERE user_id = ? AND id <> ?",
        )
        .bind(false)
        .bind(now)
        .bind(up.user_id)
        .bind(up.id)
        .execute(&mut *tx)
        .await?;
        sqlx::query("UPDATE upstreams SET is_default = ?, updated_at = ? WHERE id = ?")
            .bind(true)
            .bind(now)
            .bind(up.id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        self.mgr.renamed(&up).await;
        self.get(actor, public_id).await
    }

    /// Removes an upstream: its runner stops, its index file is deleted and its
    /// account leaves the Session. Another upstream becomes the default if needed.
    pub async fn delete(&self, actor: &User, public_id: &str) -> Result<(), Error> {
        let up = self.find_row(actor, public_id).await?;
        let mut tx = database::begin_immediate(&self.db).await?;
        sqlx::query("DELETE FROM upstreams WHERE id = ?")
            .bind(up.id)
            .execute(&mut *tx)
            .await?;
        delete_account_rows(&mut tx, std::slice::from_ref(&up.public_id)).await?;
        if up.is_default {
            let next: Option<i64> = sqlx::query_scalar(
                "SELECT id FROM upstreams WHERE user_id = ? ORDER BY id LIMIT 1",
            )
            .bind(up.user_id)
            .fetch_optional(&mut *tx)
            .await?;
            if let Some(next) = next {
                sqlx::query("UPDATE upstreams SET is_default = ?, updated_at = ? WHERE id = ?")
                    .bind(true)
                    .bind(GoTime::now())
                    .bind(next)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        tx.commit().await?;
        self.mgr.remove(&up).await;
        if let Some(o) = self.oauth()
            && o.is_oauth_kind(&up.kind)
        {
            o.revoke(&up).await;
        }
        Ok(())
    }

    /// Checks connection settings that are not saved yet. `existing_id`, when set,
    /// supplies stored passwords the input leaves out.
    pub async fn test(
        &self,
        actor: &User,
        existing_id: &str,
        mut in_: UpstreamInput,
    ) -> Result<ProbeReport, Error> {
        let mut up = if existing_id.is_empty() {
            blank_upstream("probe".to_owned(), 0, UPSTREAM_KIND_IMAP.to_owned())
        } else {
            self.find_row(actor, existing_id).await?
        };
        // Seal against the row being tested so stored and new secrets mix.
        self.apply(&mut up, &mut in_)?;
        self.check_hosts(&up).await?;
        let cfg = self.mgr.config(&up)?;
        let rep = upstream::probe(cfg)
            .await
            .map_err(|e| Error::Internal(e.to_string()))?;
        // Only the saved server's capabilities belong on the row: a test with a
        // changed IMAP endpoint may have reached another server.
        if !existing_id.is_empty()
            && in_.imap.is_none()
            && let Some(caps) = &rep.imap.capabilities
            && let Ok(b) = serde_json::to_string(caps)
        {
            let saved =
                sqlx::query("UPDATE upstreams SET server_caps = ?, updated_at = ? WHERE id = ?")
                    .bind(b)
                    .bind(GoTime::now())
                    .bind(up.id)
                    .execute(&self.db)
                    .await;
            if let Err(e) = saved {
                tracing::warn!(account = %up.public_id, err = %e, "save upstream capabilities");
            }
        }
        Ok(rep)
    }

    /// Checks a saved upstream as it is.
    pub async fn test_stored(&self, actor: &User, public_id: &str) -> Result<ProbeReport, Error> {
        self.test(actor, public_id, UpstreamInput::default()).await
    }
}

/// The account name of a new OAuth mailbox: its address, with the provider's
/// label ("me@x.com (Outlook)") while the address is only the sign-in name or when
/// another mailbox of the owner already has that name (the same address at Gmail
/// and at Microsoft).
pub(super) async fn default_name(
    db: &SqlitePool,
    owner_id: i64,
    label: &str,
    address: &str,
    confirmed: bool,
) -> Result<String, Error> {
    let labelled = if label.is_empty() {
        address.to_owned()
    } else {
        format!("{address} ({label})")
    };
    if !confirmed {
        return Ok(labelled);
    }
    let n: i64 =
        sqlx::query_scalar("SELECT count(*) FROM upstreams WHERE user_id = ? AND lower(name) = ?")
            .bind(owner_id)
            .bind(address.to_lowercase())
            .fetch_one(db)
            .await?;
    Ok(if n > 0 { labelled } else { address.to_owned() })
}

/// A new upstream row with zero values, and the column defaults the schema fills in
/// for the zero ones (status syncing, proxy follow, sent copy auto).
pub(crate) fn blank_upstream(public_id: String, user_id: i64, kind: String) -> Upstream {
    Upstream {
        id: 0,
        public_id,
        user_id,
        kind,
        name: String::new(),
        email: String::new(),
        imap_host: Some(String::new()),
        imap_port: Some(0),
        imap_tls: Some(String::new()),
        imap_username: Some(String::new()),
        smtp_host: Some(String::new()),
        smtp_port: Some(0),
        smtp_tls: Some(String::new()),
        smtp_username: Some(String::new()),
        password_sealed: Some(String::new()),
        smtp_password_sealed: Some(String::new()),
        oauth_token_sealed: Some(String::new()),
        proxy_mode: PROXY_FOLLOW.to_owned(),
        proxy_url: Some(String::new()),
        proxy_password_sealed: Some(String::new()),
        paused: false,
        is_default: false,
        address_pending: false,
        status: UPSTREAM_SYNCING.to_owned(),
        status_code: Some(0),
        status_since: Some(GoTime::zero()),
        last_error: Some(String::new()),
        server_caps: Some(String::new()),
        sent_copy: upstream::SENT_COPY_AUTO.to_owned(),
        created_at: None,
        updated_at: None,
    }
}

/// Every column but id, in the order [`bind_columns`] binds them.
const COLUMNS: &str = "public_id, user_id, kind, name, email, imap_host, imap_port, imap_tls, \
    imap_username, smtp_host, smtp_port, smtp_tls, smtp_username, password_sealed, \
    smtp_password_sealed, oauth_token_sealed, proxy_mode, proxy_url, proxy_password_sealed, \
    paused, is_default, address_pending, status, status_code, status_since, last_error, \
    server_caps, sent_copy, created_at, updated_at";

type Query<'q> = sqlx::query::Query<'q, sqlx::Sqlite, sqlx::sqlite::SqliteArguments>;

fn bind_columns<'q>(q: Query<'q>, up: &'q Upstream) -> Query<'q> {
    q.bind(&up.public_id)
        .bind(up.user_id)
        .bind(&up.kind)
        .bind(&up.name)
        .bind(&up.email)
        .bind(&up.imap_host)
        .bind(up.imap_port)
        .bind(&up.imap_tls)
        .bind(&up.imap_username)
        .bind(&up.smtp_host)
        .bind(up.smtp_port)
        .bind(&up.smtp_tls)
        .bind(&up.smtp_username)
        .bind(&up.password_sealed)
        .bind(&up.smtp_password_sealed)
        .bind(&up.oauth_token_sealed)
        .bind(&up.proxy_mode)
        .bind(&up.proxy_url)
        .bind(&up.proxy_password_sealed)
        .bind(up.paused)
        .bind(up.is_default)
        .bind(up.address_pending)
        .bind(&up.status)
        .bind(up.status_code)
        .bind(up.status_since)
        .bind(&up.last_error)
        .bind(&up.server_caps)
        .bind(&up.sent_copy)
        .bind(up.created_at)
        .bind(up.updated_at)
}

async fn insert_upstream(tx: &mut SqliteConnection, up: &Upstream) -> Result<i64, Error> {
    let marks = vec!["?"; COLUMNS.split(',').count()].join(", ");
    let sql = format!("INSERT INTO upstreams ({COLUMNS}) VALUES ({marks}) RETURNING id");
    let id = bind_columns(sqlx::query(sqlx::AssertSqlSafe(sql)), up)
        .fetch_one(&mut *tx)
        .await
        .and_then(|r| sqlx::Row::try_get(&r, "id"))?;
    Ok(id)
}

/// Writes every column of an existing row.
async fn save_upstream(db: &SqlitePool, up: &Upstream) -> Result<(), Error> {
    let sets: Vec<String> = COLUMNS
        .split(',')
        .map(|c| format!("{} = ?", c.trim()))
        .collect();
    let sql = format!("UPDATE upstreams SET {} WHERE id = ?", sets.join(", "));
    bind_columns(sqlx::query(sqlx::AssertSqlSafe(sql)), up)
        .bind(up.id)
        .execute(db)
        .await?;
    Ok(())
}

impl UpstreamWriter for Upstreams {
    fn find<'a>(
        &'a self,
        actor: &'a User,
        public_id: &'a str,
    ) -> BoxFuture<'a, Result<Upstream, Error>> {
        Box::pin(self.find_row(actor, public_id))
    }

    fn owner<'a>(&'a self, actor: &'a User, owner: &'a str) -> BoxFuture<'a, Result<User, Error>> {
        Box::pin(self.owner_of(actor, owner))
    }

    fn apply_proxy(&self, row: &mut Upstream, proxy: &ProxyInput) -> Result<(), Error> {
        let mut in_ = UpstreamInput {
            proxy: Some(proxy.clone()),
            ..UpstreamInput::default()
        };
        self.apply(row, &mut in_)
    }

    fn check_hosts<'a>(&'a self, row: &'a Upstream) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(Upstreams::check_hosts(self, row))
    }

    fn default_name<'a>(
        &'a self,
        owner_id: i64,
        label: &'a str,
        address: &'a str,
        confirmed: bool,
    ) -> BoxFuture<'a, Result<String, Error>> {
        Box::pin(default_name(&self.db, owner_id, label, address, confirmed))
    }

    fn insert<'a>(
        &'a self,
        owner: &'a User,
        row: &'a mut Upstream,
    ) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(self.insert_row(owner, row))
    }
}

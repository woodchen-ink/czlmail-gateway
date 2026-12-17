//! The index file's tables, written exactly as earlier versions (the Go gateway's GORM
//! AutoMigrate) wrote them, so existing index files open unchanged.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

use sqlx::AssertSqlSafe;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{Row, SqliteConnection, SqlitePool};

use super::Error;

struct Table {
    name: &'static str,
    columns: &'static [(&'static str, &'static str)],
    primary_key: &'static [&'static str],
    indexes: &'static [Index],
}

struct Index {
    name: &'static str,
    unique: bool,
    columns: &'static [&'static str],
}

const fn idx(name: &'static str, columns: &'static [&'static str]) -> Index {
    Index {
        name,
        unique: false,
        columns,
    }
}

const TABLES: &[Table] = &[
    Table {
        name: "index_meta",
        columns: &[
            ("id", "integer PRIMARY KEY AUTOINCREMENT"),
            ("generation", "integer NOT NULL"),
            ("seq", "integer NOT NULL DEFAULT 0"),
            ("mailbox_seq", "integer NOT NULL DEFAULT 0"),
            ("email_seq", "integer NOT NULL DEFAULT 0"),
            ("thread_seq", "integer NOT NULL DEFAULT 0"),
            ("min_seq", "integer NOT NULL DEFAULT 0"),
            ("ready", "numeric NOT NULL DEFAULT false"),
            ("last_full_sync", "datetime"),
            ("updated_at", "datetime"),
        ],
        primary_key: &[],
        indexes: &[],
    },
    Table {
        name: "mailboxes",
        columns: &[
            ("id", "text"),
            ("name", "text NOT NULL"),
            ("delimiter", "text"),
            ("parent_id", "text"),
            ("role", "text"),
            ("attrs", "text"),
            ("no_select", "numeric"),
            ("subscribed", "numeric"),
            ("sort_order", "integer"),
            ("upstream_id", "text"),
            ("hidden", "numeric NOT NULL DEFAULT false"),
            ("virtual", "numeric NOT NULL DEFAULT false"),
            ("label", "text"),
            ("uid_validity", "integer"),
            ("uid_next", "integer"),
            ("highest_mod_seq", "integer"),
            ("messages", "integer"),
            ("unseen", "integer"),
            ("synced_at", "datetime"),
            ("changed_at", "datetime"),
        ],
        primary_key: &["id"],
        indexes: &[
            Index {
                name: "idx_mailboxes_name",
                unique: true,
                columns: &["name"],
            },
            idx("idx_mailboxes_parent_id", &["parent_id"]),
            idx("idx_mailboxes_role", &["role"]),
            idx("idx_mailboxes_upstream_id", &["upstream_id"]),
        ],
    },
    Table {
        name: "emails",
        columns: &[
            ("id", "text"),
            ("thread_id", "text NOT NULL"),
            ("upstream_id", "text"),
            ("upstream_thread_id", "text"),
            ("message_id", "text"),
            ("in_reply_to", "text"),
            ("refs", "text"),
            ("subject", "text"),
            ("from_addr", "text"),
            ("sender", "text"),
            ("reply_to", "text"),
            ("to_addr", "text"),
            ("cc", "text"),
            ("bcc", "text"),
            ("sent_at", "datetime"),
            ("received_at", "datetime NOT NULL"),
            ("size", "integer NOT NULL"),
            ("preview", "text"),
            ("has_attachment", "numeric NOT NULL DEFAULT false"),
            ("keywords", "text NOT NULL"),
            ("seen", "numeric NOT NULL DEFAULT false"),
            ("flagged", "numeric NOT NULL DEFAULT false"),
            ("draft", "numeric NOT NULL DEFAULT false"),
            ("answered", "numeric NOT NULL DEFAULT false"),
            ("body_structure", "text"),
            ("orphaned_from", "text"),
            ("trash_labels", "text"),
            ("created_at", "datetime"),
        ],
        primary_key: &["id"],
        indexes: &[
            idx("idx_emails_thread_id", &["thread_id"]),
            idx("idx_emails_upstream_id", &["upstream_id"]),
            idx("idx_emails_upstream_thread_id", &["upstream_thread_id"]),
            idx("idx_emails_message_id", &["message_id"]),
            idx("idx_emails_received_at", &["received_at"]),
            idx("idx_emails_orphaned_from", &["orphaned_from"]),
        ],
    },
    Table {
        name: "memberships",
        columns: &[
            ("mailbox_id", "text"),
            ("uid", "integer"),
            ("email_id", "text NOT NULL"),
            ("mod_seq", "integer"),
        ],
        primary_key: &["mailbox_id", "uid"],
        indexes: &[idx("idx_memberships_email_id", &["email_id"])],
    },
    Table {
        name: "email_refs",
        columns: &[("message_id", "text"), ("email_id", "text")],
        primary_key: &["message_id", "email_id"],
        indexes: &[idx("idx_email_refs_email_id", &["email_id"])],
    },
    Table {
        name: "changelog",
        columns: &[
            ("seq", "integer"),
            ("type", "text NOT NULL"),
            ("object_id", "text NOT NULL"),
            ("kind", "text NOT NULL"),
            ("created_at", "datetime NOT NULL"),
        ],
        primary_key: &["seq"],
        indexes: &[
            idx("idx_changelog_type_seq", &["type", "seq"]),
            idx("idx_changelog_created_at", &["created_at"]),
        ],
    },
    Table {
        name: "deleted_drafts",
        columns: &[
            ("email_id", "text"),
            ("body_structure", "text NOT NULL"),
            ("deleted_at", "datetime NOT NULL"),
        ],
        primary_key: &["email_id"],
        indexes: &[idx("idx_deleted_drafts_deleted_at", &["deleted_at"])],
    },
];

fn quoted(cols: &[&str]) -> String {
    cols.iter()
        .map(|c| format!("`{c}`"))
        .collect::<Vec<_>>()
        .join(",")
}

fn create_table_sql(t: &Table) -> String {
    let mut parts: Vec<String> = t
        .columns
        .iter()
        .map(|(c, def)| format!("`{c}` {def}"))
        .collect();
    if !t.primary_key.is_empty() {
        parts.push(format!("PRIMARY KEY ({})", quoted(t.primary_key)));
    }
    format!("CREATE TABLE `{}` ({})", t.name, parts.join(","))
}

fn create_index_sql(t: &Table, i: &Index) -> String {
    let unique = if i.unique { "UNIQUE " } else { "" };
    format!(
        "CREATE {unique}INDEX `{}` ON `{}`({})",
        i.name,
        t.name,
        quoted(i.columns)
    )
}

/// The statements a fresh index file is created with, in order.
pub fn create_statements() -> Vec<String> {
    let mut out = Vec::new();
    for t in TABLES {
        out.push(create_table_sql(t));
        out.extend(t.indexes.iter().map(|i| create_index_sql(t, i)));
    }
    out
}

/// The names and addresses of an address column (JSON `[{name,email}]`) as
/// plain text. The JSON itself is not indexed: its keys would match every
/// message ("mail", "name").
fn address_text(col: &str) -> String {
    format!(
        "CASE WHEN json_valid({col}) THEN CASE WHEN json_type({col}) = 'array' THEN \
         (SELECT coalesce(group_concat(coalesce(json_extract(value, '$.name'), '') || ' ' || \
         coalesce(json_extract(value, '$.email'), ''), ' '), '') \
         FROM json_each({col}) WHERE type = 'object') \
         ELSE {col} END ELSE coalesce({col}, '') END"
    )
}

/// The statements creating `email_text`: case- and accent-insensitive
/// substring search over the addresses, subject and preview of `emails`
/// ("novak" finds "Nováková"). A trigram FTS5 table keyed by the emails rowid,
/// kept by triggers, filled once from the rows already there. Servers cannot
/// do this (Exchange searches US-ASCII only).
fn email_text_statements() -> Vec<String> {
    let values = |row: &str| {
        format!(
            "{}, {}, {}, {row}.subject, {row}.preview",
            address_text(&format!("{row}.from_addr")),
            address_text(&format!("{row}.to_addr")),
            address_text(&format!("{row}.cc")),
        )
    };
    let new = values("new");
    vec![
        "CREATE VIRTUAL TABLE email_text USING fts5(from_addr, to_addr, cc, subject, preview, \
         tokenize = 'trigram remove_diacritics 1')"
            .to_owned(),
        format!(
            "CREATE TRIGGER email_text_insert AFTER INSERT ON emails BEGIN \
             INSERT OR REPLACE INTO email_text(rowid, from_addr, to_addr, cc, subject, preview) \
             VALUES (new.rowid, {new}); END"
        ),
        "CREATE TRIGGER email_text_delete AFTER DELETE ON emails BEGIN \
         DELETE FROM email_text WHERE rowid = old.rowid; END"
            .to_owned(),
        // Sync rewrites `preview` with the value it already has on every flag
        // change: only a real change is worth re-indexing the row.
        format!(
            "CREATE TRIGGER email_text_update AFTER UPDATE OF from_addr, to_addr, cc, subject, preview \
             ON emails WHEN old.from_addr IS NOT new.from_addr OR old.to_addr IS NOT new.to_addr \
             OR old.cc IS NOT new.cc OR old.subject IS NOT new.subject \
             OR old.preview IS NOT new.preview BEGIN \
             INSERT OR REPLACE INTO email_text(rowid, from_addr, to_addr, cc, subject, preview) \
             VALUES (new.rowid, {new}); END"
        ),
        format!(
            "INSERT INTO email_text(rowid, from_addr, to_addr, cc, subject, preview) \
             SELECT emails.rowid, {} FROM emails",
            values("emails")
        ),
    ]
}

/// Creates `email_text` when it is missing, and again when its triggers are
/// not the ones of [`email_text_statements`] (an earlier form of the table).
async fn migrate_email_text(db: &mut SqliteConnection) -> Result<(), sqlx::Error> {
    let stmts = email_text_statements();
    let have: Vec<String> = sqlx::query_scalar(
        "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name LIKE 'email\\_text\\_%' ESCAPE '\\'",
    )
    .fetch_all(&mut *db)
    .await?;
    let triggers: Vec<&String> = stmts
        .iter()
        .filter(|s| s.starts_with("CREATE TRIGGER"))
        .collect();
    if have.len() == triggers.len() && triggers.iter().all(|t| have.contains(t)) {
        return Ok(());
    }
    for name in [
        "email_text_insert",
        "email_text_delete",
        "email_text_update",
    ] {
        sqlx::query(AssertSqlSafe(format!("DROP TRIGGER IF EXISTS {name}")))
            .execute(&mut *db)
            .await?;
    }
    sqlx::query("DROP TABLE IF EXISTS email_text")
        .execute(&mut *db)
        .await?;
    for stmt in stmts {
        sqlx::query(AssertSqlSafe(stmt)).execute(&mut *db).await?;
    }
    Ok(())
}

/// Creates missing tables, columns and indexes, as AutoMigrate does.
pub(crate) async fn migrate(db: &mut SqliteConnection) -> Result<(), sqlx::Error> {
    for t in TABLES {
        let exists: Option<String> =
            sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?")
                .bind(t.name)
                .fetch_optional(&mut *db)
                .await?;
        if exists.is_none() {
            sqlx::query(AssertSqlSafe(create_table_sql(t)))
                .execute(&mut *db)
                .await?;
        } else {
            let have: HashSet<String> = sqlx::query("SELECT name FROM pragma_table_info(?)")
                .bind(t.name)
                .fetch_all(&mut *db)
                .await?
                .iter()
                .map(|r| r.try_get::<String, _>(0))
                .collect::<Result<_, _>>()?;
            for (c, def) in t.columns {
                if !have.contains(*c) {
                    sqlx::query(AssertSqlSafe(format!(
                        "ALTER TABLE `{}` ADD `{c}` {def}",
                        t.name
                    )))
                    .execute(&mut *db)
                    .await?;
                }
            }
        }
        for i in t.indexes {
            let exists: Option<String> = sqlx::query_scalar(
                "SELECT name FROM sqlite_master WHERE type = 'index' AND name = ?",
            )
            .bind(i.name)
            .fetch_optional(&mut *db)
            .await?;
            if exists.is_none() {
                sqlx::query(AssertSqlSafe(create_index_sql(t, i)))
                    .execute(&mut *db)
                    .await?;
            }
        }
    }
    migrate_email_text(db).await
}

fn valid_account_id(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// The file holding one upstream's index and changelog.
pub fn upstream_path(data_dir: &Path, account_id: &str) -> Result<PathBuf, Error> {
    if !valid_account_id(account_id) {
        return Err(Error::InvalidAccountId(account_id.to_owned()));
    }
    Ok(data_dir
        .join("upstreams")
        .join(format!("{account_id}.sqlite")))
}

/// The most of an index file read through mmap.
const MMAP_SIZE: u64 = 256 << 20;

/// Opens (and creates) one upstream's database with the gateway's
/// pragmas. Writers start their transactions with BEGIN IMMEDIATE.
pub(crate) async fn open_upstream(path: &Path) -> Result<SqlitePool, Error> {
    if let Some(dir) = path.parent() {
        create_private_dir(dir).await.map_err(Error::CreateDir)?;
    }
    let opts = SqliteConnectOptions::from_str("sqlite:")
        .map_err(Error::Db)?
        .filename(path)
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal)
        .busy_timeout(Duration::from_secs(5))
        .foreign_keys(true)
        .synchronous(SqliteSynchronous::Normal)
        // Reads go through a shared memory map instead of each connection's
        // 2 MB page cache: an index of a few thousand messages is bigger than
        // that, so Email/query re-read every page from the file on each call
        // (30 ms instead of 3 ms at 5,000 messages). The map is address space,
        // not memory; it only covers the file's size.
        .pragma("mmap_size", MMAP_SIZE.to_string());
    SqlitePoolOptions::new()
        .connect_with(opts)
        .await
        .map_err(|e| Error::Open(path.display().to_string(), e))
}

#[cfg(unix)]
async fn create_private_dir(dir: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    let dir = dir.to_owned();
    tokio::task::spawn_blocking(move || {
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
    })
    .await
    .map_err(std::io::Error::other)?
}

#[cfg(not(unix))]
async fn create_private_dir(dir: &Path) -> std::io::Result<()> {
    tokio::fs::create_dir_all(dir).await
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn matches(db: &mut SqliteConnection, q: &str) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM email_text WHERE email_text MATCH ?")
            .bind(format!("\"{q}\""))
            .fetch_one(db)
            .await
            .unwrap()
    }

    /// `email_text` holds the names and addresses of the address columns, not
    /// their JSON; a table of an earlier form is built again on open; an
    /// update that changes none of its columns leaves the row alone.
    #[tokio::test]
    async fn email_text_is_rebuilt_and_kept() {
        let dir = tempfile::tempdir().unwrap();
        let pool = open_upstream(&dir.path().join("i.sqlite")).await.unwrap();
        let mut db = pool.acquire().await.unwrap();
        migrate(&mut db).await.unwrap();
        sqlx::query(
            "INSERT INTO emails (id, thread_id, received_at, size, keywords, from_addr, to_addr, cc, subject, preview) \
             VALUES ('e1', 't1', '2026-02-02', 1, '{}', \
             '[{\"name\":\"Jana Nováková\",\"email\":\"jana@example.test\"}]', \
             '[{\"email\":\"user@example.test\"}]', '', 'Smlouva', 'Dobrý den')",
        )
        .execute(&mut *db)
        .await
        .unwrap();
        assert_eq!(matches(&mut db, "novakova").await, 1);
        assert_eq!(matches(&mut db, "user@example").await, 1);
        assert_eq!(matches(&mut db, "email").await, 0);

        // The table as first written: the address columns as JSON.
        for stmt in [
            "DROP TRIGGER email_text_update",
            "DELETE FROM email_text",
            "INSERT INTO email_text(rowid, from_addr, to_addr, cc, subject, preview) \
             SELECT rowid, from_addr, to_addr, cc, subject, preview FROM emails",
        ] {
            sqlx::query(stmt).execute(&mut *db).await.unwrap();
        }
        assert_eq!(matches(&mut db, "email").await, 1);
        migrate(&mut db).await.unwrap();
        assert_eq!(matches(&mut db, "email").await, 0);
        assert_eq!(matches(&mut db, "novakova").await, 1);

        // Only a change of an indexed column writes the row again.
        sqlx::query("UPDATE email_text SET subject = 'stale' WHERE rowid = 1")
            .execute(&mut *db)
            .await
            .unwrap();
        sqlx::query("UPDATE emails SET seen = 1, preview = preview WHERE id = 'e1'")
            .execute(&mut *db)
            .await
            .unwrap();
        assert_eq!(matches(&mut db, "stale").await, 1);
        sqlx::query("UPDATE emails SET subject = 'Faktura' WHERE id = 'e1'")
            .execute(&mut *db)
            .await
            .unwrap();
        assert_eq!(matches(&mut db, "stale").await, 0);
        assert_eq!(matches(&mut db, "faktura").await, 1);
    }
}

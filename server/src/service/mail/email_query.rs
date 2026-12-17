use std::collections::HashSet;

use chrono::{DateTime, FixedOffset, Utc};
use futures_util::future::BoxFuture;
use futures_util::stream::{self, StreamExt};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sqlx::sqlite::{SqliteArguments, SqliteRow};
use sqlx::{AssertSqlSafe, Row, Sqlite};

use super::common::{de_null, resolve_id};
use super::mailbox_get::{Comparator, page_ids};
use super::{Account, Error, Service};
use crate::pkg::jmapserver::{Call, MethodError};
use crate::service::mailindex::TYPE_EMAIL;
use crate::service::upstream::{ErrorKind, SearchQuery, search_filter_of};

/// Why a filter could not be read.
#[derive(Debug, Clone)]
pub(super) enum FilterError {
    /// A property no FilterCondition has.
    Unsupported(String),
    /// A value of the wrong type.
    Invalid(String),
}

impl FilterError {
    pub(super) fn description(&self) -> String {
        match self {
            FilterError::Unsupported(s) | FilterError::Invalid(s) => s.clone(),
        }
    }
}

/// A FilterOperator or a FilterCondition (RFC 8621 §4.4.1).
#[derive(Debug, Default)]
pub(super) struct EmailFilter {
    pub(super) operator: String,
    pub(super) conditions: Vec<EmailFilter>,

    in_mailbox: Option<String>,
    in_mailbox_other_than: Option<Vec<String>>,
    before: Option<DateTime<FixedOffset>>,
    after: Option<DateTime<FixedOffset>>,
    min_size: Option<i64>,
    max_size: Option<i64>,
    all_in_thread_have_keyword: Option<String>,
    some_in_thread_have_keyword: Option<String>,
    none_in_thread_have_keyword: Option<String>,
    has_keyword: Option<String>,
    not_keyword: Option<String>,
    has_attachment: Option<bool>,
    pub(super) text: Option<String>,
    from: Option<String>,
    to: Option<String>,
    cc: Option<String>,
    bcc: Option<String>,
    pub(super) subject: Option<String>,
    pub(super) body: Option<String>,
    header: Vec<String>,
}

const FILTER_KEYS: &[&str] = &[
    "operator",
    "conditions",
    "inMailbox",
    "inMailboxOtherThan",
    "before",
    "after",
    "minSize",
    "maxSize",
    "allInThreadHaveKeyword",
    "someInThreadHaveKeyword",
    "noneInThreadHaveKeyword",
    "hasKeyword",
    "notKeyword",
    "hasAttachment",
    "text",
    "from",
    "to",
    "cc",
    "bcc",
    "subject",
    "body",
    "header",
];

fn invalid(key: &str) -> FilterError {
    FilterError::Invalid(format!("invalid value for filter property {key:?}"))
}

fn opt_string(o: &Map<String, Value>, key: &str) -> Result<Option<String>, FilterError> {
    match o.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(invalid(key)),
    }
}

fn opt_strings(o: &Map<String, Value>, key: &str) -> Result<Option<Vec<String>>, FilterError> {
    match o.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Array(a)) => a
            .iter()
            .map(|v| match v {
                Value::String(s) => Ok(s.clone()),
                Value::Null => Ok(String::new()),
                _ => Err(invalid(key)),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Some),
        Some(_) => Err(invalid(key)),
    }
}

fn opt_i64(o: &Map<String, Value>, key: &str) -> Result<Option<i64>, FilterError> {
    match o.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v.as_i64().map(Some).ok_or_else(|| invalid(key)),
    }
}

fn opt_bool(o: &Map<String, Value>, key: &str) -> Result<Option<bool>, FilterError> {
    match o.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(_) => Err(invalid(key)),
    }
}

fn opt_time(
    o: &Map<String, Value>,
    key: &str,
) -> Result<Option<DateTime<FixedOffset>>, FilterError> {
    match opt_string(o, key)? {
        None => Ok(None),
        Some(s) => DateTime::parse_from_rfc3339(&s)
            .map(Some)
            .map_err(|_| invalid(key)),
    }
}

impl EmailFilter {
    pub(super) fn from_value(v: &Value) -> Result<EmailFilter, FilterError> {
        let Value::Object(o) = v else {
            return Err(FilterError::Invalid(
                "a filter must be an object".to_string(),
            ));
        };
        for k in o.keys() {
            if !FILTER_KEYS.contains(&k.as_str()) {
                return Err(FilterError::Unsupported(format!(
                    "unsupported filter property {k:?}"
                )));
            }
        }
        let conditions = match o.get("conditions") {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::Array(a)) => a
                .iter()
                .map(EmailFilter::from_value)
                .collect::<Result<Vec<_>, _>>()?,
            Some(_) => return Err(invalid("conditions")),
        };
        Ok(EmailFilter {
            operator: opt_string(o, "operator")?.unwrap_or_default(),
            conditions,
            in_mailbox: opt_string(o, "inMailbox")?,
            in_mailbox_other_than: opt_strings(o, "inMailboxOtherThan")?,
            before: opt_time(o, "before")?,
            after: opt_time(o, "after")?,
            min_size: opt_i64(o, "minSize")?,
            max_size: opt_i64(o, "maxSize")?,
            all_in_thread_have_keyword: opt_string(o, "allInThreadHaveKeyword")?,
            some_in_thread_have_keyword: opt_string(o, "someInThreadHaveKeyword")?,
            none_in_thread_have_keyword: opt_string(o, "noneInThreadHaveKeyword")?,
            has_keyword: opt_string(o, "hasKeyword")?,
            not_keyword: opt_string(o, "notKeyword")?,
            has_attachment: opt_bool(o, "hasAttachment")?,
            text: opt_string(o, "text")?,
            from: opt_string(o, "from")?,
            to: opt_string(o, "to")?,
            cc: opt_string(o, "cc")?,
            bcc: opt_string(o, "bcc")?,
            subject: opt_string(o, "subject")?,
            body: opt_string(o, "body")?,
            header: opt_strings(o, "header")?.unwrap_or_default(),
        })
    }

    /// The part of a condition the index cannot answer.
    fn upstream_part(&self) -> Option<SearchQuery> {
        let q = SearchQuery {
            text: self.text.iter().cloned().collect(),
            body: self.body.iter().cloned().collect(),
            bcc: self.bcc.iter().cloned().collect(),
            header: if self.header.is_empty() {
                Vec::new()
            } else {
                vec![self.header.clone()]
            },
        };
        (self.text.is_some()
            || self.body.is_some()
            || self.bcc.is_some()
            || !self.header.is_empty())
        .then_some(q)
    }
}

/// A bound SQL parameter.
#[derive(Debug, Clone)]
enum Arg {
    Text(String),
    Int(i64),
    Bool(bool),
}

/// A WHERE / ORDER BY fragment with its parameters.
#[derive(Debug, Clone, Default)]
struct SqlExpr {
    sql: String,
    args: Vec<Arg>,
}

impl SqlExpr {
    fn plain(sql: &str) -> Self {
        SqlExpr {
            sql: sql.to_string(),
            args: Vec::new(),
        }
    }
}

type Query<'q> = sqlx::query::Query<'q, Sqlite, SqliteArguments>;

fn bind<'q>(mut q: Query<'q>, args: &[Arg]) -> Query<'q> {
    for a in args {
        q = match a {
            Arg::Text(s) => q.bind(s.clone()),
            Arg::Int(n) => q.bind(*n),
            Arg::Bool(b) => q.bind(*b),
        };
    }
    q
}

/// Formats a time as the index stores times, so text comparison works.
fn index_time(t: &DateTime<FixedOffset>) -> String {
    let t = t.with_timezone(&Utc);
    let mut s = t.format("%Y-%m-%d %H:%M:%S").to_string();
    let nanos = t.timestamp_subsec_nanos() % 1_000_000_000;
    if nanos != 0 {
        let frac = format!("{nanos:09}");
        s.push('.');
        s.push_str(frac.trim_end_matches('0'));
    }
    s.push_str("+00:00");
    s
}

/// The deepest filter nesting accepted.
const MAX_FILTER_DEPTH: usize = 10;

/// Turns a filter into SQL over the emails table, running the server
/// searches it needs first.
struct QueryBuilder<'a> {
    s: &'a Service,
    a: &'a Account,
    call: &'a Call,
}

impl<'a> QueryBuilder<'a> {
    fn build(&'a self, f: &'a EmailFilter, depth: usize) -> BoxFuture<'a, Result<SqlExpr, Error>> {
        Box::pin(async move {
            if depth > MAX_FILTER_DEPTH {
                return Err(MethodError::unsupported_filter().into());
            }
            if !f.operator.is_empty() {
                let mut parts = Vec::new();
                let mut args = Vec::new();
                for c in &f.conditions {
                    let e = self.build(c, depth + 1).await?;
                    parts.push(format!("({})", e.sql));
                    args.extend(e.args);
                }
                return match f.operator.as_str() {
                    "AND" if parts.is_empty() => Ok(SqlExpr::plain("1")),
                    "AND" => Ok(SqlExpr {
                        sql: parts.join(" AND "),
                        args,
                    }),
                    "OR" if parts.is_empty() => Ok(SqlExpr::plain("0")),
                    "OR" => Ok(SqlExpr {
                        sql: parts.join(" OR "),
                        args,
                    }),
                    "NOT" if parts.is_empty() => Ok(SqlExpr::plain("1")),
                    "NOT" => Ok(SqlExpr {
                        sql: format!("NOT ({})", parts.join(" OR ")),
                        args,
                    }),
                    _ => Err(MethodError::unsupported_filter().into()),
                };
            }
            let mut conds: Vec<String> = Vec::new();
            let mut args: Vec<Arg> = Vec::new();
            let mut add = |sql: String, a: Vec<Arg>| {
                conds.push(sql);
                args.extend(a);
            };
            if let Some(mb) = &f.in_mailbox {
                let (id, _) = resolve_id(self.call, mb);
                add(
                    "EXISTS (SELECT 1 FROM memberships m WHERE m.email_id = emails.id AND m.mailbox_id = ?)"
                        .to_string(),
                    vec![Arg::Text(id)],
                );
            }
            if let Some(list) = &f.in_mailbox_other_than {
                let ids: Vec<String> = list.iter().map(|x| resolve_id(self.call, x).0).collect();
                add(
                    "EXISTS (SELECT 1 FROM memberships m WHERE m.email_id = emails.id AND m.mailbox_id NOT IN (SELECT value FROM json_each(?)))"
                        .to_string(),
                    vec![Arg::Text(json_list(&ids))],
                );
            }
            if let Some(t) = &f.before {
                add(
                    "emails.received_at < ?".to_string(),
                    vec![Arg::Text(index_time(t))],
                );
            }
            if let Some(t) = &f.after {
                add(
                    "emails.received_at >= ?".to_string(),
                    vec![Arg::Text(index_time(t))],
                );
            }
            if let Some(n) = f.min_size {
                add("emails.size >= ?".to_string(), vec![Arg::Int(n)]);
            }
            if let Some(n) = f.max_size {
                add("emails.size < ?".to_string(), vec![Arg::Int(n)]);
            }
            if let Some(k) = &f.has_keyword {
                let e = keyword_expr("emails", k);
                add(e.sql, e.args);
            }
            if let Some(k) = &f.not_keyword {
                let e = keyword_expr("emails", k);
                add(format!("NOT {}", e.sql), e.args);
            }
            if let Some(k) = &f.all_in_thread_have_keyword {
                let e = keyword_expr("t", k);
                add(
                    format!(
                        "NOT EXISTS (SELECT 1 FROM emails t WHERE t.thread_id = emails.thread_id AND t.orphaned_from = '' AND NOT {})",
                        e.sql
                    ),
                    e.args,
                );
            }
            if let Some(k) = &f.some_in_thread_have_keyword {
                let e = keyword_expr("t", k);
                add(
                    format!(
                        "EXISTS (SELECT 1 FROM emails t WHERE t.thread_id = emails.thread_id AND t.orphaned_from = '' AND {})",
                        e.sql
                    ),
                    e.args,
                );
            }
            if let Some(k) = &f.none_in_thread_have_keyword {
                let e = keyword_expr("t", k);
                add(
                    format!(
                        "NOT EXISTS (SELECT 1 FROM emails t WHERE t.thread_id = emails.thread_id AND t.orphaned_from = '' AND {})",
                        e.sql
                    ),
                    e.args,
                );
            }
            if let Some(b) = f.has_attachment {
                add("emails.has_attachment = ?".to_string(), vec![Arg::Bool(b)]);
            }
            for (col, v) in [
                ("from_addr", &f.from),
                ("to_addr", &f.to),
                ("cc", &f.cc),
                ("subject", &f.subject),
            ] {
                if let Some(v) = v {
                    if indexable(v) {
                        let e = index_contains(&[col], v);
                        add(e.sql, e.args);
                    } else {
                        // Too short for trigrams: a scan, exact about accents
                        // (folding them in SQL takes seconds on a large index).
                        add(
                            format!("lower(emails.{col}) LIKE ? ESCAPE '\\'"),
                            vec![Arg::Text(like_pattern(v))],
                        );
                    }
                }
            }
            if let Some(q) = f.upstream_part() {
                let mailboxes = match &f.in_mailbox {
                    Some(mb) => vec![resolve_id(self.call, mb).0],
                    None => Vec::new(),
                };
                // A text-only condition also matches the index's addresses,
                // subject and preview without regard to accents: servers
                // match accents exactly ("novak" misses "Nováková"), and
                // Exchange cannot search accented text at all.
                let index_text = f.text.as_ref().filter(|t| {
                    indexable(t) && f.body.is_none() && f.bcc.is_none() && f.header.is_empty()
                });
                let ids = match self.s.search(self.a, mailboxes, &q).await {
                    Ok(ids) => ids,
                    Err(Error::Method(me))
                        if index_text.is_some() && me.type_ == "unsupportedFilter" =>
                    {
                        Vec::new()
                    }
                    Err(e) => return Err(e),
                };
                match index_text {
                    Some(t) => {
                        let e = index_contains(&INDEX_TEXT_COLUMNS, t);
                        let mut a = vec![Arg::Text(json_list(&ids))];
                        a.extend(e.args);
                        add(
                            format!(
                                "(emails.id IN (SELECT value FROM json_each(?)) OR {})",
                                e.sql
                            ),
                            a,
                        );
                    }
                    None => add(
                        "emails.id IN (SELECT value FROM json_each(?))".to_string(),
                        vec![Arg::Text(json_list(&ids))],
                    ),
                }
            }
            if conds.is_empty() {
                return Ok(SqlExpr::plain("1"));
            }
            Ok(SqlExpr {
                sql: conds.join(" AND "),
                args,
            })
        })
    }
}

/// Tests a keyword on the emails row aliased tbl.
fn keyword_expr(tbl: &str, kw: &str) -> SqlExpr {
    let kw = kw.to_lowercase();
    match kw.as_str() {
        "$seen" | "$flagged" | "$draft" | "$answered" => {
            SqlExpr::plain(&format!("{tbl}.{} = 1", &kw[1..]))
        }
        _ => SqlExpr {
            sql: format!("EXISTS (SELECT 1 FROM json_each({tbl}.keywords) WHERE key = ?)"),
            args: vec![Arg::Text(kw)],
        },
    }
}

/// The index columns a `text` condition also matches (accent-insensitive).
const INDEX_TEXT_COLUMNS: [&str; 5] = ["from_addr", "to_addr", "cc", "subject", "preview"];

/// Shortest value the trigram index can match.
const MIN_INDEX_CHARS: usize = 3;

/// Whether the trigram index `email_text` can match `v`.
fn indexable(v: &str) -> bool {
    v.chars().count() >= MIN_INDEX_CHARS
}

/// The `emails` rows whose columns `cols` contain `v`, ignoring case and
/// accents; `v` must be [`indexable`]. Matched in the trigram index
/// `email_text` (see mailindex::schema), which holds the names and addresses
/// of the address columns, not their JSON.
fn index_contains(cols: &[&str], v: &str) -> SqlExpr {
    let phrase = format!("\"{}\"", v.replace('"', "\"\""));
    SqlExpr {
        sql: "emails.rowid IN (SELECT rowid FROM email_text WHERE email_text MATCH ?)".to_string(),
        args: vec![Arg::Text(format!("{{{}}} : {phrase}", cols.join(" ")))],
    }
}

fn like_pattern(s: &str) -> String {
    let escaped = s
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_");
    format!("%{}%", escaped.to_lowercase())
}

fn json_list(ids: &[String]) -> String {
    serde_json::to_string(ids).unwrap_or_else(|_| "[]".to_string())
}

/// How many folders are searched on the server at once.
const MAX_SEARCH_PARALLEL: usize = 4;

fn cannot_search() -> MethodError {
    let mut e = MethodError::unsupported_filter();
    e.description = "The mail server cannot run this search.".to_string();
    e
}

impl Service {
    /// Runs a server-side search in mailboxes (all selectable ones when empty).
    async fn search(
        &self,
        a: &Account,
        mut mailboxes: Vec<String>,
        q: &SearchQuery,
    ) -> Result<Vec<String>, Error> {
        a.online()?;
        if let Some(ts) = a.up.as_text_searcher() {
            // One server search for the whole account (Gmail X-GM-RAW); the
            // mailbox condition is applied from the index.
            return match ts.search_text(&search_filter_of(q)).await {
                Ok(ids) => Ok(ids),
                Err(e) if e.kind == ErrorKind::Rejected => Err(cannot_search().into()),
                Err(e) => Err(e.into()),
            };
        }
        if mailboxes.is_empty() {
            mailboxes =
                sqlx::query_scalar("SELECT id FROM mailboxes WHERE no_select = 0 AND hidden = 0")
                    .fetch_all(a.idx.db())
                    .await?;
        }
        let results: Vec<_> = stream::iter(mailboxes)
            .map(|id| async move {
                let r = a.up.search(&id, q).await;
                (id, r)
            })
            .buffer_unordered(MAX_SEARCH_PARALLEL)
            .collect()
            .await;
        let mut out = Vec::new();
        let mut outage = None;
        let mut refused = false;
        let mut answered = 0;
        for (id, r) in results {
            match r {
                Ok(ids) => {
                    answered += 1;
                    out.extend(ids);
                }
                // The folder went away since the last sync.
                Err(e) if e.is_not_found() => answered += 1,
                Err(e) if e.kind == ErrorKind::Rejected => {
                    refused = true;
                    tracing::warn!(account = %a.id, mailbox = %id, err = %e, "folder refused search");
                }
                Err(e) => {
                    if outage.is_none() {
                        outage = Some(e);
                    }
                }
            }
        }
        if let Some(e) = outage {
            return Err(e.into());
        }
        // One folder refusing (a stale or odd folder) does not fail the
        // search; every folder refusing means the server cannot run it.
        if refused && answered == 0 {
            return Err(cannot_search().into());
        }
        Ok(out)
    }

    pub(super) async fn email_query(&self, call: Call) -> Result<Value, Error> {
        #[derive(Deserialize)]
        struct Args {
            #[serde(rename = "accountId", default, deserialize_with = "de_null")]
            account_id: String,
            #[serde(default)]
            filter: Option<Value>,
            #[serde(default, deserialize_with = "de_null")]
            sort: Vec<Comparator>,
            #[serde(default, deserialize_with = "de_null")]
            position: i64,
            #[serde(default)]
            anchor: Option<String>,
            #[serde(rename = "anchorOffset", default, deserialize_with = "de_null")]
            anchor_offset: i64,
            #[serde(default)]
            limit: Option<i64>,
            #[serde(rename = "calculateTotal", default, deserialize_with = "de_null")]
            calculate_total: bool,
            #[serde(rename = "collapseThreads", default, deserialize_with = "de_null")]
            collapse_threads: bool,
        }
        let args: Args = call.decode()?;
        let filter = match &args.filter {
            None | Some(Value::Null) => None,
            Some(v) => Some(EmailFilter::from_value(v).map_err(|e| match e {
                FilterError::Unsupported(d) => {
                    let mut me = MethodError::unsupported_filter();
                    me.description = d;
                    me
                }
                FilterError::Invalid(d) => MethodError::invalid_arguments(d),
            })?),
        };
        if args.limit.is_some_and(|l| l < 0) {
            return Err(MethodError::invalid_arguments("limit must not be negative").into());
        }
        let a = self.open(&call, &args.account_id)?;
        let state = a.state(TYPE_EMAIL);
        let where_ = match &filter {
            Some(f) => {
                let qb = QueryBuilder {
                    s: self,
                    a: &a,
                    call: &call,
                };
                qb.build(f, 0).await?
            }
            None => SqlExpr::plain("1"),
        };
        let default_sort = [Comparator {
            property: "receivedAt".to_string(),
            is_ascending: Some(false),
            ..Comparator::default()
        }];
        let sorts: &[Comparator] = if args.sort.is_empty() {
            &default_sort
        } else {
            &args.sort
        };
        let mut order = Vec::new();
        let mut order_args = Vec::new();
        for c in sorts {
            let e = sort_expr(c)?;
            order.push(e.sql);
            order_args.extend(e.args);
        }
        order.push("emails.id DESC".to_string()); // stable pages
        let base = format!(
            "FROM emails WHERE emails.orphaned_from = '' AND ({})",
            where_.sql
        );
        let order_by = format!(" ORDER BY {}", order.join(", "));
        let limit = args
            .limit
            .map_or(MAX_QUERY_LIMIT, |l| l.min(MAX_QUERY_LIMIT));
        let db = a.idx.db();

        // Fast path: the page straight from SQL.
        if !args.collapse_threads && args.anchor.is_none() && args.position >= 0 {
            let sql = format!("SELECT emails.id {base}{order_by} LIMIT ? OFFSET ?");
            let mut qargs = where_.args.clone();
            qargs.extend(order_args.iter().cloned());
            qargs.push(Arg::Int(limit));
            qargs.push(Arg::Int(args.position));
            let rows = bind(sqlx::query(AssertSqlSafe(sql)), &qargs)
                .fetch_all(db)
                .await?;
            let ids = rows
                .iter()
                .map(|r: &SqliteRow| r.try_get::<String, _>(0))
                .collect::<Result<Vec<_>, _>>()?;
            let mut out = Map::new();
            out.insert("accountId".to_string(), json!(a.id));
            out.insert("queryState".to_string(), json!(state));
            out.insert("canCalculateChanges".to_string(), json!(false));
            out.insert("position".to_string(), json!(args.position));
            out.insert("ids".to_string(), json!(ids));
            if args.calculate_total {
                let sql = format!("SELECT COUNT(*) {base}");
                let row = bind(sqlx::query(AssertSqlSafe(sql)), &where_.args)
                    .fetch_one(db)
                    .await?;
                let total: i64 = row.try_get(0)?;
                out.insert("total".to_string(), json!(total));
                if args.position > total {
                    out.insert("position".to_string(), json!(total));
                }
            }
            return Ok(Value::Object(out));
        }

        let sql = format!("SELECT emails.id AS id, emails.thread_id AS thread_id {base}{order_by}");
        let mut qargs = where_.args.clone();
        qargs.extend(order_args);
        let rows = bind(sqlx::query(AssertSqlSafe(sql)), &qargs)
            .fetch_all(db)
            .await?;
        let mut ids = Vec::with_capacity(rows.len());
        let mut seen = HashSet::new();
        for r in &rows {
            let id: String = r.try_get("id")?;
            let thread: String = r.try_get("thread_id")?;
            if args.collapse_threads && !seen.insert(thread) {
                continue;
            }
            ids.push(id);
        }
        page_ids(
            ids,
            args.position,
            args.anchor.as_deref(),
            args.anchor_offset,
            Some(limit),
            args.calculate_total,
            &a.id,
            &state,
            false,
        )
    }
}

/// The most ids of a query page when the client gives no (or a larger) limit.
const MAX_QUERY_LIMIT: i64 = 10000;

/// Maps a comparator to an ORDER BY term.
fn sort_expr(c: &Comparator) -> Result<SqlExpr, MethodError> {
    let dir = if c.ascending() { " ASC" } else { " DESC" };
    let first = |col: &str| {
        format!(
            "lower(COALESCE(NULLIF(json_extract(emails.{col}, '$[0].name'), ''), json_extract(emails.{col}, '$[0].email'), ''))"
        )
    };
    let sql = match c.property.as_str() {
        "receivedAt" => format!("emails.received_at{dir}"),
        "sentAt" => format!("COALESCE(emails.sent_at, emails.received_at){dir}"),
        "size" => format!("emails.size{dir}"),
        "subject" => format!("lower(emails.subject){dir}"),
        "from" => format!("{}{dir}", first("from_addr")),
        "to" => format!("{}{dir}", first("to_addr")),
        "hasKeyword" | "someInThreadHaveKeyword" | "allInThreadHaveKeyword" => {
            if c.keyword.is_empty() {
                return Err(MethodError::unsupported_sort());
            }
            let e = keyword_expr("emails", &c.keyword);
            let t = keyword_expr("t", &c.keyword);
            return Ok(match c.property.as_str() {
                "hasKeyword" => SqlExpr {
                    sql: format!("({}){dir}", e.sql),
                    args: e.args,
                },
                "someInThreadHaveKeyword" => SqlExpr {
                    sql: format!(
                        "EXISTS (SELECT 1 FROM emails t WHERE t.thread_id = emails.thread_id AND t.orphaned_from = '' AND {}){dir}",
                        t.sql
                    ),
                    args: t.args,
                },
                _ => SqlExpr {
                    sql: format!(
                        "NOT EXISTS (SELECT 1 FROM emails t WHERE t.thread_id = emails.thread_id AND t.orphaned_from = '' AND NOT {}){dir}",
                        t.sql
                    ),
                    args: t.args,
                },
            });
        }
        _ => return Err(MethodError::unsupported_sort()),
    };
    Ok(SqlExpr {
        sql,
        args: Vec::new(),
    })
}

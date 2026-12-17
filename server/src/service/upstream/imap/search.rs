use super::Upstream;
use super::write::rejected;
use crate::pkg::imapc::{self, Arg};
use crate::service::upstream::{Error, SearchQuery};

impl Upstream {
    /// Runs UID SEARCH in one folder and maps the UIDs to email ids. It does
    /// not take the op lock: a search never waits for a sync round.
    pub(super) async fn search_folder(
        &self,
        mailbox_id: &str,
        q: &SearchQuery,
    ) -> Result<Vec<String>, Error> {
        let m = self.mailbox(mailbox_id).await?;
        if m.no_select {
            return Ok(Vec::new());
        }
        let (criteria, utf8) = self.criteria_of(q);
        // The US-ASCII fallback for servers without CHARSET UTF-8 (Exchange):
        // `None` when the query has no usable ASCII part.
        let ascii = if utf8 {
            ascii_fallback(q).map(|aq| self.criteria_of(&aq).0)
        } else {
            None
        };
        let skip_utf8 = utf8 && self.server_caps().no_utf8_search;
        if skip_utf8 && ascii.is_none() {
            return Err(rejected("search", "the server searches US-ASCII text only"));
        }
        let uids = with_conn!(self, c, {
            if c.selected().is_none_or(|s| s.name != m.name) {
                let sel = imapc::SelectOptions {
                    read_only: true,
                    ..imapc::SelectOptions::default()
                };
                c.select(&m.name, sel).await?;
            }
            if skip_utf8 && let Some(a) = &ascii {
                return Ok(c.search_uids(a).await?);
            }
            match c.search_uids(&criteria).await {
                Err(imapc::Error::Status(se)) if utf8 && is_bad_charset(&se) => {
                    if !self.server_caps().no_utf8_search {
                        self.shared().caps.no_utf8_search = true;
                        tracing::warn!(account = %self.cfg.account_id, err = %se,
                            "server refuses SEARCH CHARSET UTF-8; searching the ASCII parts of the words");
                    }
                    match &ascii {
                        Some(a) => Ok(c.search_uids(a).await?),
                        None => Err(imapc::Error::Status(se).into()),
                    }
                }
                r => Ok(r?),
            }
        })?;
        let mut ids = Vec::new();
        for part in uids.chunks(900) {
            let sql = format!(
                "SELECT email_id FROM memberships WHERE mailbox_id = ? AND uid IN ({})",
                vec!["?"; part.len()].join(", ")
            );
            let mut query = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(sql)).bind(&m.id);
            for uid in part {
                query = query.bind(i64::from(*uid));
            }
            ids.extend(query.fetch_all(self.idx.db()).await?);
        }
        Ok(ids)
    }
}

impl Upstream {
    /// The UID SEARCH criteria of `q` (with CHARSET UTF-8 when a value needs it)
    /// and whether it holds non-ASCII text.
    fn criteria_of(&self, q: &SearchQuery) -> (Vec<Arg>, bool) {
        let (mut criteria, utf8) = match &self.opts.dialect.search_criteria {
            Some(f) => f(q),
            None => search_criteria(q),
        };
        if criteria.is_empty() {
            criteria = vec![Arg::atom("ALL")];
        }
        if utf8 {
            criteria.splice(0..0, [Arg::atom("CHARSET"), Arg::atom("UTF-8")]);
        }
        (criteria, utf8)
    }
}

/// `NO [BADCHARSET]` (RFC 3501 §7.1): the server does not search in that charset.
fn is_bad_charset(se: &imapc::StatusError) -> bool {
    se.code
        .split_ascii_whitespace()
        .next()
        .is_some_and(|c| c.eq_ignore_ascii_case("BADCHARSET"))
}

/// Shortest ASCII part of a word worth searching for: shorter ones match
/// almost every message.
const MIN_ASCII_PART: usize = 3;

/// `q` for a server that searches US-ASCII only (Exchange answers CHARSET
/// UTF-8 with BADCHARSET): every non-ASCII value becomes one key for each of
/// its words, a word with non-ASCII letters cut to the ASCII letters it starts
/// with ("Financování" → "Financov", "Kubečka" → "Kube"). Only the start of a
/// word is kept, never a part from its middle: a server may match substrings
/// or the starts of words, and the start is found either way. The result
/// holds every message the original query matches, plus more. `None` when a
/// value has no word starting with [`MIN_ASCII_PART`] ASCII characters (or a
/// header name is not ASCII): such a query cannot be run on the server.
fn ascii_fallback(q: &SearchQuery) -> Option<SearchQuery> {
    fn parts(v: &str) -> Option<Vec<String>> {
        if v.is_ascii() {
            return Some(vec![v.to_owned()]);
        }
        let out: Vec<String> = v
            .split_whitespace()
            .filter_map(|word| {
                if word.is_ascii() {
                    return Some(word.to_owned());
                }
                let start = &word[..word.find(|ch: char| !ch.is_ascii())?];
                (start.len() >= MIN_ASCII_PART).then(|| start.to_owned())
            })
            .collect();
        (!out.is_empty()).then_some(out)
    }
    fn list(values: &[String]) -> Option<Vec<String>> {
        let mut out = Vec::new();
        for v in values {
            out.extend(parts(v)?);
        }
        Some(out)
    }
    let mut header = Vec::new();
    for h in &q.header {
        match h.as_slice() {
            [name] if name.is_ascii() => header.push(h.clone()),
            [name, value] if name.is_ascii() => {
                for p in parts(value)? {
                    header.push(vec![name.clone(), p]);
                }
            }
            _ => return None,
        }
    }
    Some(SearchQuery {
        text: list(&q.text)?,
        body: list(&q.body)?,
        bcc: list(&q.bcc)?,
        header,
    })
}

/// The standard IMAP form of `q`: every key ANDed.
pub(super) fn search_criteria(q: &SearchQuery) -> (Vec<Arg>, bool) {
    let mut out = Vec::new();
    let mut utf8 = false;
    let mut add = |key: &str, v: &str| {
        out.push(Arg::atom(key));
        out.push(Arg::from(v));
        utf8 = utf8 || !v.is_ascii();
    };
    for v in &q.text {
        add("TEXT", v);
    }
    for v in &q.body {
        add("BODY", v);
    }
    for v in &q.bcc {
        add("BCC", v);
    }
    for h in &q.header {
        let Some(name) = h.first() else { continue };
        let value = h.get(1).map_or("", String::as_str);
        out.push(Arg::atom("HEADER"));
        out.push(Arg::from(name.as_str()));
        out.push(Arg::from(value));
        utf8 = utf8 || !name.is_ascii() || !value.is_ascii();
    }
    (out, utf8)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn q(text: &[&str]) -> SearchQuery {
        SearchQuery {
            text: text.iter().map(|s| (*s).to_owned()).collect(),
            ..SearchQuery::default()
        }
    }

    #[test]
    fn ascii_fallback_keeps_the_ascii_runs() {
        let got = ascii_fallback(&q(&["Financování AMENIT", "faktura"])).unwrap();
        assert_eq!(got.text, vec!["Financov", "AMENIT", "faktura"]);
        assert_eq!(
            ascii_fallback(&q(&["pan Kubečka"])).unwrap().text,
            vec!["pan", "Kube"]
        );
        // Only the start of a word: "ka" and "loha" are from the middle.
        assert_eq!(
            ascii_fallback(&q(&["Kubečková příloha"])).unwrap().text,
            vec!["Kube"]
        );
    }

    #[test]
    fn ascii_fallback_gives_up_without_a_usable_run() {
        assert_eq!(ascii_fallback(&q(&["čí"])), None);
        assert_eq!(ascii_fallback(&q(&["žluťoučký"])), None);
        assert_eq!(ascii_fallback(&q(&["příloha"])), None);
        assert_eq!(ascii_fallback(&q(&["faktura", "čí"])), None);
        let header = SearchQuery {
            header: vec![vec!["Předmět".to_owned(), "x".to_owned()]],
            ..SearchQuery::default()
        };
        assert_eq!(ascii_fallback(&header), None);
    }

    #[test]
    fn ascii_fallback_splits_header_values() {
        let got = ascii_fallback(&SearchQuery {
            header: vec![
                vec!["Subject".to_owned(), "Financování AMENIT".to_owned()],
                vec!["X-Flag".to_owned()],
            ],
            ..SearchQuery::default()
        })
        .unwrap();
        assert_eq!(
            got.header,
            vec![
                vec!["Subject".to_owned(), "Financov".to_owned()],
                vec!["Subject".to_owned(), "AMENIT".to_owned()],
                vec!["X-Flag".to_owned()],
            ]
        );
        assert!(!search_criteria(&got).1, "the fallback needs no CHARSET");
    }

    #[test]
    fn bad_charset_code() {
        let se = |code: &str| imapc::StatusError {
            status: "NO".to_owned(),
            code: code.to_owned(),
            ..imapc::StatusError::default()
        };
        assert!(is_bad_charset(&se("BADCHARSET")));
        assert!(is_bad_charset(&se("BADCHARSET (US-ASCII)")));
        assert!(!is_bad_charset(&se("TRYCREATE")));
    }
}

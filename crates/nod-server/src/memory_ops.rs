//! Reflection op application (port of `src/server/memory-ops.ts`)
//! and the lint repair pass (`src/server/memory-lint.ts`).

use serde_json::Value;

use crate::memory_tree::{
    Entry, Fact, Tree, archive_entry, area_entries, fits, fold_quote, locate, parse_fact_public,
    parse_line, parse_lines, same, slug_for, valid_area, valid_iso_date,
};

#[derive(Debug, Clone, PartialEq)]
pub enum Rejection {
    Invalid,
    Source,
    Quote,
    Secret,
    Full,
}

impl Rejection {
    pub fn as_str(&self) -> &'static str {
        match self {
            Rejection::Invalid => "invalid",
            Rejection::Source => "source",
            Rejection::Quote => "quote",
            Rejection::Secret => "secret",
            Rejection::Full => "full",
        }
    }
}

#[derive(Debug, Clone)]
pub struct AppliedOp {
    pub operation: &'static str,
    pub path: String,
    pub text: String,
}

struct AddOp {
    area: String,
    slug: String,
    text: String,
    abstract_text: Option<String>,
    expires: Option<String>,
    ordinals: Vec<i64>,
    quote: Option<String>,
    sensitive: bool,
    fact: Option<Fact>,
    replaces: Vec<String>,
}

struct ArchiveOp {
    path: String,
    reason: String,
    ordinals: Vec<i64>,
    quote: Option<String>,
}

enum ReflectOp {
    Add(Box<AddOp>),
    Archive(ArchiveOp),
}

fn ordinals(value: &Value) -> Option<Vec<i64>> {
    let items = value.as_array()?;
    if items.is_empty() {
        return None;
    }
    let mut out = Vec::new();
    for item in items {
        let n = item.as_f64()?;
        if n.fract() != 0.0 {
            return None;
        }
        out.push(n as i64);
    }
    Some(out)
}

fn support(value: Option<&Value>) -> Option<String> {
    // lines().optional().catch(undefined)
    let text = value?.as_str()?;
    parse_lines(text, crate::memory_tree::NOTE_CHARS)
}

/// Optional text field with .catch(undefined).
fn catch_line(value: Option<&Value>, max: usize) -> Option<String> {
    let text = value?.as_str()?;
    parse_line(text, max)
}

fn catch_date(value: Option<&Value>) -> Option<String> {
    let text = value?.as_str()?;
    valid_iso_date(text).then(|| text.to_string())
}

fn parse_op(value: &Value) -> Option<ReflectOp> {
    let object = value.as_object()?;
    let op = object.get("op")?.as_str()?;
    let m = ordinals(object.get("m")?)?;
    match op {
        "add" => {
            let area = object.get("area")?.as_str()?;
            if !valid_area(area) {
                return None;
            }
            let slug = object.get("slug")?.as_str()?.to_string();
            let text = parse_lines(
                object.get("text")?.as_str()?,
                crate::memory_tree::NOTE_CHARS,
            )?;
            let replaces = match object.get("replaces") {
                None => Vec::new(),
                Some(v) => {
                    let items = v.as_array()?;
                    if items.len() > 8 {
                        return None;
                    }
                    items
                        .iter()
                        .map(|item| item.as_str().map(str::to_string))
                        .collect::<Option<Vec<_>>>()?
                }
            };
            Some(ReflectOp::Add(Box::new(AddOp {
                area: area.to_string(),
                slug,
                text,
                abstract_text: catch_line(object.get("abstract"), 120),
                expires: catch_date(object.get("expires")),
                ordinals: m,
                quote: support(object.get("quote")),
                sensitive: object.get("sensitive")?.as_bool()?,
                fact: object.get("fact").and_then(parse_fact_public),
                replaces,
            })))
        }
        "archive" => {
            let path = object.get("path")?.as_str()?.to_string();
            let reason = object.get("reason")?.as_str()?;
            if !matches!(reason, "obsolete" | "contradicted") {
                return None;
            }
            Some(ReflectOp::Archive(ArchiveOp {
                path,
                reason: reason.to_string(),
                ordinals: m,
                quote: support(object.get("quote")),
            }))
        }
        _ => None,
    }
}

fn union_ids(lists: &[Vec<String>]) -> Vec<String> {
    let mut seen: Vec<String> = Vec::new();
    for list in lists {
        for item in list {
            if !seen.contains(item) {
                seen.push(item.clone());
            }
        }
    }
    if seen.len() > 5 {
        seen.drain(..seen.len() - 5);
    }
    seen
}

/// Apply reflection ops (memory-ops.ts applyOps). `messages` are the
/// numbered owner messages (1-based citation ordinals).
pub fn apply_ops(
    tree: &mut Tree,
    raw_ops: &[Value],
    messages: &[(String, String)],
    now: &str,
    origin: &str,
) -> (Vec<AppliedOp>, Vec<Rejection>) {
    let mut applied: Vec<AppliedOp> = Vec::new();
    let mut rejected: Vec<Rejection> = Vec::new();
    let mut ops: Vec<ReflectOp> = Vec::new();
    for raw in raw_ops {
        match parse_op(raw) {
            Some(op) => ops.push(op),
            None => rejected.push(Rejection::Invalid),
        }
    }
    let inferred = origin == "inferred";
    let mut archives: Vec<&ReflectOp> = ops
        .iter()
        .filter(|op| matches!(op, ReflectOp::Archive(_)))
        .collect();
    let adds: Vec<&ReflectOp> = ops
        .iter()
        .filter(|op| matches!(op, ReflectOp::Add(_)))
        .collect();
    archives.extend(adds.iter());
    for op in archives {
        let (ordinals_ref, quote_raw): (&Vec<i64>, Option<&String>) = match op {
            ReflectOp::Add(add) => (&add.ordinals, add.quote.as_ref()),
            ReflectOp::Archive(archive) => (&archive.ordinals, archive.quote.as_ref()),
        };
        let cited: Vec<&(String, String)> = ordinals_ref
            .iter()
            .filter_map(|n| {
                if *n >= 1 {
                    messages.get((*n - 1) as usize)
                } else {
                    None
                }
            })
            .collect();
        let quote = quote_raw.filter(|q| !fold_quote(q).trim().is_empty());
        let quoted: Vec<&(String, String)> = match quote {
            Some(quote) => cited
                .iter()
                .filter(|(_, text)| fold_quote(text).contains(&fold_quote(quote)))
                .copied()
                .collect(),
            None => Vec::new(),
        };
        if cited.is_empty() {
            rejected.push(Rejection::Source);
            continue;
        }
        if inferred && quoted.is_empty() {
            rejected.push(Rejection::Quote);
            continue;
        }
        if crate::memory_tree::is_unsafe(&[quote.map(String::as_str)]) {
            rejected.push(Rejection::Secret);
            continue;
        }
        let source_pool: Vec<&(String, String)> = if quoted.is_empty() {
            cited.clone()
        } else {
            quoted.clone()
        };
        let sources = union_ids(&[source_pool.iter().map(|(id, _)| id.clone()).collect()]);
        let kept_quote = quoted
            .first()
            .filter(|_| quote.is_some_and(|q| q.encode_utf16().count() <= 400))
            .map(|_| quote.expect("checked").clone());
        match op {
            ReflectOp::Archive(archive) => {
                let Some(entry) = locate(tree, &archive.path).cloned() else {
                    continue;
                };
                if inferred && entry.origin != "inferred" {
                    continue;
                }
                archive_entry(tree, &entry, &archive.reason, now, None);
                applied.push(AppliedOp {
                    operation: "archive",
                    path: archive.path.clone(),
                    text: entry.text.clone(),
                });
            }
            ReflectOp::Add(add) => {
                let mut secret_texts: Vec<Option<&str>> =
                    vec![Some(add.text.as_str()), add.abstract_text.as_deref()];
                if let Some(fact) = &add.fact {
                    secret_texts.extend(fact.entities.iter().map(|e| Some(e.as_str())));
                }
                if crate::memory_tree::is_unsafe(&secret_texts) {
                    rejected.push(Rejection::Secret);
                    continue;
                }
                if inferred && add.sensitive && !tree.sensitive {
                    continue;
                }
                let matched = area_entries(tree, &add.area)
                    .into_iter()
                    .find(|entry| same(&entry.text, &add.text))
                    .cloned();
                let previous_entries = tree.entries.clone();
                let previous_archive = tree.archive.clone();
                let previous_applied = applied.len();
                let entry: Entry = match matched {
                    Some(existing) => {
                        if inferred && existing.origin != "inferred" {
                            continue;
                        }
                        let mut entry = existing.clone();
                        entry.sources = union_ids(&[existing.sources.clone(), sources.clone()]);
                        entry.updated = now.to_string();
                        if kept_quote.is_some() {
                            entry.quote = kept_quote.clone();
                        }
                        if origin == "stated" {
                            entry.origin = "stated".to_string();
                            if let Some(expires) = &add.expires {
                                entry.expires = Some(expires.clone());
                            }
                        }
                        if add.fact.is_some() {
                            entry.fact = add.fact.clone();
                        }
                        if let Some(slot) = tree
                            .entries
                            .iter_mut()
                            .find(|item| item.path() == entry.path())
                        {
                            *slot = entry.clone();
                        }
                        entry
                    }
                    None => {
                        let entry = Entry {
                            area: add.area.clone(),
                            slug: slug_for(tree, &add.area, &add.slug),
                            text: add.text.clone(),
                            abstract_text: add.abstract_text.clone(),
                            origin: origin.to_string(),
                            updated: now.to_string(),
                            edited: None,
                            sources: sources.clone(),
                            expires: add.expires.clone(),
                            fact: add.fact.clone(),
                            quote: kept_quote.clone(),
                            bot: None,
                        };
                        tree.entries.push(entry.clone());
                        entry
                    }
                };
                // replaces: archive superseded entries (add only).
                for previous_path in &add.replaces {
                    let Some(previous_entry) = locate(tree, previous_path).cloned() else {
                        continue;
                    };
                    if *previous_path == entry.path()
                        || (inferred && previous_entry.origin != "inferred")
                    {
                        continue;
                    }
                    archive_entry(
                        tree,
                        &previous_entry,
                        "superseded",
                        now,
                        Some(&entry.path()),
                    );
                    applied.push(AppliedOp {
                        operation: "archive",
                        path: previous_path.clone(),
                        text: previous_entry.text.clone(),
                    });
                }
                if !fits(tree, false) {
                    tree.entries = previous_entries;
                    tree.archive = previous_archive;
                    applied.truncate(previous_applied);
                    rejected.push(Rejection::Full);
                    continue;
                }
                applied.push(AppliedOp {
                    operation: "save",
                    path: entry.path(),
                    text: entry.text.clone(),
                });
            }
        }
    }
    (applied, rejected)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory_tree::Entry;
    use serde_json::json;

    fn msg(id: &str, text: &str) -> (String, String) {
        (id.to_string(), text.to_string())
    }

    const NOW: &str = "2026-11-03T09:00:00.000Z";
    const ID1: &str = "11111111-1111-1111-1111-111111111111";

    #[test]
    fn inferred_add_requires_quote_in_cited_message() {
        let mut tree = Tree::empty();
        let messages = vec![msg(ID1, "I moved to Lisbon last year")];
        let ops = vec![json!({
            "op": "add", "sensitive": false, "area": "about", "slug": "moved",
            "text": "Moved to Lisbon", "m": [1], "quote": "moved to Lisbon"
        })];
        let (applied, rejected) = apply_ops(&mut tree, &ops, &messages, NOW, "inferred");
        assert_eq!(rejected.len(), 0, "{rejected:?}");
        assert_eq!(applied.len(), 1);
        assert_eq!(tree.entries.len(), 1);
        assert_eq!(tree.entries[0].sources, vec![ID1.to_string()]);
        assert_eq!(tree.entries[0].quote.as_deref(), Some("moved to Lisbon"));

        // Quote not in the cited message -> rejected quote.
        let mut tree = Tree::empty();
        let ops = vec![json!({
            "op": "add", "sensitive": false, "area": "about", "slug": "moved",
            "text": "Moved to Lisbon", "m": [1], "quote": "lives in Porto"
        })];
        let (_, rejected) = apply_ops(&mut tree, &ops, &messages, NOW, "inferred");
        assert_eq!(rejected, vec![Rejection::Quote]);
        assert!(tree.entries.is_empty());

        // No citation -> source rejection.
        let ops = vec![json!({
            "op": "add", "sensitive": false, "area": "about", "slug": "moved",
            "text": "Moved to Lisbon", "m": [9], "quote": "moved to Lisbon"
        })];
        let (_, rejected) = apply_ops(&mut tree, &ops, &messages, NOW, "inferred");
        assert_eq!(rejected, vec![Rejection::Source]);
    }

    #[test]
    fn archives_run_before_adds_and_link_replaces() {
        let mut tree = Tree::empty();
        tree.entries.push(Entry {
            area: "about".into(),
            slug: "city".into(),
            text: "Lives in Porto".into(),
            abstract_text: None,
            origin: "inferred".into(),
            updated: NOW.into(),
            edited: None,
            sources: vec![ID1.into()],
            expires: None,
            fact: None,
            quote: None,
            bot: None,
        });
        let messages = vec![msg(ID1, "I moved to Lisbon last year")];
        let ops = vec![
            json!({
                "op": "add", "sensitive": false, "area": "about", "slug": "city",
                "text": "Moved to Lisbon", "m": [1], "quote": "moved to Lisbon",
                "replaces": ["about/city"]
            }),
            json!({
                "op": "archive", "path": "about/city", "reason": "contradicted",
                "m": [1], "quote": "moved to Lisbon"
            }),
        ];
        let (applied, rejected) = apply_ops(&mut tree, &ops, &messages, NOW, "inferred");
        assert_eq!(rejected.len(), 0, "{rejected:?}");
        // Archive op ran first (about/city gone), then add created a
        // fresh about/city; replaces found nothing left to archive.
        assert_eq!(tree.archive.len(), 1);
        assert_eq!(tree.archive[0].reason, "contradicted");
        assert_eq!(tree.entries.len(), 1);
        assert_eq!(tree.entries[0].text, "Moved to Lisbon");
        assert!(applied.iter().any(|a| a.operation == "archive"));
        assert!(applied.iter().any(|a| a.operation == "save"));
    }

    #[test]
    fn secret_text_rejected() {
        let mut tree = Tree::empty();
        let messages = vec![msg(ID1, "my card is 4111 1111 1111 1111")];
        let ops = vec![json!({
            "op": "add", "sensitive": false, "area": "about", "slug": "card",
            "text": "Card 4111 1111 1111 1111", "m": [1], "quote": "card is 4111"
        })];
        let (_, rejected) = apply_ops(&mut tree, &ops, &messages, NOW, "stated");
        assert_eq!(rejected, vec![Rejection::Secret]);
        assert!(tree.entries.is_empty());
    }
}

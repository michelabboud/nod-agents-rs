//! Lint repair pass (port of `src/server/memory-lint.ts`): expire
//! past-due notes, archive stale single-source inferences, and merge
//! same-text duplicates within an area.

use crate::memory_tree::{AREAS, Entry, Tree, archive_entry, same};

const STALE_MS: i64 = 60 * 86_400_000;

fn rank(entry: &Entry) -> i32 {
    if entry.origin == "stated" { 2 } else { 1 }
}

fn better(a: &Entry, b: &Entry) -> std::cmp::Ordering {
    rank(a)
        .cmp(&rank(b))
        .then_with(|| a.sources.len().cmp(&b.sources.len()))
        .then_with(|| a.updated.cmp(&b.updated))
}

pub fn repair(tree: &mut Tree, now: time::OffsetDateTime) -> usize {
    let iso = crate::memory::format_iso_ms(now);
    let today = &iso[..10];
    let mut changes = 0usize;
    let snapshot: Vec<Entry> = tree.entries.clone();
    for entry in &snapshot {
        let expired = entry.expires.as_deref().is_some_and(|e| e < today);
        let stale = entry.origin == "inferred"
            && entry.fact.as_ref().is_none_or(|f| f.kind == "plan")
            && entry.sources.len() < 2
            && time::OffsetDateTime::parse(
                &entry.updated,
                &time::format_description::well_known::Rfc3339,
            )
            .is_ok_and(|updated| (now - updated).whole_milliseconds() > STALE_MS as i128);
        if expired {
            archive_entry(tree, entry, "expired", &iso, None);
            changes += 1;
        } else if stale {
            archive_entry(tree, entry, "stale", &iso, None);
            changes += 1;
        }
    }
    for target in AREAS {
        let group_paths: Vec<String> = tree
            .entries
            .iter()
            .filter(|entry| entry.area == target)
            .map(|entry| entry.path())
            .collect();
        for (index, first_path) in group_paths.iter().enumerate() {
            for second_path in &group_paths[index + 1..] {
                let Some(first) = tree
                    .entries
                    .iter()
                    .find(|entry| &entry.path() == first_path)
                    .cloned()
                else {
                    break;
                };
                let Some(second) = tree
                    .entries
                    .iter()
                    .find(|entry| &entry.path() == second_path)
                    .cloned()
                else {
                    continue;
                };
                if !same(&first.text, &second.text) {
                    continue;
                }
                let (keep_path, drop_path) = if better(&first, &second) == std::cmp::Ordering::Less
                {
                    (second_path.clone(), first_path.clone())
                } else {
                    (first_path.clone(), second_path.clone())
                };
                let drop_entry = if keep_path == *first_path {
                    second.clone()
                } else {
                    first.clone()
                };
                if let Some(keep) = tree.entries.iter_mut().find(|e| e.path() == keep_path) {
                    let mut union: Vec<String> = keep.sources.clone();
                    for source in &drop_entry.sources {
                        if !union.contains(source) {
                            union.push(source.clone());
                        }
                    }
                    if union.len() > 5 {
                        union.drain(..union.len() - 5);
                    }
                    keep.sources = union;
                    if keep.quote.is_none() {
                        keep.quote = drop_entry.quote.clone();
                    }
                    keep.expires = match (&keep.expires, &drop_entry.expires) {
                        (Some(a), Some(b)) => Some(a.max(b).clone()),
                        _ => None,
                    };
                }
                archive_entry(tree, &drop_entry, "duplicate", &iso, Some(&keep_path));
                let _ = drop_path;
                changes += 1;
            }
        }
    }
    changes
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory_tree::Entry;

    fn entry(slug: &str, text: &str, origin: &str, updated: &str) -> Entry {
        Entry {
            area: "about".into(),
            slug: slug.into(),
            text: text.into(),
            abstract_text: None,
            origin: origin.into(),
            updated: updated.into(),
            edited: None,
            sources: vec!["11111111-1111-1111-1111-111111111111".into()],
            expires: None,
            fact: None,
            quote: None,
            bot: None,
        }
    }

    #[test]
    fn repair_expires_and_merges_duplicates() {
        let mut tree = Tree::empty();
        let mut expired = entry("old", "Old thing", "stated", "2026-01-01T00:00:00.000Z");
        expired.expires = Some("2026-05-01".into());
        tree.entries.push(expired);
        let mut first = entry(
            "likes-tea",
            "Likes tea",
            "stated",
            "2026-10-01T00:00:00.000Z",
        );
        first.sources = vec!["11111111-1111-1111-1111-111111111111".into()];
        let second = entry(
            "likes-tea-2",
            "Likes tea",
            "inferred",
            "2026-10-15T00:00:00.000Z",
        );
        tree.entries.push(first);
        tree.entries.push(second);
        let now = time::OffsetDateTime::parse(
            "2026-11-03T09:00:00.000Z",
            &time::format_description::well_known::Rfc3339,
        )
        .unwrap();
        let changes = repair(&mut tree, now);
        assert_eq!(changes, 2, "expiry + duplicate merge");
        assert_eq!(tree.entries.len(), 1);
        assert_eq!(tree.entries[0].slug, "likes-tea");
        assert_eq!(tree.archive.len(), 2);
        assert!(tree.archive.iter().any(|a| a.reason == "expired"));
        let merged = tree
            .archive
            .iter()
            .find(|a| a.reason == "duplicate")
            .unwrap_or_else(|| {
                panic!(
                    "archive reasons: {:?}",
                    tree.archive
                        .iter()
                        .map(|a| a.reason.clone())
                        .collect::<Vec<_>>()
                )
            });
        assert_eq!(merged.by.as_deref(), Some("about/likes-tea"));
    }
}

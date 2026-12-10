//! Port of the result/schema normalization in `remote.ts` and
//! `shared/json-schema.ts`: `withoutSchemaPatterns`, `compact`,
//! `failureText`, and `mcpFiles` (from `providers/app-files.ts`).
//!
//! `withoutSchemaPatterns` is a transform, not a strip: schemas that
//! depend on `pattern`/`patternProperties` lose those keywords (the
//! provider runtimes cannot honor them), `oneOf` branches that depend on
//! patterns degrade to `anyOf`, and `$ref`s that would point into a
//! stripped region are rewritten to local `__nod_ref_N` definitions.

use std::collections::{HashMap, HashSet};

use base64::{Engine, engine::general_purpose::STANDARD as B64};
use serde_json::{Map, Value};

use crate::composio_files::app_file;
use crate::discovered::fetch::FILE_BYTES;

const MAPS: [&str; 5] = [
    "properties",
    "$defs",
    "definitions",
    "dependentSchemas",
    "dependencies",
];
const SCHEMAS: [&str; 16] = [
    "additionalProperties",
    "unevaluatedProperties",
    "propertyNames",
    "items",
    "prefixItems",
    "additionalItems",
    "unevaluatedItems",
    "contains",
    "allOf",
    "anyOf",
    "oneOf",
    "not",
    "if",
    "then",
    "else",
    "contentSchema",
];

fn escape(segment: &str) -> String {
    segment.replace('~', "~0").replace('/', "~1")
}

fn child_path(parent: &str, segment: &str) -> String {
    format!("{parent}/{}", escape(segment))
}

/// A `$ref` target an import may rewrite: a document node or a boolean
/// schema.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Target {
    Path(String),
    Bool(bool),
}

struct RefRecord {
    from: String,
    key: String,
    reference: String,
}

struct Import {
    from: String,
    key: String,
    target: Target,
}

#[derive(Default)]
struct Parents {
    all: HashSet<String>,
    evaluated: HashSet<String>,
}

struct Analysis {
    affected: HashSet<String>,
    evaluation_loss: HashSet<String>,
    imports: Vec<Import>,
    resources: HashMap<String, String>,
}

struct Analyzer<'a> {
    root: &'a Value,
    parents: HashMap<String, Parents>,
    visited: HashSet<String>,
    detached: HashSet<String>,
    affected: HashSet<String>,
    resources: HashMap<String, String>,
    by_id: HashMap<String, String>,
    references: Vec<RefRecord>,
}

impl<'a> Analyzer<'a> {
    fn new(root: &'a Value) -> Self {
        Self {
            root,
            parents: HashMap::new(),
            visited: HashSet::new(),
            detached: HashSet::new(),
            affected: HashSet::new(),
            resources: HashMap::new(),
            by_id: HashMap::new(),
            references: Vec::new(),
        }
    }

    fn at(&self, path: &str) -> Option<&'a Value> {
        self.root.pointer(path)
    }

    #[allow(clippy::too_many_arguments)]
    fn visit(
        &mut self,
        path: &str,
        value: &Value,
        parent: Option<&str>,
        moved: bool,
        same_instance: bool,
        resource: Option<String>,
    ) {
        match value {
            Value::Array(items) => {
                for (index, item) in items.iter().enumerate() {
                    let child = child_path(path, &index.to_string());
                    self.visit(&child, item, parent, moved, same_instance, resource.clone());
                }
                return;
            }
            Value::Object(_) => {}
            _ => return,
        }
        let object = value.as_object().expect("object checked");
        let resource = match object.get("$id").and_then(Value::as_str) {
            Some(id) => {
                self.by_id
                    .entry(id.to_string())
                    .or_insert_with(|| path.to_string());
                path.to_string()
            }
            None => resource.unwrap_or_else(|| path.to_string()),
        };
        self.resources
            .entry(path.to_string())
            .or_insert_with(|| resource.clone());
        if moved {
            self.detached.insert(path.to_string());
        }
        if let Some(parent) = parent {
            let entry = self.parents.entry(path.to_string()).or_default();
            entry.all.insert(parent.to_string());
            if same_instance {
                entry.evaluated.insert(parent.to_string());
            }
        }
        if !self.visited.insert(path.to_string()) {
            return;
        }
        for (key, item) in object.iter() {
            if key == "pattern" || key == "patternProperties" {
                self.affected.insert(path.to_string());
            }
            if matches!(key.as_str(), "$ref" | "$dynamicRef" | "$recursiveRef")
                && let Some(reference) = item.as_str()
            {
                self.references.push(RefRecord {
                    from: path.to_string(),
                    key: key.clone(),
                    reference: reference.to_string(),
                });
            }
            let child = child_path(path, key);
            if (MAPS.contains(&key.as_str()) || key == "patternProperties")
                && (item.is_object() || item.is_array())
            {
                let child_parent = if matches!(key.as_str(), "$defs" | "definitions") {
                    None
                } else {
                    Some(path)
                };
                let child_moved = moved || key == "patternProperties";
                let child_same = matches!(key.as_str(), "dependentSchemas" | "dependencies");
                self.visit(
                    &child,
                    item,
                    child_parent,
                    child_moved,
                    child_same,
                    Some(resource.clone()),
                );
            } else if SCHEMAS.contains(&key.as_str()) {
                let child_moved = moved || matches!(key.as_str(), "oneOf" | "not" | "if");
                let child_same = matches!(
                    key.as_str(),
                    "allOf" | "anyOf" | "oneOf" | "if" | "then" | "else"
                );
                self.visit(
                    &child,
                    item,
                    Some(path),
                    child_moved,
                    child_same,
                    Some(resource.clone()),
                );
            }
        }
    }

    /// Resolve a reference to a document path. Supports fragment JSON
    /// pointers and `$id`-base resolution; plain-name anchors stay
    /// unresolved (the pattern cleanup still applies).
    fn resolve(&self, reference: &str) -> Option<String> {
        fn percent_decode(text: &str) -> Option<String> {
            let bytes = text.as_bytes();
            let mut out = Vec::with_capacity(bytes.len());
            let mut i = 0;
            while i < bytes.len() {
                if bytes[i] == b'%' && i + 2 < bytes.len() {
                    let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).ok()?;
                    out.push(u8::from_str_radix(hex, 16).ok()?);
                    i += 3;
                } else {
                    out.push(bytes[i]);
                    i += 1;
                }
            }
            Some(String::from_utf8_lossy(&out).into_owned())
        }
        let (base, fragment) = match reference.find('#') {
            Some(pos) => (&reference[..pos], Some(&reference[pos + 1..])),
            None => (reference, None),
        };
        let base_path: String = if base.is_empty() {
            String::new()
        } else {
            self.by_id.get(base)?.clone()
        };
        let fragment = match fragment {
            Some(fragment) => percent_decode(fragment)?,
            None => String::new(),
        };
        if fragment.is_empty() {
            return Some(base_path);
        }
        if !fragment.starts_with('/') {
            return None;
        }
        let target = format!("{base_path}{fragment}");
        self.at(&target).map(|_| target)
    }

    fn propagate(
        parents_map: &HashMap<String, Parents>,
        marked: &mut HashSet<String>,
        evaluated: bool,
    ) {
        let mut queue: Vec<String> = marked.iter().cloned().collect();
        while let Some(node) = queue.pop() {
            if let Some(parents) = parents_map.get(&node) {
                let links = if evaluated {
                    &parents.evaluated
                } else {
                    &parents.all
                };
                for parent in links {
                    if marked.insert(parent.clone()) {
                        queue.push(parent.clone());
                    }
                }
            }
        }
    }

    fn run(mut self) -> Analysis {
        self.visit("", self.root, None, false, false, None);
        let primary = self.visited.clone();
        let mut imports = Vec::new();
        let mut index = 0;
        while index < self.references.len() {
            let record = &self.references[index];
            let from = record.from.clone();
            let key = record.key.clone();
            let reference = record.reference.clone();
            index += 1;
            let Some(target_path) = self.resolve(&reference) else {
                continue;
            };
            let Some(target_value) = self.at(&target_path).cloned() else {
                continue;
            };
            let target = match &target_value {
                Value::Bool(flag) => Target::Bool(*flag),
                Value::Object(_) => Target::Path(target_path.clone()),
                _ => continue,
            };
            let moved = !primary.contains(&target_path) || self.detached.contains(&target_path);
            if matches!(target, Target::Path(_)) {
                let resource = self.resources.get(&from).cloned();
                self.visit(
                    &target_path,
                    &target_value,
                    Some(&from),
                    moved,
                    true,
                    resource,
                );
            }
            let import = match &target {
                Target::Bool(_) => {
                    !(reference.starts_with("#/$defs/")
                        && !reference["#/$defs/".len()..].contains('/'))
                }
                Target::Path(_) => moved,
            };
            if import {
                imports.push(Import { from, key, target });
            }
        }
        Self::propagate(&self.parents, &mut self.affected, false);
        let mut evaluation_loss: HashSet<String> = HashSet::new();
        for path in self.visited.clone() {
            let Some(object) = self.at(&path).and_then(Value::as_object) else {
                continue;
            };
            if object.contains_key("patternProperties") {
                evaluation_loss.insert(path.clone());
                continue;
            }
            if let Some(if_value) = object.get("if")
                && if_value.is_object()
            {
                let if_path = child_path(&path, "if");
                if self.affected.contains(&if_path) {
                    evaluation_loss.insert(path);
                }
            }
        }
        Self::propagate(&self.parents, &mut evaluation_loss, true);
        Analysis {
            affected: self.affected,
            evaluation_loss,
            imports,
            resources: self.resources,
        }
    }
}

struct CleanState {
    document: Value,
    affected: HashSet<String>,
    evaluation_loss: HashSet<String>,
    references: HashMap<String, HashMap<String, String>>,
    definitions: HashMap<String, Vec<(Target, String)>>,
    defining: HashSet<String>,
}

impl CleanState {
    fn depends(&self, path: &str, value: &Value) -> bool {
        match value {
            Value::Array(items) => items
                .iter()
                .enumerate()
                .any(|(i, item)| self.depends(&child_path(path, &i.to_string()), item)),
            Value::Object(_) => self.affected.contains(path),
            _ => false,
        }
    }

    fn clean(&mut self, path: &str, value: &Value, property_map: bool) -> Value {
        match value {
            Value::Array(items) => Value::Array(
                items
                    .iter()
                    .enumerate()
                    .map(|(i, item)| self.clean(&child_path(path, &i.to_string()), item, false))
                    .collect(),
            ),
            Value::Object(object) => {
                let mut result = Map::new();
                for (key, item) in object {
                    let child = child_path(path, key);
                    if !property_map && (key == "pattern" || key == "patternProperties") {
                        continue;
                    }
                    if !property_map
                        && matches!(key.as_str(), "not" | "if")
                        && self.depends(&child, item)
                    {
                        continue;
                    }
                    if !property_map && key == "maxContains" {
                        let contains_path = child_path(path, "contains");
                        let depends = object
                            .get("contains")
                            .is_some_and(|c| self.depends(&contains_path, c));
                        if depends {
                            continue;
                        }
                    }
                    if !property_map
                        && matches!(key.as_str(), "$ref" | "$dynamicRef" | "$recursiveRef")
                        && let Some(replacement) = self
                            .references
                            .get(path)
                            .and_then(|refs| refs.get(key.as_str()))
                    {
                        result.insert(key.clone(), Value::String(replacement.clone()));
                        continue;
                    }
                    if !property_map
                        && object.contains_key("patternProperties")
                        && matches!(
                            key.as_str(),
                            "additionalProperties" | "unevaluatedProperties"
                        )
                    {
                        result.insert(key.clone(), Value::Bool(true));
                        continue;
                    }
                    let cleaned = if property_map {
                        self.clean(&child, item, false)
                    } else if MAPS.contains(&key.as_str()) {
                        self.clean(&child, item, true)
                    } else if SCHEMAS.contains(&key.as_str()) {
                        self.clean(&child, item, false)
                    } else {
                        item.clone()
                    };
                    result.insert(key.clone(), cleaned);
                }
                if !property_map && self.evaluation_loss.contains(path) {
                    for key in ["unevaluatedProperties", "unevaluatedItems"] {
                        if result.contains_key(key) {
                            result.insert(key.to_string(), Value::Bool(true));
                        }
                    }
                }
                if !property_map
                    && result
                        .get("oneOf")
                        .and_then(Value::as_array)
                        .is_some_and(|items| !items.is_empty())
                {
                    let one_of_path = child_path(path, "oneOf");
                    let depends = object
                        .get("oneOf")
                        .is_some_and(|o| self.depends(&one_of_path, o));
                    if depends {
                        let one_of = result.remove("oneOf").expect("oneOf checked");
                        if result.contains_key("anyOf") {
                            let mut all_of = match result.remove("allOf") {
                                Some(Value::Array(items)) => items,
                                _ => Vec::new(),
                            };
                            let mut branch = Map::new();
                            branch.insert("anyOf".into(), one_of);
                            all_of.push(Value::Object(branch));
                            result.insert("allOf".into(), Value::Array(all_of));
                        } else {
                            result.insert("anyOf".into(), one_of);
                        }
                    }
                }
                if !property_map && !self.defining.contains(path) {
                    let definitions = self
                        .definitions
                        .get(path)
                        .filter(|defs| !defs.is_empty())
                        .cloned();
                    if let Some(definitions) = definitions {
                        self.defining.insert(path.to_string());
                        let mut merged = match result.get("$defs") {
                            Some(Value::Object(existing)) => existing.clone(),
                            _ => Map::new(),
                        };
                        for (target, name) in &definitions {
                            let cleaned = match target {
                                Target::Bool(flag) => Value::Bool(*flag),
                                Target::Path(target_path) => {
                                    // Targets live in the original document;
                                    // re-derive from the stored path via a
                                    // fresh lookup against the root copy kept
                                    // in the state.
                                    let source = self
                                        .document
                                        .pointer(target_path)
                                        .cloned()
                                        .unwrap_or(Value::Bool(true));
                                    self.clean(target_path, &source, false)
                                }
                            };
                            merged.insert(name.clone(), cleaned);
                        }
                        self.defining.remove(path);
                        result.insert("$defs".into(), Value::Object(merged));
                    }
                }
                Value::Object(result)
            }
            other => other.clone(),
        }
    }
}

/// Port of `withoutSchemaPatterns` (json-schema.ts:206-229).
pub fn without_schema_patterns(value: &Value) -> Value {
    let analysis = Analyzer::new(value).run();
    let mut state = CleanState {
        document: value.clone(),
        affected: analysis.affected.clone(),
        evaluation_loss: analysis.evaluation_loss.clone(),
        references: HashMap::new(),
        definitions: HashMap::new(),
        defining: HashSet::new(),
    };
    if analysis.affected.is_empty() {
        return state.clean("", value, false);
    }
    let mut next = 0usize;
    for import in &analysis.imports {
        let resource = analysis
            .resources
            .get(&import.from)
            .cloned()
            .unwrap_or_default();
        let existing_defs: HashSet<String> = value
            .pointer(&resource)
            .and_then(Value::as_object)
            .and_then(|obj| obj.get("$defs"))
            .and_then(Value::as_object)
            .map(|defs| defs.keys().cloned().collect())
            .unwrap_or_default();
        let local = state.definitions.entry(resource.clone()).or_default();
        let name = match local.iter().find(|(target, _)| *target == import.target) {
            Some((_, name)) => name.clone(),
            None => {
                let name = loop {
                    let candidate = format!("__nod_ref_{next}");
                    next += 1;
                    if !existing_defs.contains(&candidate) {
                        break candidate;
                    }
                };
                local.push((import.target.clone(), name.clone()));
                name
            }
        };
        state
            .references
            .entry(import.from.clone())
            .or_default()
            .insert(import.key.clone(), format!("#/$defs/{name}"));
    }
    state.clean("", value, false)
}

/// Truncate by UTF-16 code units, matching JS `String.slice` lengths.
fn truncate_utf16(text: &str, units: usize) -> String {
    if text.encode_utf16().count() <= units {
        return text.to_string();
    }
    let kept: Vec<u16> = text.encode_utf16().take(units).collect();
    String::from_utf16_lossy(&kept)
}

/// Port of `failureText` (remote.ts:30-37).
pub fn failure_text(content: &Value) -> String {
    let text = content
        .as_array()
        .map(|blocks| {
            blocks
                .iter()
                .map(|block| {
                    block
                        .get("text")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                })
                .collect::<Vec<_>>()
                .join("\n")
                .trim()
                .to_string()
        })
        .unwrap_or_default();
    let chosen = if !text.is_empty() {
        text
    } else {
        serde_json::to_string(content).unwrap_or_else(|_| "null".into())
    };
    truncate_utf16(&chosen, 40_000)
}

/// Port of `compact` (remote.ts:39-69): drop a duplicated
/// `structuredContent` from the text blocks, keeping it once as JSON.
pub fn compact(result: &Value) -> Value {
    let Some(object) = result.as_object() else {
        return result.clone();
    };
    let Some(structured) = object.get("structuredContent") else {
        return result.clone();
    };
    let Some(content) = object.get("content").and_then(Value::as_array) else {
        return result.clone();
    };
    let mut rest: Map<String, Value> = object
        .iter()
        .filter(|(key, _)| key.as_str() != "structuredContent")
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    let values: Vec<Value> = match structured {
        Value::Object(map) => map.values().cloned().collect(),
        _ => Vec::new(),
    };
    let wrapped = values.len() == 1
        && values[0].is_string()
        && content.iter().any(|block| {
            block.get("type").and_then(Value::as_str) == Some("text")
                && block.get("text") == Some(&values[0])
        });
    if wrapped {
        return Value::Object(rest);
    }
    let repeats = |block: &Value| -> bool {
        block.get("type").and_then(Value::as_str) == Some("text")
            && block
                .get("text")
                .and_then(Value::as_str)
                .is_some_and(|text| {
                    serde_json::from_str::<Value>(text).is_ok_and(|parsed| parsed == *structured)
                })
    };
    let mut kept: Vec<Value> = content
        .iter()
        .filter(|block| !repeats(block))
        .cloned()
        .collect();
    let mut text_block = Map::new();
    text_block.insert("type".into(), Value::String("text".into()));
    text_block.insert(
        "text".into(),
        Value::String(serde_json::to_string(structured).unwrap_or_else(|_| "null".into())),
    );
    kept.push(Value::Object(text_block));
    rest.insert("content".into(), Value::Array(kept));
    Value::Object(rest)
}

fn lenient_base64(data: &str) -> Result<Vec<u8>, String> {
    let cleaned: String = data.chars().filter(|c| !c.is_whitespace()).collect();
    B64.decode(&cleaned)
        .or_else(|_| {
            use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
            STANDARD_NO_PAD.decode(cleaned.trim_end_matches('='))
        })
        .map_err(|error| error.to_string())
}

/// Port of `mcpFiles` (app-files.ts:30-72). File blocks become
/// `{name, mimeType, bytes}` objects with `bytes` as a number array —
/// the JSON-level analog of upstream's `Uint8Array` payload.
pub fn mcp_files(result: &Value) -> Value {
    let Some(object) = result.as_object() else {
        return result.clone();
    };
    let Some(content) = object.get("content").and_then(Value::as_array) else {
        return result.clone();
    };
    let limit = FILE_BYTES.div_ceil(3) * 4 + 4;
    let mapped: Vec<Value> = content
        .iter()
        .enumerate()
        .map(|(index, block)| {
            let Some(item) = block.as_object() else {
                return block.clone();
            };
            let block_type = item.get("type").and_then(Value::as_str).unwrap_or("");
            let resource = if block_type == "resource" {
                item.get("resource").and_then(Value::as_object)
            } else {
                None
            };
            let data: Option<&str> = if matches!(block_type, "image" | "audio") {
                item.get("data").and_then(Value::as_str)
            } else {
                resource.and_then(|r| r.get("blob")).and_then(Value::as_str)
            };
            let Some(data) = data else {
                return block.clone();
            };
            let source: &Map<String, Value> = resource.unwrap_or(item);
            let error_block = |message: &str| -> Value {
                let mut out = Map::new();
                if let Some(t) = item.get("type") {
                    out.insert("type".into(), t.clone());
                } else {
                    out.insert("type".into(), Value::String(block_type.to_string()));
                }
                if let Some(mime) = source.get("mimeType") {
                    out.insert("mimeType".into(), mime.clone());
                }
                out.insert("error".into(), Value::String(message.to_string()));
                Value::Object(out)
            };
            if data.encode_utf16().count() > limit {
                return error_block("The file is too large.");
            }
            let uri = source
                .get("uri")
                .and_then(Value::as_str)
                .map(|u| u.split(['?', '#']).next().unwrap_or("").to_string())
                .filter(|u| !u.is_empty());
            let name = uri.or_else(|| {
                let label = item
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("undefined");
                Some(format!("{label}-{}", index + 1))
            });
            let mime = source.get("mimeType").and_then(Value::as_str);
            match lenient_base64(data)
                .ok()
                .and_then(|bytes| app_file(name.as_deref(), mime, bytes).ok())
            {
                Some(file) => {
                    let mut out = Map::new();
                    out.insert("name".into(), Value::String(file.name));
                    out.insert("mimeType".into(), Value::String(file.mime_type));
                    out.insert(
                        "bytes".into(),
                        Value::Array(
                            file.bytes
                                .into_iter()
                                .map(|b| Value::Number(b.into()))
                                .collect(),
                        ),
                    );
                    Value::Object(out)
                }
                None => {
                    let detail = match lenient_base64(data) {
                        Ok(bytes) => app_file(name.as_deref(), mime, bytes)
                            .err()
                            .unwrap_or_else(|| "The file size is unsupported.".into()),
                        Err(error) => error,
                    };
                    error_block(&format!("The file could not be opened: {detail}"))
                }
            }
        })
        .collect();
    let mut out = object.clone();
    out.insert("content".into(), Value::Array(mapped));
    Value::Object(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn pattern_is_stripped() {
        let schema = json!({"type": "string", "pattern": "^a+$", "minLength": 2});
        assert_eq!(
            without_schema_patterns(&schema),
            json!({"type": "string", "minLength": 2})
        );
    }

    #[test]
    fn pattern_properties_forces_additional_properties_true() {
        let schema = json!({
            "type": "object",
            "patternProperties": {"^x": {"type": "string"}},
            "additionalProperties": {"type": "number"}
        });
        assert_eq!(
            without_schema_patterns(&schema),
            json!({"type": "object", "additionalProperties": true})
        );
    }

    #[test]
    fn plain_schema_passes_through_clean() {
        let schema = json!({
            "type": "object",
            "properties": {"a": {"type": "string", "default": {"pattern": "kept"}}},
            "required": ["a"]
        });
        let out = without_schema_patterns(&schema);
        assert_eq!(out["properties"]["a"]["default"]["pattern"], "kept");
    }

    #[test]
    fn one_of_depending_on_pattern_becomes_any_of() {
        let schema = json!({
            "type": "object",
            "oneOf": [
                {"type": "string", "pattern": "^a"},
                {"type": "number"}
            ]
        });
        let out = without_schema_patterns(&schema);
        assert!(out.get("oneOf").is_none());
        let any_of = out["anyOf"].as_array().expect("anyOf array");
        assert_eq!(any_of.len(), 2);
        assert_eq!(any_of[0], json!({"type": "string"}));
    }

    #[test]
    fn ref_into_patterned_def_stays_local() {
        let schema = json!({
            "$defs": {"bad": {"type": "string", "pattern": "^x"}},
            "type": "object",
            "properties": {"a": {"$ref": "#/$defs/bad"}}
        });
        let out = without_schema_patterns(&schema);
        assert_eq!(out["$defs"]["bad"], json!({"type": "string"}));
        assert_eq!(out["properties"]["a"]["$ref"], "#/$defs/bad");
    }

    #[test]
    fn compact_drops_duplicated_structured_text() {
        let result = json!({
            "content": [
                {"type": "text", "text": "{\"a\":1}"},
                {"type": "text", "text": "keep me"}
            ],
            "structuredContent": {"a": 1}
        });
        let out = compact(&result);
        let content = out["content"].as_array().unwrap();
        assert_eq!(content.len(), 2);
        assert_eq!(content[0]["text"], "keep me");
        assert_eq!(content[1]["text"], "{\"a\":1}");
        assert!(out.get("structuredContent").is_none());
    }

    #[test]
    fn compact_wrapped_string_drops_structured_content() {
        let result = json!({
            "content": [{"type": "text", "text": "hello"}],
            "structuredContent": {"v": "hello"}
        });
        let out = compact(&result);
        assert!(out.get("structuredContent").is_none());
        assert_eq!(out["content"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn failure_text_joins_and_truncates() {
        let content = json!([{"type": "text", "text": "one"}, {"type": "text", "text": "two"}]);
        assert_eq!(failure_text(&content), "one\ntwo");
        let content = json!([{"type": "image"}]);
        assert_eq!(failure_text(&content), "[{\"type\":\"image\"}]");
    }

    #[test]
    fn mcp_files_converts_image_block() {
        // "hi" base64 = aGk=
        let result = json!({
            "content": [{"type": "image", "data": "aGk=", "mimeType": "image/png"}]
        });
        let out = mcp_files(&result);
        let block = &out["content"][0];
        assert_eq!(block["mimeType"], "image/png");
        assert_eq!(block["bytes"], json!([104, 105]));
        assert!(block["name"].as_str().unwrap().ends_with(".png"));
    }

    #[test]
    fn mcp_files_oversize_becomes_error_block() {
        let big = "A".repeat(FILE_BYTES / 3 * 4 + 100);
        let result = json!({"content": [{"type": "image", "data": big, "mimeType": "image/png"}]});
        let out = mcp_files(&result);
        assert_eq!(out["content"][0]["error"], "The file is too large.");
    }
}

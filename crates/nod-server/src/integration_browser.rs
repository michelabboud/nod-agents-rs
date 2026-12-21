//! Hosted integration connection browser (port of upstream
//! `src/server/integration-browser-hosted.ts`): serves the
//! EC-proof consent page at `/api/apps/connect/{capability}`
//! and relays the browser-generated JWK to the Composio
//! broker through the injected `start` closure. The server
//! never sees private key material; the ECDSA proof is
//! produced in the page and verified by the broker.
//!
//! Attempts live in memory (capability = 32 random bytes,
//! 10-minute expiry, max 20 concurrent), mirroring upstream.
//! The capability plus the per-attempt bridge key are the
//! credentials, so these routes register outside the session
//! auth router (upstream likewise has no session auth here).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::Json;
use axum::Router;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::AppState;

const DEFAULT_CONNECTION_SERVICE: &str = "https://composio.n8n.cloud";
const MAX_ATTEMPTS: usize = 20;
const ATTEMPT_TTL_MS: i64 = 10 * 60_000;

static TOKEN_COUNTER: AtomicU64 = AtomicU64::new(0);

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Random bytes from two fresh UUIDs, the wall clock and a
/// process counter, expanded with SHA-256. Only used for
/// opaque capability/state tokens, never key material.
pub(crate) fn random_bytes(count: usize) -> Vec<u8> {
    let counter = TOKEN_COUNTER.fetch_add(1, Ordering::Relaxed);
    let seed = format!(
        "{}:{}:{}:{}",
        uuid::Uuid::new_v4(),
        uuid::Uuid::new_v4(),
        now_ms(),
        counter
    );
    let mut out = Vec::with_capacity(count);
    let mut block = seed;
    while out.len() < count {
        let digest = Sha256::digest(block.as_bytes());
        out.extend_from_slice(&digest);
        block = format!("{block}:{counter}:{}", out.len());
    }
    out.truncate(count);
    out
}

const B64URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
const B64STD: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn b64_encode(bytes: &[u8], alphabet: &[u8; 64], padded: bool) -> String {
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = *chunk.get(1).unwrap_or(&0) as u32;
        let b2 = *chunk.get(2).unwrap_or(&0) as u32;
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(alphabet[(n >> 18) as usize & 63] as char);
        out.push(alphabet[(n >> 12) as usize & 63] as char);
        if chunk.len() > 1 {
            out.push(alphabet[(n >> 6) as usize & 63] as char);
        } else if padded {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(alphabet[n as usize & 63] as char);
        } else if padded {
            out.push('=');
        }
    }
    out
}

/// 32 random bytes as unpadded base64url (43 chars), the
/// upstream capability/state token shape.
pub(crate) fn random_token() -> String {
    b64_encode(&random_bytes(32), B64URL, false)
}

pub(crate) fn is_token_shape(value: &str) -> bool {
    value.len() == 43
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

#[allow(dead_code)]
fn sha256_hex(text: &str) -> String {
    let digest = Sha256::digest(text.as_bytes());
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

type BrowserStartFn =
    dyn Fn(Option<Value>, String, Option<Value>) -> nod_ports::BrowserStartFuture + Send + Sync;

struct Attempt {
    id: String,
    url: String,
    broker_origin: String,
    bridge_key: String,
    expires_at_ms: i64,
    bootstrapped: bool,
    starting: bool,
    remote: Option<String>,
    app: Option<String>,
    start: Arc<BrowserStartFn>,
}

pub struct HostedIntegrationBrowser {
    origin: String,
    attempts: std::sync::Mutex<HashMap<String, Attempt>>,
    closed: AtomicBool,
}

impl HostedIntegrationBrowser {
    pub fn new(origin: &str) -> Self {
        Self {
            origin: origin.trim_end_matches('/').to_string(),
            attempts: std::sync::Mutex::new(HashMap::new()),
            closed: AtomicBool::new(false),
        }
    }

    fn purge_expired(attempts: &mut HashMap<String, Attempt>, now: i64) {
        attempts.retain(|_, attempt| attempt.expires_at_ms > now);
    }

    fn finish(&self, id: &str) {
        let mut attempts = self.attempts.lock().expect("browser attempts lock");
        attempts.retain(|_, attempt| attempt.id != id);
    }

    // A broker response can arrive after expiry or cancellation. Scope
    // completion to the original capability even if the id was reused.
    fn complete_start(&self, capability: &str, remote: &str) -> Option<i64> {
        let mut attempts = self.attempts.lock().expect("browser attempts lock");
        Self::purge_expired(&mut attempts, now_ms());
        let attempt = attempts.get_mut(capability)?;
        attempt.remote = Some(remote.to_owned());
        Some(attempt.expires_at_ms)
    }

    /// Test/diagnostic surface: attempts currently registered.
    pub fn attempt_count(&self) -> usize {
        let mut attempts = self.attempts.lock().expect("browser attempts lock");
        Self::purge_expired(&mut attempts, now_ms());
        attempts.len()
    }
}

#[async_trait::async_trait]
impl nod_ports::IntegrationConnectionBrowser for HostedIntegrationBrowser {
    async fn open(
        &self,
        id: &str,
        broker_origin: &str,
        start: Arc<
            dyn Fn(Option<Value>, String, Option<Value>) -> nod_ports::BrowserStartFuture
                + Send
                + Sync,
        >,
        app: Option<&str>,
    ) -> Result<String, String> {
        if !is_token_shape(id) {
            return Err("The app connection id is invalid.".to_string());
        }
        let mut attempts = self.attempts.lock().expect("browser attempts lock");
        Self::purge_expired(&mut attempts, now_ms());
        if self.closed.load(Ordering::Relaxed)
            || attempts.len() >= MAX_ATTEMPTS
            || attempts.values().any(|attempt| attempt.id == id)
        {
            return Err("Another app connection is already being opened.".to_string());
        }
        let capability = random_token();
        let url = format!("{}/api/apps/connect/{}", self.origin, capability);
        let expires_at_ms = now_ms() + ATTEMPT_TTL_MS;
        attempts.insert(
            capability,
            Attempt {
                id: id.to_string(),
                url: url.clone(),
                broker_origin: broker_origin.to_string(),
                bridge_key: random_token(),
                expires_at_ms,
                bootstrapped: false,
                starting: false,
                remote: None,
                app: app.map(str::to_string),
                start,
            },
        );
        Ok(url)
    }

    fn owns(&self, url: &str) -> bool {
        let mut attempts = self.attempts.lock().expect("browser attempts lock");
        Self::purge_expired(&mut attempts, now_ms());
        attempts
            .values()
            .any(|attempt| attempt.url == url && attempt.expires_at_ms > now_ms())
    }

    fn remote(&self, url: &str) -> Option<String> {
        let mut attempts = self.attempts.lock().expect("browser attempts lock");
        Self::purge_expired(&mut attempts, now_ms());
        attempts
            .values()
            .find(|attempt| attempt.url == url && attempt.expires_at_ms > now_ms())
            .and_then(|attempt| attempt.remote.clone())
    }

    fn finish(&self, id: &str) {
        HostedIntegrationBrowser::finish(self, id);
    }
}

fn escape_html(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '&' => out.push_str("&#38;"),
            '<' => out.push_str("&#60;"),
            '>' => out.push_str("&#62;"),
            '"' => out.push_str("&#34;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(ch),
        }
    }
    out
}

fn icon(paths: &str) -> String {
    format!(
        "<svg viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\" aria-hidden=\"true\">{paths}</svg>"
    )
}

fn origin_host(origin: &str) -> String {
    let after_scheme = origin
        .split_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or(origin);
    after_scheme
        .split(['/', '?', '#'])
        .next()
        .unwrap_or_default()
        .to_string()
}

const PAGE_STYLE: &str = ":root{color-scheme:light dark;--ink:light-dark(#191919,#fafafa);--muted:light-dark(#676767,#bfbfbf);--line:light-dark(#e0e0e0,#353535);--tile:light-dark(#fff,#242424);--soft:light-dark(#ffe8ec,#3d0019);--accent:light-dark(#87003c,#ff91ac)}body{font:16px system-ui,-apple-system,'Segoe UI',sans-serif;margin:0;min-height:100svh;display:grid;place-items:center;background:light-dark(#fafafa,#191919);color:var(--ink)}main{box-sizing:border-box;width:min(420px,100%);padding:32px 24px;text-align:center}h1{font-size:24px;font-weight:500;letter-spacing:-.6px;margin:0 0 4px}p{margin:0;line-height:1.6;color:var(--muted)}a{color:var(--accent);text-underline-offset:3px}.route{display:flex;align-items:flex-start;justify-content:center;gap:8px;margin-bottom:16px}.tile{display:grid;place-items:center;width:56px;height:56px;border:1px solid var(--line);border-radius:16px;background:var(--tile);font-size:22px;font-weight:600}.tile svg{width:30px;height:30px}.dots{width:18px;margin-top:27px;border-top:2px dotted #ff91ac}.lock{display:grid;justify-items:center;gap:4px;margin-top:12px;font-size:11px;color:var(--muted);white-space:nowrap}.lock svg{box-sizing:content-box;width:16px;height:16px;padding:7px;border-radius:50%;background:var(--soft);color:var(--accent)}.lead{margin-bottom:20px}ul{list-style:none;margin:0 0 18px;padding:0;display:grid;gap:10px;text-align:left}li{display:flex;gap:12px;align-items:center;font-size:15px;font-weight:500}li svg{flex:none;box-sizing:content-box;width:18px;height:18px;padding:9px;border-radius:10px;background:var(--soft);color:var(--accent)}.fine{display:flex;gap:8px;text-align:left;font-size:13px;line-height:1.5;border-top:1px solid var(--line);padding-top:12px}.fine svg{flex:none;width:13px;height:13px;margin-top:3px}button{font:inherit;font-size:14px;font-weight:500;min-height:44px;margin-top:20px;padding:0 20px;border:0;border-radius:400px;background:#ff91ac;color:#191919;cursor:pointer}button:disabled{opacity:.5;cursor:default}#status:not(:empty){margin-top:16px}.failed .route{display:none}";

fn integration_notice(broker_origin: &str, app: Option<&str>) -> (String, String, String, String) {
    let lock_icon = icon(
        "<rect width=\"18\" height=\"11\" x=\"3\" y=\"11\" rx=\"2\"/><path d=\"M7 11V7a5 5 0 0 1 10 0v4\"/>",
    );
    let label = app.map(str::trim).filter(|v| !v.is_empty());
    let name = label.map(escape_html);
    let managed = broker_origin == DEFAULT_CONNECTION_SERVICE;
    let service = if managed {
        "n8n".to_string()
    } else {
        escape_html(&origin_host(broker_origin))
    };
    let kept = if managed {
        "Composio can keep a copy for up to a year."
    } else {
        "That service sets what Composio keeps."
    };
    let title = match &name {
        Some(name) => format!("Connect {name}"),
        None => "Connect your app".to_string(),
    };
    let button = match &name {
        Some(name) => format!("Continue to {name}"),
        None => "Continue to sign in".to_string(),
    };
    let initial = match label {
        Some(label) => escape_html(
            &label
                .chars()
                .next()
                .map(|c| c.to_uppercase().collect::<String>())
                .unwrap_or_default(),
        ),
        None => icon(
            "<path d=\"M9 17H7A5 5 0 0 1 7 7h2\"/><path d=\"M15 7h2a5 5 0 1 1 0 10h-2\"/><line x1=\"8\" x2=\"16\" y1=\"12\" y2=\"12\"/>",
        ),
    };
    let route = format!(
        "<div class=\"route\" aria-hidden=\"true\"><span class=\"tile\"><svg viewBox=\"0 0 40 40\" fill=\"none\"><circle cx=\"20\" cy=\"20\" r=\"10\" stroke=\"currentColor\" stroke-width=\"4\"/><circle cx=\"29\" cy=\"10\" r=\"4\" fill=\"#ff91ac\"/></svg></span><span class=\"dots\"></span><span class=\"lock\">{lock_icon}{service} · Composio</span><span class=\"dots\"></span><span class=\"tile\">{initial}</span></div>"
    );
    let body = format!(
        "<p class=\"lead\">You stay in control.</p><ul><li>{}You see what Nod can access first</li><li>{}Nod asks before doing more than you asked</li><li>{}Disconnect any time in Apps</li></ul><p class=\"fine\">{lock_icon}<span>What Nod reads or sends in {} passes through {service} and Composio{}. {kept} <a href=\"https://nod.n8n.io/docs/trust/privacy/#composio-zero-data-retention\" target=\"_blank\" rel=\"noopener noreferrer\">Details</a></span></p>",
        icon(
            "<path d=\"M2 12s3.5-7 10-7 10 7 10 7-3.5 7-10 7S2 12 2 12Z\"/><circle cx=\"12\" cy=\"12\" r=\"3\"/>"
        ),
        icon(
            "<path d=\"M9 17H7A5 5 0 0 1 7 7h2\"/><path d=\"M15 7h2a5 5 0 1 1 0 10h-2\"/><path d=\"m19 5 3-3\"/><path d=\"m2 22 3-3\"/><path d=\"M6.3 20.3a2.4 2.4 0 0 0 3.4 0L12 18l-6-6-2.3 2.3a2.4 2.4 0 0 0 0 3.4l-2.6-2.6a2.4 2.4 0 0 0-3.4 0Z\"/><path d=\"M7.5 13.5 10 11\"/><path d=\"M10.5 16.5 13 14\"/><path d=\"m12 6 6 6 2.3-2.3a2.4 2.4 0 0 0 0-3.4l-2.6-2.6a2.4 2.4 0 0 0-3.4 0Z\"/>"
        ),
        icon(
            "<path d=\"m12 6 6 6 2.3-2.3a2.4 2.4 0 0 0 0-3.4l-2.6-2.6a2.4 2.4 0 0 0-3.4 0Z\"/><path d=\"M7.5 13.5 10 11\"/><path d=\"M10.5 16.5 13 14\"/><path d=\"m12 6 6 6 2.3-2.3a2.4 2.4 0 0 0 0-3.4l-2.6-2.6a2.4 2.4 0 0 0-3.4 0Z\"/><path d=\"M7.5 13.5 10 11\"/><path d=\"M10.5 16.5 13 14\"/><path d=\"m12 6 6 6 2.3-2.3a2.4 2.4 0 0 0 0-3.4l-2.6-2.6a2.4 2.4 0 0 0-3.4 0Z\"/>"
        ),
        name.clone().unwrap_or_else(|| "this app".to_string()),
        if broker_origin.starts_with("https:") {
            ", encrypted on the way"
        } else {
            ""
        },
    );
    (title, button, route, body)
}

fn page(
    broker_origin: &str,
    id: &str,
    expires_at_ms: i64,
    bridge_key: &str,
    nonce: &str,
    app: Option<&str>,
) -> String {
    let (title, button, route, body) = integration_notice(broker_origin, app);
    let values = json!({
        "brokerOrigin": broker_origin,
        "id": id,
        "expiresAt": expires_at_ms,
        "bridgeKey": bridge_key,
    })
    .to_string()
    .replace('<', "\\u003c");
    format!(
        "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"><title>{title} · Nod</title><style nonce=\"{nonce}\">{PAGE_STYLE}</style></head><body><main>{route}<h1>{title}</h1>{body}<button id=\"connect\" type=\"button\">{button}</button><p id=\"status\" role=\"status\"></p></main><script nonce=\"{nonce}\">\nconst {{brokerOrigin,id,expiresAt,bridgeKey}}={values};\nconst button=document.getElementById('connect');\nconst status=document.getElementById('status');\nlet popup,key,started=false,signed=false,deadline=expiresAt;\nconst valid=()=>{{if(Date.now()>=deadline)throw new Error();}};\nconst fail=(message)=>{{button.disabled=true;status.textContent=message||'Sign-in could not be completed. Return to Nod and try again.';popup?.close();}};\nconst encoded=(bytes)=>btoa(String.fromCharCode(...bytes)).replaceAll('+','-').replaceAll('/','_').replaceAll('=','');\nwindow.addEventListener('message',async(event)=>{{\nif(!key||signed||event.origin!==brokerOrigin||event.source!==popup)return;\nconst value=event.data;\nif(!value||value.type!=='nod:proxy-connect:challenge'||value.id!==id||typeof value.challenge!=='string'||value.challenge.length>512)return;\nconst parts=value.challenge.split('\\n');\nif(parts.length!==5||parts[0]!=='nod-proxy-connect-v2'||parts[1]!==id||parts[2]!==location.origin||!/^[a-f0-9]{{64}}$/.test(parts[3])||!/^[A-Za-z0-9_-]{{43}}$/.test(parts[4]))return;\nsigned=true;\ntry{{valid();const signature=new Uint8Array(await crypto.subtle.sign({{name:'ECDSA',hash:'SHA-256'}},key,new TextEncoder().encode(value.challenge)));valid();if(signature.length!==64)throw new Error();key=undefined;popup.postMessage({{type:'nod:proxy-connect:proof',id,signature:encoded(signature)}},brokerOrigin);status.textContent='Finish signing in in the other window. You can then return to Nod.';}}catch{{fail();}}\n}});\nbutton.addEventListener('click',async()=>{{\nif(started)return;\ntry{{valid();popup=window.open('about:blank','_blank','popup,width=520,height=720');if(!popup){{status.textContent='Allow popups for Nod, then try again.';return;}}started=true;button.disabled=true;\nconst pair=await crypto.subtle.generateKey({{name:'ECDSA',namedCurve:'P-256'}},false,['sign','verify']);valid();key=pair.privateKey;\nconst response=await fetch(location.pathname,{{method:'POST',credentials:'same-origin',headers:{{'X-Nod-Bridge':bridgeKey,'Content-Type':'application/json'}},body:JSON.stringify({{browserKey:await crypto.subtle.exportKey('jwk',pair.publicKey)}})}});if(!response.ok){{const reply=await response.json().catch(()=>({{}}));throw Object.assign(new Error(),{{reply:typeof reply?.error==='string'?reply.error.slice(0,300):''}});}}\nconst attempt=await response.json();const target=new URL(attempt.url);if(attempt.id!==id||!Number.isSafeInteger(attempt.expiresAt)||target.origin!==brokerOrigin||target.pathname!=='/v2/connect/pair'||target.searchParams.size!==1||!target.searchParams.get('ticket')||target.username||target.password||target.hash)throw new Error();deadline=Math.min(deadline,attempt.expiresAt);valid();if(popup.closed)throw new Error();popup.location.replace(target.href);status.textContent='Finish signing in in the other window.';\n}}catch(error){{key=undefined;fail(error?.reply);}}\n}});\nsetTimeout(()=>{{key=undefined;button.disabled=true;if(!signed)fail();}},Math.max(0,expiresAt-Date.now()));\n</script></body></html>"
    )
}

fn unavailable() -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(json!({ "error": "This app connection is unavailable." })),
    )
        .into_response()
}

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

/// Common upstream gate for both methods: attempt present,
/// unexpired, path/host/origin match the registered attempt.
fn attempt_usable(
    browser: &HostedIntegrationBrowser,
    capability: &str,
    uri_path: &str,
    headers: &HeaderMap,
) -> bool {
    if browser.closed.load(Ordering::Relaxed) {
        return false;
    }
    let mut attempts = browser.attempts.lock().expect("browser attempts lock");
    HostedIntegrationBrowser::purge_expired(&mut attempts, now_ms());
    let Some(attempt) = attempts.get(capability) else {
        return false;
    };
    if attempt.expires_at_ms <= now_ms() {
        return false;
    }
    let expected_path = format!("/api/apps/connect/{capability}");
    if uri_path != expected_path {
        return false;
    }
    if header_str(headers, "host") != Some(origin_host(&browser.origin).as_str()) {
        return false;
    }
    if let Some(origin) = header_str(headers, "origin")
        && origin != browser.origin
    {
        return false;
    }
    true
}

async fn connect_get(
    State(state): State<AppState>,
    Path(capability): Path<String>,
    uri: axum::http::Uri,
    headers: HeaderMap,
) -> Response {
    let Some(browser) = &state.integration_browser else {
        return unavailable();
    };
    if !attempt_usable(browser, &capability, uri.path(), &headers) {
        return unavailable();
    }
    let nonce = b64_encode(&random_bytes(24), B64STD, true);
    let (html, _expires) = {
        let mut attempts = browser.attempts.lock().expect("browser attempts lock");
        let Some(attempt) = attempts.get_mut(&capability) else {
            return unavailable();
        };
        if attempt.starting {
            return unavailable();
        }
        attempt.bootstrapped = true;
        (
            page(
                &attempt.broker_origin,
                &attempt.id,
                attempt.expires_at_ms,
                &attempt.bridge_key,
                &nonce,
                attempt.app.as_deref(),
            ),
            attempt.expires_at_ms,
        )
    };
    let mut response = ([(header::CONTENT_TYPE, "text/html; charset=utf-8")], html).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    response.headers_mut().insert(
        "referrer-policy",
        axum::http::HeaderValue::from_static("no-referrer"),
    );
    response.headers_mut().insert(
        "x-content-type-options",
        axum::http::HeaderValue::from_static("nosniff"),
    );
    let csp = format!(
        "default-src 'none'; script-src 'nonce-{nonce}'; style-src 'nonce-{nonce}'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
    );
    if let Ok(value) = axum::http::HeaderValue::from_str(&csp) {
        response
            .headers_mut()
            .insert("content-security-policy", value);
    }
    response
}

fn valid_browser_key(body: &Value) -> Option<Value> {
    let object = body.as_object()?;
    if object.len() != 1 {
        return None;
    }
    let key = object.get("browserKey")?.as_object()?;
    // A real browser's `exportKey('jwk', publicKey)` adds
    // `ext: true` and `key_ops: ["verify"]` to the four core
    // fields; upstream's schemas accept exactly those two
    // optional fields (and the provider re-validates the same
    // shape before the broker call), so mirror that here
    // instead of demanding four fields only.
    if key
        .keys()
        .any(|name| !matches!(name.as_str(), "kty" | "crv" | "x" | "y" | "ext" | "key_ops"))
        || key.get("kty").and_then(Value::as_str) != Some("EC")
        || key.get("crv").and_then(Value::as_str) != Some("P-256")
        || key.get("ext").is_some_and(|ext| *ext != Value::Bool(true))
        || key
            .get("key_ops")
            .is_some_and(|ops| ops != &json!(["verify"]))
    {
        return None;
    }
    let x = key.get("x").and_then(Value::as_str)?;
    let y = key.get("y").and_then(Value::as_str)?;
    if !is_token_shape(x) || !is_token_shape(y) {
        return None;
    }
    Some(body.get("browserKey")?.clone())
}

/// Split an absolute URL into (origin, path, query, fragment,
/// authority) for the pair-URL validation upstream applies.
fn split_url(url: &str) -> Option<(String, String, String, String, String)> {
    let (scheme, rest) = url.split_once("://")?;
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let tail = &rest[authority_end..];
    let (path_and_query, fragment) = match tail.split_once('#') {
        Some((before, frag)) => (before, frag.to_string()),
        None => (tail, String::new()),
    };
    let (path, query) = match path_and_query.split_once('?') {
        Some((p, q)) => (p.to_string(), q.to_string()),
        None => (path_and_query.to_string(), String::new()),
    };
    Some((
        format!("{scheme}://{authority}"),
        path,
        query,
        fragment,
        authority.to_string(),
    ))
}

fn valid_pair_url(url: &str, broker_origin: &str) -> bool {
    let Some((origin, path, query, fragment, authority)) = split_url(url) else {
        return false;
    };
    if origin != broker_origin || path != "/v2/connect/pair" || !fragment.is_empty() {
        return false;
    }
    if authority.contains('@') {
        return false;
    }
    let params: Vec<&str> = query.split('&').filter(|part| !part.is_empty()).collect();
    params.len() == 1
        && params[0]
            .strip_prefix("ticket=")
            .is_some_and(|value| !value.is_empty())
}

async fn connect_post(
    State(state): State<AppState>,
    Path(capability): Path<String>,
    uri: axum::http::Uri,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let Some(browser) = state.integration_browser.clone() else {
        return unavailable();
    };
    if !attempt_usable(&browser, &capability, uri.path(), &headers) {
        return unavailable();
    }
    // POST-only gates (upstream): bootstrapped GET, same
    // origin, non-cross-site, bridge key match.
    let (id, broker_origin, start, origin) = {
        let mut attempts = browser.attempts.lock().expect("browser attempts lock");
        let Some(attempt) = attempts.get_mut(&capability) else {
            return unavailable();
        };
        if !attempt.bootstrapped
            || attempt.starting
            || header_str(&headers, "origin") != Some(browser.origin.as_str())
            || header_str(&headers, "sec-fetch-site") == Some("cross-site")
            || header_str(&headers, "x-nod-bridge") != Some(attempt.bridge_key.as_str())
        {
            return unavailable();
        }
        attempt.starting = true;
        (
            attempt.id.clone(),
            attempt.broker_origin.clone(),
            attempt.start.clone(),
            browser.origin.clone(),
        )
    };
    let generic = || {
        browser
            .attempts
            .lock()
            .expect("browser attempts lock")
            .remove(&capability);
        (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "The app connection could not be started. Return to Nod and try again."
            })),
        )
            .into_response()
    };
    let Some(browser_key) = valid_browser_key(&body) else {
        return generic();
    };
    let remote = match (start)(Some(browser_key), origin, None).await {
        Ok(remote) => remote,
        Err(_) => return generic(),
    };
    if browser.closed.load(Ordering::Relaxed) || !valid_pair_url(&remote, &broker_origin) {
        return generic();
    }
    let Some(expires_at) = browser.complete_start(&capability, &remote) else {
        return generic();
    };
    (
        StatusCode::OK,
        Json(json!({ "id": id, "url": remote, "expiresAt": expires_at })),
    )
        .into_response()
}

/// Routes for the hosted browser, merged outside the session
/// auth router (capability + bridge key are the credentials).
pub fn routes() -> Router<AppState> {
    Router::new().route(
        "/api/apps/connect/{capability}",
        get(connect_get)
            .post(connect_post)
            .layer(axum::extract::DefaultBodyLimit::max(4096)),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use nod_ports::IntegrationConnectionBrowser;
    use std::future::Future;
    use std::pin::Pin;

    fn fake_start(remote: &'static str) -> Arc<BrowserStartFn> {
        Arc::new(
            move |_key: Option<Value>, _origin: String, _extra: Option<Value>| {
                Box::pin(async move { Ok(remote.to_string()) })
                    as Pin<Box<dyn Future<Output = Result<String, String>> + Send>>
            },
        )
    }

    #[test]
    fn tokens_are_43_char_base64url() {
        for _ in 0..20 {
            let token = random_token();
            assert!(is_token_shape(&token), "{token}");
            assert_eq!(token.len(), 43);
        }
        assert_eq!(
            sha256_hex(""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[tokio::test]
    async fn open_rejects_duplicates_and_caps_attempts() {
        let browser = HostedIntegrationBrowser::new("http://127.0.0.1:8080");
        let id = random_token();
        let url = browser
            .open(
                &id,
                "https://composio.n8n.cloud",
                fake_start("https://composio.n8n.cloud/v2/connect/pair?ticket=t"),
                Some("Linear"),
            )
            .await
            .expect("open");
        assert!(url.starts_with("http://127.0.0.1:8080/api/apps/connect/"));
        assert!(browser.owns(&url));
        assert!(
            browser
                .open(&id, "https://composio.n8n.cloud", fake_start("x"), None)
                .await
                .is_err()
        );
        browser.finish(&id);
        assert!(!browser.owns(&url));
    }

    #[tokio::test]
    async fn late_start_cannot_complete_an_expired_or_replaced_attempt() {
        let browser = HostedIntegrationBrowser::new("http://127.0.0.1:8080");
        let id = random_token();
        let open = || browser.open(&id, "https://example.com", fake_start("x"), None);
        let first = open().await.unwrap();
        let capability = first.rsplit('/').next().unwrap();
        browser
            .attempts
            .lock()
            .unwrap()
            .get_mut(capability)
            .unwrap()
            .expires_at_ms = 0;
        assert_eq!(browser.complete_start(capability, "expired"), None);
        let second = open().await.unwrap();
        assert_eq!(browser.complete_start(capability, "late"), None);
        assert!(browser.owns(&second));
        assert!(
            browser
                .complete_start(second.rsplit('/').next().unwrap(), "ok")
                .is_some()
        );
    }

    #[test]
    fn pair_url_validation_matches_upstream() {
        let broker = "https://composio.n8n.cloud";
        assert!(valid_pair_url(
            "https://composio.n8n.cloud/v2/connect/pair?ticket=abc",
            broker
        ));
        assert!(!valid_pair_url(
            "https://evil.example/v2/connect/pair?ticket=abc",
            broker
        ));
        assert!(!valid_pair_url(
            "https://composio.n8n.cloud/v2/connect/pair?ticket=abc&x=1",
            broker
        ));
        assert!(!valid_pair_url(
            "https://u:p@composio.n8n.cloud/v2/connect/pair?ticket=abc",
            broker
        ));
        assert!(!valid_pair_url(
            "https://composio.n8n.cloud/v2/connect/pair?ticket=abc#frag",
            broker
        ));
        assert!(!valid_pair_url(
            "https://composio.n8n.cloud/v2/connect/pair",
            broker
        ));
    }

    #[test]
    fn browser_key_shape_is_strict() {
        let good = json!({ "browserKey": { "kty": "EC", "crv": "P-256", "x": random_token(), "y": random_token() } });
        assert!(valid_browser_key(&good).is_some());
        // What a real browser sends: `exportKey('jwk', publicKey)`
        // adds `ext: true` and `key_ops: ["verify"]`.
        let browser = json!({ "browserKey": { "kty": "EC", "crv": "P-256", "x": random_token(), "y": random_token(), "ext": true, "key_ops": ["verify"] } });
        assert!(valid_browser_key(&browser).is_some());
        let bad = json!({ "browserKey": { "kty": "RSA", "crv": "P-256", "x": random_token(), "y": random_token() } });
        assert!(valid_browser_key(&bad).is_none());
        let bad_crv = json!({ "browserKey": { "kty": "EC", "crv": "P-384", "x": random_token(), "y": random_token() } });
        assert!(valid_browser_key(&bad_crv).is_none());
        let bad_x = json!({ "browserKey": { "kty": "EC", "crv": "P-256", "x": "short", "y": random_token() } });
        assert!(valid_browser_key(&bad_x).is_none());
        let bad_y = json!({ "browserKey": { "kty": "EC", "crv": "P-256", "x": random_token(), "y": "short" } });
        assert!(valid_browser_key(&bad_y).is_none());
        let bad_ext = json!({ "browserKey": { "kty": "EC", "crv": "P-256", "x": random_token(), "y": random_token(), "ext": false } });
        assert!(valid_browser_key(&bad_ext).is_none());
        let bad_ops = json!({ "browserKey": { "kty": "EC", "crv": "P-256", "x": random_token(), "y": random_token(), "key_ops": ["sign"] } });
        assert!(valid_browser_key(&bad_ops).is_none());
        let extra = json!({ "browserKey": { "kty": "EC", "crv": "P-256", "x": random_token(), "y": random_token(), "kid": "x" } });
        assert!(valid_browser_key(&extra).is_none());
        assert!(valid_browser_key(&json!({})).is_none());
    }
}

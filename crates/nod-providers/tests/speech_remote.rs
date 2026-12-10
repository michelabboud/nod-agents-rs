//! Provider wire tests for the cloud speech clients against a
//! hand-rolled raw-HTTP stub (plan §11 Pattern A, copying
//! `tests/discovered_remote.rs`).
//!
//! Expected values come from upstream wire behavior
//! (`src/providers/openai/speech.ts`, `elevenlabs/speech.ts`,
//! `openrouter/speech.ts`, `speech.ts`, `model-error.ts`), not from
//! the clients under test. One deliberate correction to the plan
//! text: ElevenLabs/OpenRouter-TTS `measured` wrappers re-wrap plain
//! errors, so wrong-Content-Type/empty audio surfaces as
//! `Speech generation failed.` (upstream wraps the inner
//! `Invalid audio response.`), and non-OK reader failures surface as
//! typed provider errors — the stubs below assert the upstream
//! behavior.

use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use nod_ports::{
    GeneratedAudio, SpeechAudioInput, SpeechProvider, SpeechProviderError, SpeechSynthesisOptions,
    SpeechUsageEvent, SpeechUsageReporter, SpeechUsageStatus,
};
use nod_providers::speech::{
    ElevenLabsSpeechProvider, OpenAiConnection, OpenAiSpeechProvider, OpenRouterSpeechProvider,
    OpenRouterTranscriptionProvider,
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tokio_util::sync::CancellationToken;

// ---------------------------------------------------------------------
// Raw-HTTP stub server (Pattern A)
// ---------------------------------------------------------------------

#[derive(Clone)]
struct StubResponse {
    status: u16,
    reason: &'static str,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    body_chunks: Option<Vec<Vec<u8>>>,
    body_delay_ms: u64,
}

impl StubResponse {
    fn json(status: u16, reason: &'static str, value: &Value) -> Self {
        Self {
            status,
            reason,
            headers: vec![("content-type".to_string(), "application/json".to_string())],
            body: serde_json::to_vec(value).unwrap_or_default(),
            body_chunks: None,
            body_delay_ms: 0,
        }
    }

    fn bytes(status: u16, reason: &'static str, body: Vec<u8>, content_type: Option<&str>) -> Self {
        let headers = content_type
            .map(|ct| vec![("content-type".to_string(), ct.to_string())])
            .unwrap_or_default();
        Self {
            status,
            reason,
            headers,
            body,
            body_chunks: None,
            body_delay_ms: 0,
        }
    }

    fn delayed_chunks(chunks: Vec<Vec<u8>>, content_type: &str, delay_ms: u64) -> Self {
        let total: usize = chunks.iter().map(Vec::len).sum();
        Self {
            status: 200,
            reason: "OK",
            headers: vec![("content-type".to_string(), content_type.to_string())],
            body: vec![0u8; total],
            body_chunks: Some(chunks),
            body_delay_ms: delay_ms,
        }
    }
}

struct CapturedRequest {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl CapturedRequest {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }

    fn json_body(&self) -> Value {
        serde_json::from_slice(&self.body).expect("request body is JSON")
    }
}

struct StubServer {
    origin: String,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
    responses: Arc<Mutex<VecDeque<StubResponse>>>,
    hits: Arc<AtomicUsize>,
}

impl StubServer {
    fn push(&self, response: StubResponse) {
        self.responses
            .lock()
            .expect("responses lock")
            .push_back(response);
    }

    fn hits(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }

    fn requests(&self) -> Vec<CapturedRequest> {
        // Take snapshots by cloning the captured wire data.
        self.requests
            .lock()
            .expect("requests lock")
            .iter()
            .map(|r| CapturedRequest {
                method: r.method.clone(),
                path: r.path.clone(),
                headers: r.headers.clone(),
                body: r.body.clone(),
            })
            .collect()
    }

    fn last_request(&self) -> CapturedRequest {
        self.requests().pop().expect("at least one request")
    }
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

async fn read_request(stream: &mut TcpStream) -> Option<CapturedRequest> {
    let mut buf: Vec<u8> = Vec::new();
    let mut tmp = [0u8; 8192];
    loop {
        if let Some(pos) = find_subslice(&buf, b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buf[..pos]).into_owned();
            let mut lines = head.lines();
            let first = lines.next().unwrap_or_default();
            let mut parts = first.split_whitespace();
            let method = parts.next().unwrap_or_default().to_string();
            let path = parts.next().unwrap_or_default().to_string();
            let mut headers: Vec<(String, String)> = Vec::new();
            let mut content_length: usize = 0;
            for line in lines {
                if let Some((name, value)) = line.split_once(':') {
                    let name = name.trim().to_lowercase();
                    let value = value.trim().to_string();
                    if name == "content-length" {
                        content_length = value.parse().unwrap_or(0);
                    }
                    headers.push((name, value));
                }
            }
            let body_start = pos + 4;
            if buf.len() >= body_start + content_length {
                let body = buf[body_start..body_start + content_length].to_vec();
                return Some(CapturedRequest {
                    method,
                    path,
                    headers,
                    body,
                });
            }
        }
        match stream.read(&mut tmp).await {
            Ok(0) | Err(_) => return None,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
        }
    }
}

async fn handle_connection(
    mut stream: TcpStream,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
    responses: Arc<Mutex<VecDeque<StubResponse>>>,
    hits: Arc<AtomicUsize>,
) {
    let Some(req) = read_request(&mut stream).await else {
        return;
    };
    hits.fetch_add(1, Ordering::SeqCst);
    requests.lock().expect("requests lock").push(req);
    let response = responses
        .lock()
        .expect("responses lock")
        .pop_front()
        .unwrap_or_else(|| {
            StubResponse::bytes(
                500,
                "Internal Server Error",
                b"no scripted response".to_vec(),
                None,
            )
        });
    let total_len = match &response.body_chunks {
        Some(chunks) => chunks.iter().map(Vec::len).sum::<usize>(),
        None => response.body.len(),
    };
    let mut head = format!(
        "HTTP/1.1 {} {}\r\ncontent-length: {}\r\nconnection: close\r\n",
        response.status, response.reason, total_len
    );
    for (name, value) in &response.headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    if stream.write_all(head.as_bytes()).await.is_err() {
        return;
    }
    let _ = stream.flush().await;
    if response.body_delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(response.body_delay_ms)).await;
    }
    match &response.body_chunks {
        Some(chunks) => {
            for chunk in chunks {
                if stream.write_all(chunk).await.is_err() {
                    return;
                }
                let _ = stream.flush().await;
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        }
        None => {
            let _ = stream.write_all(&response.body).await;
        }
    }
    let _ = stream.flush().await;
}

async fn start_stub() -> StubServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind stub");
    let port = listener.local_addr().expect("stub addr").port();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let responses = Arc::new(Mutex::new(VecDeque::new()));
    let hits = Arc::new(AtomicUsize::new(0));
    let server = StubServer {
        origin: format!("http://127.0.0.1:{port}"),
        requests: requests.clone(),
        responses: responses.clone(),
        hits: hits.clone(),
    };
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let requests = requests.clone();
            let responses = responses.clone();
            let hits = hits.clone();
            tokio::spawn(handle_connection(stream, requests, responses, hits));
        }
    });
    server
}

// ---------------------------------------------------------------------
// Client helpers
// ---------------------------------------------------------------------

fn recording_reporter() -> (SpeechUsageReporter, Arc<Mutex<Vec<SpeechUsageEvent>>>) {
    let events = Arc::new(Mutex::new(Vec::new()));
    let sink = events.clone();
    (
        Arc::new(move |event: SpeechUsageEvent| {
            sink.lock().expect("events lock").push(event);
        }),
        events,
    )
}

fn reported(events: &Arc<Mutex<Vec<SpeechUsageEvent>>>) -> Vec<SpeechUsageEvent> {
    events.lock().expect("events lock").clone()
}

fn openai_provider(origin: &str, key: &str) -> OpenAiSpeechProvider {
    let key = key.to_string();
    OpenAiSpeechProvider::new(
        Arc::new(move || Some(OpenAiConnection::new(key.clone()))),
        Arc::new(|| true),
        None,
        None,
        None,
    )
    .with_base_url(origin.to_string())
}

fn elevenlabs_provider(
    origin: &str,
    key_cell: Arc<Mutex<Option<String>>>,
) -> ElevenLabsSpeechProvider {
    let configured_cell = key_cell.clone();
    ElevenLabsSpeechProvider::new(
        Arc::new(move || configured_cell.lock().expect("key lock").clone()),
        Arc::new(move || {
            key_cell
                .lock()
                .expect("key lock")
                .as_deref()
                .is_some_and(|key| !key.is_empty())
        }),
    )
    .with_base_url(origin.to_string())
}

fn elevenlabs_fixed_key(origin: &str, key: &str) -> ElevenLabsSpeechProvider {
    elevenlabs_provider(origin, Arc::new(Mutex::new(Some(key.to_string()))))
}

fn openrouter_tts(origin: &str, key: &str) -> OpenRouterSpeechProvider {
    let key = key.to_string();
    OpenRouterSpeechProvider::new(Arc::new(move || Some(key.clone())), Arc::new(|| true))
        .with_base_url(origin.to_string())
}

fn openrouter_stt(origin: &str, key: &str) -> OpenRouterTranscriptionProvider {
    let key = key.to_string();
    OpenRouterTranscriptionProvider::new(
        Arc::new(move || Some(key.clone())),
        Arc::new(|| true),
        None,
    )
    .with_base_url(origin.to_string())
}

fn audio_input() -> SpeechAudioInput {
    SpeechAudioInput {
        bytes: b"fake-audio-bytes".to_vec(),
        mime_type: "audio/ogg".to_string(),
        name: "voice.ogg".to_string(),
    }
}

fn synthesize_options(voice: Option<&str>) -> SpeechSynthesisOptions {
    SpeechSynthesisOptions {
        voice: voice.map(str::to_string),
    }
}

fn field_position(body: &[u8], needle: &[u8]) -> usize {
    find_subslice(body, needle).unwrap_or_else(|| {
        panic!(
            "multipart body missing {:?}: {}",
            String::from_utf8_lossy(needle),
            String::from_utf8_lossy(body)
        )
    })
}

fn el_voices_page(entries: Value, has_more: bool, next_page_token: Option<&str>) -> Value {
    let mut page = json!({ "voices": entries, "has_more": has_more });
    if let Some(token) = next_page_token {
        page["next_page_token"] = json!(token);
    }
    page
}

async fn load_el_catalog(server: &StubServer, provider: &ElevenLabsSpeechProvider) {
    server.push(StubResponse::json(
        200,
        "OK",
        &el_voices_page(
            json!([{ "voice_id": "v123", "name": "Sarah", "description": "Warm" }]),
            false,
            None,
        ),
    ));
    provider
        .refresh_voices(CancellationToken::new(), false)
        .await
        .expect("catalog loads");
}

// ---------------------------------------------------------------------
// OpenAI wire tests (T-oai-1..5)
// ---------------------------------------------------------------------

#[tokio::test]
async fn openai_stt_wire_and_chunking_strategy() {
    let server = start_stub().await;
    let provider = openai_provider(&server.origin, "sk-test");
    // Default model gpt-transcribe: chunking_strategy present.
    server.push(StubResponse::json(200, "OK", &json!({"text": "hello"})));
    let text = provider
        .transcribe(audio_input(), CancellationToken::new(), None)
        .await
        .expect("transcribe");
    assert_eq!(text, "hello");
    let req = server.last_request();
    assert_eq!(req.method, "POST");
    assert_eq!(req.path, "/audio/transcriptions");
    assert_eq!(req.header("authorization"), Some("Bearer sk-test"));
    let p_model = field_position(&req.body, b"name=\"model\"");
    let p_format = field_position(&req.body, b"name=\"response_format\"");
    let p_chunk = field_position(&req.body, b"name=\"chunking_strategy\"");
    let p_file = field_position(&req.body, b"name=\"file\"");
    assert!(p_model < p_format && p_format < p_chunk && p_chunk < p_file);
    assert!(find_subslice(&req.body, b"gpt-transcribe").is_some());
    assert!(find_subslice(&req.body, b"chunking_strategy").is_some());
    assert!(find_subslice(&req.body, b"auto").is_some());
    assert!(find_subslice(&req.body, b"filename=\"voice.ogg\"").is_some());
    assert!(find_subslice(&req.body, b"audio/ogg").is_some());
    assert!(find_subslice(&req.body, b"fake-audio-bytes").is_some());

    // Configured mini model: no chunking_strategy field.
    let provider = OpenAiSpeechProvider::new(
        Arc::new(|| Some(OpenAiConnection::new("sk-test"))),
        Arc::new(|| true),
        None,
        Some("gpt-4o-mini-transcribe".to_string()),
        None,
    )
    .with_base_url(server.origin.clone());
    server.push(StubResponse::json(200, "OK", &json!({"text": "world"})));
    let text = provider
        .transcribe(audio_input(), CancellationToken::new(), None)
        .await
        .expect("transcribe mini");
    assert_eq!(text, "world");
    let req = server.last_request();
    assert!(find_subslice(&req.body, b"gpt-4o-mini-transcribe").is_some());
    assert!(
        find_subslice(&req.body, b"chunking_strategy").is_none(),
        "mini model must not send chunking_strategy: {}",
        String::from_utf8_lossy(&req.body)
    );
}

#[tokio::test]
async fn openai_stt_duration_cost_reported_once() {
    let server = start_stub().await;
    let provider = openai_provider(&server.origin, "sk-test");
    let (reporter, events) = recording_reporter();
    server.push(StubResponse::json(
        200,
        "OK",
        &json!({"text": "hi", "usage": {"type": "duration", "seconds": 120.0}}),
    ));
    let text = provider
        .transcribe(audio_input(), CancellationToken::new(), Some(reporter))
        .await
        .expect("transcribe");
    assert_eq!(text, "hi");
    let events = reported(&events);
    assert_eq!(events.len(), 1, "exactly one usage report");
    let event = &events[0];
    assert_eq!(event.provider, "openai");
    assert_eq!(event.operation.as_str(), "transcribe");
    assert_eq!(event.model, "gpt-transcribe");
    assert_eq!(event.status, SpeechUsageStatus::Succeeded);
    assert_eq!(event.pricing.as_str(), "sdk_estimate");
    let cost = event.cost_usd.expect("duration cost");
    assert!((cost - 2.0 * 0.0045).abs() < 1e-12, "cost {cost}");
}

#[tokio::test]
async fn openai_stt_missing_text_is_failure() {
    let server = start_stub().await;
    let provider = openai_provider(&server.origin, "sk-test");
    server.push(StubResponse::json(200, "OK", &json!({"usage": {}})));
    let err = provider
        .transcribe(audio_input(), CancellationToken::new(), None)
        .await
        .expect_err("missing text");
    assert_eq!(err.message_text(), "Voice transcription failed.");
}

#[tokio::test]
async fn openai_tts_wire_voice_gate_and_usage() {
    let server = start_stub().await;
    let provider = openai_provider(&server.origin, "sk-test");
    let (reporter, events) = recording_reporter();
    server.push(StubResponse::bytes(
        200,
        "OK",
        b"ogg-bytes".to_vec(),
        Some("audio/ogg"),
    ));
    let audio: GeneratedAudio = provider
        .synthesize(
            "hello there",
            CancellationToken::new(),
            Some(reporter),
            synthesize_options(Some("openai:verse")),
        )
        .await
        .expect("synthesize");
    assert_eq!(audio.bytes, b"ogg-bytes");
    assert_eq!(audio.mime_type, "audio/ogg");
    assert_eq!(audio.file_name, "reply.ogg");
    let req = server.last_request();
    assert_eq!(req.path, "/audio/speech");
    assert_eq!(req.header("authorization"), Some("Bearer sk-test"));
    let body = req.json_body();
    let keys: Vec<&str> = body
        .as_object()
        .expect("object")
        .keys()
        .map(String::as_str)
        .collect();
    let mut sorted = keys.clone();
    sorted.sort_unstable();
    assert_eq!(
        sorted,
        ["input", "model", "response_format", "voice"],
        "body has exactly the upstream keys, no extras"
    );
    assert_eq!(body["model"], "gpt-4o-mini-tts");
    assert_eq!(body["input"], "hello there");
    assert_eq!(body["voice"], "verse", "prefix stripped");
    assert_eq!(body["response_format"], "opus");
    let events = reported(&events);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status, SpeechUsageStatus::Succeeded);
    assert_eq!(
        events[0].cost_usd, None,
        "no per-char cost for gpt-4o-mini-tts"
    );
    assert_eq!(events[0].pricing.as_str(), "unavailable");

    // Unknown voice: error before any request, no usage report.
    let (reporter, events) = recording_reporter();
    let hits_before = server.hits();
    let err = provider
        .synthesize(
            "hi",
            CancellationToken::new(),
            Some(reporter),
            synthesize_options(Some("openai:nope")),
        )
        .await
        .expect_err("unknown voice");
    assert_eq!(err.message_text(), "That voice is unavailable.");
    assert_eq!(server.hits(), hits_before, "stub saw zero new connections");
    assert!(
        reported(&events).is_empty(),
        "pre-measured gate reports nothing"
    );
}

#[tokio::test]
async fn openai_tts_no_content_type_validation_and_tts1_restriction() {
    let server = start_stub().await;
    let provider = openai_provider(&server.origin, "sk-test");
    server.push(StubResponse::bytes(
        200,
        "OK",
        b"not-really-audio".to_vec(),
        Some("text/plain"),
    ));
    let audio = provider
        .synthesize(
            "hi",
            CancellationToken::new(),
            None,
            synthesize_options(Some("openai:coral")),
        )
        .await
        .expect("odd content-type still returns bytes");
    assert_eq!(audio.mime_type, "audio/ogg");
    assert_eq!(audio.file_name, "reply.ogg");

    // tts-1-hd restricts the voice list to 9 ids and prices per char.
    let provider = OpenAiSpeechProvider::new(
        Arc::new(|| Some(OpenAiConnection::new("sk-test"))),
        Arc::new(|| true),
        Some("tts-1-hd".to_string()),
        None,
        None,
    )
    .with_base_url(server.origin.clone());
    assert_eq!(provider.voices().len(), 9);
    assert_eq!(provider.default_voice().as_deref(), Some("openai:coral"));
    let hits_before = server.hits();
    let err = provider
        .synthesize(
            "hi",
            CancellationToken::new(),
            None,
            synthesize_options(Some("openai:verse")),
        )
        .await
        .expect_err("verse excluded under tts-1-hd");
    assert_eq!(err.message_text(), "That voice is unavailable.");
    assert_eq!(server.hits(), hits_before);

    let (reporter, events) = recording_reporter();
    server.push(StubResponse::bytes(
        200,
        "OK",
        b"x".to_vec(),
        Some("audio/ogg"),
    ));
    provider
        .synthesize(
            "abcd",
            CancellationToken::new(),
            Some(reporter),
            synthesize_options(Some("openai:coral")),
        )
        .await
        .expect("tts-1-hd synthesize");
    let events = reported(&events);
    assert_eq!(events.len(), 1);
    let cost = events[0].cost_usd.expect("per-char cost");
    assert!((cost - 4.0 * 30.0 / 1e6).abs() < 1e-12, "cost {cost}");
    assert_eq!(events[0].pricing.as_str(), "sdk_estimate");
}

#[tokio::test]
async fn openai_401_generic_wording_and_redaction() {
    let server = start_stub().await;
    let provider = openai_provider(&server.origin, "sk-secret-123");
    server.push(StubResponse::json(
        401,
        "Unauthorized",
        &json!({"error": {"message": "bad key sk-secret-123", "type": "invalid_request_error", "code": "invalid_api_key"}}),
    ));
    let err = provider
        .transcribe(audio_input(), CancellationToken::new(), None)
        .await
        .expect_err("401");
    let message = err.message_text();
    assert!(
        message.starts_with("OpenAI API request failed (HTTP 401):"),
        "got: {message}"
    );
    assert!(
        !message.contains("reconnected"),
        "no reconnect wording: {message}"
    );
    assert!(!message.contains("sk-secret-123"), "key leaked: {message}");
    assert!(
        message.contains("[redacted]"),
        "redaction marker: {message}"
    );
    assert!(matches!(err, SpeechProviderError::Provider { .. }));
    assert_eq!(err.status_code(), 400);
}

// ---------------------------------------------------------------------
// ElevenLabs wire tests (T-el-1..6)
// ---------------------------------------------------------------------

#[tokio::test]
async fn elevenlabs_auth_headers_and_voices_query() {
    let server = start_stub().await;
    let provider = elevenlabs_fixed_key(&server.origin, "el-key");
    server.push(StubResponse::json(
        200,
        "OK",
        &el_voices_page(
            json!([{ "voice_id": "v1", "name": "One", "description": "First" }]),
            false,
            None,
        ),
    ));
    provider
        .refresh_voices(CancellationToken::new(), false)
        .await
        .expect("refresh");
    let req = server.last_request();
    assert_eq!(req.method, "GET");
    assert!(
        req.path.starts_with("/v2/voices?"),
        "path + query: {}",
        req.path
    );
    assert!(req.path.contains("page_size=100"), "{}", req.path);
    assert!(
        req.path.contains("include_total_count=false"),
        "{}",
        req.path
    );
    assert_eq!(req.header("xi-api-key"), Some("el-key"));
    assert_eq!(req.header("authorization"), None, "never Bearer");
}

#[tokio::test]
async fn elevenlabs_voices_pagination_merge_and_fallbacks() {
    let server = start_stub().await;
    let provider = elevenlabs_fixed_key(&server.origin, "el-key");
    server.push(StubResponse::json(
        200,
        "OK",
        &el_voices_page(
            json!([
                { "voice_id": "v1", "name": "One", "description": "  Warm desc  " },
                { "voice_id": "bad id!", "name": "Broken" },
                { "voice_id": "v2", "name": "Two", "labels": {"descriptive": "Deep", "accent": "British"} }
            ]),
            true,
            Some("p2"),
        ),
    ));
    server.push(StubResponse::json(
        200,
        "OK",
        &el_voices_page(
            json!([
                { "voice_id": "v1", "name": "One Renamed", "description": "New desc" },
                { "voice_id": "v3", "name": "Three" }
            ]),
            false,
            None,
        ),
    ));
    provider
        .refresh_voices(CancellationToken::new(), false)
        .await
        .expect("refresh paginates");
    let voices = provider.voices();
    let ids: Vec<&str> = voices.iter().map(|v| v.id.as_str()).collect();
    assert_eq!(
        ids,
        [
            "elevenlabs-direct:v1",
            "elevenlabs-direct:v2",
            "elevenlabs-direct:v3"
        ],
        "merged, deduped (later wins), invalid skipped"
    );
    assert_eq!(voices[0].name, "One Renamed");
    assert_eq!(voices[0].description, "New desc");
    assert_eq!(voices[1].description, "Deep · British", "label fallback");
    assert_eq!(voices[2].description, "Multilingual", "default fallback");
    assert_eq!(
        provider.default_voice().as_deref(),
        Some("elevenlabs-direct:v1")
    );
    // Second page request carried the token.
    let reqs = server.requests();
    assert_eq!(reqs.len(), 2);
    assert!(
        reqs[1].path.contains("next_page_token=p2"),
        "{}",
        reqs[1].path
    );
}

#[tokio::test]
async fn elevenlabs_voices_no_valid_entries_and_repeated_token() {
    let server = start_stub().await;
    let provider = elevenlabs_fixed_key(&server.origin, "el-key");
    server.push(StubResponse::json(
        200,
        "OK",
        &el_voices_page(json!([{ "voice_id": "bad!", "name": "X" }]), false, None),
    ));
    let err = provider
        .refresh_voices(CancellationToken::new(), false)
        .await
        .expect_err("zero valid voices");
    assert_eq!(
        err.message_text(),
        "Add a voice in ElevenLabs, then try again."
    );
    assert!(matches!(err, SpeechProviderError::Provider { .. }));

    // Repeated next_page_token stops the loop -> generic wrap.
    let provider = elevenlabs_fixed_key(&server.origin, "el-key");
    server.push(StubResponse::json(
        200,
        "OK",
        &el_voices_page(
            json!([{ "voice_id": "v1", "name": "One" }]),
            true,
            Some("tok"),
        ),
    ));
    server.push(StubResponse::json(
        200,
        "OK",
        &el_voices_page(
            json!([{ "voice_id": "v2", "name": "Two" }]),
            true,
            Some("tok"),
        ),
    ));
    let err = provider
        .refresh_voices(CancellationToken::new(), false)
        .await
        .expect_err("repeated token");
    assert_eq!(
        err.message_text(),
        "ElevenLabs voices could not be loaded. Try again."
    );
}

#[tokio::test]
async fn elevenlabs_voices_auth_errors_and_cache() {
    let server = start_stub().await;
    let key_cell = Arc::new(Mutex::new(Some("key-one".to_string())));
    let provider = elevenlabs_provider(&server.origin, key_cell.clone());
    let page = |name: &str| {
        StubResponse::json(
            200,
            "OK",
            &el_voices_page(json!([{ "voice_id": "v1", "name": name }]), false, None),
        )
    };
    server.push(page("One"));
    provider
        .refresh_voices(CancellationToken::new(), false)
        .await
        .expect("first refresh");
    assert_eq!(server.hits(), 1);
    // Within TTL: no new request.
    provider
        .refresh_voices(CancellationToken::new(), false)
        .await
        .expect("cached refresh");
    assert_eq!(server.hits(), 1, "cache hit within 300s");
    // Force refetches.
    server.push(page("One"));
    provider
        .refresh_voices(CancellationToken::new(), true)
        .await
        .expect("forced refresh");
    assert_eq!(server.hits(), 2);
    // Key change refetches and replaces the catalog.
    *key_cell.lock().expect("key lock") = Some("key-two".to_string());
    server.push(page("Two"));
    provider
        .refresh_voices(CancellationToken::new(), false)
        .await
        .expect("key-change refresh");
    assert_eq!(server.hits(), 3);
    assert_eq!(provider.voices()[0].name, "Two");
    assert_eq!(server.last_request().header("xi-api-key"), Some("key-two"));
    // Unconfigured: voices empty, refresh is a no-op without requests.
    *key_cell.lock().expect("key lock") = None;
    assert!(!provider.configured());
    assert!(provider.voices().is_empty());
    assert_eq!(provider.default_voice(), None);
    provider
        .refresh_voices(CancellationToken::new(), true)
        .await
        .expect("unconfigured refresh no-ops");
    assert_eq!(server.hits(), 3);

    // 401/403 on the voices endpoint (fresh provider, forced load).
    let server401 = start_stub().await;
    let provider401 = elevenlabs_fixed_key(&server401.origin, "bad");
    server401.push(StubResponse::bytes(
        401,
        "Unauthorized",
        b"no".to_vec(),
        None,
    ));
    let err = provider401
        .refresh_voices(CancellationToken::new(), false)
        .await
        .expect_err("401 voices");
    assert_eq!(
        err.message_text(),
        "ElevenLabs didn’t accept this API key. Check it and try again."
    );
    assert_eq!(err.status_code(), 400);
    server401.push(StubResponse::bytes(403, "Forbidden", b"no".to_vec(), None));
    let err = elevenlabs_fixed_key(&server401.origin, "bad")
        .refresh_voices(CancellationToken::new(), false)
        .await
        .expect_err("403 voices");
    assert_eq!(
        err.message_text(),
        "Give this ElevenLabs API key Voices read access, then try again."
    );
}

#[tokio::test]
async fn elevenlabs_tts_wire_and_wrapping() {
    let server = start_stub().await;
    let provider = elevenlabs_fixed_key(&server.origin, "el-key");
    load_el_catalog(&server, &provider).await;
    let (reporter, events) = recording_reporter();
    server.push(StubResponse::bytes(
        200,
        "OK",
        b"mp3-bytes".to_vec(),
        Some("audio/mpeg"),
    ));
    let audio = provider
        .synthesize(
            "read this aloud",
            CancellationToken::new(),
            Some(reporter),
            synthesize_options(Some("elevenlabs-direct:v123")),
        )
        .await
        .expect("synthesize");
    assert_eq!(audio.bytes, b"mp3-bytes");
    assert_eq!(audio.mime_type, "audio/mpeg");
    assert_eq!(audio.file_name, "reply.mp3");
    let req = server.last_request();
    assert_eq!(
        req.path,
        "/v1/text-to-speech/v123?output_format=mp3_44100_128"
    );
    assert_eq!(req.header("xi-api-key"), Some("el-key"));
    assert_eq!(req.header("authorization"), None);
    let body = req.json_body();
    let keys: Vec<&str> = body
        .as_object()
        .expect("object")
        .keys()
        .map(String::as_str)
        .collect();
    let mut sorted = keys.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, ["model_id", "text"], "exact upstream body keys");
    assert_eq!(body["text"], "read this aloud");
    assert_eq!(body["model_id"], "eleven_v4");
    let events = reported(&events);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].model, "eleven_v4");
    assert_eq!(events[0].status, SpeechUsageStatus::Succeeded);

    // Wrong Content-Type and empty audio are plain inner errors that
    // the upstream measured wrapper re-phrases (source-faithful).
    server.push(StubResponse::bytes(
        200,
        "OK",
        b"mp3-bytes".to_vec(),
        Some("text/plain"),
    ));
    let err = provider
        .synthesize(
            "hi",
            CancellationToken::new(),
            None,
            synthesize_options(Some("elevenlabs-direct:v123")),
        )
        .await
        .expect_err("wrong content-type");
    assert_eq!(err.message_text(), "Speech generation failed.");
    server.push(StubResponse::bytes(
        200,
        "OK",
        Vec::new(),
        Some("audio/mpeg"),
    ));
    let err = provider
        .synthesize(
            "hi",
            CancellationToken::new(),
            None,
            synthesize_options(Some("elevenlabs-direct:v123")),
        )
        .await
        .expect_err("empty audio");
    assert_eq!(err.message_text(), "Speech generation failed.");

    // Unknown voice errors before any TTS request (catalog load was
    // the only earlier hit; synthesize adds none).
    let hits_before = server.hits();
    let err = provider
        .synthesize(
            "hi",
            CancellationToken::new(),
            None,
            synthesize_options(Some("elevenlabs-direct:nope")),
        )
        .await
        .expect_err("unknown voice");
    assert_eq!(err.message_text(), "That voice is unavailable.");
    assert_eq!(server.hits(), hits_before);
}

#[tokio::test]
async fn elevenlabs_stt_wire_auth_errors_and_wrapping() {
    let server = start_stub().await;
    let provider = elevenlabs_fixed_key(&server.origin, "el-key");
    let (reporter, events) = recording_reporter();
    server.push(StubResponse::json(
        200,
        "OK",
        &json!({"text": "transcribed"}),
    ));
    let text = provider
        .transcribe(audio_input(), CancellationToken::new(), Some(reporter))
        .await
        .expect("transcribe");
    assert_eq!(text, "transcribed");
    let req = server.last_request();
    assert_eq!(req.path, "/v1/speech-to-text");
    assert_eq!(req.header("xi-api-key"), Some("el-key"));
    assert_eq!(req.header("authorization"), None);
    let p_model = field_position(&req.body, b"name=\"model_id\"");
    let p_tag = field_position(&req.body, b"name=\"tag_audio_events\"");
    let p_diarize = field_position(&req.body, b"name=\"diarize\"");
    let p_ts = field_position(&req.body, b"name=\"timestamps_granularity\"");
    let p_file = field_position(&req.body, b"name=\"file\"");
    assert!(p_model < p_tag && p_tag < p_diarize && p_diarize < p_ts && p_ts < p_file);
    assert!(find_subslice(&req.body, b"scribe_v2").is_some());
    assert!(find_subslice(&req.body, b"timestamps_granularity").is_some());
    let events = reported(&events);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].model, "scribe_v2");
    assert_eq!(events[0].status, SpeechUsageStatus::Succeeded);

    // 401/403 get operation-specific typed messages (E2/E3).
    server.push(StubResponse::bytes(
        401,
        "Unauthorized",
        b"no".to_vec(),
        None,
    ));
    let err = provider
        .transcribe(audio_input(), CancellationToken::new(), None)
        .await
        .expect_err("401 stt");
    assert_eq!(
        err.message_text(),
        "ElevenLabs did not accept this API key. Reconnect ElevenLabs in Settings > Voice & audio."
    );
    server.push(StubResponse::bytes(403, "Forbidden", b"no".to_vec(), None));
    let err = provider
        .transcribe(audio_input(), CancellationToken::new(), None)
        .await
        .expect_err("403 stt");
    assert_eq!(
        err.message_text(),
        "Give this ElevenLabs API key Speech to text permission, then try again."
    );

    // Non-typed failures wrap to the transcription message: invalid
    // JSON and an oversize body both land in the measured catch.
    server.push(StubResponse::bytes(
        200,
        "OK",
        b"not json".to_vec(),
        Some("application/json"),
    ));
    let err = provider
        .transcribe(audio_input(), CancellationToken::new(), None)
        .await
        .expect_err("invalid json");
    assert_eq!(err.message_text(), "Voice transcription failed.");

    server.push(StubResponse::bytes(
        200,
        "OK",
        vec![b'a'; 1024 * 1024 + 1],
        Some("application/json"),
    ));
    let err = provider
        .transcribe(audio_input(), CancellationToken::new(), None)
        .await
        .expect_err("oversize");
    assert_eq!(
        err.message_text(),
        "Voice transcription failed.",
        "oversize plain error is wrapped upstream, not surfaced verbatim"
    );

    // Typed reader failures (500 JSON) are preserved as-is.
    server.push(StubResponse::json(
        500,
        "Internal Server Error",
        &json!({"error": {"message": "boom"}}),
    ));
    let err = provider
        .transcribe(audio_input(), CancellationToken::new(), None)
        .await
        .expect_err("500 stt");
    assert!(
        err.message_text()
            .starts_with("ElevenLabs failed (HTTP 500):"),
        "got: {}",
        err.message_text()
    );
    assert!(matches!(err, SpeechProviderError::Provider { .. }));
}

// ---------------------------------------------------------------------
// OpenRouter wire tests (T-or-1..3)
// ---------------------------------------------------------------------

#[tokio::test]
async fn openrouter_tts_resolution_matrix_on_wire() {
    let server = start_stub().await;
    let provider = openrouter_tts(&server.origin, "or-key");
    let cases: Vec<(Option<&str>, &str, &str)> = vec![
        (Some("kokoro:jf_alpha"), "hexgrad/kokoro-82m", "jf_alpha"),
        (
            Some("elevenlabs:brian"),
            "elevenlabs/eleven-v4-turbo",
            "brian",
        ),
        (None, "elevenlabs/eleven-v4-turbo", "sarah"),
    ];
    for (voice, model, wire_voice) in cases {
        server.push(StubResponse::bytes(
            200,
            "OK",
            b"mp3".to_vec(),
            Some("audio/mpeg"),
        ));
        let audio = provider
            .synthesize(
                "say it",
                CancellationToken::new(),
                None,
                synthesize_options(voice),
            )
            .await
            .expect("synthesize");
        assert_eq!(audio.mime_type, "audio/mpeg");
        assert_eq!(audio.file_name, "reply.mp3");
        let req = server.last_request();
        assert_eq!(req.path, "/audio/speech");
        assert_eq!(req.header("authorization"), Some("Bearer or-key"));
        let body = req.json_body();
        let keys: Vec<&str> = body
            .as_object()
            .expect("object")
            .keys()
            .map(String::as_str)
            .collect();
        let mut sorted = keys.clone();
        sorted.sort_unstable();
        assert_eq!(
            sorted,
            ["input", "model", "response_format", "voice"],
            "exact upstream body keys"
        );
        assert_eq!(body["model"], model, "voice={voice:?}");
        assert_eq!(body["voice"], wire_voice, "voice={voice:?}");
        assert_eq!(body["input"], "say it");
        assert_eq!(body["response_format"], "mp3");
    }

    // Configured kokoro model without a voice defaults to af_heart.
    let key = "or-key".to_string();
    let provider =
        OpenRouterSpeechProvider::new(Arc::new(move || Some(key.clone())), Arc::new(|| true))
            .with_speech_model(Some("hexgrad/kokoro-82m".to_string()))
            .with_base_url(server.origin.clone());
    assert_eq!(provider.default_voice().as_deref(), Some("kokoro:af_heart"));
    server.push(StubResponse::bytes(
        200,
        "OK",
        b"mp3".to_vec(),
        Some("audio/mpeg"),
    ));
    provider
        .synthesize(
            "hi",
            CancellationToken::new(),
            None,
            synthesize_options(None),
        )
        .await
        .expect("kokoro default");
    let body = server.last_request().json_body();
    assert_eq!(body["model"], "hexgrad/kokoro-82m");
    assert_eq!(body["voice"], "af_heart");

    // Explicit unknown voice errors before any request.
    let hits_before = server.hits();
    let err = provider
        .synthesize(
            "hi",
            CancellationToken::new(),
            None,
            synthesize_options(Some("openai:coral")),
        )
        .await
        .expect_err("unknown voice");
    assert_eq!(err.message_text(), "That voice is unavailable.");
    assert_eq!(server.hits(), hits_before);
}

#[tokio::test]
async fn openrouter_tts_401_reconnect_and_invalid_audio() {
    let server = start_stub().await;
    let provider = openrouter_tts(&server.origin, "or-key");
    server.push(StubResponse::bytes(
        401,
        "Unauthorized",
        b"no".to_vec(),
        None,
    ));
    let err = provider
        .synthesize(
            "hi",
            CancellationToken::new(),
            None,
            synthesize_options(None),
        )
        .await
        .expect_err("401");
    assert_eq!(
        err.message_text(),
        "OpenRouter needs to be reconnected. Open Settings > Voice & audio.",
        "contrast OpenAI 401 generic wording (T-oai-5)"
    );
    assert!(matches!(err, SpeechProviderError::Provider { .. }));

    server.push(StubResponse::bytes(403, "Forbidden", b"no".to_vec(), None));
    let err = provider
        .synthesize(
            "hi",
            CancellationToken::new(),
            None,
            synthesize_options(None),
        )
        .await
        .expect_err("403");
    assert_eq!(
        err.message_text(),
        "OpenRouter did not allow this audio request. Check the connection’s speech permissions."
    );

    // Wrong Content-Type / empty: inner invalid-audio error wrapped
    // by the measured catch upstream (source-faithful).
    server.push(StubResponse::bytes(
        200,
        "OK",
        b"mp3".to_vec(),
        Some("text/plain"),
    ));
    let err = provider
        .synthesize(
            "hi",
            CancellationToken::new(),
            None,
            synthesize_options(None),
        )
        .await
        .expect_err("wrong content-type");
    assert_eq!(err.message_text(), "Speech generation failed.");
    server.push(StubResponse::bytes(
        200,
        "OK",
        Vec::new(),
        Some("audio/mpeg"),
    ));
    let err = provider
        .synthesize(
            "hi",
            CancellationToken::new(),
            None,
            synthesize_options(None),
        )
        .await
        .expect_err("empty audio");
    assert_eq!(err.message_text(), "Speech generation failed.");
}

#[tokio::test]
async fn openrouter_stt_wire_and_reported_usage() {
    let server = start_stub().await;
    let provider = openrouter_stt(&server.origin, "or-key");
    let (reporter, events) = recording_reporter();
    server.push(StubResponse::json(
        200,
        "OK",
        &json!({
            "text": "hello",
            "usage": {"cost": 0.0025, "input_tokens": 42, "output_tokens": 7}
        }),
    ));
    let text = provider
        .transcribe(audio_input(), CancellationToken::new(), Some(reporter))
        .await
        .expect("transcribe");
    assert_eq!(text, "hello");
    let req = server.last_request();
    assert_eq!(req.path, "/audio/transcriptions");
    assert_eq!(req.header("authorization"), Some("Bearer or-key"));
    let p_model = field_position(&req.body, b"name=\"model\"");
    let p_format = field_position(&req.body, b"name=\"response_format\"");
    let p_file = field_position(&req.body, b"name=\"file\"");
    assert!(p_model < p_format && p_format < p_file);
    assert!(find_subslice(&req.body, b"openai/gpt-transcribe").is_some());
    let events = reported(&events);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].provider, "openrouter");
    assert_eq!(events[0].model, "openai/gpt-transcribe");
    assert_eq!(events[0].pricing.as_str(), "reported");
    assert_eq!(events[0].cost_usd, Some(0.0025));
    assert_eq!(events[0].input_tokens, Some(42));
    assert_eq!(events[0].output_tokens, Some(7));

    // Unsafe token counts (fractional) are not recorded.
    let (reporter, events) = recording_reporter();
    server.push(StubResponse::json(
        200,
        "OK",
        &json!({"text": "x", "usage": {"input_tokens": 1.5, "output_tokens": -3}}),
    ));
    provider
        .transcribe(audio_input(), CancellationToken::new(), Some(reporter))
        .await
        .expect("transcribe fractional tokens");
    let events = reported(&events);
    assert_eq!(events[0].input_tokens, None);
    assert_eq!(events[0].output_tokens, None);
    assert_eq!(events[0].pricing.as_str(), "unavailable");
}

// ---------------------------------------------------------------------
// Common transport tests (T-common-1..6)
// ---------------------------------------------------------------------

#[tokio::test]
async fn buffered_chunked_body_fully_reassembled() {
    let server = start_stub().await;
    let provider = openai_provider(&server.origin, "sk-test");
    server.push(StubResponse::delayed_chunks(
        vec![
            b"chunk-one-".to_vec(),
            b"chunk-two-".to_vec(),
            b"chunk-three".to_vec(),
        ],
        "audio/ogg",
        0,
    ));
    let audio = provider
        .synthesize(
            "hi",
            CancellationToken::new(),
            None,
            synthesize_options(Some("openai:coral")),
        )
        .await
        .expect("synthesize delayed chunks");
    assert_eq!(audio.bytes, b"chunk-one-chunk-two-chunk-three");
}

#[tokio::test]
async fn oversize_response_errors_at_limit() {
    let server = start_stub().await;
    let provider = openai_provider(&server.origin, "sk-test");
    server.push(StubResponse::bytes(
        200,
        "OK",
        vec![b'a'; 1024 * 1024 + 1],
        Some("application/json"),
    ));
    let err = provider
        .transcribe(audio_input(), CancellationToken::new(), None)
        .await
        .expect_err("oversize STT body");
    assert_eq!(err.message_text(), "The speech response is too large.");
    assert!(
        matches!(err, SpeechProviderError::Message(_)),
        "oversize is a plain error upstream"
    );
}

#[tokio::test]
async fn error_echoing_key_variants_is_redacted() {
    let server = start_stub().await;
    let provider = openrouter_tts(&server.origin, "top secret/+key");
    // Upstream echoes the URI-encoded secret variant back.
    server.push(StubResponse::json(
        400,
        "Bad Request",
        &json!({"error": {"message": "rejected top%20secret%2F%2Bkey value"}}),
    ));
    let err = provider
        .synthesize(
            "hi",
            CancellationToken::new(),
            None,
            synthesize_options(None),
        )
        .await
        .expect_err("400 echo");
    let message = err.message_text();
    assert!(
        !message.contains("top secret/+key"),
        "raw key leaked: {message}"
    );
    assert!(
        !message.contains("top%20secret%2F%2Bkey"),
        "encoded key leaked: {message}"
    );
    assert!(message.contains("[redacted]"), "got: {message}");
}

#[tokio::test]
async fn reader_429_shorten_402_and_non_json_statuses() {
    let server = start_stub().await;
    let provider = openrouter_stt(&server.origin, "or-key");

    // 429: reason shortened grapheme-aware to 299 graphemes + ellipsis.
    let long_reason = "😀".repeat(400);
    server.push(StubResponse::json(
        429,
        "Too Many Requests",
        &json!({"error": {"message": long_reason}}),
    ));
    let err = provider
        .transcribe(audio_input(), CancellationToken::new(), None)
        .await
        .expect_err("429");
    let message = err.message_text().to_string();
    let prefix = "OpenRouter rate-limited this request: ";
    assert!(message.starts_with(prefix), "got: {message}");
    let shortened = &message[prefix.len()..];
    assert!(shortened.ends_with('…'), "ellipsis: {shortened}");
    // Each 😀 is one grapheme (and one Rust char): 299 kept.
    assert_eq!(
        shortened.chars().count(),
        300,
        "299 graphemes + ellipsis, got {} chars",
        shortened.chars().count()
    );

    // 429 without a structured reason falls back to the period form.
    server.push(StubResponse::bytes(
        429,
        "Too Many Requests",
        b"slow down".to_vec(),
        Some("text/plain"),
    ));
    let err = provider
        .transcribe(audio_input(), CancellationToken::new(), None)
        .await
        .expect_err("429 plain");
    assert_eq!(err.message_text(), "OpenRouter rate-limited this request.");

    // 402 appends the credits sentence to the service message.
    server.push(StubResponse::json(
        402,
        "Payment Required",
        &json!({"error": {"message": "no credits"}}),
    ));
    let err = provider
        .transcribe(audio_input(), CancellationToken::new(), None)
        .await
        .expect_err("402");
    assert!(
        err.message_text().ends_with("Check its credits."),
        "got: {}",
        err.message_text()
    );
    assert!(err.message_text().contains("(HTTP 402)"));

    // Non-JSON error body contributes only the status text.
    server.push(StubResponse::bytes(
        500,
        "Internal Server Error",
        b"stack trace here".to_vec(),
        Some("text/plain"),
    ));
    let err = provider
        .transcribe(audio_input(), CancellationToken::new(), None)
        .await
        .expect_err("500 plain");
    assert_eq!(
        err.message_text(),
        "OpenRouter failed (HTTP 500): Internal Server Error"
    );
}

#[tokio::test]
async fn usage_reported_once_and_cancellation_wins() {
    let server = start_stub().await;
    let provider = openrouter_stt(&server.origin, "or-key");

    // Failure path: exactly one report, status failed.
    let (reporter, events) = recording_reporter();
    server.push(StubResponse::json(
        500,
        "Internal Server Error",
        &json!({"error": {"message": "boom"}}),
    ));
    let _ = provider
        .transcribe(audio_input(), CancellationToken::new(), Some(reporter))
        .await
        .expect_err("500");
    let events = reported(&events);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status, SpeechUsageStatus::Failed);

    // Cancellation mid-body: cancelled error + exactly one report
    // with cancelled status.
    let (reporter, events) = recording_reporter();
    let mut delayed = StubResponse::delayed_chunks(
        vec![b"{\"text\":".to_vec(), b"\"late\"}".to_vec()],
        "application/json",
        600,
    );
    delayed.body_delay_ms = 600;
    server.push(delayed);
    let token = CancellationToken::new();
    let canceller = token.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        canceller.cancel();
    });
    let err = provider
        .transcribe(audio_input(), token, Some(reporter))
        .await
        .expect_err("cancelled");
    assert!(
        matches!(err, SpeechProviderError::Cancelled),
        "got: {err:?}"
    );
    let events = reported(&events);
    assert_eq!(events.len(), 1, "exactly one report on cancellation");
    assert_eq!(events[0].status, SpeechUsageStatus::Cancelled);
}

#[tokio::test]
async fn redirect_is_error_not_followed() {
    let server = start_stub().await;
    let provider = openrouter_tts(&server.origin, "or-key");
    let mut moved = StubResponse::bytes(302, "Found", Vec::new(), None);
    moved.headers.push((
        "location".to_string(),
        format!("{}/elsewhere", server.origin),
    ));
    server.push(moved);
    let err = provider
        .synthesize(
            "hi",
            CancellationToken::new(),
            None,
            synthesize_options(None),
        )
        .await
        .expect_err("302");
    let message = err.message_text();
    assert!(
        message.contains("(HTTP 302)"),
        "redirect surfaces as failure: {message}"
    );
    assert_eq!(server.hits(), 1, "redirect target never requested");
}

#[tokio::test]
async fn missing_keys_are_not_configured() {
    let server = start_stub().await;
    let openai = OpenAiSpeechProvider::new(Arc::new(|| None), Arc::new(|| false), None, None, None)
        .with_base_url(server.origin.clone());
    let err = openai
        .transcribe(audio_input(), CancellationToken::new(), None)
        .await
        .expect_err("openai missing key");
    assert_eq!(err.message_text(), "Speech is not configured.");
    assert!(matches!(err, SpeechProviderError::NotConfigured { .. }));

    let elevenlabs = elevenlabs_provider(&server.origin, Arc::new(Mutex::new(None)));
    let err = elevenlabs
        .transcribe(audio_input(), CancellationToken::new(), None)
        .await
        .expect_err("elevenlabs missing key");
    assert_eq!(err.message_text(), "ElevenLabs is not connected.");

    let or_tts = OpenRouterSpeechProvider::new(Arc::new(|| None), Arc::new(|| false))
        .with_base_url(server.origin.clone());
    let err = or_tts
        .synthesize(
            "hi",
            CancellationToken::new(),
            None,
            synthesize_options(None),
        )
        .await
        .expect_err("openrouter tts missing key");
    assert_eq!(err.message_text(), "Speech is not configured.");

    let or_stt = OpenRouterTranscriptionProvider::new(Arc::new(|| None), Arc::new(|| false), None)
        .with_base_url(server.origin.clone());
    assert!(!or_stt.configured());
    assert!(!or_stt.transcription_configured());
    let err = or_stt
        .transcribe(audio_input(), CancellationToken::new(), None)
        .await
        .expect_err("openrouter stt missing key");
    assert_eq!(err.message_text(), "Voice transcription is not configured.");
    assert_eq!(server.hits(), 0, "no request without a key");
}

//! Credential key stores (port of `src/providers/*/key-store.ts`).
//!
//! Two stores live here: the environment store (the configured value
//! must be the canonical base64 encoding of exactly 32 bytes, checked
//! via `nod_ports::parse_credential_key`) and the macOS Keychain store
//! (port of `src/providers/keychain/key-store.ts`), which reads, or —
//! when creation is delegated and nothing is stored yet — creates the
//! `master-key-v1` item of the `dev.nod.vault` service through the
//! `/usr/bin/security` tool.

use std::fmt;
use std::io::Read as _;
use std::process::{Command, Stdio};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use base64::{Engine, engine::general_purpose::STANDARD as B64};
use nod_ports::{CredentialKeyStore, KeyStoreError, parse_credential_key};

/// Key store backed by a single environment-derived value.
#[derive(Debug, Clone)]
pub struct EnvironmentKeyStore {
    id: String,
    /// `None` when the variable is unset or empty (not configured).
    key: Option<String>,
}

impl EnvironmentKeyStore {
    pub fn new(id: impl Into<String>, value: Option<&str>) -> Self {
        let key = value.filter(|text| !text.is_empty()).map(str::to_string);
        Self { id: id.into(), key }
    }
}

impl CredentialKeyStore for EnvironmentKeyStore {
    fn id(&self) -> &str {
        &self.id
    }

    fn configured(&self) -> bool {
        self.key.is_some()
    }

    fn get_key(&self) -> Result<Vec<u8>, KeyStoreError> {
        let Some(text) = &self.key else {
            return Err(KeyStoreError::NotConfigured {
                id: self.id.clone(),
            });
        };
        parse_credential_key(text)
            .map(|key| key.to_vec())
            .map_err(|reason| KeyStoreError::InvalidKey {
                id: self.id.clone(),
                reason,
            })
    }
}

/// One failed invocation of the macOS `security` tool: the process
/// exit code (`None` when the tool could not be started or timed out)
/// and whatever diagnostic text was captured.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeychainRunError {
    pub code: Option<i32>,
    pub message: String,
}

impl fmt::Display for KeychainRunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.code {
            Some(code) => write!(f, "security exited with code {code}: {}", self.message),
            None => write!(f, "{}", self.message),
        }
    }
}

impl std::error::Error for KeychainRunError {}

/// Runs the macOS `security` tool. Injectable so the keychain store
/// can be tested without a real keychain.
pub trait KeychainRunner: Send + Sync {
    fn run(&self, args: &[&str]) -> Result<String, KeychainRunError>;
}

/// Production `KeychainRunner`: spawns `/usr/bin/security`, draining
/// stdout/stderr on helper threads, and kills the child when it runs
/// past the 15 second budget (upstream passes `timeout: 15_000` to
/// `execFile`).
pub struct SystemKeychainRunner;

const SECURITY_TOOL: &str = "/usr/bin/security";
const RUN_TIMEOUT: Duration = Duration::from_secs(15);

impl KeychainRunner for SystemKeychainRunner {
    fn run(&self, args: &[&str]) -> Result<String, KeychainRunError> {
        let mut child = Command::new(SECURITY_TOOL)
            .args(args.iter().copied())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| KeychainRunError {
                code: None,
                message: format!("could not start {SECURITY_TOOL}: {error}"),
            })?;
        let mut stdout_pipe = child.stdout.take().expect("stdout piped");
        let stdout_reader = std::thread::spawn(move || {
            let mut bytes = Vec::new();
            let _ = stdout_pipe.read_to_end(&mut bytes);
            bytes
        });
        let mut stderr_pipe = child.stderr.take().expect("stderr piped");
        let stderr_reader = std::thread::spawn(move || {
            let mut bytes = Vec::new();
            let _ = stderr_pipe.read_to_end(&mut bytes);
            bytes
        });
        let deadline = Instant::now() + RUN_TIMEOUT;
        let status = loop {
            match child.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) => {
                    if Instant::now() >= deadline {
                        let _ = child.kill();
                        let _ = child.wait();
                        return Err(KeychainRunError {
                            code: None,
                            message: format!(
                                "{SECURITY_TOOL} timed out after {}s",
                                RUN_TIMEOUT.as_secs()
                            ),
                        });
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(error) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(KeychainRunError {
                        code: None,
                        message: format!("could not wait for {SECURITY_TOOL}: {error}"),
                    });
                }
            }
        };
        let stdout = stdout_reader.join().unwrap_or_default();
        let stderr = stderr_reader.join().unwrap_or_default();
        let stderr_text = String::from_utf8_lossy(&stderr).trim().to_string();
        if status.success() {
            Ok(String::from_utf8_lossy(&stdout).into_owned())
        } else if stderr_text.is_empty() {
            Err(KeychainRunError {
                code: status.code(),
                message: format!("{SECURITY_TOOL} exited with {status}"),
            })
        } else {
            Err(KeychainRunError {
                code: status.code(),
                message: stderr_text,
            })
        }
    }
}

const KEYCHAIN_SERVICE: &str = "dev.nod.vault";
const KEYCHAIN_ACCOUNT: &str = "master-key-v1";
const KEYCHAIN_ID: &str = "keychain";

/// Why one keychain read failed: the tool ran and failed, or the
/// stored text is not a valid credential key.
enum ReadKeyError {
    Run(KeychainRunError),
    Parse(String),
}

/// In-flight load sharing, modelled on upstream's `pending` promise:
/// the caller that starts a load runs it, concurrent callers wait for
/// that same load and receive its result, and a call made after the
/// load settles starts a fresh one (re-reading the keychain).
#[derive(Default)]
struct KeychainLoadState {
    /// Generation of the load currently running, if any.
    active: Option<u64>,
    next_generation: u64,
    completed_generation: u64,
    /// Result of the most recently completed load. Kept between loads
    /// so a waiter that wakes late still finds the result it waited
    /// for; replaced wholesale when the next load completes.
    last_result: Option<Result<Vec<u8>, String>>,
}

/// Credential key store backed by the macOS Keychain (port of
/// `createKeychainKeyStore`): reads the stored key through
/// `/usr/bin/security find-generic-password`, and creates it when the
/// composition root delegates creation and nothing is stored yet.
pub struct KeychainKeyStore {
    can_create: bool,
    darwin: bool,
    runner: Arc<dyn KeychainRunner>,
    load_state: Mutex<KeychainLoadState>,
    load_done: Condvar,
}

impl KeychainKeyStore {
    /// Production store: macOS is detected at compile time and the
    /// real `security` tool is the runner.
    pub fn new(can_create: bool) -> Self {
        Self::with_runner(
            can_create,
            cfg!(target_os = "macos"),
            Arc::new(SystemKeychainRunner),
        )
    }

    /// Store with an injected platform answer and runner (tests).
    pub fn with_runner(can_create: bool, darwin: bool, runner: Arc<dyn KeychainRunner>) -> Self {
        Self {
            can_create,
            darwin,
            runner,
            load_state: Mutex::new(KeychainLoadState::default()),
            load_done: Condvar::new(),
        }
    }

    fn read_key(&self) -> Result<[u8; 32], ReadKeyError> {
        let args = [
            "find-generic-password",
            "-s",
            KEYCHAIN_SERVICE,
            "-a",
            KEYCHAIN_ACCOUNT,
            "-w",
        ];
        let stdout = self.runner.run(&args).map_err(ReadKeyError::Run)?;
        parse_credential_key(stdout.trim()).map_err(ReadKeyError::Parse)
    }

    /// One full load. The `Err` is the `InvalidKey` reason; the store
    /// id is always `keychain`.
    fn load_key(&self) -> Result<Vec<u8>, String> {
        if !self.darwin {
            return Err("macOS Keychain is unavailable.".to_string());
        }
        match self.read_key() {
            Ok(key) => return Ok(key.to_vec()),
            Err(ReadKeyError::Parse(reason)) => return Err(reason),
            // `security` exit 44: the item does not exist yet.
            Err(ReadKeyError::Run(error)) if error.code != Some(44) => {
                return Err("The macOS Keychain could not be opened.".to_string());
            }
            Err(ReadKeyError::Run(_)) => {}
        }
        if !self.can_create {
            return Err("The Vault key is missing from the macOS Keychain.".to_string());
        }
        let mut raw = [0u8; 32];
        getrandom::fill(&mut raw).expect("operating system randomness");
        let encoded = B64.encode(raw);
        let mut created = raw.to_vec();
        raw.fill(0);
        let args = [
            "add-generic-password",
            "-s",
            KEYCHAIN_SERVICE,
            "-a",
            KEYCHAIN_ACCOUNT,
            "-w",
            encoded.as_str(),
        ];
        match self.runner.run(&args) {
            Ok(_) => Ok(created),
            Err(error) => {
                created.fill(0);
                // Exit 45: a concurrent writer stored the item first;
                // read and return the winner (upstream swallows a
                // failed re-read behind the save error).
                if error.code == Some(45)
                    && let Ok(winner) = self.read_key()
                {
                    return Ok(winner.to_vec());
                }
                Err("The macOS Keychain could not save the credential key.".to_string())
            }
        }
    }
}

impl CredentialKeyStore for KeychainKeyStore {
    fn id(&self) -> &str {
        KEYCHAIN_ID
    }

    fn configured(&self) -> bool {
        self.darwin
    }

    fn get_key(&self) -> Result<Vec<u8>, KeyStoreError> {
        let result = {
            let mut state = self
                .load_state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(generation) = state.active {
                while state.completed_generation < generation {
                    state = self
                        .load_done
                        .wait(state)
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                }
                state
                    .last_result
                    .clone()
                    .expect("a completed load stores its result")
            } else {
                state.next_generation += 1;
                let generation = state.next_generation;
                state.active = Some(generation);
                drop(state);
                let result = self.load_key();
                let mut state = self
                    .load_state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                state.last_result = Some(result.clone());
                state.completed_generation = generation;
                state.active = None;
                self.load_done.notify_all();
                result
            }
        };
        result.map_err(|reason| KeyStoreError::InvalidKey {
            id: KEYCHAIN_ID.to_string(),
            reason,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::Barrier;

    fn key_text(bytes: [u8; 32]) -> String {
        B64.encode(bytes)
    }

    #[test]
    fn unset_or_empty_value_is_not_configured() {
        for value in [None, Some("")] {
            let store = EnvironmentKeyStore::new("environment", value);
            assert!(!store.configured());
            assert_eq!(
                store.get_key(),
                Err(KeyStoreError::NotConfigured {
                    id: "environment".to_string()
                })
            );
        }
    }

    #[test]
    fn configured_canonical_value_round_trips() {
        let raw = [7u8; 32];
        let encoded = key_text(raw);
        let store = EnvironmentKeyStore::new("environment", Some(&encoded));
        assert!(store.configured());
        assert_eq!(store.get_key().unwrap(), raw.to_vec());
    }

    #[test]
    fn configured_noncanonical_value_is_invalid() {
        let store = EnvironmentKeyStore::new("environment", Some("test-key-bytes"));
        assert!(store.configured());
        assert_eq!(
            store.get_key(),
            Err(KeyStoreError::InvalidKey {
                id: "environment".to_string(),
                reason: "The credential key must contain exactly 32 bytes encoded \
                         as base64."
                    .to_string(),
            })
        );
    }

    fn exit(code: i32) -> KeychainRunError {
        KeychainRunError {
            code: Some(code),
            message: format!("security exited with code {code}"),
        }
    }

    type RunResult = Result<String, KeychainRunError>;

    struct FakeRunner {
        calls: Mutex<Vec<Vec<String>>>,
        find_results: Mutex<VecDeque<RunResult>>,
        add_results: Mutex<VecDeque<RunResult>>,
        find_delay: Duration,
    }

    impl FakeRunner {
        fn new(find: Vec<RunResult>, add: Vec<RunResult>, find_delay: Duration) -> Arc<Self> {
            Arc::new(Self {
                calls: Mutex::new(Vec::new()),
                find_results: Mutex::new(find.into()),
                add_results: Mutex::new(add.into()),
                find_delay,
            })
        }

        fn calls(&self) -> Vec<Vec<String>> {
            self.calls.lock().expect("calls lock").clone()
        }

        fn count(&self, command: &str) -> usize {
            self.calls()
                .iter()
                .filter(|args| args.first().map(String::as_str) == Some(command))
                .count()
        }
    }

    impl KeychainRunner for FakeRunner {
        fn run(&self, args: &[&str]) -> RunResult {
            self.calls
                .lock()
                .expect("calls lock")
                .push(args.iter().map(|arg| arg.to_string()).collect());
            match args.first().copied() {
                Some("find-generic-password") => {
                    if !self.find_delay.is_zero() {
                        std::thread::sleep(self.find_delay);
                    }
                    self.find_results
                        .lock()
                        .expect("find lock")
                        .pop_front()
                        .unwrap_or_else(|| Err(exit(1)))
                }
                Some("add-generic-password") => self
                    .add_results
                    .lock()
                    .expect("add lock")
                    .pop_front()
                    .unwrap_or_else(|| Ok(String::new())),
                _ => Err(KeychainRunError {
                    code: None,
                    message: "unexpected command".to_string(),
                }),
            }
        }
    }

    fn invalid(reason: &str) -> KeyStoreError {
        KeyStoreError::InvalidKey {
            id: "keychain".to_string(),
            reason: reason.to_string(),
        }
    }

    #[test]
    fn missing_key_without_create_permission_makes_no_add_attempt() {
        let fake = FakeRunner::new(vec![Err(exit(44))], vec![], Duration::ZERO);
        let store = KeychainKeyStore::with_runner(false, true, fake.clone());
        assert_eq!(store.id(), "keychain");
        assert!(store.configured());
        assert_eq!(
            store.get_key(),
            Err(invalid("The Vault key is missing from the macOS Keychain."))
        );
        assert_eq!(fake.count("find-generic-password"), 1);
        assert_eq!(fake.count("add-generic-password"), 0);
        assert_eq!(
            fake.calls()[0],
            [
                "find-generic-password",
                "-s",
                "dev.nod.vault",
                "-a",
                "master-key-v1",
                "-w",
            ]
        );
    }

    #[test]
    fn missing_key_with_create_permission_creates_and_returns_it() {
        let fake = FakeRunner::new(vec![Err(exit(44))], vec![Ok(String::new())], Duration::ZERO);
        let store = KeychainKeyStore::with_runner(true, true, fake.clone());
        let key = store.get_key().unwrap();
        assert_eq!(key.len(), 32);
        assert_eq!(fake.count("find-generic-password"), 1);
        assert_eq!(fake.count("add-generic-password"), 1);
        let add = fake
            .calls()
            .into_iter()
            .find(|args| args.first().map(String::as_str) == Some("add-generic-password"))
            .expect("one add call");
        assert_eq!(
            &add[..add.len() - 1],
            [
                "add-generic-password",
                "-s",
                "dev.nod.vault",
                "-a",
                "master-key-v1",
                "-w",
            ]
        );
        // The stored text is the canonical encoding of exactly the
        // bytes returned to the caller.
        assert_eq!(
            parse_credential_key(&add[add.len() - 1]).unwrap().to_vec(),
            key
        );
    }

    #[test]
    fn add_conflict_re_reads_and_returns_the_winner() {
        let winner = [9u8; 32];
        let fake = FakeRunner::new(
            vec![Err(exit(44)), Ok(key_text(winner))],
            vec![Err(exit(45))],
            Duration::ZERO,
        );
        let store = KeychainKeyStore::with_runner(true, true, fake.clone());
        assert_eq!(store.get_key().unwrap(), winner.to_vec());
        assert_eq!(fake.count("find-generic-password"), 2);
        assert_eq!(fake.count("add-generic-password"), 1);
    }

    #[test]
    fn non_darwin_is_unavailable_and_never_runs_the_tool() {
        let fake = FakeRunner::new(vec![Ok(key_text([3u8; 32]))], vec![], Duration::ZERO);
        let store = KeychainKeyStore::with_runner(true, false, fake.clone());
        assert!(!store.configured());
        assert_eq!(
            store.get_key(),
            Err(invalid("macOS Keychain is unavailable."))
        );
        assert!(fake.calls().is_empty());
    }

    #[test]
    fn concurrent_get_key_calls_share_one_load() {
        let stored = [11u8; 32];
        let fake = FakeRunner::new(
            vec![Ok(key_text(stored))],
            vec![],
            Duration::from_millis(300),
        );
        let store = Arc::new(KeychainKeyStore::with_runner(true, true, fake.clone()));
        let barrier = Arc::new(Barrier::new(2));
        let mut handles = Vec::new();
        for _ in 0..2 {
            let store = store.clone();
            let barrier = barrier.clone();
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                store.get_key()
            }));
        }
        for handle in handles {
            assert_eq!(
                handle.join().expect("worker thread").unwrap(),
                stored.to_vec()
            );
        }
        assert_eq!(fake.count("find-generic-password"), 1);
    }

    #[test]
    fn sequential_get_key_calls_re_read_the_keychain() {
        let first = [21u8; 32];
        let second = [22u8; 32];
        let fake = FakeRunner::new(
            vec![Ok(key_text(first)), Ok(key_text(second))],
            vec![],
            Duration::ZERO,
        );
        let store = KeychainKeyStore::with_runner(true, true, fake.clone());
        assert_eq!(store.get_key().unwrap(), first.to_vec());
        assert_eq!(store.get_key().unwrap(), second.to_vec());
        assert_eq!(fake.count("find-generic-password"), 2);
    }

    #[test]
    fn stored_noncanonical_text_is_invalid() {
        let fake = FakeRunner::new(
            vec![Ok("not-a-canonical-key".to_string())],
            vec![],
            Duration::ZERO,
        );
        let store = KeychainKeyStore::with_runner(true, true, fake.clone());
        assert_eq!(
            store.get_key(),
            Err(invalid(
                "The credential key must contain exactly 32 bytes encoded as base64."
            ))
        );
        assert_eq!(fake.count("add-generic-password"), 0);
    }

    #[test]
    fn unreadable_keychain_cannot_be_opened() {
        let fake = FakeRunner::new(vec![Err(exit(1))], vec![], Duration::ZERO);
        let store = KeychainKeyStore::with_runner(true, true, fake.clone());
        assert_eq!(
            store.get_key(),
            Err(invalid("The macOS Keychain could not be opened."))
        );
        assert_eq!(fake.count("add-generic-password"), 0);
    }

    #[test]
    fn failed_add_without_conflict_reports_save_error() {
        let fake = FakeRunner::new(vec![Err(exit(44))], vec![Err(exit(1))], Duration::ZERO);
        let store = KeychainKeyStore::with_runner(true, true, fake.clone());
        assert_eq!(
            store.get_key(),
            Err(invalid(
                "The macOS Keychain could not save the credential key."
            ))
        );
    }
}

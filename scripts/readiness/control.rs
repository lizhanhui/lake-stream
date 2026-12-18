//! Linked only by the two test daemon examples. No socket I/O on worker threads.
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::sync::{Condvar, LazyLock, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Condition {
    observation: String,
    value: u64,
    timeout_ms: u64,
}

#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Action {
    delay_ms: u64,
    fail: bool,
    after: Option<Condition>,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Command {
    Arm { name: String, action: Action },
    Clear { name: String },
    Status,
}

#[derive(Default, Serialize)]
struct State {
    observed: BTreeMap<String, u64>,
    hits: BTreeMap<String, u64>,
    timeouts: BTreeMap<String, u64>,
    #[serde(skip)]
    actions: BTreeMap<String, Action>,
}

static STATE: LazyLock<Mutex<State>> = LazyLock::new(Mutex::default);
static CHANGED: Condvar = Condvar::new();

fn observe(name: &str, value: u64) {
    let mut state = STATE.lock().unwrap();
    if let Some(previous) = state.observed.get_mut(name) {
        *previous = value;
    } else {
        state.observed.insert(name.into(), value);
    }
    CHANGED.notify_all();
}

fn action(name: &str) -> (Duration, bool) {
    fail::fail_point!(name, |_| execute(name));
    (Duration::ZERO, false)
}

fn execute(name: &str) -> (Duration, bool) {
    let mut state = STATE.lock().unwrap();
    let Some(rule) = state.actions.get(name).cloned() else {
        return (Duration::ZERO, false);
    };
    // Conditional waits are only allowed on the dedicated synchronous journal thread.
    if let Some(condition) = rule.after {
        let (updated, result) = CHANGED
            .wait_timeout_while(state, Duration::from_millis(condition.timeout_ms), |s| {
                s.observed
                    .get(&condition.observation)
                    .is_none_or(|&v| v < condition.value)
            })
            .unwrap();
        state = updated;
        if result.timed_out() {
            *state.timeouts.entry(name.into()).or_default() += 1;
            // Still fail the write; never report a hit for an unmet condition.
            return (Duration::ZERO, true);
        }
    }
    *state.hits.entry(name.into()).or_default() += 1;
    (Duration::from_millis(rule.delay_ms), rule.fail)
}

fn configure(command: Command) -> Result<(), String> {
    match command {
        Command::Arm { name, action } => {
            if action.delay_ms > 120_000
                || action.after.as_ref().is_some_and(|c| {
                    name != "journal.write" || c.timeout_ms == 0 || c.timeout_ms > 30_000
                })
            {
                return Err("invalid or unbounded failpoint action".into());
            }
            let mut state = STATE.lock().unwrap();
            state.hits.remove(&name);
            state.timeouts.remove(&name);
            state.actions.insert(name.clone(), action);
            fail::cfg(name, "return")?;
        }
        Command::Clear { name } => {
            fail::remove(&name);
            STATE.lock().unwrap().actions.remove(&name);
        }
        Command::Status => {}
    }
    Ok(())
}

fn serve(mut stream: UnixStream) -> std::io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(2)))?;
    stream.set_write_timeout(Some(Duration::from_secs(2)))?;
    let mut request = String::new();
    BufReader::new(&stream).read_line(&mut request)?;
    let result = serde_json::from_str(&request)
        .map_err(|e| e.to_string())
        .and_then(configure);
    let response = match result {
        Ok(()) => serde_json::to_string(&*STATE.lock().unwrap())?,
        Err(message) => serde_json::json!({"error":message}).to_string(),
    };
    writeln!(stream, "{response}")
}

/// Activate startup rules before replay. Use a fresh socket per process, so a
/// restart cannot report a previous incarnation's observations. Linux resolves
/// /proc/self/fd locally, keeping the socket name below sockaddr_un's limit.
pub fn install(role: &str) {
    let path = std::env::var_os("LAKE_FAULT_DIR").expect("missing test control directory");
    let dir = Path::new(&path);
    assert!(dir.is_absolute());
    let directory = std::fs::File::open(dir).expect("open private test directory");
    let socket = format!("{role}-{}.sock", std::process::id());
    if let Ok(raw) = std::env::var("LAKE_FAULT_STARTUP") {
        let rules: BTreeMap<String, Action> =
            serde_json::from_str(&raw).expect("invalid startup rules");
        for (name, action) in rules {
            configure(Command::Arm { name, action }).expect("invalid startup action");
        }
    }
    common::failpoints::install(observe, action);
    let listener = UnixListener::bind(format!("/proc/self/fd/{}/{socket}", directory.as_raw_fd()))
        .expect("bind test control socket");
    std::fs::set_permissions(dir.join(socket), std::fs::Permissions::from_mode(0o600)).unwrap();
    std::thread::Builder::new()
        .name("test-failpoints".into())
        .spawn(move || {
            for stream in listener.incoming().flatten() {
                if let Err(e) = serve(stream) {
                    eprintln!("test controller: {e}");
                }
            }
        })
        .unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conditional_fault_and_clear() {
        let name = "journal.write".to_string();
        let rule = |value| Command::Arm {
            name: name.clone(),
            action: Action {
                fail: true,
                after: Some(Condition {
                    observation: "test.offset".into(),
                    value,
                    timeout_ms: 10,
                }),
                ..Action::default()
            },
        };
        configure(rule(97)).unwrap();
        observe("test.offset", 96);
        assert!(action(&name).1);
        assert_eq!(STATE.lock().unwrap().timeouts[&name], 1);
        assert!(!STATE.lock().unwrap().hits.contains_key(&name));
        configure(rule(101)).unwrap();
        observe("test.offset", 101);
        assert!(action(&name).1);
        assert_eq!(STATE.lock().unwrap().hits[&name], 1);
        configure(rule(101)).unwrap();
        observe("test.offset", 102);
        assert!(action(&name).1);
        assert_eq!(STATE.lock().unwrap().hits[&name], 1);
        configure(Command::Clear { name: name.clone() }).unwrap();
        assert_eq!(action(&name), (Duration::ZERO, false));
    }

    #[test]
    fn rejects_blocking_waits_on_async_points() {
        let command = serde_json::from_str(r#"{"op":"arm","name":"s3.upload","action":{"after":{"observation":"test","value":1,"timeout_ms":10}}}"#).unwrap();
        assert!(configure(command).is_err());
    }
}

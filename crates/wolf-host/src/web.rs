//! The web dashboard (`mrwolf watch`): a tiny HTTP/1.1 server on `std::net` (D13 — no
//! framework) serving one embedded page plus a JSON API, bound to loopback only. The
//! page polls `/api/overview` for the live charts and posts command lines to
//! `/api/command`; commands run in the [`Executor`] (writer queries, background jobs),
//! exactly like the old TUI's `:` line. Targets can be attached at runtime:
//! `/api/processes` lists discoverable .NET processes, `/api/attach` posts the pid to
//! the host's supervision loop.
//!
//! Threading: one accept thread (nonblocking, watches the shutdown flag), one thread
//! per connection (a local dashboard has a handful). Every request gets `Connection:
//! close` — polling is cheap enough without keep-alive.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::SyncSender;
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};

use crate::watch::exec::{Executor, Reply};

/// Request head size cap; a bigger request is rejected.
const HEAD_CAP: usize = 64 * 1024;
/// Body size cap (commands are small).
const BODY_CAP: usize = 1 << 20;

/// The running server.
pub(crate) struct Dashboard {
    /// The port it bound.
    pub port: u16,
}

/// Starts the server on `127.0.0.1:port` (0 = any free port) and returns immediately.
pub(crate) fn start(
    port: u16,
    executor: Arc<Executor>,
    attach: SyncSender<u32>,
    handle: tokio::runtime::Handle,
    shutdown: Arc<AtomicBool>,
) -> std::io::Result<Dashboard> {
    let listener = TcpListener::bind(("127.0.0.1", port))?;
    listener.set_nonblocking(true)?;
    let port = listener.local_addr()?.port();
    let shared = Arc::new(Shared {
        executor,
        attach,
        handle: Mutex::new(handle),
        shutdown: Arc::clone(&shutdown),
    });
    std::thread::Builder::new()
        .name("wolf-web".into())
        .spawn(move || accept_loop(listener, shared, shutdown))?;
    Ok(Dashboard { port })
}

struct Shared {
    executor: Arc<Executor>,
    attach: SyncSender<u32>,
    /// ProcessInfo queries need the tokio driver; serialized (attach scans are rare).
    handle: Mutex<tokio::runtime::Handle>,
    shutdown: Arc<AtomicBool>,
}

fn accept_loop(listener: TcpListener, shared: Arc<Shared>, shutdown: Arc<AtomicBool>) {
    loop {
        if shutdown.load(Ordering::Relaxed) {
            return;
        }
        match listener.accept() {
            Ok((stream, _)) => {
                let shared = Arc::clone(&shared);
                let _ = std::thread::Builder::new()
                    .name("wolf-web-conn".into())
                    .spawn(move || {
                        let _ = serve_conn(stream, &shared);
                    });
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
            Err(_) => return,
        }
    }
}

/// One connection: read the request, route it, answer, close.
fn serve_conn(mut stream: TcpStream, shared: &Shared) -> std::io::Result<()> {
    stream.set_read_timeout(Some(std::time::Duration::from_secs(10)))?;
    let Some(request) = read_request(&mut stream)? else {
        return Ok(());
    };
    let (status, content_type, body) = route(&request, shared);
    let head = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes())?;
    stream.write_all(&body)?;
    Ok(())
}

struct Request {
    method: String,
    path: String,
    body: Vec<u8>,
}

/// Reads one request (head + Content-Length body). `None` on garbage or EOF.
fn read_request(stream: &mut TcpStream) -> std::io::Result<Option<Request>> {
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        if head.len() >= HEAD_CAP {
            return Ok(None);
        }
        match stream.read(&mut byte) {
            Ok(0) => return Ok(None),
            Ok(_) => head.push(byte[0]),
            Err(error) => return Err(error),
        }
    }
    let head = String::from_utf8_lossy(&head).into_owned();
    let mut lines = head.split("\r\n");
    let mut parts = lines.next().unwrap_or_default().split_whitespace();
    let (Some(method), Some(path)) = (parts.next(), parts.next()) else {
        return Ok(None);
    };
    let content_length = lines
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.trim().eq_ignore_ascii_case("content-length"))
        .and_then(|(_, value)| value.trim().parse::<usize>().ok())
        .unwrap_or(0)
        .min(BODY_CAP);
    let mut body = vec![0u8; content_length];
    stream.read_exact(&mut body)?;
    Ok(Some(Request {
        method: method.to_owned(),
        path: path.to_owned(),
        body,
    }))
}

/// Routes one request to a `(status, content type, body)` answer.
fn route(request: &Request, shared: &Shared) -> (&'static str, &'static str, Vec<u8>) {
    let (path, query) = request
        .path
        .split_once('?')
        .map_or((request.path.as_str(), ""), |(p, q)| (p, q));
    match (request.method.as_str(), path) {
        ("GET", "/" | "/index.html") => html(INDEX_HTML),
        ("GET", "/main.js") => js(MAIN_JS),
        ("GET", "/polyfills.js") => js(POLYFILLS_JS),
        ("GET", "/styles.css") => css(STYLES_CSS),
        ("GET", "/api/overview") => json_response(shared.executor.overview_json()),
        ("GET", "/api/processes") => json_response(processes_json(shared)),
        ("POST", "/api/attach") => {
            let pid = body_json(request)
                .ok()
                .and_then(|v| v["pid"].as_u64())
                .and_then(|pid| u32::try_from(pid).ok());
            match pid {
                Some(pid) => match shared.attach.send(pid) {
                    Ok(()) => json_response(json!({ "attached": pid })),
                    Err(_) => json_error("the host is not accepting attaches"),
                },
                None => json_error("missing or invalid \"pid\""),
            }
        }
        ("POST", "/api/command") => match body_json(request) {
            Ok(v) => {
                let line = v["line"].as_str().unwrap_or_default();
                let target = v["target"].as_str();
                match shared.executor.run(line, target) {
                    Reply::Lines { title, lines } => {
                        json_response(json!({ "title": title, "lines": lines }))
                    }
                    Reply::Job { id, title } => json_response(json!({ "job": id, "title": title })),
                }
            }
            Err(_) => json_error("bad command body"),
        },
        ("GET", "/api/job") => {
            let id = query
                .split('&')
                .find_map(|part| part.strip_prefix("id="))
                .and_then(|id| id.parse::<u64>().ok());
            match id.and_then(|id| shared.executor.job(id)) {
                Some(Some((text, artifact))) => json_response(json!({
                    "status": "done",
                    "text": text,
                    "artifact": artifact.map(|p| p.display().to_string()),
                })),
                Some(None) => json_response(json!({ "status": "running" })),
                None => json_error("no such job"),
            }
        }
        ("POST", "/api/shutdown") => {
            shared.shutdown.store(true, Ordering::Relaxed);
            json_response(json!({ "stopping": true }))
        }
        _ => (
            "404 Not Found",
            "text/plain; charset=utf-8",
            b"not found".to_vec(),
        ),
    }
}

fn body_json(request: &Request) -> Result<Value, ()> {
    serde_json::from_slice(&request.body).map_err(|_| ())
}

fn js(code: &[u8]) -> (&'static str, &'static str, Vec<u8>) {
    ("200 OK", "text/javascript; charset=utf-8", code.to_vec())
}

fn css(code: &str) -> (&'static str, &'static str, Vec<u8>) {
    (
        "200 OK",
        "text/css; charset=utf-8",
        code.as_bytes().to_vec(),
    )
}

fn html(page: &str) -> (&'static str, &'static str, Vec<u8>) {
    (
        "200 OK",
        "text/html; charset=utf-8",
        page.as_bytes().to_vec(),
    )
}

fn json_response(value: Value) -> (&'static str, &'static str, Vec<u8>) {
    (
        "200 OK",
        "application/json",
        serde_json::to_vec(&value).unwrap_or_else(|_| b"{}".to_vec()),
    )
}

fn json_error(message: &str) -> (&'static str, &'static str, Vec<u8>) {
    (
        "400 Bad Request",
        "application/json",
        serde_json::to_vec(&json!({ "error": message })).unwrap_or_else(|_| b"{}".to_vec()),
    )
}

/// The discoverable .NET processes with their command lines (the attach picker).
fn processes_json(shared: &Shared) -> Value {
    let Ok(endpoints) = wolf_ipc::discover() else {
        return json!({ "processes": [] });
    };
    let handle = shared
        .handle
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    let processes: Vec<Value> = endpoints
        .into_iter()
        .map(|endpoint| {
            let pid = endpoint.pid;
            let client = wolf_ipc::DiagnosticsClient::new(endpoint);
            let desc = match handle.block_on(client.process_info()) {
                Ok(info) => info.command_line.clone(),
                Err(error) => format!("(no process info: {error})"),
            };
            json!({ "pid": pid, "desc": desc })
        })
        .collect();
    json!({ "processes": processes })
}

/// The embedded dashboard: the Angular app built in `crates/wolf-host/web` (see its
/// README; rebuild with `npm run build` there after changing the UI). ECharts is
/// bundled in, so the page works fully offline.
const INDEX_HTML: &str = include_str!("web/app/browser/index.html");
const MAIN_JS: &[u8] = include_bytes!("web/app/browser/main.js");
const POLYFILLS_JS: &[u8] = include_bytes!("web/app/browser/polyfills.js");
const STYLES_CSS: &str = include_str!("web/app/browser/styles.css");

/// Best-effort browser open; the URL is on the console regardless.
pub(crate) fn open_browser(url: &str) {
    #[cfg(target_os = "windows")]
    let mut command = {
        let mut command = std::process::Command::new("cmd");
        command.args(["/C", "start", "", url]);
        command
    };
    #[cfg(target_os = "macos")]
    let mut command = {
        let mut command = std::process::Command::new("open");
        command.arg(url);
        command
    };
    #[cfg(all(unix, not(target_os = "macos")))]
    let mut command = {
        let mut command = std::process::Command::new("xdg-open");
        command.arg(url);
        command
    };
    let _ = command
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn();
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(stream: &mut TcpStream, text: &str) -> String {
        stream.write_all(text.as_bytes()).expect("write");
        let mut response = String::new();
        let _ = stream.shutdown(std::net::Shutdown::Write);
        stream.read_to_string(&mut response).ok();
        response
    }

    #[test]
    fn serves_the_page_and_404s() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind");
        let addr = listener.local_addr().expect("addr");
        let (attach_tx, _attach_rx) = std::sync::mpsc::sync_channel::<u32>(1);
        let shared = Arc::new(Shared {
            executor: crate::watch::exec::test_executor(),
            attach: attach_tx,
            handle: Mutex::new(
                tokio::runtime::Builder::new_current_thread()
                    .build()
                    .expect("runtime")
                    .handle()
                    .clone(),
            ),
            shutdown: Arc::new(AtomicBool::new(false)),
        });
        let runtime = shared.handle.lock().expect("handle").clone();
        std::thread::spawn(move || {
            runtime.block_on(std::future::pending::<()>());
        });
        std::thread::spawn({
            let shared = Arc::clone(&shared);
            move || {
                while let Ok((stream, _)) = listener.accept() {
                    let shared = Arc::clone(&shared);
                    std::thread::spawn(move || {
                        let _ = serve_conn(stream, &shared);
                    });
                }
            }
        });

        let mut stream = TcpStream::connect(addr).expect("connect");
        let response = request(&mut stream, "GET / HTTP/1.1\r\nHost: x\r\n\r\n");
        assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
        assert!(
            response.contains("mrwolf"),
            "the page is served: {response}"
        );

        let mut stream = TcpStream::connect(addr).expect("connect");
        let response = request(&mut stream, "GET /nope HTTP/1.1\r\nHost: x\r\n\r\n");
        assert!(response.starts_with("HTTP/1.1 404"), "{response}");

        let mut stream = TcpStream::connect(addr).expect("connect");
        let response = request(
            &mut stream,
            "POST /api/command HTTP/1.1\r\nHost: x\r\nContent-Length: 22\r\n\r\n{\"line\": \"frobnicate\"}",
        );
        assert!(response.contains("unknown command"), "{response}");
    }
}

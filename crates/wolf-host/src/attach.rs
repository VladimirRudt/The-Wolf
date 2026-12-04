//! Attaching to one target (`docs/collector-dotnet.md` §2): find the endpoint, learn the
//! process, build the shared target id (start time from the OS, §3.1 of the architecture),
//! and the telemetry session configuration.

use wolf_contract::TargetId;
use wolf_dotnet::{
    EcSeries, GcSeries, HEAP_DUMP_KEYWORDS, HEAP_DUMP_PROVIDER, TYPE_FLUSH_PROVIDER,
};
use wolf_ipc::{DiagnosticsClient, EventLevel, ProcessInfo, Provider, SessionConfig, discover};
use wolf_process::process_start_time;

use crate::{Error, Result};

/// The catalogue's telemetry providers (`docs/collector-dotnet.md` §3): runtime GC events
/// at Informational, plus `System.Runtime` EventCounters every second.
pub fn telemetry_session_config() -> SessionConfig {
    const GC_KEYWORD: u64 = 0x1;
    SessionConfig::new(vec![
        Provider::new(
            "Microsoft-Windows-DotNETRuntime",
            GC_KEYWORD,
            EventLevel::Informational,
        ),
        Provider::new("System.Runtime", 0, EventLevel::Informational)
            .with_argument("EventCounterIntervalSec", "1"),
    ])
}

/// The allocation-sampling session (P3-2): `GCAllocationTick` needs the GC keyword at
/// Verbose; `Jit` at Verbose names methods JITted during the session. Stacks are on
/// (`request_stackwalk`), so every tick carries its call stack; `request_rundown` makes
/// the runtime describe already-JITted methods when the session stops (the rundown
/// events stream in after the stop — keep reading until EOF).
pub fn alloc_session_config() -> SessionConfig {
    const GC_AND_JIT_KEYWORDS: u64 = 0x11;
    let mut config = SessionConfig::new(vec![Provider::new(
        "Microsoft-Windows-DotNETRuntime",
        GC_AND_JIT_KEYWORDS,
        EventLevel::Verbose,
    )]);
    config.request_stackwalk = true;
    config.request_rundown = true;
    config
}

/// The heap-dump session (`docs/collector-dotnet.md` §6.2): `GCHeapSnapshot` keywords at
/// Verbose, which induce a full GC and stream the heap walk. `dotnet-gcdump` uses a
/// 1024 MB runtime buffer; the pause delays our reads, so we match it. No rundown, no
/// stacks: type names come inline in `BulkType`.
pub fn heap_dump_session_config() -> SessionConfig {
    let mut config = SessionConfig::new(vec![Provider::new(
        HEAP_DUMP_PROVIDER,
        HEAP_DUMP_KEYWORDS,
        EventLevel::Verbose,
    )]);
    config.circular_buffer_mb = 1024;
    config
}

/// The pre-dump type-table flush (§6.2, step 0): the runtime names each type only once
/// per process while the `Type` keyword is on, and it forgets the names ("already
/// logged" hash) only when a runtime-provider callback observes the keyword off — which
/// never happens while another session (our own telemetry session included) keeps the
/// provider enabled. So this session also enables the runtime provider with keywords 0:
/// its enable callback sees the aggregate without `Type` and clears the hash, and the
/// dump session's heap walk then names every type again. The sample profiler is kept
/// for parity with `EventPipeDotNetHeapDumper`. One event is enough; close it
/// immediately.
pub fn type_flush_session_config() -> SessionConfig {
    SessionConfig::new(vec![
        Provider::new(TYPE_FLUSH_PROVIDER, 0, EventLevel::Informational),
        Provider::new(HEAP_DUMP_PROVIDER, 0, EventLevel::Informational),
    ])
}

/// One attached target, before its session starts: everything the blocks and the host
/// need later.
#[derive(Debug)]
pub struct Attached {
    pub client: DiagnosticsClient,
    pub info: ProcessInfo,
    pub id: TargetId,
    pub gc: GcSeries,
    pub ec: EcSeries,
}

/// Finds pid's endpoint and opens its diagnostics client — all a one-shot session (heap
/// dump, allocation sampling) needs: no process info, no target id, no series.
pub fn connect(pid: u32) -> Result<DiagnosticsClient> {
    let endpoint = discover()?
        .into_iter()
        .find(|endpoint| endpoint.pid == pid)
        .ok_or(Error::NoEndpoint(pid))?;
    Ok(DiagnosticsClient::new(endpoint))
}

/// Finds pid's endpoint and learns the process. `handle` drives the request/response part
/// (ProcessInfo); session streaming is blocking and stays off the runtime (D13).
pub fn attach(pid: u32, handle: &tokio::runtime::Handle) -> Result<Attached> {
    let client = connect(pid)?;
    let info = handle.block_on(client.process_info())?.clone();
    let id = target_id(pid)?;
    Ok(Attached {
        client,
        info,
        gc: GcSeries::new(id.clone()),
        ec: EcSeries::new(id.clone()),
        id,
    })
}

/// `pid:<pid>.<start>@<host>` with the start time from the OS, like every collector.
pub fn target_id(pid: u32) -> Result<TargetId> {
    Ok(TargetId::new(pid, process_start_time(pid)?, host_name())?)
}

/// This machine's name for target ids. Must be deterministic: every collector derives
/// target ids independently and they must agree (`docs/architecture.md` §3.1).
pub fn host_name() -> String {
    let raw = read_host_name().unwrap_or_else(|| "localhost".to_owned());
    let trimmed = raw.trim();
    // TargetId rejects empty hosts and '@'; a hostile hostname must not break attach.
    let cleaned: String = trimmed.chars().filter(|&c| c != '@').collect();
    if cleaned.is_empty() {
        "localhost".to_owned()
    } else {
        cleaned
    }
}

#[cfg(windows)]
fn read_host_name() -> Option<String> {
    std::env::var("COMPUTERNAME").ok()
}

#[cfg(target_os = "linux")]
fn read_host_name() -> Option<String> {
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .ok()
        .or_else(|| std::env::var("HOSTNAME").ok())
}

#[cfg(not(any(windows, target_os = "linux")))]
fn read_host_name() -> Option<String> {
    std::env::var("HOSTNAME").ok()
}

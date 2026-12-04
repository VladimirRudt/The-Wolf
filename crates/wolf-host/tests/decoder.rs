//! Drives the session producer's decode path (`SessionDecoder`) with the recorded nettrace
//! streams, like the golden tests in `wolf-dotnet`, and checks the plumbing end to end:
//! GC telemetry, counters, gen0 summaries, clean stats.

use std::path::PathBuf;
use std::sync::Arc;

use wolf_contract::{TargetId, Timestamp};
use wolf_dotnet::{EcSeries, GC_EVENT, GEN0_SUMMARY_EVENT, GcSeries};
use wolf_host::{
    HostStats, SessionDecoder, SessionStats, SessionTarget, StoreOp, StreamEnd, TargetFlags,
};
use wolf_nettrace::NettraceParser;

fn recordings() -> Vec<PathBuf> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../testdata/nettrace");
    let mut paths: Vec<_> = std::fs::read_dir(&dir)
        .expect("testdata/nettrace")
        .map(|entry| entry.expect("dir entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "nettrace"))
        .collect();
    paths.sort();
    assert!(!paths.is_empty(), "no recordings in {}", dir.display());
    paths
}

/// Feeds a recording through the decoder in small chunks, as the source thread would.
fn decode_all(stream: &[u8]) -> (Vec<StoreOp>, wolf_host::SessionStatsSnapshot) {
    let id: TargetId = "pid:4812.1760843645@srv-a".parse().expect("target");
    let target = SessionTarget::new(
        id.clone(),
        Timestamp::from_nanos(0),
        GcSeries::new(id.clone()),
        EcSeries::new(id),
        TargetFlags::new(),
    );
    let stats = Arc::new(SessionStats::default());
    let host_stats = HostStats::default();
    let mut decoder = SessionDecoder::new(target, Arc::clone(&stats));
    let mut parser = NettraceParser::new();
    let mut ops = Vec::new();
    let mut rest = stream;
    while !rest.is_empty() {
        let spare = parser.spare();
        let n = spare.len().min(rest.len());
        spare[..n].copy_from_slice(&rest[..n]);
        rest = &rest[n..];
        parser
            .commit(n, |event| {
                decoder.on_event(&event, &host_stats, &mut |op| ops.push(op));
            })
            .expect("parse");
        decoder.on_chunk(n, parser.stats());
    }
    decoder.finish(&StreamEnd::StreamClosed, &mut |op| ops.push(op));
    (ops, stats.snapshot())
}

#[test]
fn recordings_decode_into_telemetry_and_counters_cleanly() {
    let counter_series: Vec<_> =
        EcSeries::new("pid:4812.1760843645@srv-a".parse().expect("target"))
            .descriptors()
            .iter()
            .map(|descriptor| descriptor.id())
            .collect();
    let mut saw_gc = false;
    let mut saw_counter = false;
    let mut saw_gen0_summary = false;
    for path in recordings() {
        let name = path
            .file_name()
            .expect("name")
            .to_string_lossy()
            .into_owned();
        let stream = std::fs::read(&path).expect("recording");
        let (ops, stats) = decode_all(&stream);
        assert_eq!(stats.dropped, 0, "{name}: dropped events");
        assert_eq!(stats.unreadable_gc, 0, "{name}: unreadable GC payloads");
        assert_eq!(stats.unreadable_counters, 0, "{name}: unreadable counters");
        assert_eq!(stats.stale, 0, "{name}: stale correlator entries");
        assert!(stats.events > 0, "{name}: parser saw events");
        assert!(!ops.is_empty(), "{name}: produced ops");

        for op in &ops {
            match op {
                StoreOp::Event(event) if event.kind == GC_EVENT => saw_gc = true,
                StoreOp::Event(event) if event.kind == GEN0_SUMMARY_EVENT => {
                    saw_gen0_summary = true;
                }
                StoreOp::Point(point) if counter_series.contains(&point.series) => {
                    saw_counter = true;
                }
                _ => {}
            }
        }
    }
    assert!(saw_gc, "some recording has a gen1/gen2 GC");
    assert!(saw_gen0_summary, "some recording has a gen0 summary");
    assert!(saw_counter, "some recording has EventCounters samples");
}

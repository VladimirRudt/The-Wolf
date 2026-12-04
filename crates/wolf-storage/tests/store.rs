//! The single-file store end to end: roundtrip, persistence across reopen, the read-only
//! query layer, and the write-path budget.

use std::collections::BTreeMap;

use wolf_contract::{Event, Point, SeriesDescriptor, SeriesId, TargetId, Timestamp, Unit};
use wolf_storage::{
    ArtifactRow, QueryStore, ReadStore, STORAGE_FILE, SnapshotTypeRow, Storage, Store,
};

const BASE_NS: i64 = 1_760_843_645_000_000_000;

fn ts(nanos: i64) -> Timestamp {
    Timestamp::from_nanos(nanos)
}

fn target(n: u32) -> TargetId {
    TargetId::new(4812 + n, 1_760_843_645, "srv-a").expect("target")
}

fn series(target: &TargetId, metric: &str) -> SeriesDescriptor {
    SeriesDescriptor::new(target.clone(), metric, BTreeMap::new(), Unit::Bytes)
}

fn point(id: SeriesId, nanos: i64, value: f64) -> Point {
    Point {
        series: id,
        ts: ts(nanos),
        value,
    }
}

fn event(target: &TargetId, nanos: i64, kind: &str) -> Event {
    Event {
        ts: ts(nanos),
        target: target.clone(),
        kind: kind.to_owned(),
        data: serde_json::Map::new(),
    }
}

fn register(store: &mut Store, target: &TargetId, series: &SeriesDescriptor) {
    store
        .register_target(target.clone(), ts(BASE_NS))
        .expect("register target");
    store
        .register_series(std::slice::from_ref(series))
        .expect("register series");
}

#[test]
fn points_and_events_roundtrip() {
    let mut store = Store::open_in_memory().expect("store");
    let target = target(1);
    let heap = series(&target, "dotnet.gc.heap.size");
    register(&mut store, &target, &heap);

    store
        .insert_points(&[
            point(heap.id(), BASE_NS + 2_000_000_000, 10.0),
            point(heap.id(), BASE_NS, 20.0),
            point(heap.id(), BASE_NS + 1_000_000_000, 30.0),
        ])
        .expect("points");
    store
        .insert_events(&[
            event(&target, BASE_NS, "target.attached"),
            event(&target, BASE_NS + 1_000_000_000, "dotnet.gc"),
        ])
        .expect("events");

    let points = store
        .points(heap.id(), ts(0)..ts(i64::MAX))
        .expect("points");
    let values: Vec<f64> = points.iter().map(|point| point.value).collect();
    assert_eq!(values, [20.0, 30.0, 10.0], "time-ordered read");

    let events = store.events(&target, ts(0)..ts(i64::MAX)).expect("events");
    let kinds: Vec<&str> = events.iter().map(|event| event.kind.as_str()).collect();
    assert_eq!(kinds, ["target.attached", "dotnet.gc"]);
}

#[test]
fn a_reopened_file_keeps_everything() {
    let root = tempfile::tempdir().expect("tempdir");
    let file = root.path().join(STORAGE_FILE);
    let target = target(1);
    let heap = series(&target, "dotnet.gc.heap.size");
    {
        let mut store = Store::open(&file).expect("store");
        register(&mut store, &target, &heap);
        store
            .insert_points(&[point(heap.id(), BASE_NS, 10.0)])
            .expect("insert");
        store
            .insert_events(&[event(&target, BASE_NS, "target.attached")])
            .expect("event");
    }
    let store = Store::open(&file).expect("reopen");
    assert_eq!(store.targets().expect("targets").len(), 1);
    let points = store
        .points(heap.id(), ts(0)..ts(i64::MAX))
        .expect("points");
    assert_eq!(points.len(), 1);
    let events = store.events(&target, ts(0)..ts(i64::MAX)).expect("events");
    assert_eq!(events.len(), 1);
}

#[test]
fn query_store_reads_the_file_read_only() {
    let root = tempfile::tempdir().expect("tempdir");
    let target_a = target(1);
    let target_b = target(2);
    let series_a = series(&target_a, "dotnet.gc.heap.size");
    let series_b = series(&target_b, "dotnet.heap.total");
    {
        let mut store = Store::open(root.path().join(STORAGE_FILE)).expect("store");
        register(&mut store, &target_a, &series_a);
        register(&mut store, &target_b, &series_b);
        store
            .insert_points(&[
                point(series_a.id(), BASE_NS, 1.0),
                point(series_b.id(), BASE_NS, 2.0),
            ])
            .expect("points");
        store
            .insert_events(&[event(&target_a, BASE_NS, "target.attached")])
            .expect("events");
    }

    // Cross-session search is a plain query: both targets are in the same file.
    let query = QueryStore::open(root.path()).expect("query store");
    assert_eq!(query.targets().expect("targets").len(), 2);
    let points = query
        .points(series_a.id(), ts(0)..ts(i64::MAX))
        .expect("points a");
    assert_eq!(points.len(), 1);
    assert_eq!(points[0].value, 1.0);
    let points = query
        .points(series_b.id(), ts(0)..ts(i64::MAX))
        .expect("points b");
    assert_eq!(points.len(), 1);
    let events = query
        .events(&target_a, ts(0)..ts(i64::MAX))
        .expect("events");
    assert_eq!(events.len(), 1);

    // An empty root is an empty store, not an error.
    let empty = tempfile::tempdir().expect("tempdir");
    let query = QueryStore::open(empty.path()).expect("empty store");
    assert!(query.targets().expect("targets").is_empty());
    assert!(
        query
            .points(series_a.id(), ts(0)..ts(i64::MAX))
            .expect("points")
            .is_empty()
    );
}

#[test]
fn artifacts_roundtrip_and_survive_reopen() {
    let root = tempfile::tempdir().expect("tempdir");
    let file = root.path().join(STORAGE_FILE);
    let target = target(1);
    let artifact = ArtifactRow {
        path: "srv-a_4813_2026-10-19T03-14-05.briefcase".to_owned(),
        kind: "briefcase".to_owned(),
        target: target.clone(),
        ts: ts(BASE_NS),
        command_id: Some("c-42".to_owned()),
        reason: "rule:gen2-growth".to_owned(),
        size_bytes: 3_000_000,
        objects: 103_044,
        pause_ms: 36.6,
    };
    {
        let mut store = Store::open(&file).expect("store");
        store
            .register_target(target.clone(), ts(BASE_NS))
            .expect("target");
        store.index_artifact(&artifact).expect("index");
        store
            .index_artifact(&artifact)
            .expect("re-index is a no-op");
        let artifacts = store.artifacts().expect("artifacts");
        assert_eq!(artifacts, vec![artifact.clone()]);
    }
    let store = Store::open(&file).expect("reopen");
    assert_eq!(
        store.artifacts().expect("artifacts"),
        vec![artifact.clone()]
    );
    drop(store); // one writer or many readers: the query layer needs the file to itself
    let query = QueryStore::open(root.path()).expect("query store");
    assert_eq!(query.artifacts().expect("artifacts"), vec![artifact]);
}

#[test]
fn a_v1_store_migrates_to_v2() {
    let root = tempfile::tempdir().expect("tempdir");
    let file = root.path().join(STORAGE_FILE);
    {
        // Simulate a v1 file: current schema, but marked v1 and without `artifacts`.
        let mut store = Store::open(&file).expect("store");
        store
            .insert_events(&[event(&target(1), BASE_NS, "target.attached")])
            .expect("event");
        drop(store); // single writer: the raw connection needs the file to itself
        let conn = duckdb::Connection::open(&file).expect("raw connection");
        conn.execute_batch(
            "DROP TABLE artifacts; UPDATE wolf_meta SET value = '1' WHERE key = 'schema_version';",
        )
        .expect("downgrade");
    }
    let store = Store::open(&file).expect("reopen migrates");
    assert!(store.artifacts().expect("artifacts").is_empty());
    assert_eq!(
        store
            .events(&target(1), ts(0)..ts(i64::MAX))
            .expect("events")
            .len(),
        1
    );
}

#[test]
fn snapshot_types_roundtrip_and_replace() {
    let root = tempfile::tempdir().expect("tempdir");
    let file = root.path().join(STORAGE_FILE);
    let row = |name: &str, objects: u64, shallow: u64| SnapshotTypeRow {
        artifact: "srv-a_4813_2026-10-19T03-14-05.briefcase".to_owned(),
        type_name: name.to_owned(),
        objects,
        shallow_bytes: shallow,
        retained_bytes: None,
    };
    {
        let mut store = Store::open(&file).expect("store");
        store
            .insert_snapshot_types(&[row("App.OrderView", 41_210, 1_648_400)])
            .expect("insert");
        // Re-recording the same artifact replaces rows, it never duplicates.
        let mut with_retained = row("App.OrderView", 41_210, 1_648_400);
        with_retained.retained_bytes = Some(86_000_000);
        store
            .insert_snapshot_types(&[with_retained.clone()])
            .expect("re-insert");
        let rows = store
            .snapshot_types(&with_retained.artifact)
            .expect("query");
        assert_eq!(rows, vec![with_retained]);
    }
    // The query layer reads them read-only after the writer is gone.
    let query = QueryStore::open(root.path()).expect("query store");
    let rows = query
        .snapshot_types("srv-a_4813_2026-10-19T03-14-05.briefcase")
        .expect("query");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].objects, 41_210);
    assert_eq!(rows[0].retained_bytes, Some(86_000_000));
}

/// The P1-7 write-path budget: 1M points in a few seconds.
#[test]
fn inserts_one_million_points_in_a_few_seconds() {
    let mut store = Store::open_in_memory().expect("open");
    let target = target(0);
    let descriptors: Vec<_> = (0..10)
        .map(|n| {
            let mut labels = BTreeMap::new();
            labels.insert("generation".to_owned(), format!("gen{n}"));
            SeriesDescriptor::new(target.clone(), "dotnet.gc.heap.size", labels, Unit::Bytes)
        })
        .collect();
    store
        .register_target(target.clone(), ts(BASE_NS))
        .expect("target");
    store.register_series(&descriptors).expect("series");

    let batches = 20;
    let batch_size = 50_000; // 1M points total
    let mut points = Vec::with_capacity(batch_size);
    let started = std::time::Instant::now();
    for batch in 0..batches {
        points.clear();
        for i in 0..batch_size {
            let n = (batch * batch_size + i) as i64;
            points.push(point(
                descriptors[n as usize % descriptors.len()].id(),
                BASE_NS + n * 1_000_000, // 1 ms steps
                n as f64,
            ));
        }
        store.insert_points(&points).expect("batch insert");
    }
    let elapsed = started.elapsed();
    println!("1M points inserted in {elapsed:.2?}");
    assert!(
        elapsed < std::time::Duration::from_secs(10),
        "1M points took {elapsed:.2?}; the few-seconds budget is blown"
    );

    // The data actually landed, in order.
    let first = descriptors[0].id();
    let read = store
        .points(first, ts(0)..ts(i64::MAX))
        .expect("range query");
    assert_eq!(read.len(), batches * batch_size / descriptors.len());
    assert!(
        read.windows(2).all(|pair| pair[0].ts < pair[1].ts),
        "time-ordered"
    );
}

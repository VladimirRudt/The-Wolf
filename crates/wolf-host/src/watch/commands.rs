//! The watch view's `:` command line: every feature the CLI and the MCP server expose,
//! one keystroke away. Commands either become a storage query (answered by the writer,
//! the only safe reader while the host runs), a background job (heap analysis on
//! `.briefcase` files, allocation sampling — too slow for the draw loop), or render
//! immediately from the tapped state (help, metrics).
//!
//! File arguments default to the snapshots taken this session: `open` opens the latest
//! one, `diff` diffs the latest two. Relative names resolve against the session's
//! artifact directory first, then the working directory.

use std::path::{Path, PathBuf};

use wolf_briefcase::{Briefcase, Sidecar};

/// One parsed `:` command.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Command {
    Help,
    /// Every target in the store (`list_targets`).
    Targets,
    /// Events of the focused target (`list_events`).
    Events {
        minutes: u64,
    },
    /// Lifecycle markers of the focused target (`list_markers`).
    Markers {
        minutes: u64,
    },
    /// One metric's series of the focused target (`get_series`).
    Series {
        metric: String,
        generation: Option<String>,
        minutes: u64,
    },
    /// The tapped series of the focused target (helps `series`).
    Metrics,
    /// The situation report of the focused target (`situation`).
    Situation {
        minutes: u64,
    },
    /// Heap snapshot of the focused target (`take_snapshot`; the `s` key).
    Snapshot,
    /// Allocation sampling of the focused target (`allocs`).
    Allocs {
        seconds: u64,
    },
    /// The artifact index (`snapshot_summary` discovery).
    Snapshots,
    /// Summary, top types, top dominators (`open`).
    Open {
        file: Option<String>,
    },
    /// Top types of a snapshot (`top_types`).
    Types {
        file: Option<String>,
        retained: bool,
        top: usize,
    },
    /// Top dominator objects of a snapshot (`top_dominators`).
    Dominators {
        file: Option<String>,
        top: usize,
    },
    /// Type growth between two snapshots (`diff_snapshots`).
    Diff {
        a: Option<String>,
        b: Option<String>,
        top: usize,
    },
    /// Why a type is alive (`path_to_root`).
    Path {
        file: Option<String>,
        type_name: String,
    },
    /// Compute the analysis sidecar (`analyze`).
    Analyze {
        file: Option<String>,
    },
}

const DEFAULT_MINUTES: u64 = 60;
const DEFAULT_ALLOCS_SECONDS: u64 = 30;

/// The commands, for the `help` output and the idle panel.
pub(crate) fn help_lines() -> Vec<String> {
    vec![
        "store (answered by the writer; sees flushed batches only):".to_owned(),
        "  targets                    observed targets".to_owned(),
        "  events [min]               events of the focused target".to_owned(),
        "  markers [min]              lifecycle markers (attach, snapshots, losses)".to_owned(),
        "  series <metric> [gen] [min]  points of one metric (see `metrics`)".to_owned(),
        "  situation [min]            compact report on the focused target".to_owned(),
        "  snapshots                  the artifact index".to_owned(),
        "actions (focused target):".to_owned(),
        "  snapshot                   heap snapshot → .briefcase (also: `s`)".to_owned(),
        "  allocs [seconds]           allocation sampling: top types and stacks".to_owned(),
        "snapshot files (default: the session's snapshots):".to_owned(),
        "  open [file]                summary, top types, top dominators".to_owned(),
        "  types [file] [retained] [n]  top types by shallow (or retained) size".to_owned(),
        "  dominators [file] [n]      objects with the largest retained subtrees".to_owned(),
        "  diff [a] [b] [n]           type growth between two snapshots".to_owned(),
        "  path [file] <type>         the reference chain keeping a type alive".to_owned(),
        "  analyze [file]             compute dominators/retained (the .analysis sidecar)"
            .to_owned(),
        "other:".to_owned(),
        "  metrics                    the focused target's tapped series".to_owned(),
        "  help                       this text".to_owned(),
    ]
}

/// Parses one command line (the text after `:`). Arguments split on whitespace; minutes
/// and counts must be plain numbers.
pub(crate) fn parse(input: &str) -> Result<Command, String> {
    let mut words = input.split_whitespace();
    let Some(head) = words.next() else {
        return Err("empty command — try `help`".to_owned());
    };
    let rest: Vec<&str> = words.collect();
    let minutes = |rest: &[&str]| match rest {
        [] => Ok(DEFAULT_MINUTES),
        [value] => value
            .parse::<u64>()
            .map_err(|_| format!("{value:?} is not a number of minutes")),
        _ => Err(format!("too many arguments: {}", rest.join(" "))),
    };
    let top = |rest: &[&str], default| match rest {
        [] => Ok(default),
        [value] => value
            .parse::<usize>()
            .map_err(|_| format!("{value:?} is not a count")),
        _ => Err(format!("too many arguments: {}", rest.join(" "))),
    };
    let file = |rest: &[&str]| match rest {
        [] => Ok(None),
        [file] => Ok(Some((*file).to_owned())),
        _ => Err(format!("too many arguments: {}", rest.join(" "))),
    };
    match head {
        "help" | "?" => Ok(Command::Help),
        "targets" => Ok(Command::Targets),
        "events" => minutes(&rest).map(|minutes| Command::Events { minutes }),
        "markers" => minutes(&rest).map(|minutes| Command::Markers { minutes }),
        "series" => match rest.as_slice() {
            [metric] => Ok(Command::Series {
                metric: (*metric).to_owned(),
                generation: None,
                minutes: DEFAULT_MINUTES,
            }),
            [metric, generation] if generation.parse::<u64>().is_err() => Ok(Command::Series {
                metric: (*metric).to_owned(),
                generation: Some((*generation).to_owned()),
                minutes: DEFAULT_MINUTES,
            }),
            [metric, minutes] => Ok(Command::Series {
                metric: (*metric).to_owned(),
                generation: None,
                minutes: minutes
                    .parse()
                    .map_err(|_| format!("{minutes:?} is not a number of minutes"))?,
            }),
            [metric, generation, minutes] => Ok(Command::Series {
                metric: (*metric).to_owned(),
                generation: Some((*generation).to_owned()),
                minutes: minutes
                    .parse()
                    .map_err(|_| format!("{minutes:?} is not a number of minutes"))?,
            }),
            _ => Err("usage: series <metric> [generation] [minutes]".to_owned()),
        },
        "metrics" => Ok(Command::Metrics),
        "situation" => minutes(&rest).map(|minutes| Command::Situation { minutes }),
        "snapshot" => Ok(Command::Snapshot),
        "allocs" => match rest.as_slice() {
            [] => Ok(Command::Allocs {
                seconds: DEFAULT_ALLOCS_SECONDS,
            }),
            [seconds] => seconds
                .parse::<u64>()
                .map(|seconds| Command::Allocs {
                    seconds: seconds.clamp(1, 3600),
                })
                .map_err(|_| format!("{seconds:?} is not a number of seconds")),
            _ => Err(format!("too many arguments: {}", rest.join(" "))),
        },
        "snapshots" => Ok(Command::Snapshots),
        "open" => file(&rest).map(|file| Command::Open { file }),
        "types" => match rest.as_slice() {
            [] => Ok(Command::Types {
                file: None,
                retained: false,
                top: 20,
            }),
            [a] if *a == "retained" || *a == "shallow" => Ok(Command::Types {
                file: None,
                retained: *a == "retained",
                top: 20,
            }),
            [a] => Ok(Command::Types {
                file: Some((*a).to_owned()),
                retained: false,
                top: 20,
            }),
            [a, b] if *a == "retained" || *a == "shallow" => {
                top(&rest[1..], 20).map(|top| Command::Types {
                    file: None,
                    retained: *a == "retained",
                    top,
                })
            }
            [a, b] if *b == "retained" || *b == "shallow" => Ok(Command::Types {
                file: Some((*a).to_owned()),
                retained: *b == "retained",
                top: 20,
            }),
            [a, _b] => top(&rest[1..], 20).map(|top| Command::Types {
                file: Some((*a).to_owned()),
                retained: false,
                top,
            }),
            [a, b, _c] => {
                let retained = match *b {
                    "retained" => true,
                    "shallow" => false,
                    _ => return Err(format!("expected `retained` or `shallow`, got {b:?}")),
                };
                top(&rest[2..], 20).map(|top| Command::Types {
                    file: Some((*a).to_owned()),
                    retained,
                    top,
                })
            }
            _ => Err("usage: types [file] [retained|shallow] [n]".to_owned()),
        },
        "dominators" | "doms" => match rest.as_slice() {
            [] => Ok(Command::Dominators {
                file: None,
                top: 10,
            }),
            [a] if a.parse::<usize>().is_ok() => {
                top(&rest, 10).map(|top| Command::Dominators { file: None, top })
            }
            [a] => Ok(Command::Dominators {
                file: Some((*a).to_owned()),
                top: 10,
            }),
            [a, _b] => top(&rest[1..], 10).map(|top| Command::Dominators {
                file: Some((*a).to_owned()),
                top,
            }),
            _ => Err("usage: dominators [file] [n]".to_owned()),
        },
        "diff" => match rest.as_slice() {
            [] => Ok(Command::Diff {
                a: None,
                b: None,
                top: 15,
            }),
            [a, b] if a.parse::<usize>().is_err() => Ok(Command::Diff {
                a: Some((*a).to_owned()),
                b: Some((*b).to_owned()),
                top: 15,
            }),
            [_n] => top(&rest, 15).map(|top| Command::Diff {
                a: None,
                b: None,
                top,
            }),
            [a, b, _n] => top(&rest[2..], 15).map(|top| Command::Diff {
                a: Some((*a).to_owned()),
                b: Some((*b).to_owned()),
                top,
            }),
            _ => Err("usage: diff [a] [b] [n]".to_owned()),
        },
        "path" => match rest.as_slice() {
            [type_name] => Ok(Command::Path {
                file: None,
                type_name: (*type_name).to_owned(),
            }),
            [file, type_name] => Ok(Command::Path {
                file: Some((*file).to_owned()),
                type_name: (*type_name).to_owned(),
            }),
            _ => Err("usage: path [file] <type>".to_owned()),
        },
        "analyze" => file(&rest).map(|file| Command::Analyze { file }),
        other => Err(format!("unknown command {other:?} — try `help`")),
    }
}

/// Resolves a file argument: as given when it exists, else under the artifact
/// directory (where this session's snapshots land).
pub(crate) fn resolve_file(arg: &str, artifact_dir: &Path) -> Result<PathBuf, String> {
    let path = PathBuf::from(arg);
    if path.is_absolute() || path.exists() {
        return Ok(path);
    }
    let under_artifacts = artifact_dir.join(&path);
    if under_artifacts.exists() {
        return Ok(under_artifacts);
    }
    Err(format!(
        "no such file: {arg:?} (also not under {})",
        artifact_dir.display()
    ))
}

// ---- Snapshot file jobs (run on a worker thread; they walk whole heaps) ----

/// `open`: summary, top types by shallow size, top types and dominators by retained
/// size. Computes the analysis sidecar on demand when it is missing.
pub(crate) fn open_lines(file: &Path, top: usize) -> Result<Vec<String>, String> {
    let briefcase = open_briefcase(file)?;
    let mut lines = summary_lines(file, &briefcase);

    let mut stats = wolf_analysis::type_stats(&briefcase, None);
    stats.sort_by_key(|row| std::cmp::Reverse(row.shallow_bytes));
    lines.push(String::new());
    lines.push("TOP TYPES BY SHALLOW SIZE".to_owned());
    lines.push(type_header());
    lines.extend(type_rows(stats.iter().take(top)));

    let retained = retained_column(file, &briefcase)?;
    let mut by_retained = wolf_analysis::type_stats(&briefcase, Some(&retained));
    by_retained.sort_by_key(|row| std::cmp::Reverse(row.retained_bytes.unwrap_or(0)));
    lines.push(String::new());
    lines.push("TOP TYPES BY RETAINED SIZE".to_owned());
    lines.push(type_header());
    lines.extend(type_rows(by_retained.iter().take(top)));

    let mut dominators: Vec<(usize, u64)> = retained.iter().copied().enumerate().collect();
    dominators.sort_by_key(|&(_, bytes)| std::cmp::Reverse(bytes));
    lines.push(String::new());
    lines.push("TOP DOMINATORS".to_owned());
    lines.push(dominator_header());
    lines.extend(dominator_rows(
        dominators.iter().take(top).copied(),
        &briefcase,
    ));
    Ok(lines)
}

/// `types`: top types by shallow (default) or retained size.
pub(crate) fn types_lines(file: &Path, retained: bool, top: usize) -> Result<Vec<String>, String> {
    let briefcase = open_briefcase(file)?;
    let retained_column = if retained {
        Some(retained_column(file, &briefcase)?)
    } else {
        None
    };
    let mut stats = wolf_analysis::type_stats(&briefcase, retained_column.as_deref());
    if retained {
        stats.sort_by_key(|row| std::cmp::Reverse(row.retained_bytes.unwrap_or(0)));
    } else {
        stats.sort_by_key(|row| std::cmp::Reverse(row.shallow_bytes));
    }
    let mut lines = vec![format!(
        "top {top} types of {} by {} size",
        file.display(),
        if retained { "retained" } else { "shallow" },
    )];
    lines.push(type_header());
    lines.extend(type_rows(stats.iter().take(top)));
    Ok(lines)
}

/// `dominators`: the individual objects with the largest retained subtrees.
pub(crate) fn dominators_lines(file: &Path, top: usize) -> Result<Vec<String>, String> {
    let briefcase = open_briefcase(file)?;
    let retained = retained_column(file, &briefcase)?;
    let mut dominators: Vec<(usize, u64)> = retained.iter().copied().enumerate().collect();
    dominators.sort_by_key(|&(_, bytes)| std::cmp::Reverse(bytes));
    let mut lines = vec![format!("top {top} dominators of {}", file.display())];
    lines.push(dominator_header());
    lines.extend(dominator_rows(
        dominators.iter().take(top).copied(),
        &briefcase,
    ));
    Ok(lines)
}

/// `diff`: type growth between two snapshots, ranked by retained delta when both sides
/// have (or get) analysis sidecars, else by shallow delta.
pub(crate) fn diff_lines(a: &Path, b: &Path, top: usize) -> Result<Vec<String>, String> {
    let briefcase_a = open_briefcase(a)?;
    let briefcase_b = open_briefcase(b)?;
    let retained_a = retained_column(a, &briefcase_a)?;
    let retained_b = retained_column(b, &briefcase_b)?;
    let mut rows = wolf_analysis::diff(
        &briefcase_a,
        &briefcase_b,
        Some(&retained_a),
        Some(&retained_b),
    );
    rows.retain(|row| {
        row.objects_delta() > 0
            || row.shallow_delta() > 0
            || row.retained_delta().is_some_and(|delta| delta > 0)
    });
    rows.sort_by_key(|row| {
        std::cmp::Reverse((
            row.retained_delta().expect("both sides analyzed"),
            row.objects_delta(),
        ))
    });

    let heap = |briefcase: &Briefcase| {
        (0..briefcase.object_count())
            .map(|i| briefcase.size_of(i))
            .sum::<u64>()
    };
    let (heap_a, heap_b) = (heap(&briefcase_a), heap(&briefcase_b));
    let mut lines = vec![
        format!("diff {} → {}", a.display(), b.display()),
        format!(
            "heap {} → {} ({})",
            human_bytes(heap_a),
            human_bytes(heap_b),
            human_delta(heap_b as i64 - heap_a as i64),
        ),
        format!(
            "{:>12} {:>12} {:>12}  TYPE",
            "OBJECTS Δ", "SHALLOW Δ", "RETAINED Δ"
        ),
    ];
    for row in rows.iter().take(top) {
        lines.push(format!(
            "{:>+12} {:>12} {:>12}  {}",
            row.objects_delta(),
            human_delta(row.shallow_delta()),
            row.retained_delta().map_or("-".to_owned(), human_delta),
            row.name,
        ));
    }
    if rows.is_empty() {
        lines.push("(no type grew)".to_owned());
    }
    Ok(lines)
}

/// `path`: the shortest reference chain from a GC root to the type's largest object.
pub(crate) fn path_lines(file: &Path, type_name: &str) -> Result<Vec<String>, String> {
    let briefcase = open_briefcase(file)?;
    // Analyze on demand (like the MCP tool): a path query must not fail just because
    // nobody ran `analyze` yet.
    let sidecar_path = wolf_analysis::sidecar_path(file);
    if !sidecar_path.exists() {
        wolf_analysis::write_analysis(&briefcase, &sidecar_path)
            .map_err(|error| format!("analyze {}: {error}", file.display()))?;
    }
    let sidecar = Sidecar::open(&sidecar_path)
        .map_err(|error| format!("{}: {error}", sidecar_path.display()))?;
    let Some(path) = wolf_analysis::path_to_root(&briefcase, &sidecar, type_name) else {
        return Err(format!(
            "no path: type {type_name:?} not found, or unreachable in the snapshot"
        ));
    };
    let root = path.root_kind.map(root_kind_name).unwrap_or("unknown root");
    let mut lines = vec![format!("why {type_name} is alive:")];
    for (i, step) in path.steps.iter().enumerate() {
        let prefix = if i == 0 {
            format!("  {root} → ")
        } else {
            format!("  {}→ ", "  ".repeat(i))
        };
        lines.push(format!(
            "{prefix}{} @ {:#x} ({} shallow)",
            step.type_name,
            step.address,
            human_bytes(step.shallow_bytes),
        ));
    }
    Ok(lines)
}

/// `analyze`: compute dominators, retained sizes and BFS parents into the sidecar.
pub(crate) fn analyze_lines(file: &Path) -> Result<Vec<String>, String> {
    let briefcase = open_briefcase(file)?;
    let sidecar_path = wolf_analysis::sidecar_path(file);
    let started = std::time::Instant::now();
    let bytes = wolf_analysis::write_analysis(&briefcase, &sidecar_path)
        .map_err(|error| format!("analyze {}: {error}", file.display()))?;
    Ok(vec![format!(
        "analyzed {} objects in {:?}; wrote {} ({:.1} MB)",
        briefcase.object_count(),
        started.elapsed(),
        sidecar_path.display(),
        bytes as f64 / 1e6,
    )])
}

/// The snapshot's summary: who, when, how big, what the capture cost, type quality.
fn summary_lines(file: &Path, briefcase: &Briefcase) -> Vec<String> {
    let metadata: serde_json::Value =
        serde_json::from_str(briefcase.metadata()).unwrap_or_else(|_| serde_json::json!({}));
    let heap: u64 = (0..briefcase.object_count())
        .map(|i| briefcase.size_of(i))
        .sum();
    let mut lines = vec![
        format!(
            "{}: {} objects, {} edges, {} types, heap {}",
            file.display(),
            briefcase.object_count(),
            briefcase.edge_targets().len(),
            briefcase.type_count(),
            human_bytes(heap),
        ),
        format!(
            "target {} on {}, captured {} ns, dump GC #{}, pause {:.1} ms, reason {:?}",
            metadata["target_id"].as_str().unwrap_or("?"),
            metadata["host"].as_str().unwrap_or("?"),
            metadata["captured_ns"],
            metadata["gc_number"],
            metadata["pause_ms"].as_f64().unwrap_or(0.0),
            metadata["reason"].as_str().unwrap_or("?"),
        ),
    ];
    let unknown = metadata["unknown_type_objects"].as_u64().unwrap_or(0);
    if unknown > 0 {
        lines.push(format!(
            "warning: {unknown} objects have unknown types (!unknown:<methodtable>); another \
             tracing session likely held the runtime's Type keyword during the capture — \
             docs/collector-dotnet.md §6.2"
        ));
    }
    lines
}

fn open_briefcase(file: &Path) -> Result<Briefcase, String> {
    Briefcase::open(file).map_err(|error| format!("{}: {error}", file.display()))
}

/// Retained sizes of one briefcase, from the sidecar or a fresh analysis (which also
/// writes the sidecar for the next caller).
fn retained_column(file: &Path, briefcase: &Briefcase) -> Result<Vec<u64>, String> {
    let sidecar_path = wolf_analysis::sidecar_path(file);
    if let Ok(sidecar) = Sidecar::open(&sidecar_path) {
        return Ok(sidecar.retained().to_vec());
    }
    let analysis = wolf_analysis::analyze(briefcase);
    let retained = analysis.retained.clone();
    wolf_analysis::write_analysis(briefcase, &sidecar_path)
        .map_err(|error| format!("analyze {}: {error}", file.display()))?;
    Ok(retained)
}

fn type_header() -> String {
    format!(
        "{:>12} {:>12} {:>12}  TYPE",
        "OBJECTS", "SHALLOW", "RETAINED"
    )
}

fn type_rows<'a>(rows: impl Iterator<Item = &'a wolf_analysis::TypeStats>) -> Vec<String> {
    rows.map(|row| {
        format!(
            "{:>12} {:>12} {:>12}  {}",
            row.objects,
            human_bytes(row.shallow_bytes),
            row.retained_bytes.map_or("-".to_owned(), human_bytes),
            row.name,
        )
    })
    .collect()
}

fn dominator_header() -> String {
    format!(
        "{:>18} {:>12} {:>12}  TYPE",
        "ADDRESS", "SHALLOW", "RETAINED"
    )
}

fn dominator_rows(rows: impl Iterator<Item = (usize, u64)>, briefcase: &Briefcase) -> Vec<String> {
    rows.map(|(object, retained)| {
        format!(
            "{:#18x} {:>12} {:>12}  {}",
            briefcase.obj_address()[object],
            human_bytes(briefcase.size_of(object)),
            human_bytes(retained),
            briefcase.type_name(briefcase.obj_type()[object]),
        )
    })
    .collect()
}

fn root_kind_name(kind: u8) -> &'static str {
    match kind {
        wolf_briefcase::ROOT_STACK => "stack root",
        wolf_briefcase::ROOT_HANDLE => "handle root",
        wolf_briefcase::ROOT_FINALIZER => "finalizer root",
        wolf_briefcase::ROOT_STATIC => "static root",
        _ => "root",
    }
}

fn human_bytes(bytes: u64) -> String {
    const MIB: u64 = 1 << 20;
    const KIB: u64 = 1 << 10;
    if bytes >= MIB {
        format!("{:.1} MB", bytes as f64 / MIB as f64)
    } else if bytes >= KIB {
        format!("{:.1} KB", bytes as f64 / KIB as f64)
    } else {
        format!("{bytes} B")
    }
}

fn human_delta(delta: i64) -> String {
    let sign = if delta < 0 { "-" } else { "+" };
    format!("{sign}{}", human_bytes(delta.unsigned_abs()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_bare_commands() {
        assert_eq!(parse("help"), Ok(Command::Help));
        assert_eq!(parse("targets"), Ok(Command::Targets));
        assert_eq!(parse("snapshot"), Ok(Command::Snapshot));
        assert_eq!(parse("metrics"), Ok(Command::Metrics));
        assert_eq!(parse("snapshots"), Ok(Command::Snapshots));
        assert_eq!(
            parse("events"),
            Ok(Command::Events {
                minutes: DEFAULT_MINUTES
            })
        );
        assert_eq!(
            parse("allocs"),
            Ok(Command::Allocs {
                seconds: DEFAULT_ALLOCS_SECONDS
            })
        );
    }

    #[test]
    fn parses_arguments() {
        assert_eq!(parse("events 30"), Ok(Command::Events { minutes: 30 }));
        assert_eq!(
            parse("series dotnet.gc.heap.size gen2 15"),
            Ok(Command::Series {
                metric: "dotnet.gc.heap.size".to_owned(),
                generation: Some("gen2".to_owned()),
                minutes: 15,
            })
        );
        assert_eq!(
            parse("series dotnet.heap.total"),
            Ok(Command::Series {
                metric: "dotnet.heap.total".to_owned(),
                generation: None,
                minutes: DEFAULT_MINUTES,
            })
        );
        assert_eq!(
            parse("types retained 5"),
            Ok(Command::Types {
                file: None,
                retained: true,
                top: 5,
            })
        );
        assert_eq!(
            parse("types heap.briefcase 10"),
            Ok(Command::Types {
                file: Some("heap.briefcase".to_owned()),
                retained: false,
                top: 10,
            })
        );
        assert_eq!(
            parse("path App.OrderView"),
            Ok(Command::Path {
                file: None,
                type_name: "App.OrderView".to_owned(),
            })
        );
        assert_eq!(
            parse("diff a.briefcase b.briefcase"),
            Ok(Command::Diff {
                a: Some("a.briefcase".to_owned()),
                b: Some("b.briefcase".to_owned()),
                top: 15,
            })
        );
    }

    #[test]
    fn rejects_bad_input() {
        assert!(parse("").is_err());
        assert!(parse("frobnicate").is_err());
        assert!(parse("events soon").is_err());
        assert!(parse("series").is_err());
        assert!(parse("path").is_err());
        assert!(parse("diff one.briefcase").is_err());
    }
}

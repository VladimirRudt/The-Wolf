//! The read loop every EventPipe session shares (D13): blocking chunks straight into the
//! parser's buffer, one callback per parsed event, one per committed chunk for
//! bookkeeping and early stops (the heap dump ends at its dump GC; a telemetry session
//! stops when the writer is gone). Used by the telemetry session, the heap-dump capture
//! and the allocation sampler — three callers, one loop.

use std::io;

use wolf_ipc::EventSession;
use wolf_nettrace::{Event, NettraceParser, ParseError, Stats};

/// Why a session's read loop ended (`target.detached` / `session.lost` reasons, §2).
#[derive(Debug)]
pub enum StreamEnd {
    /// The caller's callback returned [`Flow::Stop`] (e.g. the dump GC completed, or the
    /// writer is gone and there is nothing left to decode for).
    Stopped,
    /// End of stream: the process exited or the session was stopped.
    StreamClosed,
    /// Corrupt stream; no resync is possible (`docs/collector-dotnet.md` §3.1).
    ParseError(ParseError),
    Io(io::Error),
}

impl std::fmt::Display for StreamEnd {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stopped => write!(f, "stopped by the reader"),
            Self::StreamClosed => write!(f, "stream closed"),
            Self::ParseError(e) => write!(f, "corrupt stream: {e}"),
            Self::Io(e) => write!(f, "stream error: {e}"),
        }
    }
}

/// What the callback wants after one pump: keep reading, or end the loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Flow {
    Continue,
    Stop,
}

/// One pump of the read loop.
#[derive(Debug)]
pub enum Pump<'a> {
    /// A freshly parsed event.
    Event(Event<'a>),
    /// A chunk was committed: its byte count and the parser's cumulative stats.
    Chunk(usize, Stats),
}

/// Reads `session` into `parser` until the stream ends, a read fails, the stream proves
/// corrupt, or `on_pump` returns [`Flow::Stop`]. A stop requested from
/// [`Pump::Event`] takes effect after the current chunk is parsed.
pub fn read_stream(
    session: &mut EventSession,
    parser: &mut NettraceParser,
    on_pump: &mut impl FnMut(Pump<'_>) -> Flow,
) -> StreamEnd {
    loop {
        match session.read_chunk(parser.spare()) {
            Ok(0) => return StreamEnd::StreamClosed,
            Ok(n) => {
                let mut flow = Flow::Continue;
                let result = parser.commit(n, |event| {
                    if on_pump(Pump::Event(event)) == Flow::Stop {
                        flow = Flow::Stop;
                    }
                });
                if let Err(error) = result {
                    return StreamEnd::ParseError(error);
                }
                if flow == Flow::Stop || on_pump(Pump::Chunk(n, parser.stats())) == Flow::Stop {
                    return StreamEnd::Stopped;
                }
            }
            Err(error) => return StreamEnd::Io(error),
        }
    }
}

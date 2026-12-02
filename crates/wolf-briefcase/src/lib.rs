//! Writer and memory-mapped reader for .briefcase heap snapshot files.

mod spool;

pub use spool::{
    SpoolCcw, SpoolDependentHandle, SpoolEdge, SpoolGenerationRange, SpoolNode, SpoolRcw,
    SpoolReader, SpoolRecord, SpoolRootEdge, SpoolStaticVar, SpoolType, SpoolWriter,
};

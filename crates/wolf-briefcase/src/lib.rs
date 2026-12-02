//! Writer and memory-mapped reader for .briefcase heap snapshot files.

mod build;
mod read;
mod spool;

pub use build::{
    BuildInfo, BuildStats, MAGIC, ROOT_FINALIZER, ROOT_HANDLE, ROOT_OTHER, ROOT_STACK, ROOT_STATIC,
    VERSION, briefcase_file_name, build_briefcase,
};
pub use read::{Briefcase, ReadError, RootEntry, SizeOverflow, validate};
pub use spool::{
    SpoolCcw, SpoolDependentHandle, SpoolEdge, SpoolGenerationRange, SpoolNode, SpoolRcw,
    SpoolReader, SpoolRecord, SpoolRootEdge, SpoolStaticVar, SpoolType, SpoolWriter,
};

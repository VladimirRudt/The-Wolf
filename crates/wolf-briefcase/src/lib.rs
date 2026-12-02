//! Writer and memory-mapped reader for .briefcase heap snapshot files and their
//! analysis sidecars (`docs/briefcase-format.md`).

mod build;
mod read;
mod sidecar;
mod spool;

pub use build::{
    BuildInfo, BuildStats, ContainerCounts, FLAG_ANALYSIS, MAGIC, ROOT_FINALIZER, ROOT_HANDLE,
    ROOT_OTHER, ROOT_STACK, ROOT_STATIC, VERSION, briefcase_file_name, build_briefcase,
};
pub use read::{Briefcase, ReadError, RootEntry, SizeOverflow, validate};
pub use sidecar::{Sidecar, VIRTUAL_ROOT, write_sidecar};
pub use spool::{
    SpoolCcw, SpoolDependentHandle, SpoolEdge, SpoolGenerationRange, SpoolNode, SpoolRcw,
    SpoolReader, SpoolRecord, SpoolRootEdge, SpoolStaticVar, SpoolType, SpoolWriter,
};

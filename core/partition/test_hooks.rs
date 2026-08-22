//! Test-only observation points for native time-partition durability checks.
//!
//! The production engine does not compile this module. The readiness harness
//! uses these points to stop a child process at an exact durable state instead
//! of racing a timer against filesystem operations.

use crate::{sync::Arc, Result};

/// A stable boundary in a partition group commit or range-file retirement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartitionTestPoint {
    /// Every participant WAL contains its uncommitted final frame.
    ParticipantsPrepared,
    /// Parent directories for newly created participant WALs are durable.
    ParticipantDirectoriesSynced,
    /// The commit manifest payload was written to its temporary file.
    ManifestWritten,
    /// The temporary commit manifest was synced, but is not published yet.
    ManifestSynced,
    /// The manifest rename succeeded. Recovery can now observe the decision.
    DecisionPublished,
    /// The directory containing the published decision was synced.
    DecisionDurable,
    /// One participant WAL has received and synced its commit frame.
    ParticipantFinished { index: usize },
    /// The published manifest was truncated, but that clear is not synced yet.
    ManifestCleared,
    /// The empty manifest was synced and cannot replay again after a crash.
    ManifestClearDurable,
    /// A range file was hidden from new process-local snapshots.
    PartitionHidden,
    /// The range database was renamed to its retirement tombstone.
    PartitionRenamed,
    /// The directory containing the retirement rename was synced.
    PartitionRetirementDurable,
    /// The WAL, shared-memory file, and retirement tombstone were removed.
    PartitionFilesRemoved,
    /// The final directory sync and in-memory catalog removal completed.
    PartitionRetirementFinished,
}

impl PartitionTestPoint {
    /// Stable command-line name used in reports and reproduction commands.
    pub const fn name(self) -> &'static str {
        match self {
            Self::ParticipantsPrepared => "participants-prepared",
            Self::ParticipantDirectoriesSynced => "participant-directories-synced",
            Self::ManifestWritten => "manifest-written",
            Self::ManifestSynced => "manifest-synced",
            Self::DecisionPublished => "decision-published",
            Self::DecisionDurable => "decision-durable",
            Self::ParticipantFinished { .. } => "participant-finished",
            Self::ManifestCleared => "manifest-cleared",
            Self::ManifestClearDurable => "manifest-clear-durable",
            Self::PartitionHidden => "partition-hidden",
            Self::PartitionRenamed => "partition-renamed",
            Self::PartitionRetirementDurable => "partition-retirement-durable",
            Self::PartitionFilesRemoved => "partition-files-removed",
            Self::PartitionRetirementFinished => "partition-retirement-finished",
        }
    }
}

/// Callback installed by a test harness on one logical database.
///
/// Implementations may block (so a parent can kill the process) or return an
/// injected error. Callbacks must not call back into the same database.
pub trait PartitionTestHook: std::fmt::Debug + Send + Sync {
    fn at_point(&self, point: PartitionTestPoint) -> Result<()>;
}

pub(crate) type SharedPartitionTestHook = Arc<dyn PartitionTestHook>;

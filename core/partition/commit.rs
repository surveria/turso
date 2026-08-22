//! Crash-safe commit coordination for one logical database spread over time-range
//! SQLite database files.
//!
//! Participant WALs first persist frames without a commit marker. A small
//! manifest then records the committed form of each participant's final frame.
//! Once that manifest is synced, the transaction is committed: normal execution
//! patches and syncs every WAL, while open-time recovery repeats the same writes
//! after a crash. The patch operation is idempotent.

use crate::io::{Completion, File, FileSyncType, OpenFlags, IO};
#[cfg(feature = "test_helper")]
use crate::partition::{PartitionTestPoint, SharedPartitionTestHook};
use crate::storage::pager::{Pager, WalGroupCommitPatch};
use crate::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use crate::{Buffer, CompletionError, IOResult, LimboError, Result};
use std::path::{Path, PathBuf};

use super::{PartitionRange, PartitionRecoveryPaths};

const MANIFEST_MAGIC: [u8; 8] = *b"TRSOPTC1";
const LEGACY_MANIFEST_VERSION: u32 = 1;
const MANIFEST_VERSION: u32 = 2;
const MANIFEST_END_MAGIC: u32 = 0x3154_4350;
const MANIFEST_HEADER_SIZE: usize = 16;
const MANIFEST_ENTRY_HEADER_SIZE: usize = 32;
const MANIFEST_FOOTER_SIZE: usize = 8;
const MAX_MANIFEST_SIZE: u64 = 512 * 1024 * 1024;
const MAX_MANIFEST_ENTRIES: usize = 1_000_000;
const WAL_FRAME_HEADER_SIZE: usize = 24;
const MIN_SQLITE_PAGE_SIZE: usize = 512;
const MAX_SQLITE_PAGE_SIZE: usize = 65_536;

pub(crate) fn manifest_path(database_path: &str) -> String {
    format!("{database_path}-partition-commit")
}

fn manifest_temp_path(database_path: &str) -> String {
    format!("{database_path}-partition-commit.tmp")
}

fn remove_if_present(io: &Arc<dyn IO>, path: &str) -> Result<()> {
    match io.remove_file(path) {
        Ok(())
        | Err(LimboError::CompletionError(CompletionError::IOError(
            std::io::ErrorKind::NotFound,
            _,
        ))) => Ok(()),
        Err(error) => Err(error),
    }
}

#[derive(Clone, Debug)]
pub(crate) struct WalGroupCommitEntry {
    pub wal_path: String,
    pub range: Option<PartitionRange>,
    pub patch: WalGroupCommitPatch,
}

#[derive(Clone)]
pub(crate) struct GroupCommitPager {
    pub wal_path: String,
    pub range: Option<PartitionRange>,
    pub pager: Arc<Pager>,
}

impl std::fmt::Debug for GroupCommitPager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GroupCommitPager")
            .field("wal_path", &self.wal_path)
            .field("range", &self.range)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
enum LogicalCommitPhase {
    Preparing {
        index: usize,
    },
    SyncingParticipantDirectories {
        paths: Vec<String>,
        index: usize,
        completion: Option<Completion>,
    },
    PersistingManifest {
        writer: ManifestWriter,
    },
    FinishingPagers {
        index: usize,
    },
    ClearingManifest {
        clearer: ManifestClearer,
    },
    Done,
}

/// Re-entrant commit driver shared by the VDBE autocommit and explicit COMMIT
/// paths. It intentionally retains every pager lock until the durable decision
/// has been applied everywhere and cleared.
#[derive(Debug)]
pub(crate) struct LogicalGroupCommit {
    database_path: String,
    pagers: Vec<GroupCommitPager>,
    entries: Vec<WalGroupCommitEntry>,
    phase: LogicalCommitPhase,
    decision_durable: bool,
    #[cfg(feature = "test_helper")]
    test_hook: Option<SharedPartitionTestHook>,
}

impl LogicalGroupCommit {
    pub(crate) fn new(database_path: &str, mut pagers: Vec<GroupCommitPager>) -> Result<Self> {
        if pagers.is_empty() {
            return Err(LimboError::InternalError(
                "logical group commit requires at least one WAL pager".to_string(),
            ));
        }
        pagers.sort_by(|left, right| left.wal_path.cmp(&right.wal_path));
        for pair in pagers.windows(2) {
            if pair[0].wal_path == pair[1].wal_path {
                return Err(LimboError::InternalError(format!(
                    "logical group commit contains duplicate WAL path '{}'",
                    pair[0].wal_path
                )));
            }
        }
        for participant in &pagers {
            if !participant.pager.holds_write_lock() {
                return Err(LimboError::InternalError(format!(
                    "logical group commit participant '{}' has no write transaction",
                    participant.wal_path
                )));
            }
        }
        Ok(Self {
            database_path: database_path.to_string(),
            pagers,
            entries: Vec::new(),
            phase: LogicalCommitPhase::Preparing { index: 0 },
            decision_durable: false,
            #[cfg(feature = "test_helper")]
            test_hook: None,
        })
    }

    #[cfg(feature = "test_helper")]
    pub(crate) fn set_test_hook(&mut self, hook: Option<SharedPartitionTestHook>) {
        self.test_hook = hook;
    }

    pub(crate) fn step(
        &mut self,
        io: &Arc<dyn IO>,
        sync_type: FileSyncType,
    ) -> Result<IOResult<()>> {
        loop {
            match &mut self.phase {
                LogicalCommitPhase::Preparing { index } => {
                    while *index < self.pagers.len() {
                        let participant = &self.pagers[*index];
                        tracing::debug!(
                            index = *index,
                            count = self.pagers.len(),
                            wal_path = %participant.wal_path,
                            "preparing logical group commit participant"
                        );
                        match participant.pager.prepare_wal_group_commit()? {
                            IOResult::IO(completion) => return Ok(IOResult::IO(completion)),
                            IOResult::Done(patch) => {
                                tracing::debug!(
                                    index = *index,
                                    wal_path = %participant.wal_path,
                                    has_patch = patch.is_some(),
                                    "logical group commit participant prepared"
                                );
                                if let Some(patch) = patch {
                                    self.entries.push(WalGroupCommitEntry {
                                        wal_path: participant.wal_path.clone(),
                                        range: participant.range,
                                        patch,
                                    });
                                }
                                *index += 1;
                            }
                        }
                    }
                    if self.entries.is_empty() {
                        self.phase = LogicalCommitPhase::FinishingPagers { index: 0 };
                    } else {
                        #[cfg(feature = "test_helper")]
                        reach_test_point(
                            &self.test_hook,
                            PartitionTestPoint::ParticipantsPrepared,
                        )?;
                        tracing::debug!(
                            participant_count = self.pagers.len(),
                            patch_count = self.entries.len(),
                            "all logical group commit participants are prepared"
                        );
                        let mut seen = std::collections::BTreeSet::new();
                        let mut paths = Vec::new();
                        for entry in &self.entries {
                            let parent = std::path::Path::new(&entry.wal_path)
                                .parent()
                                .map(std::path::Path::to_path_buf)
                                .unwrap_or_default();
                            if seen.insert(parent) {
                                paths.push(entry.wal_path.clone());
                            }
                        }
                        self.phase = LogicalCommitPhase::SyncingParticipantDirectories {
                            paths,
                            index: 0,
                            completion: None,
                        };
                    }
                }
                LogicalCommitPhase::SyncingParticipantDirectories {
                    paths,
                    index,
                    completion,
                } => {
                    if let Some(pending) = completion.take() {
                        if !pending.finished() {
                            *completion = Some(pending.clone());
                            return Ok(io_pending(pending));
                        }
                        if !pending.succeeded() {
                            return Err(completion_error(
                                &pending,
                                "sync partition WAL parent directory",
                            ));
                        }
                        *index += 1;
                    }
                    if *index < paths.len() {
                        let pending = io.sync_parent_directory(
                            &paths[*index],
                            Completion::new_sync(|_| {}),
                            sync_type,
                        )?;
                        *completion = Some(pending.clone());
                        if !pending.finished() {
                            return Ok(io_pending(pending));
                        }
                        continue;
                    }
                    #[cfg(feature = "test_helper")]
                    reach_test_point(
                        &self.test_hook,
                        PartitionTestPoint::ParticipantDirectoriesSynced,
                    )?;
                    let writer = ManifestWriter::new(&self.database_path, &self.entries)?;
                    #[cfg(feature = "test_helper")]
                    let writer = {
                        let mut writer = writer;
                        writer.set_test_hook(self.test_hook.clone());
                        writer
                    };
                    self.phase = LogicalCommitPhase::PersistingManifest { writer };
                }
                LogicalCommitPhase::PersistingManifest { writer } => {
                    let result = match writer.step(io, sync_type) {
                        Ok(result) => result,
                        Err(error) if writer.decision_published() => {
                            self.decision_durable = true;
                            panic!(
                                "logical group commit manifest was published but its directory sync failed: {error}"
                            );
                        }
                        Err(error) => return Err(error),
                    };
                    if writer.decision_published() {
                        // Once rename succeeds, rolling back is no longer safe:
                        // this process and open-time recovery can observe the
                        // commit decision even while its directory fsync is in
                        // flight. A later failure must therefore be fatal.
                        self.decision_durable = true;
                    }
                    match result {
                        IOResult::IO(completion) => return Ok(IOResult::IO(completion)),
                        IOResult::Done(()) => {
                            tracing::debug!("logical group commit manifest is durable");
                            self.phase = LogicalCommitPhase::FinishingPagers { index: 0 };
                        }
                    }
                }
                LogicalCommitPhase::FinishingPagers { index } => {
                    while *index < self.pagers.len() {
                        tracing::debug!(
                            index = *index,
                            wal_path = %self.pagers[*index].wal_path,
                            "finishing logical group commit participant"
                        );
                        match self.pagers[*index].pager.finish_wal_group_commit() {
                            Ok(IOResult::IO(completion)) => {
                                return Ok(IOResult::IO(completion));
                            }
                            Ok(IOResult::Done(())) => {
                                #[cfg(feature = "test_helper")]
                                let finished = *index;
                                *index += 1;
                                #[cfg(feature = "test_helper")]
                                if let Err(error) = reach_test_point(
                                    &self.test_hook,
                                    PartitionTestPoint::ParticipantFinished { index: finished },
                                ) {
                                    if self.decision_durable {
                                        panic!(
                                            "logical group commit decision is durable but its test hook failed: {error}"
                                        );
                                    }
                                    return Err(error);
                                }
                            }
                            Err(error) if self.decision_durable => {
                                panic!(
                                    "logical group commit decision is durable but participant finalization failed: {error}"
                                );
                            }
                            Err(error) => return Err(error),
                        }
                    }
                    if self.decision_durable {
                        let clearer = ManifestClearer::new(&self.database_path);
                        #[cfg(feature = "test_helper")]
                        let clearer = {
                            let mut clearer = clearer;
                            clearer.set_test_hook(self.test_hook.clone());
                            clearer
                        };
                        self.phase = LogicalCommitPhase::ClearingManifest { clearer };
                    } else {
                        self.phase = LogicalCommitPhase::Done;
                    }
                }
                LogicalCommitPhase::ClearingManifest { clearer } => {
                    match clearer.step(io, sync_type) {
                        Ok(IOResult::IO(completion)) => return Ok(IOResult::IO(completion)),
                        Ok(IOResult::Done(())) => {
                            tracing::debug!("logical group commit manifest is durably cleared");
                            self.phase = LogicalCommitPhase::Done;
                        }
                        Err(error) => {
                            panic!(
                                "logical group commit is durable but its manifest could not be cleared: {error}"
                            );
                        }
                    }
                }
                LogicalCommitPhase::Done => return Ok(IOResult::Done(())),
            }
        }
    }

    pub(crate) fn into_pagers(self) -> Vec<GroupCommitPager> {
        self.pagers
    }

    pub(crate) fn decision_durable(&self) -> bool {
        self.decision_durable
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ManifestParticipant {
    /// Version 1 manifests predate configurable partition paths. Their
    /// partition identity is recovered from the strict legacy filename.
    LegacyV1,
    Main,
    Partition(PartitionRange),
}

#[derive(Clone, Debug)]
struct ManifestEntry {
    wal_path: String,
    participant: ManifestParticipant,
    offset: u64,
    frame: Arc<Buffer>,
}

fn encode_manifest(entries: &[WalGroupCommitEntry]) -> Result<Arc<Buffer>> {
    if entries.is_empty() {
        return Err(LimboError::InternalError(
            "logical group commit manifest cannot be empty".to_string(),
        ));
    }
    let entry_count = u32::try_from(entries.len()).map_err(|_| LimboError::TooBig)?;
    let mut total = MANIFEST_HEADER_SIZE
        .checked_add(MANIFEST_FOOTER_SIZE)
        .ok_or(LimboError::TooBig)?;
    for entry in entries {
        if let Some(range) = entry.range {
            range.validate()?;
        }
        total = total
            .checked_add(MANIFEST_ENTRY_HEADER_SIZE)
            .and_then(|size| size.checked_add(entry.wal_path.len()))
            .and_then(|size| size.checked_add(entry.patch.frame.len()))
            .ok_or(LimboError::TooBig)?;
    }
    if total as u64 > MAX_MANIFEST_SIZE {
        return Err(LimboError::TooBig);
    }

    let mut bytes = Vec::with_capacity(total);
    bytes.extend_from_slice(&MANIFEST_MAGIC);
    bytes.extend_from_slice(&MANIFEST_VERSION.to_le_bytes());
    bytes.extend_from_slice(&entry_count.to_le_bytes());
    for entry in entries {
        let path_len = u32::try_from(entry.wal_path.len()).map_err(|_| LimboError::TooBig)?;
        let frame_len = u32::try_from(entry.patch.frame.len()).map_err(|_| LimboError::TooBig)?;
        bytes.extend_from_slice(&path_len.to_le_bytes());
        bytes.extend_from_slice(&frame_len.to_le_bytes());
        bytes.extend_from_slice(&entry.patch.offset.to_le_bytes());
        let (range_start, range_end) = entry
            .range
            .map(|range| (range.start, range.end))
            .unwrap_or((0, 0));
        bytes.extend_from_slice(&range_start.to_le_bytes());
        bytes.extend_from_slice(&range_end.to_le_bytes());
        bytes.extend_from_slice(entry.wal_path.as_bytes());
        bytes.extend_from_slice(entry.patch.frame.as_slice());
    }
    let crc = crc32c::crc32c(&bytes);
    bytes.extend_from_slice(&crc.to_le_bytes());
    bytes.extend_from_slice(&MANIFEST_END_MAGIC.to_le_bytes());
    debug_assert_eq!(bytes.len(), total);
    Ok(Arc::new(Buffer::new(bytes)))
}

fn take_u32(bytes: &[u8], cursor: &mut usize) -> Result<u32> {
    let end = cursor.checked_add(4).ok_or_else(|| {
        LimboError::Corrupt("time partition commit manifest offset overflow".to_string())
    })?;
    let value = bytes.get(*cursor..end).ok_or_else(|| {
        LimboError::Corrupt("truncated time partition commit manifest".to_string())
    })?;
    *cursor = end;
    Ok(u32::from_le_bytes(value.try_into().unwrap()))
}

fn take_u64(bytes: &[u8], cursor: &mut usize) -> Result<u64> {
    let end = cursor.checked_add(8).ok_or_else(|| {
        LimboError::Corrupt("time partition commit manifest offset overflow".to_string())
    })?;
    let value = bytes.get(*cursor..end).ok_or_else(|| {
        LimboError::Corrupt("truncated time partition commit manifest".to_string())
    })?;
    *cursor = end;
    Ok(u64::from_le_bytes(value.try_into().unwrap()))
}

fn take_i64(bytes: &[u8], cursor: &mut usize) -> Result<i64> {
    let end = cursor.checked_add(8).ok_or_else(|| {
        LimboError::Corrupt("time partition commit manifest offset overflow".to_string())
    })?;
    let value = bytes.get(*cursor..end).ok_or_else(|| {
        LimboError::Corrupt("truncated time partition commit manifest".to_string())
    })?;
    *cursor = end;
    Ok(i64::from_le_bytes(value.try_into().unwrap()))
}

fn parse_manifest(buffer: &Arc<Buffer>) -> Result<Vec<ManifestEntry>> {
    let bytes = buffer.as_slice();
    if bytes.len() < MANIFEST_HEADER_SIZE + MANIFEST_FOOTER_SIZE {
        return Err(LimboError::Corrupt(
            "truncated time partition commit manifest".to_string(),
        ));
    }
    if bytes[..8] != MANIFEST_MAGIC {
        return Err(LimboError::Corrupt(
            "invalid time partition commit manifest magic".to_string(),
        ));
    }
    let payload_end = bytes.len() - MANIFEST_FOOTER_SIZE;
    let stored_crc = u32::from_le_bytes(bytes[payload_end..payload_end + 4].try_into().unwrap());
    let end_magic = u32::from_le_bytes(bytes[payload_end + 4..].try_into().unwrap());
    if end_magic != MANIFEST_END_MAGIC || crc32c::crc32c(&bytes[..payload_end]) != stored_crc {
        return Err(LimboError::Corrupt(
            "time partition commit manifest checksum mismatch".to_string(),
        ));
    }

    let mut cursor = 8;
    let version = take_u32(bytes, &mut cursor)?;
    if version != LEGACY_MANIFEST_VERSION && version != MANIFEST_VERSION {
        return Err(LimboError::Corrupt(format!(
            "unsupported time partition commit manifest version {version}"
        )));
    }
    let entry_count = take_u32(bytes, &mut cursor)? as usize;
    if entry_count == 0 || entry_count > MAX_MANIFEST_ENTRIES {
        return Err(LimboError::Corrupt(format!(
            "invalid time partition commit manifest entry count {entry_count}"
        )));
    }

    let mut entries = Vec::with_capacity(entry_count);
    for _ in 0..entry_count {
        let path_len = take_u32(bytes, &mut cursor)? as usize;
        let frame_len = take_u32(bytes, &mut cursor)? as usize;
        let offset = take_u64(bytes, &mut cursor)?;
        let participant = if version == MANIFEST_VERSION {
            let range_start = take_i64(bytes, &mut cursor)?;
            let range_end = take_i64(bytes, &mut cursor)?;
            if range_start == 0 && range_end == 0 {
                ManifestParticipant::Main
            } else if range_start < range_end {
                ManifestParticipant::Partition(PartitionRange {
                    start: range_start,
                    end: range_end,
                })
            } else {
                return Err(LimboError::Corrupt(format!(
                    "invalid time partition range [{range_start}, {range_end}) in commit manifest"
                )));
            }
        } else {
            ManifestParticipant::LegacyV1
        };
        validate_frame_shape(offset, frame_len)?;
        let path_end = cursor.checked_add(path_len).ok_or_else(|| {
            LimboError::Corrupt("time partition commit manifest path overflow".to_string())
        })?;
        let frame_end = path_end.checked_add(frame_len).ok_or_else(|| {
            LimboError::Corrupt("time partition commit manifest frame overflow".to_string())
        })?;
        if frame_end > payload_end {
            return Err(LimboError::Corrupt(
                "truncated time partition commit manifest entry".to_string(),
            ));
        }
        let wal_path = std::str::from_utf8(&bytes[cursor..path_end])
            .map_err(|_| {
                LimboError::Corrupt(
                    "time partition commit manifest contains a non-UTF-8 path".to_string(),
                )
            })?
            .to_string();
        if wal_path.is_empty() {
            return Err(LimboError::Corrupt(
                "time partition commit manifest contains an empty WAL path".to_string(),
            ));
        }
        entries.push(ManifestEntry {
            wal_path,
            participant,
            offset,
            frame: Arc::new(Buffer::new(bytes[path_end..frame_end].to_vec())),
        });
        cursor = frame_end;
    }
    if cursor != payload_end {
        return Err(LimboError::Corrupt(
            "time partition commit manifest has trailing payload bytes".to_string(),
        ));
    }
    Ok(entries)
}

fn validate_frame_shape(offset: u64, frame_len: usize) -> Result<()> {
    let page_size = frame_len
        .checked_sub(WAL_FRAME_HEADER_SIZE)
        .ok_or_else(|| {
            LimboError::Corrupt(
                "time partition commit patch is shorter than a WAL frame".to_string(),
            )
        })?;
    if !(MIN_SQLITE_PAGE_SIZE..=MAX_SQLITE_PAGE_SIZE).contains(&page_size)
        || !page_size.is_power_of_two()
        || offset < 32
        || (offset - 32) % frame_len as u64 != 0
    {
        return Err(LimboError::Corrupt(format!(
            "invalid time partition WAL patch shape: offset={offset}, frame_len={frame_len}"
        )));
    }
    Ok(())
}

fn completion_error(completion: &Completion, operation: &'static str) -> LimboError {
    completion.get_error().map_or_else(
        || {
            LimboError::CompletionError(CompletionError::IOError(
                std::io::ErrorKind::Other,
                operation,
            ))
        },
        LimboError::CompletionError,
    )
}

fn io_pending(completion: Completion) -> IOResult<()> {
    IOResult::IO(crate::types::IOCompletions(completion))
}

#[cfg(feature = "test_helper")]
fn reach_test_point(
    hook: &Option<SharedPartitionTestHook>,
    point: PartitionTestPoint,
) -> Result<()> {
    if let Some(hook) = hook {
        hook.at_point(point)?;
    }
    Ok(())
}

enum ManifestWritePhase {
    Start,
    Writing {
        file: Arc<dyn File>,
        completion: Completion,
    },
    Syncing {
        completion: Completion,
    },
    SyncingDirectory {
        completion: Completion,
    },
    Done,
}

/// Re-entrant writer for the durable group-commit decision.
pub(crate) struct ManifestWriter {
    path: String,
    temp_path: String,
    bytes: Arc<Buffer>,
    published: bool,
    phase: ManifestWritePhase,
    #[cfg(feature = "test_helper")]
    test_hook: Option<SharedPartitionTestHook>,
}

impl std::fmt::Debug for ManifestWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ManifestWriter")
            .field("path", &self.path)
            .field("temp_path", &self.temp_path)
            .field("bytes", &self.bytes.len())
            .finish_non_exhaustive()
    }
}

impl ManifestWriter {
    pub(crate) fn new(database_path: &str, entries: &[WalGroupCommitEntry]) -> Result<Self> {
        Ok(Self {
            path: manifest_path(database_path),
            temp_path: manifest_temp_path(database_path),
            bytes: encode_manifest(entries)?,
            published: false,
            phase: ManifestWritePhase::Start,
            #[cfg(feature = "test_helper")]
            test_hook: None,
        })
    }

    #[cfg(feature = "test_helper")]
    fn set_test_hook(&mut self, hook: Option<SharedPartitionTestHook>) {
        self.test_hook = hook;
    }

    pub(crate) fn step(
        &mut self,
        io: &Arc<dyn IO>,
        sync_type: FileSyncType,
    ) -> Result<IOResult<()>> {
        loop {
            match &self.phase {
                ManifestWritePhase::Start => {
                    if let Some(limit) = io.max_physical_file_size() {
                        if self.bytes.len() as u64 > limit {
                            return Err(LimboError::DatabaseFull(format!(
                                "logical transaction commit record is {} bytes, larger than the configured {limit} byte physical-file limit; split the transaction into fewer time ranges",
                                self.bytes.len()
                            )));
                        }
                    }
                    match io.open_file(&self.path, OpenFlags::None, false) {
                        Ok(file) if file.size()? != 0 => {
                            return Err(LimboError::Corrupt(format!(
                                "stale time partition commit manifest '{}' must be recovered before a new commit",
                                self.path
                            )))
                        }
                        Ok(_) => {}
                        Err(LimboError::CompletionError(CompletionError::IOError(
                            std::io::ErrorKind::NotFound,
                            _,
                        ))) => {}
                        Err(error) => return Err(error),
                    }
                    remove_if_present(io, &self.temp_path)?;
                    let file = io.open_file(&self.temp_path, OpenFlags::Create, false)?;
                    let expected = self.bytes.len() as i32;
                    let completion = file.pwrite(
                        0,
                        self.bytes.clone(),
                        Completion::new_write(move |result| {
                            if let Ok(written) = result {
                                crate::turso_assert!(
                                    written == expected,
                                    "time partition commit manifest was only partially written",
                                    { "written": written, "expected": expected }
                                );
                            }
                        }),
                    )?;
                    self.phase = ManifestWritePhase::Writing {
                        file,
                        completion: completion.clone(),
                    };
                    if !completion.finished() {
                        return Ok(io_pending(completion));
                    }
                }
                ManifestWritePhase::Writing { file, completion } => {
                    if !completion.finished() {
                        return Ok(io_pending(completion.clone()));
                    }
                    if !completion.succeeded() {
                        return Err(completion_error(
                            completion,
                            "write partition commit manifest",
                        ));
                    }
                    #[cfg(feature = "test_helper")]
                    reach_test_point(&self.test_hook, PartitionTestPoint::ManifestWritten)?;
                    let completion = file.sync(Completion::new_sync(|_| {}), sync_type)?;
                    self.phase = ManifestWritePhase::Syncing {
                        completion: completion.clone(),
                    };
                    if !completion.finished() {
                        return Ok(io_pending(completion));
                    }
                }
                ManifestWritePhase::Syncing { completion } => {
                    if !completion.finished() {
                        return Ok(io_pending(completion.clone()));
                    }
                    if !completion.succeeded() {
                        return Err(completion_error(
                            completion,
                            "sync partition commit manifest",
                        ));
                    }
                    #[cfg(feature = "test_helper")]
                    reach_test_point(&self.test_hook, PartitionTestPoint::ManifestSynced)?;
                    io.rename_file(&self.temp_path, &self.path)?;
                    self.published = true;
                    #[cfg(feature = "test_helper")]
                    reach_test_point(&self.test_hook, PartitionTestPoint::DecisionPublished)?;
                    let completion = io.sync_parent_directory(
                        &self.path,
                        Completion::new_sync(|_| {}),
                        sync_type,
                    )?;
                    self.phase = ManifestWritePhase::SyncingDirectory {
                        completion: completion.clone(),
                    };
                    if !completion.finished() {
                        return Ok(io_pending(completion));
                    }
                }
                ManifestWritePhase::SyncingDirectory { completion } => {
                    if !completion.finished() {
                        return Ok(io_pending(completion.clone()));
                    }
                    if !completion.succeeded() {
                        return Err(completion_error(
                            completion,
                            "sync partition commit manifest directory",
                        ));
                    }
                    #[cfg(feature = "test_helper")]
                    reach_test_point(&self.test_hook, PartitionTestPoint::DecisionDurable)?;
                    self.phase = ManifestWritePhase::Done;
                }
                ManifestWritePhase::Done => return Ok(IOResult::Done(())),
            }
        }
    }

    fn decision_published(&self) -> bool {
        self.published
    }
}

enum ManifestClearPhase {
    Start,
    Truncating {
        file: Arc<dyn File>,
        completion: Completion,
    },
    Syncing {
        completion: Completion,
    },
    Done,
}

/// Re-entrant durable removal of a commit decision. Truncation is synced
/// before locks are released, so an obsolete valid manifest cannot reappear
/// after a later transaction has reused or checkpointed participant WALs.
pub(crate) struct ManifestClearer {
    path: String,
    phase: ManifestClearPhase,
    #[cfg(feature = "test_helper")]
    test_hook: Option<SharedPartitionTestHook>,
}

impl std::fmt::Debug for ManifestClearer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ManifestClearer")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl ManifestClearer {
    pub(crate) fn new(database_path: &str) -> Self {
        Self {
            path: manifest_path(database_path),
            phase: ManifestClearPhase::Start,
            #[cfg(feature = "test_helper")]
            test_hook: None,
        }
    }

    #[cfg(feature = "test_helper")]
    fn set_test_hook(&mut self, hook: Option<SharedPartitionTestHook>) {
        self.test_hook = hook;
    }

    pub(crate) fn step(
        &mut self,
        io: &Arc<dyn IO>,
        sync_type: FileSyncType,
    ) -> Result<IOResult<()>> {
        loop {
            match &self.phase {
                ManifestClearPhase::Start => {
                    let file = io.open_file(&self.path, OpenFlags::Create, false)?;
                    let completion = file.truncate(0, Completion::new_trunc(|_| {}))?;
                    self.phase = ManifestClearPhase::Truncating {
                        file,
                        completion: completion.clone(),
                    };
                    if !completion.finished() {
                        return Ok(io_pending(completion));
                    }
                }
                ManifestClearPhase::Truncating { file, completion } => {
                    if !completion.finished() {
                        return Ok(io_pending(completion.clone()));
                    }
                    if !completion.succeeded() {
                        return Err(completion_error(
                            completion,
                            "clear partition commit manifest",
                        ));
                    }
                    #[cfg(feature = "test_helper")]
                    reach_test_point(&self.test_hook, PartitionTestPoint::ManifestCleared)?;
                    let completion = file.sync(Completion::new_sync(|_| {}), sync_type)?;
                    self.phase = ManifestClearPhase::Syncing {
                        completion: completion.clone(),
                    };
                    if !completion.finished() {
                        return Ok(io_pending(completion));
                    }
                }
                ManifestClearPhase::Syncing { completion } => {
                    if !completion.finished() {
                        return Ok(io_pending(completion.clone()));
                    }
                    if !completion.succeeded() {
                        return Err(completion_error(
                            completion,
                            "sync cleared partition manifest",
                        ));
                    }
                    #[cfg(feature = "test_helper")]
                    reach_test_point(&self.test_hook, PartitionTestPoint::ManifestClearDurable)?;
                    self.phase = ManifestClearPhase::Done;
                }
                ManifestClearPhase::Done => return Ok(IOResult::Done(())),
            }
        }
    }
}

enum RecoveryPhase {
    Start,
    ReadingManifest {
        file: Arc<dyn File>,
        buffer: Arc<Buffer>,
        bytes_read: Arc<AtomicUsize>,
        completion: Completion,
    },
    ReadingFrame {
        manifest_file: Arc<dyn File>,
        entries: Vec<ManifestEntry>,
        index: usize,
        wal_file: Arc<dyn File>,
        current: Arc<Buffer>,
        bytes_read: Arc<AtomicUsize>,
        completion: Completion,
    },
    WritingFrame {
        manifest_file: Arc<dyn File>,
        entries: Vec<ManifestEntry>,
        index: usize,
        wal_file: Arc<dyn File>,
        completion: Completion,
    },
    SyncingFrame {
        manifest_file: Arc<dyn File>,
        entries: Vec<ManifestEntry>,
        index: usize,
        completion: Completion,
    },
    Clearing {
        manifest_file: Arc<dyn File>,
        completion: Completion,
    },
    SyncingClear {
        completion: Completion,
    },
    Done,
}

/// Open-time replay of a durable logical commit decision. This must run before
/// any participant WAL is opened by the ordinary pager recovery path.
pub(crate) struct ManifestRecovery {
    database_path: String,
    main_wal_path: String,
    path: String,
    temp_path: String,
    readonly: bool,
    partition_paths: PartitionRecoveryPaths,
    phase: RecoveryPhase,
}

impl std::fmt::Debug for ManifestRecovery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ManifestRecovery")
            .field("database_path", &self.database_path)
            .field("path", &self.path)
            .field("temp_path", &self.temp_path)
            .finish_non_exhaustive()
    }
}

impl ManifestRecovery {
    pub(crate) fn new(
        database_path: &str,
        main_wal_path: &str,
        readonly: bool,
        partition_paths: PartitionRecoveryPaths,
    ) -> Self {
        Self {
            database_path: database_path.to_string(),
            main_wal_path: main_wal_path.to_string(),
            path: manifest_path(database_path),
            temp_path: manifest_temp_path(database_path),
            readonly,
            partition_paths,
            phase: RecoveryPhase::Start,
        }
    }

    pub(crate) fn step(
        &mut self,
        io: &Arc<dyn IO>,
        sync_type: FileSyncType,
    ) -> Result<IOResult<()>> {
        loop {
            let phase = std::mem::replace(&mut self.phase, RecoveryPhase::Done);
            match phase {
                RecoveryPhase::Start => {
                    if !self.readonly {
                        remove_if_present(io, &self.temp_path)?;
                    }
                    let flags = if self.readonly {
                        OpenFlags::ReadOnly
                    } else {
                        OpenFlags::None
                    };
                    let file = match io.open_file(&self.path, flags, false) {
                        Ok(file) => file,
                        Err(LimboError::CompletionError(CompletionError::IOError(
                            std::io::ErrorKind::NotFound,
                            _,
                        ))) => return Ok(IOResult::Done(())),
                        Err(error) => return Err(error),
                    };
                    let size = file.size()?;
                    if size == 0 {
                        return Ok(IOResult::Done(()));
                    }
                    if self.readonly {
                        return Err(LimboError::ReadOnly);
                    }
                    if size > MAX_MANIFEST_SIZE {
                        return Err(LimboError::Corrupt(format!(
                            "time partition commit manifest '{}' is too large: {size} bytes",
                            self.path
                        )));
                    }
                    let len = usize::try_from(size).map_err(|_| LimboError::TooBig)?;
                    let buffer = Arc::new(Buffer::new_temporary(len));
                    let bytes_read = Arc::new(AtomicUsize::new(usize::MAX));
                    let completion = file.pread(
                        0,
                        Completion::new_read(buffer.clone(), {
                            let bytes_read = bytes_read.clone();
                            Box::new(move |result| {
                                if let Ok((_buffer, count)) = result {
                                    bytes_read.store(count as usize, Ordering::Release);
                                }
                                None
                            })
                        }),
                    )?;
                    self.phase = RecoveryPhase::ReadingManifest {
                        file,
                        buffer,
                        bytes_read,
                        completion: completion.clone(),
                    };
                    if !completion.finished() {
                        return Ok(io_pending(completion));
                    }
                }
                RecoveryPhase::ReadingManifest {
                    file,
                    buffer,
                    bytes_read,
                    completion,
                } => {
                    if !completion.finished() {
                        self.phase = RecoveryPhase::ReadingManifest {
                            file,
                            buffer,
                            bytes_read,
                            completion: completion.clone(),
                        };
                        return Ok(io_pending(completion));
                    }
                    if !completion.succeeded() {
                        return Err(completion_error(
                            &completion,
                            "read partition commit manifest",
                        ));
                    }
                    if bytes_read.load(Ordering::Acquire) != buffer.len() {
                        return Err(LimboError::Corrupt(
                            "short read of time partition commit manifest".to_string(),
                        ));
                    }
                    let entries = parse_manifest(&buffer)?;
                    validate_recovery_paths(
                        &self.database_path,
                        &self.main_wal_path,
                        &self.partition_paths,
                        &entries,
                    )?;
                    self.start_entry(io, file, entries, 0)?;
                }
                RecoveryPhase::ReadingFrame {
                    manifest_file,
                    entries,
                    index,
                    wal_file,
                    current,
                    bytes_read,
                    completion,
                } => {
                    if !completion.finished() {
                        self.phase = RecoveryPhase::ReadingFrame {
                            manifest_file,
                            entries,
                            index,
                            wal_file,
                            current,
                            bytes_read,
                            completion: completion.clone(),
                        };
                        return Ok(io_pending(completion));
                    }
                    if !completion.succeeded() {
                        return Err(completion_error(
                            &completion,
                            "read prepared partition WAL frame",
                        ));
                    }
                    let entry = &entries[index];
                    if bytes_read.load(Ordering::Acquire) != entry.frame.len() {
                        return Err(LimboError::Corrupt(format!(
                            "prepared WAL frame is missing from '{}'",
                            entry.wal_path
                        )));
                    }
                    validate_existing_frame(current.as_slice(), entry)?;
                    let expected = entry.frame.len() as i32;
                    let completion = wal_file.pwrite(
                        entry.offset,
                        entry.frame.clone(),
                        Completion::new_write(move |result| {
                            if let Ok(written) = result {
                                crate::turso_assert!(
                                    written == expected,
                                    "recovered group commit patch was only partially written",
                                    { "written": written, "expected": expected }
                                );
                            }
                        }),
                    )?;
                    self.phase = RecoveryPhase::WritingFrame {
                        manifest_file,
                        entries,
                        index,
                        wal_file,
                        completion: completion.clone(),
                    };
                    if !completion.finished() {
                        return Ok(io_pending(completion));
                    }
                }
                RecoveryPhase::WritingFrame {
                    manifest_file,
                    entries,
                    index,
                    wal_file,
                    completion,
                } => {
                    if !completion.finished() {
                        self.phase = RecoveryPhase::WritingFrame {
                            manifest_file,
                            entries,
                            index,
                            wal_file,
                            completion: completion.clone(),
                        };
                        return Ok(io_pending(completion));
                    }
                    if !completion.succeeded() {
                        return Err(completion_error(
                            &completion,
                            "recover partition WAL commit frame",
                        ));
                    }
                    let completion = wal_file.sync(Completion::new_sync(|_| {}), sync_type)?;
                    self.phase = RecoveryPhase::SyncingFrame {
                        manifest_file,
                        entries,
                        index,
                        completion: completion.clone(),
                    };
                    if !completion.finished() {
                        return Ok(io_pending(completion));
                    }
                }
                RecoveryPhase::SyncingFrame {
                    manifest_file,
                    entries,
                    index,
                    completion,
                } => {
                    if !completion.finished() {
                        self.phase = RecoveryPhase::SyncingFrame {
                            manifest_file,
                            entries,
                            index,
                            completion: completion.clone(),
                        };
                        return Ok(io_pending(completion));
                    }
                    if !completion.succeeded() {
                        return Err(completion_error(
                            &completion,
                            "sync recovered partition WAL",
                        ));
                    }
                    self.start_entry(io, manifest_file, entries, index + 1)?;
                }
                RecoveryPhase::Clearing {
                    manifest_file,
                    completion,
                } => {
                    if !completion.finished() {
                        self.phase = RecoveryPhase::Clearing {
                            manifest_file,
                            completion: completion.clone(),
                        };
                        return Ok(io_pending(completion));
                    }
                    if !completion.succeeded() {
                        return Err(completion_error(
                            &completion,
                            "clear recovered partition manifest",
                        ));
                    }
                    let completion = manifest_file.sync(Completion::new_sync(|_| {}), sync_type)?;
                    self.phase = RecoveryPhase::SyncingClear {
                        completion: completion.clone(),
                    };
                    if !completion.finished() {
                        return Ok(io_pending(completion));
                    }
                }
                RecoveryPhase::SyncingClear { completion } => {
                    if !completion.finished() {
                        self.phase = RecoveryPhase::SyncingClear {
                            completion: completion.clone(),
                        };
                        return Ok(io_pending(completion));
                    }
                    if !completion.succeeded() {
                        return Err(completion_error(
                            &completion,
                            "sync recovered manifest clear",
                        ));
                    }
                    self.phase = RecoveryPhase::Done;
                }
                RecoveryPhase::Done => return Ok(IOResult::Done(())),
            }
        }
    }

    fn start_entry(
        &mut self,
        io: &Arc<dyn IO>,
        manifest_file: Arc<dyn File>,
        entries: Vec<ManifestEntry>,
        index: usize,
    ) -> Result<()> {
        if index == entries.len() {
            let completion = manifest_file.truncate(0, Completion::new_trunc(|_| {}))?;
            self.phase = RecoveryPhase::Clearing {
                manifest_file,
                completion,
            };
            return Ok(());
        }
        let entry = &entries[index];
        let wal_file = io.open_file(&entry.wal_path, OpenFlags::None, false)?;
        let end = entry
            .offset
            .checked_add(entry.frame.len() as u64)
            .ok_or(LimboError::IntegerOverflow)?;
        if wal_file.size()? < end {
            return Err(LimboError::Corrupt(format!(
                "prepared WAL frame at offset {} is missing from '{}'",
                entry.offset, entry.wal_path
            )));
        }
        let current = Arc::new(Buffer::new_temporary(entry.frame.len()));
        let bytes_read = Arc::new(AtomicUsize::new(usize::MAX));
        let completion = wal_file.pread(
            entry.offset,
            Completion::new_read(current.clone(), {
                let bytes_read = bytes_read.clone();
                Box::new(move |result| {
                    if let Ok((_buffer, count)) = result {
                        bytes_read.store(count as usize, Ordering::Release);
                    }
                    None
                })
            }),
        )?;
        self.phase = RecoveryPhase::ReadingFrame {
            manifest_file,
            entries,
            index,
            wal_file,
            current,
            bytes_read,
            completion,
        };
        Ok(())
    }
}

/// A commit manifest is ordinary database-adjacent input, not an authority to
/// write arbitrary files. Version 2 records the exact range for every physical
/// partition, so recovery can render and compare its configured WAL path.
/// Version 1 is accepted only for the strict legacy default layout.
fn validate_recovery_paths(
    database_path: &str,
    main_wal_path: &str,
    partition_paths: &PartitionRecoveryPaths,
    entries: &[ManifestEntry],
) -> Result<()> {
    let partition_directory = PathBuf::from(format!("{database_path}.partitions"));
    let main_wal_path = Path::new(main_wal_path);
    let mut seen = std::collections::BTreeSet::new();

    for entry in entries {
        let path = Path::new(&entry.wal_path);
        let allowed = match entry.participant {
            ManifestParticipant::Main => path == main_wal_path,
            ManifestParticipant::Partition(range) => {
                path == partition_paths.wal_path_for_range(range)?.as_path()
            }
            ManifestParticipant::LegacyV1 if path == main_wal_path => true,
            ManifestParticipant::LegacyV1 => {
                partition_paths.is_legacy_default_for(database_path)
                    && path.parent() == Some(partition_directory.as_path())
                    && path
                        .file_name()
                        .and_then(|name| name.to_str())
                        .and_then(|name| name.strip_suffix("-wal"))
                        .is_some_and(|name| {
                            super::parse_partition_database_file_name(name).is_some()
                        })
            }
        };
        if !allowed {
            return Err(LimboError::Corrupt(format!(
                "time partition commit manifest contains a WAL path that does not match the configured logical database: '{}'",
                entry.wal_path
            )));
        }
        if !seen.insert(entry.wal_path.as_str()) {
            return Err(LimboError::Corrupt(format!(
                "time partition commit manifest contains duplicate WAL path '{}'",
                entry.wal_path
            )));
        }
    }
    Ok(())
}

fn validate_existing_frame(current: &[u8], entry: &ManifestEntry) -> Result<()> {
    let committed = entry.frame.as_slice();
    validate_frame_shape(entry.offset, committed.len())?;
    if current.len() != committed.len()
        || current[..4] != committed[..4]
        || current[8..16] != committed[8..16]
    {
        return Err(LimboError::Corrupt(format!(
            "prepared WAL frame identity does not match commit manifest for '{}'",
            entry.wal_path
        )));
    }
    let current_db_size = u32::from_be_bytes(current[4..8].try_into().unwrap());
    let committed_db_size = u32::from_be_bytes(committed[4..8].try_into().unwrap());
    if committed_db_size == 0 || (current_db_size != 0 && current_db_size != committed_db_size) {
        return Err(LimboError::Corrupt(format!(
            "prepared WAL frame commit marker does not match manifest for '{}'",
            entry.wal_path
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "io_memory_yield")]
    use crate::io::MemoryYieldIO;
    use crate::io::{MemoryIO, MultiplexIO, MultiplexOptions};

    fn recovery_paths(database_path: &str) -> PartitionRecoveryPaths {
        super::super::PartitionCatalog::for_database_path(database_path).recovery_paths()
    }

    fn entry(path: &str, page_size: usize, offset: u64) -> WalGroupCommitEntry {
        let mut frame = vec![0; WAL_FRAME_HEADER_SIZE + page_size];
        frame[..4].copy_from_slice(&7u32.to_be_bytes());
        frame[4..8].copy_from_slice(&9u32.to_be_bytes());
        frame[8..12].copy_from_slice(&11u32.to_be_bytes());
        frame[12..16].copy_from_slice(&13u32.to_be_bytes());
        let range = Path::new(path)
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_suffix("-wal"))
            .and_then(super::super::parse_partition_database_file_name);
        WalGroupCommitEntry {
            wal_path: path.to_string(),
            range,
            patch: WalGroupCommitPatch {
                offset,
                frame: Arc::new(Buffer::new(frame)),
            },
        }
    }

    fn encode_legacy_manifest(entries: &[WalGroupCommitEntry]) -> Arc<Buffer> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&MANIFEST_MAGIC);
        bytes.extend_from_slice(&LEGACY_MANIFEST_VERSION.to_le_bytes());
        bytes.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        for entry in entries {
            bytes.extend_from_slice(&(entry.wal_path.len() as u32).to_le_bytes());
            bytes.extend_from_slice(&(entry.patch.frame.len() as u32).to_le_bytes());
            bytes.extend_from_slice(&entry.patch.offset.to_le_bytes());
            bytes.extend_from_slice(entry.wal_path.as_bytes());
            bytes.extend_from_slice(entry.patch.frame.as_slice());
        }
        let crc = crc32c::crc32c(&bytes);
        bytes.extend_from_slice(&crc.to_le_bytes());
        bytes.extend_from_slice(&MANIFEST_END_MAGIC.to_le_bytes());
        Arc::new(Buffer::new(bytes))
    }

    #[test]
    fn manifest_round_trips_exact_commit_frames() {
        let frame_len = WAL_FRAME_HEADER_SIZE + 4096;
        let entries = vec![
            entry("main.db-wal", 4096, 32),
            entry(
                "main.db.partitions/2026-08-21.db-wal",
                4096,
                32 + frame_len as u64,
            ),
        ];
        let encoded = encode_manifest(&entries).unwrap();
        let decoded = parse_manifest(&encoded).unwrap();
        assert_eq!(decoded.len(), entries.len());
        for (decoded, original) in decoded.iter().zip(entries.iter()) {
            assert_eq!(decoded.wal_path, original.wal_path);
            assert_eq!(
                decoded.participant,
                original
                    .range
                    .map(ManifestParticipant::Partition)
                    .unwrap_or(ManifestParticipant::Main)
            );
            assert_eq!(decoded.offset, original.patch.offset);
            assert_eq!(decoded.frame.as_slice(), original.patch.frame.as_slice());
        }
    }

    #[test]
    fn manifest_rejects_torn_or_misaligned_data() {
        let valid_entry = entry("main.db-wal", 4096, 32);
        let encoded = encode_manifest(&[valid_entry]).unwrap();
        let mut torn = encoded.as_slice().to_vec();
        torn.pop();
        assert!(matches!(
            parse_manifest(&Arc::new(Buffer::new(torn))),
            Err(LimboError::Corrupt(_))
        ));

        let misaligned = entry("main.db-wal", 4096, 33);
        assert!(matches!(
            parse_manifest(&encode_manifest(&[misaligned]).unwrap()),
            Err(LimboError::Corrupt(_))
        ));
    }

    #[test]
    fn manifest_fails_before_publication_when_it_cannot_fit_atomically() {
        let inner = Arc::new(MemoryIO::new());
        let io: Arc<dyn IO> = Arc::new(MultiplexIO::new(
            inner.clone(),
            MultiplexOptions::new(64 * 1024).unwrap(),
        ));
        let entries = (0..20)
            .map(|index| {
                entry(
                    &format!("main.db.partitions/range-{index}.db-wal"),
                    4096,
                    32,
                )
            })
            .collect::<Vec<_>>();
        let mut writer = ManifestWriter::new("main.db", &entries).unwrap();

        assert!(matches!(
            writer.step(&io, FileSyncType::Fsync),
            Err(LimboError::DatabaseFull(_))
        ));
        assert!(!writer.decision_published());
        assert!(inner
            .open_file(&manifest_temp_path("main.db"), OpenFlags::None, false)
            .is_err());
    }

    #[test]
    #[cfg(feature = "io_memory_yield")]
    fn manifest_is_not_published_until_its_temp_file_is_synced() {
        let io: Arc<dyn IO> = Arc::new(MemoryYieldIO::new());
        let entry = entry("main.db-wal", 4096, 32);
        let mut writer = ManifestWriter::new("main.db", &[entry]).unwrap();

        assert!(matches!(
            writer.step(&io, FileSyncType::Fsync).unwrap(),
            IOResult::IO(_)
        ));
        assert!(!writer.decision_published());
        io.step().unwrap();

        assert!(matches!(
            writer.step(&io, FileSyncType::Fsync).unwrap(),
            IOResult::IO(_)
        ));
        assert!(!writer.decision_published());
        io.step().unwrap();

        assert!(matches!(
            writer.step(&io, FileSyncType::Fsync).unwrap(),
            IOResult::Done(())
        ));
        assert!(writer.decision_published());
    }

    fn write_exact(io: &Arc<dyn IO>, path: &str, offset: u64, bytes: Arc<Buffer>) {
        let file = io.open_file(path, OpenFlags::Create, false).unwrap();
        let completion = file
            .pwrite(offset, bytes, Completion::new_write(|_| {}))
            .unwrap();
        io.wait_for_completion(completion).unwrap();
    }

    fn read_exact(io: &Arc<dyn IO>, path: &str, offset: u64, len: usize) -> Vec<u8> {
        let file = io.open_file(path, OpenFlags::None, false).unwrap();
        let buffer = Arc::new(Buffer::new_temporary(len));
        let completion = file
            .pread(offset, Completion::new_read(buffer.clone(), |_| None))
            .unwrap();
        io.wait_for_completion(completion).unwrap();
        buffer.as_slice().to_vec()
    }

    #[test]
    fn recovery_finishes_every_manifest_participant_idempotently() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let frame_len = WAL_FRAME_HEADER_SIZE + 4096;
        let entries = vec![
            entry("main.db-wal", 4096, 32),
            entry(
                "main.db.partitions/2026-08-21.db-wal",
                4096,
                32 + frame_len as u64,
            ),
        ];
        for (index, entry) in entries.iter().enumerate() {
            let mut staged = entry.patch.frame.as_slice().to_vec();
            staged[4..8].fill(0);
            // One participant may already have been patched before the crash.
            let bytes = if index == 0 {
                entry.patch.frame.clone()
            } else {
                Arc::new(Buffer::new(staged))
            };
            write_exact(&io, &entry.wal_path, entry.patch.offset, bytes);
        }

        let mut writer = ManifestWriter::new("main.db", &entries).unwrap();
        assert!(matches!(
            writer.step(&io, FileSyncType::Fsync).unwrap(),
            IOResult::Done(())
        ));
        assert!(
            io.open_file(&manifest_path("main.db"), OpenFlags::None, false)
                .unwrap()
                .size()
                .unwrap()
                > 0
        );

        let mut recovery =
            ManifestRecovery::new("main.db", "main.db-wal", false, recovery_paths("main.db"));
        assert!(matches!(
            recovery.step(&io, FileSyncType::Fsync).unwrap(),
            IOResult::Done(())
        ));
        for entry in &entries {
            assert_eq!(
                read_exact(
                    &io,
                    &entry.wal_path,
                    entry.patch.offset,
                    entry.patch.frame.len()
                ),
                entry.patch.frame.as_slice()
            );
        }
        assert_eq!(
            io.open_file(&manifest_path("main.db"), OpenFlags::None, false)
                .unwrap()
                .size()
                .unwrap(),
            0
        );
    }

    #[test]
    fn custom_partition_manifest_recovers_only_the_exact_configured_range_path() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let catalog = super::super::PartitionCatalog::for_database_path("main.db");
        catalog
            .configure_paths("archive", "{date}/plugin-a/data{range_suffix}.db")
            .unwrap();
        let paths = catalog.recovery_paths();
        let range = PartitionRange {
            start: 0,
            end: super::super::DAY_MICROS,
        };
        let mut partition = entry("archive/1970-01-01/plugin-a/data.db-wal", 4096, 32);
        partition.range = Some(range);
        let mut staged = partition.patch.frame.as_slice().to_vec();
        staged[4..8].fill(0);
        write_exact(
            &io,
            &partition.wal_path,
            partition.patch.offset,
            Arc::new(Buffer::new(staged)),
        );

        let mut writer = ManifestWriter::new("main.db", std::slice::from_ref(&partition)).unwrap();
        assert!(matches!(
            writer.step(&io, FileSyncType::Fsync).unwrap(),
            IOResult::Done(())
        ));
        let mut recovery = ManifestRecovery::new("main.db", "main.db-wal", false, paths.clone());
        assert!(matches!(
            recovery.step(&io, FileSyncType::Fsync).unwrap(),
            IOResult::Done(())
        ));
        assert_eq!(
            read_exact(
                &io,
                &partition.wal_path,
                partition.patch.offset,
                partition.patch.frame.len(),
            ),
            partition.patch.frame.as_slice()
        );

        let mut wrong_plugin = partition;
        wrong_plugin.wal_path = "archive/1970-01-01/plugin-b/data.db-wal".to_string();
        let decoded = parse_manifest(&encode_manifest(&[wrong_plugin]).unwrap()).unwrap();
        assert!(matches!(
            validate_recovery_paths("main.db", "main.db-wal", &paths, &decoded),
            Err(LimboError::Corrupt(_))
        ));
    }

    #[test]
    fn legacy_manifest_paths_are_accepted_only_with_the_default_layout() {
        let partition = entry("main.db.partitions/2026-08-21.db-wal", 4096, 32);
        let decoded = parse_manifest(&encode_legacy_manifest(&[partition])).unwrap();
        validate_recovery_paths(
            "main.db",
            "main.db-wal",
            &recovery_paths("main.db"),
            &decoded,
        )
        .unwrap();

        let catalog = super::super::PartitionCatalog::for_database_path("main.db");
        catalog
            .configure_paths("archive", "{date}/plugin-a/data{range_suffix}.db")
            .unwrap();
        assert!(matches!(
            validate_recovery_paths(
                "main.db",
                "main.db-wal",
                &catalog.recovery_paths(),
                &decoded,
            ),
            Err(LimboError::Corrupt(_))
        ));
    }

    #[test]
    fn readonly_open_requires_writable_recovery_for_a_durable_manifest() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let entry = entry("main.db-wal", 4096, 32);
        let mut staged = entry.patch.frame.as_slice().to_vec();
        staged[4..8].fill(0);
        write_exact(
            &io,
            &entry.wal_path,
            entry.patch.offset,
            Arc::new(Buffer::new(staged)),
        );

        let mut writer = ManifestWriter::new("main.db", std::slice::from_ref(&entry)).unwrap();
        assert!(matches!(
            writer.step(&io, FileSyncType::Fsync).unwrap(),
            IOResult::Done(())
        ));

        let mut recovery =
            ManifestRecovery::new("main.db", "main.db-wal", true, recovery_paths("main.db"));
        assert!(matches!(
            recovery.step(&io, FileSyncType::Fsync),
            Err(LimboError::ReadOnly)
        ));
        assert!(
            io.open_file(&manifest_path("main.db"), OpenFlags::None, false)
                .unwrap()
                .size()
                .unwrap()
                > 0
        );
    }

    #[test]
    fn recovery_rejects_a_wal_frame_that_is_not_the_staged_participant() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let entry = entry("main.db-wal", 4096, 32);
        let mut wrong = entry.patch.frame.as_slice().to_vec();
        wrong[4..8].fill(0);
        wrong[8..12].copy_from_slice(&99u32.to_be_bytes());
        write_exact(
            &io,
            &entry.wal_path,
            entry.patch.offset,
            Arc::new(Buffer::new(wrong)),
        );

        let mut writer = ManifestWriter::new("main.db", std::slice::from_ref(&entry)).unwrap();
        assert!(matches!(
            writer.step(&io, FileSyncType::Fsync).unwrap(),
            IOResult::Done(())
        ));

        let mut recovery =
            ManifestRecovery::new("main.db", "main.db-wal", false, recovery_paths("main.db"));
        assert!(matches!(
            recovery.step(&io, FileSyncType::Fsync),
            Err(LimboError::Corrupt(_))
        ));
        assert!(
            io.open_file(&manifest_path("main.db"), OpenFlags::None, false)
                .unwrap()
                .size()
                .unwrap()
                > 0
        );
    }

    #[test]
    fn recovery_discards_an_incomplete_temp_manifest_without_a_commit_decision() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        write_exact(
            &io,
            &manifest_temp_path("main.db"),
            0,
            Arc::new(Buffer::new(vec![1, 2, 3, 4])),
        );

        let mut recovery =
            ManifestRecovery::new("main.db", "main.db-wal", false, recovery_paths("main.db"));
        assert!(matches!(
            recovery.step(&io, FileSyncType::Fsync).unwrap(),
            IOResult::Done(())
        ));
        assert!(matches!(
            io.open_file(&manifest_temp_path("main.db"), OpenFlags::None, false),
            Err(LimboError::CompletionError(CompletionError::IOError(
                std::io::ErrorKind::NotFound,
                _
            )))
        ));
    }

    #[test]
    fn recovery_rejects_paths_outside_the_logical_database() {
        let entries = vec![entry("../victim.db-wal", 4096, 32)];
        let encoded = encode_manifest(&entries).unwrap();
        let decoded = parse_manifest(&encoded).unwrap();
        assert!(matches!(
            validate_recovery_paths(
                "main.db",
                "main.db-wal",
                &recovery_paths("main.db"),
                &decoded,
            ),
            Err(LimboError::Corrupt(_))
        ));

        let entries = vec![entry("main.db.partitions/2026-08-21.db-wal", 4096, 32)];
        let decoded = parse_manifest(&encode_manifest(&entries).unwrap()).unwrap();
        validate_recovery_paths(
            "main.db",
            "main.db-wal",
            &recovery_paths("main.db"),
            &decoded,
        )
        .unwrap();

        let entries = vec![entry(
            "main.db.partitions/segment-0_900000000.db-wal",
            4096,
            32,
        )];
        let decoded = parse_manifest(&encode_manifest(&entries).unwrap()).unwrap();
        validate_recovery_paths(
            "main.db",
            "main.db-wal",
            &recovery_paths("main.db"),
            &decoded,
        )
        .unwrap();

        let entries = vec![entry(
            "main.db.partitions/segment-00_900000000.db-wal",
            4096,
            32,
        )];
        let decoded = parse_manifest(&encode_manifest(&entries).unwrap()).unwrap();
        assert!(matches!(
            validate_recovery_paths(
                "main.db",
                "main.db-wal",
                &recovery_paths("main.db"),
                &decoded,
            ),
            Err(LimboError::Corrupt(_))
        ));

        let custom_main = vec![entry("custom/main.wal", 4096, 32)];
        let decoded = parse_manifest(&encode_manifest(&custom_main).unwrap()).unwrap();
        validate_recovery_paths(
            "main.db",
            "custom/main.wal",
            &recovery_paths("main.db"),
            &decoded,
        )
        .unwrap();
    }

    #[test]
    fn recovery_rejects_duplicate_participants() {
        let entries = vec![
            entry("main.db-wal", 4096, 32),
            entry("main.db-wal", 4096, 32),
        ];
        let decoded = parse_manifest(&encode_manifest(&entries).unwrap()).unwrap();
        assert!(matches!(
            validate_recovery_paths(
                "main.db",
                "main.db-wal",
                &recovery_paths("main.db"),
                &decoded,
            ),
            Err(LimboError::Corrupt(_))
        ));
    }
}

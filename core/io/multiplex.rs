//! One logical file backed by bounded physical chunks.
//!
//! The first chunk keeps the caller's path. Later chunks use `.001`, `.002`,
//! and so on. Pager and WAL code continue to use ordinary logical offsets.

use super::{
    clock::{Clock, MonotonicInstant, WallClockInstant},
    Buffer, Completion, CompletionGroup, File, FileId, FileSyncType, OpenFlags, SharedWalLockKind,
    SharedWalMappedRegion, IO,
};
use crate::sync::{atomic::AtomicUsize, atomic::Ordering, Arc, Mutex};
use crate::{CompletionError, LimboError, Result};

const CHUNK_ALIGNMENT: u64 = 64 * 1024;
const MAX_CHUNK_INDEX: usize = 999_999;

/// Physical-file limit used by [`MultiplexIO`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MultiplexOptions {
    max_file_size: u64,
}

impl MultiplexOptions {
    /// Create a chunking policy. The limit must be a positive multiple of
    /// 64 KiB, which keeps every valid SQLite page wholly inside a database
    /// chunk when the usual power-of-two page sizes are used.
    pub fn new(max_file_size: u64) -> Result<Self> {
        if max_file_size < CHUNK_ALIGNMENT || !max_file_size.is_multiple_of(CHUNK_ALIGNMENT) {
            return Err(LimboError::InvalidArgument(format!(
                "maximum physical file size must be a positive multiple of {CHUNK_ALIGNMENT} bytes"
            )));
        }
        Ok(Self { max_file_size })
    }

    pub fn max_file_size(self) -> u64 {
        self.max_file_size
    }
}

/// IO adapter that exposes chunk families as ordinary logical files.
pub struct MultiplexIO {
    inner: Arc<dyn IO>,
    options: MultiplexOptions,
}

impl MultiplexIO {
    pub fn new(inner: Arc<dyn IO>, options: MultiplexOptions) -> Self {
        Self { inner, options }
    }

    pub fn options(&self) -> MultiplexOptions {
        self.options
    }
}

impl Clock for MultiplexIO {
    fn current_time_monotonic(&self) -> MonotonicInstant {
        self.inner.current_time_monotonic()
    }

    fn current_time_wall_clock(&self) -> WallClockInstant {
        self.inner.current_time_wall_clock()
    }
}

impl IO for MultiplexIO {
    fn open_file(&self, path: &str, flags: OpenFlags, direct: bool) -> Result<Arc<dyn File>> {
        Ok(Arc::new(MultiplexFile::open(
            self.inner.clone(),
            path,
            flags,
            direct,
            self.options,
        )?))
    }

    fn open_shared_wal_file(&self, path: &str) -> Result<Arc<dyn File>> {
        // Shared-WAL coordination files are mmap'd and use byte-range locks.
        // They are deliberately not multiplexed.
        self.inner.open_shared_wal_file(path)
    }

    fn remove_file(&self, path: &str) -> Result<()> {
        let chunks = existing_chunk_paths(&self.inner, path)?;
        for chunk in chunks.iter().skip(1).rev() {
            remove_if_present(&self.inner, chunk)?;
        }
        self.inner.remove_file(path)
    }

    fn rename_file(&self, from: &str, to: &str) -> Result<()> {
        let chunks = existing_chunk_paths(&self.inner, from)?;
        if chunks.len() > 1 {
            return Err(LimboError::InvalidArgument(format!(
                "cannot atomically rename multiplexed file '{from}'; retire or remove the logical file through its database API"
            )));
        }
        self.inner.rename_file(from, to)
    }

    fn sync_parent_directory(
        &self,
        path: &str,
        completion: Completion,
        sync_type: FileSyncType,
    ) -> Result<Completion> {
        self.inner
            .sync_parent_directory(path, completion, sync_type)
    }

    fn supports_shared_wal_coordination(&self) -> bool {
        self.inner.supports_shared_wal_coordination()
    }

    fn supports_time_partition_files(&self) -> bool {
        self.inner.supports_time_partition_files()
    }

    fn max_physical_file_size(&self) -> Option<u64> {
        Some(self.options.max_file_size())
    }

    fn step(&self) -> Result<()> {
        self.inner.step()
    }

    fn cancel(&self, completions: &[Completion]) -> Result<()> {
        self.inner.cancel(completions)
    }

    fn drain_completions(&self, completions: &[Completion]) -> Result<()> {
        self.inner.drain_completions(completions)
    }

    fn generate_random_number(&self) -> i64 {
        self.inner.generate_random_number()
    }

    fn fill_bytes(&self, dest: &mut [u8]) {
        self.inner.fill_bytes(dest)
    }

    fn get_memory_io(&self) -> Arc<super::MemoryIO> {
        self.inner.get_memory_io()
    }

    fn register_fixed_buffer(&self, ptr: std::ptr::NonNull<u8>, len: usize) -> Result<u32> {
        self.inner.register_fixed_buffer(ptr, len)
    }

    fn yield_now(&self) {
        self.inner.yield_now()
    }

    fn sleep(&self, duration: std::time::Duration) {
        self.inner.sleep(duration)
    }

    fn file_id(&self, path: &str) -> Result<FileId> {
        self.inner.file_id(path)
    }
}

struct MultiplexFile {
    io: Arc<dyn IO>,
    path: String,
    flags: OpenFlags,
    direct: bool,
    chunk_size: u64,
    chunks: Mutex<Vec<Option<Arc<dyn File>>>>,
    directory_generation: Arc<AtomicUsize>,
    synced_directory_generation: Arc<AtomicUsize>,
}

impl MultiplexFile {
    fn open(
        io: Arc<dyn IO>,
        path: &str,
        flags: OpenFlags,
        direct: bool,
        options: MultiplexOptions,
    ) -> Result<Self> {
        let first = io.open_file(path, flags, direct)?;
        let first_size = first.size()?;
        if first_size > options.max_file_size {
            return Err(LimboError::InvalidArgument(format!(
                "file '{path}' is already {first_size} bytes, larger than the configured {} byte physical-file limit",
                options.max_file_size
            )));
        }

        let second_path = chunk_path(path, 1);
        let second = match io.open_file(
            &second_path,
            (flags & !OpenFlags::Create) | OpenFlags::NoLock,
            direct,
        ) {
            Ok(file) => Some(file),
            Err(error) if is_not_found(&error) => None,
            Err(error) => return Err(error),
        };
        if second.is_some()
            && first_size != options.max_file_size
            && first_size >= CHUNK_ALIGNMENT
            && first_size.is_multiple_of(CHUNK_ALIGNMENT)
        {
            return Err(LimboError::InvalidArgument(format!(
                "multiplexed file '{path}' appears to use a {first_size} byte physical-file limit, not the configured {} bytes",
                options.max_file_size
            )));
        }
        let mut chunks = vec![Some(first)];
        if let Some(second) = second {
            chunks.push(Some(second));
        }
        Ok(Self {
            io,
            path: path.to_string(),
            flags,
            direct,
            chunk_size: options.max_file_size,
            chunks: Mutex::new(chunks),
            directory_generation: Arc::new(AtomicUsize::new(0)),
            synced_directory_generation: Arc::new(AtomicUsize::new(0)),
        })
    }

    fn chunk(&self, index: usize, create: bool) -> Result<Option<Arc<dyn File>>> {
        if index > MAX_CHUNK_INDEX {
            return Err(database_full());
        }
        let mut chunks = self.chunks.lock();
        if let Some(file) = chunks.get(index).and_then(Clone::clone) {
            return Ok(Some(file));
        }
        if create && self.flags.contains(OpenFlags::ReadOnly) {
            return Err(LimboError::ReadOnly);
        }
        let mut flags = self.flags | OpenFlags::NoLock;
        if create {
            flags |= OpenFlags::Create;
        } else {
            flags &= !OpenFlags::Create;
        }
        let path = chunk_path(&self.path, index);
        let file = match self.io.open_file(&path, flags, self.direct) {
            Ok(file) => file,
            Err(error) if !create && is_not_found(&error) => return Ok(None),
            Err(error) => return Err(error),
        };
        if chunks.len() <= index {
            chunks.resize_with(index + 1, || None);
        }
        chunks[index] = Some(file.clone());
        if create && index > 0 {
            self.directory_generation.fetch_add(1, Ordering::AcqRel);
        }
        Ok(Some(file))
    }

    fn existing_chunks(&self) -> Result<Vec<Arc<dyn File>>> {
        let mut files = Vec::new();
        for index in 0..=MAX_CHUNK_INDEX {
            let Some(file) = self.chunk(index, false)? else {
                break;
            };
            let size = file.size()?;
            if size > self.chunk_size {
                return Err(LimboError::Corrupt(format!(
                    "physical chunk '{}' is {size} bytes, larger than the configured {} byte limit",
                    chunk_path(&self.path, index),
                    self.chunk_size
                )));
            }
            files.push(file);
            if index == MAX_CHUNK_INDEX {
                break;
            }
            let next = self.chunk(index + 1, false)?;
            if next.is_none() {
                break;
            }
        }
        Ok(files)
    }

    fn logical_size(&self) -> Result<u64> {
        let chunks = self.existing_chunks()?;
        let Some(last) = chunks.last() else {
            return Ok(0);
        };
        let prefix = (chunks.len() as u64 - 1)
            .checked_mul(self.chunk_size)
            .ok_or_else(database_full)?;
        prefix.checked_add(last.size()?).ok_or_else(database_full)
    }

    fn prepare_gap(&self, pos: u64, group: &mut CompletionGroup) -> Result<()> {
        let current_size = self.logical_size()?;
        if pos <= current_size {
            return Ok(());
        }
        let target_chunk = usize::try_from(pos / self.chunk_size).map_err(|_| database_full())?;
        let current_chunk = if current_size == 0 {
            0
        } else {
            usize::try_from((current_size - 1) / self.chunk_size).map_err(|_| database_full())?
        };
        if target_chunk <= current_chunk {
            return Ok(());
        }

        for index in current_chunk..target_chunk {
            let file = self
                .chunk(index, true)?
                .expect("creating a chunk must return a file");
            if file.size()? == self.chunk_size {
                continue;
            }
            let completion = file.truncate(self.chunk_size, Completion::new_trunc(|_| {}))?;
            group.add(&completion);
        }
        self.chunk(target_chunk, true)?;
        Ok(())
    }

    fn submit_writes(
        &self,
        pos: u64,
        buffers: Vec<Arc<Buffer>>,
        parent: Completion,
    ) -> Result<Completion> {
        let total_len = buffers.iter().try_fold(0usize, |total, buffer| {
            total.checked_add(buffer.len()).ok_or_else(database_full)
        })?;
        if total_len == 0 {
            parent.complete(0);
            return Ok(parent);
        }
        if total_len > i32::MAX as usize {
            return Err(LimboError::InvalidArgument(
                "one multiplexed write cannot exceed i32::MAX bytes".to_string(),
            ));
        }
        let logical_end = pos
            .checked_add(total_len as u64)
            .ok_or_else(database_full)?;
        let last_chunk =
            usize::try_from((logical_end - 1) / self.chunk_size).map_err(|_| database_full())?;
        if last_chunk > MAX_CHUNK_INDEX {
            return Err(database_full());
        }

        let written = Arc::new(AtomicUsize::new(0));
        let written_for_group = written.clone();
        let parent_for_group = parent.clone();
        let mut group = CompletionGroup::new(move |result| match result {
            Ok(_) => parent_for_group.complete(
                i32::try_from(written_for_group.load(Ordering::Acquire))
                    .expect("write byte count was checked above"),
            ),
            Err(error) => parent_for_group.error(error),
        });
        if let Err(error) = self.prepare_gap(pos, &mut group) {
            return self.cancel_group(group, parent, error);
        }

        let mut logical_pos = pos;
        let mut pending: Option<(usize, u64, Vec<Arc<Buffer>>)> = None;
        for buffer in buffers {
            let mut offset = 0usize;
            while offset < buffer.len() {
                let chunk_index = usize::try_from(logical_pos / self.chunk_size)
                    .expect("the last chunk index was validated above");
                let chunk_offset = logical_pos % self.chunk_size;
                let available = usize::try_from(self.chunk_size - chunk_offset)
                    .expect("chunk remainder fits usize");
                let len = available.min(buffer.len() - offset);
                let view = if offset == 0 && len == buffer.len() {
                    buffer.clone()
                } else {
                    Arc::new(Buffer::new_view(buffer.clone(), offset, len))
                };
                match &mut pending {
                    Some((pending_index, _, pending_buffers)) if *pending_index == chunk_index => {
                        pending_buffers.push(view)
                    }
                    Some(_) => {
                        if let Err(error) =
                            self.submit_chunk_write(pending.take().unwrap(), &written, &mut group)
                        {
                            return self.cancel_group(group, parent, error);
                        }
                        pending = Some((chunk_index, chunk_offset, vec![view]));
                    }
                    None => pending = Some((chunk_index, chunk_offset, vec![view])),
                }
                offset += len;
                logical_pos += len as u64;
            }
        }
        if let Some(pending) = pending {
            if let Err(error) = self.submit_chunk_write(pending, &written, &mut group) {
                return self.cancel_group(group, parent, error);
            }
        }
        Ok(group.build())
    }

    fn submit_chunk_write(
        &self,
        (index, pos, buffers): (usize, u64, Vec<Arc<Buffer>>),
        total: &Arc<AtomicUsize>,
        group: &mut CompletionGroup,
    ) -> Result<()> {
        let file = self
            .chunk(index, true)?
            .expect("creating a chunk must return a file");
        let total = total.clone();
        let completion = Completion::new_write(move |result| {
            if let Ok(bytes) = result {
                total.fetch_add(bytes as usize, Ordering::AcqRel);
            }
        });
        let completion = file.pwritev(pos, buffers, completion)?;
        group.add(&completion);
        Ok(())
    }

    fn cancel_group<T>(
        &self,
        group: CompletionGroup,
        parent: Completion,
        error: LimboError,
    ) -> Result<T> {
        group.cancel();
        self.io.drain_completions(group.completions())?;
        parent.abort();
        Err(error)
    }

    fn first(&self) -> Arc<dyn File> {
        self.chunks.lock()[0]
            .as_ref()
            .expect("the first chunk is opened with the logical file")
            .clone()
    }
}

impl File for MultiplexFile {
    fn lock_file(&self, exclusive: bool) -> Result<()> {
        self.first().lock_file(exclusive)
    }

    fn unlock_file(&self) -> Result<()> {
        self.first().unlock_file()
    }

    fn pread(&self, pos: u64, parent: Completion) -> Result<Completion> {
        let buffer = parent.as_read().buf_arc();
        let logical_size = self.logical_size()?;
        if buffer.is_empty() || pos >= logical_size {
            parent.complete(0);
            return Ok(parent);
        }
        let read_len = usize::try_from((logical_size - pos).min(buffer.len() as u64))
            .expect("read length is bounded by the buffer length");
        let total = Arc::new(AtomicUsize::new(0));
        let total_for_group = total.clone();
        let parent_for_group = parent.clone();
        let mut group = CompletionGroup::new(move |result| match result {
            Ok(_) => parent_for_group.complete(
                i32::try_from(total_for_group.load(Ordering::Acquire))
                    .expect("read length is bounded by a completion's i32 result"),
            ),
            Err(error) => parent_for_group.error(error),
        });

        let mut logical_pos = pos;
        let mut buffer_offset = 0usize;
        while buffer_offset < read_len {
            let chunk_index = match usize::try_from(logical_pos / self.chunk_size) {
                Ok(index) => index,
                Err(_) => return self.cancel_group(group, parent, database_full()),
            };
            let chunk_offset = logical_pos % self.chunk_size;
            let len = usize::try_from(self.chunk_size - chunk_offset)
                .expect("chunk remainder fits usize")
                .min(read_len - buffer_offset);
            let file = match self.chunk(chunk_index, false) {
                Ok(Some(file)) => file,
                Ok(None) => {
                    return self.cancel_group(
                        group,
                        parent,
                        LimboError::Corrupt(format!(
                            "multiplexed file '{}' is missing chunk {chunk_index}",
                            self.path
                        )),
                    )
                }
                Err(error) => return self.cancel_group(group, parent, error),
            };
            let physical_size = match file.size() {
                Ok(size) => size,
                Err(error) => return self.cancel_group(group, parent, error),
            };
            let physical_len = physical_size.saturating_sub(chunk_offset).min(len as u64) as usize;
            if physical_len < len {
                buffer.as_mut_slice()[buffer_offset + physical_len..buffer_offset + len].fill(0);
                total.fetch_add(len - physical_len, Ordering::AcqRel);
            }
            if physical_len == 0 {
                logical_pos += len as u64;
                buffer_offset += len;
                continue;
            }
            let total = total.clone();
            let view = Arc::new(Buffer::new_view(
                buffer.clone(),
                buffer_offset,
                physical_len,
            ));
            let completion = Completion::new_read(view, move |result| {
                if let Ok((_, bytes)) = result {
                    total.fetch_add(bytes as usize, Ordering::AcqRel);
                }
                None
            });
            let completion = match file.pread(chunk_offset, completion) {
                Ok(completion) => completion,
                Err(error) => return self.cancel_group(group, parent, error),
            };
            group.add(&completion);
            logical_pos += len as u64;
            buffer_offset += len;
        }
        Ok(group.build())
    }

    fn pwrite(&self, pos: u64, buffer: Arc<Buffer>, parent: Completion) -> Result<Completion> {
        self.submit_writes(pos, vec![buffer], parent)
    }

    fn pwritev(
        &self,
        pos: u64,
        buffers: Vec<Arc<Buffer>>,
        parent: Completion,
    ) -> Result<Completion> {
        self.submit_writes(pos, buffers, parent)
    }

    fn sync(&self, parent: Completion, sync_type: FileSyncType) -> Result<Completion> {
        let files = self.existing_chunks()?;
        let directory_generation = self.directory_generation.load(Ordering::Acquire);
        let directory_needs_sync =
            directory_generation > self.synced_directory_generation.load(Ordering::Acquire);
        let synced_directory_generation = self.synced_directory_generation.clone();
        let parent_for_group = parent.clone();
        let mut group = CompletionGroup::new(move |result| match result {
            Ok(_) => {
                if directory_needs_sync {
                    synced_directory_generation.fetch_max(directory_generation, Ordering::Release);
                }
                parent_for_group.complete(0);
            }
            Err(error) => parent_for_group.error(error),
        });
        for file in files {
            let completion = match file.sync(Completion::new_sync(|_| {}), sync_type) {
                Ok(completion) => completion,
                Err(error) => return self.cancel_group(group, parent, error),
            };
            group.add(&completion);
        }
        if directory_needs_sync {
            let completion = match self.io.sync_parent_directory(
                &self.path,
                Completion::new_sync(|_| {}),
                sync_type,
            ) {
                Ok(completion) => completion,
                Err(error) => return self.cancel_group(group, parent, error),
            };
            group.add(&completion);
        }
        Ok(group.build())
    }

    fn size(&self) -> Result<u64> {
        self.logical_size()
    }

    fn truncate(&self, len: u64, parent: Completion) -> Result<Completion> {
        let last_index = if len == 0 {
            0
        } else {
            usize::try_from((len - 1) / self.chunk_size).map_err(|_| database_full())?
        };
        if last_index > MAX_CHUNK_INDEX {
            return Err(database_full());
        }
        let physical_len = if len == 0 {
            0
        } else {
            (len - 1) % self.chunk_size + 1
        };
        let existing_count = self.existing_chunks()?.len();
        let mut target_files = Vec::with_capacity(last_index + 1);
        for index in 0..=last_index {
            target_files.push(
                self.chunk(index, true)?
                    .expect("creating a chunk must return a file"),
            );
        }
        {
            let mut chunks = self.chunks.lock();
            if chunks.len() > last_index + 1 {
                chunks.truncate(last_index + 1);
            }
        }
        for index in (last_index + 1..existing_count).rev() {
            remove_if_present(&self.io, &chunk_path(&self.path, index))?;
            self.directory_generation.fetch_add(1, Ordering::AcqRel);
        }

        let parent_for_group = parent.clone();
        let mut group = CompletionGroup::new(move |result| match result {
            Ok(_) => parent_for_group.complete(0),
            Err(error) => parent_for_group.error(error),
        });
        for (index, file) in target_files.into_iter().enumerate() {
            let target_len = if index == last_index {
                physical_len
            } else {
                self.chunk_size
            };
            let completion = match file.truncate(target_len, Completion::new_trunc(|_| {})) {
                Ok(completion) => completion,
                Err(error) => return self.cancel_group(group, parent, error),
            };
            group.add(&completion);
        }
        Ok(group.build())
    }

    fn has_hole(&self, pos: usize, len: usize) -> Result<bool> {
        let mut logical_pos = pos as u64;
        let end = logical_pos
            .checked_add(len as u64)
            .ok_or_else(database_full)?;
        while logical_pos < end {
            let index =
                usize::try_from(logical_pos / self.chunk_size).map_err(|_| database_full())?;
            let offset = logical_pos % self.chunk_size;
            let part_len = (end - logical_pos).min(self.chunk_size - offset);
            let Some(file) = self.chunk(index, false)? else {
                return Ok(true);
            };
            if file.has_hole(offset as usize, part_len as usize)? {
                return Ok(true);
            }
            logical_pos += part_len;
        }
        Ok(false)
    }

    fn punch_hole(&self, pos: usize, len: usize) -> Result<()> {
        let mut logical_pos = pos as u64;
        let end = logical_pos
            .checked_add(len as u64)
            .ok_or_else(database_full)?;
        while logical_pos < end {
            let index =
                usize::try_from(logical_pos / self.chunk_size).map_err(|_| database_full())?;
            let offset = logical_pos % self.chunk_size;
            let part_len = (end - logical_pos).min(self.chunk_size - offset);
            if let Some(file) = self.chunk(index, false)? {
                file.punch_hole(offset as usize, part_len as usize)?;
            }
            logical_pos += part_len;
        }
        Ok(())
    }

    fn shared_wal_lock_byte(
        &self,
        offset: u64,
        exclusive: bool,
        kind: SharedWalLockKind,
    ) -> Result<()> {
        self.first().shared_wal_lock_byte(offset, exclusive, kind)
    }

    fn shared_wal_try_lock_byte(
        &self,
        offset: u64,
        exclusive: bool,
        kind: SharedWalLockKind,
    ) -> Result<bool> {
        self.first()
            .shared_wal_try_lock_byte(offset, exclusive, kind)
    }

    fn shared_wal_unlock_byte(&self, offset: u64, kind: SharedWalLockKind) -> Result<()> {
        self.first().shared_wal_unlock_byte(offset, kind)
    }

    fn shared_wal_set_len(&self, len: u64) -> Result<()> {
        self.first().shared_wal_set_len(len)
    }

    fn shared_wal_map(&self, offset: u64, len: usize) -> Result<Box<dyn SharedWalMappedRegion>> {
        self.first().shared_wal_map(offset, len)
    }
}

fn chunk_path(path: &str, index: usize) -> String {
    if index == 0 {
        path.to_string()
    } else {
        format!("{path}.{index:03}")
    }
}

fn database_full() -> LimboError {
    LimboError::DatabaseFull("multiplexed file exceeds the supported logical size".to_string())
}

fn is_not_found(error: &LimboError) -> bool {
    matches!(
        error,
        LimboError::CompletionError(CompletionError::IOError(std::io::ErrorKind::NotFound, _))
    )
}

fn remove_if_present(io: &Arc<dyn IO>, path: &str) -> Result<()> {
    match io.remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if is_not_found(&error) => Ok(()),
        Err(error) => Err(error),
    }
}

fn existing_chunk_paths(io: &Arc<dyn IO>, path: &str) -> Result<Vec<String>> {
    let mut paths = vec![path.to_string()];
    for index in 1..=MAX_CHUNK_INDEX {
        let chunk = chunk_path(path, index);
        match io.open_file(&chunk, OpenFlags::ReadOnly | OpenFlags::NoLock, false) {
            Ok(file) => {
                drop(file);
                paths.push(chunk);
            }
            Err(error) if is_not_found(&error) => break,
            Err(error) => return Err(error),
        }
    }
    Ok(paths)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemoryIO;
    #[cfg(feature = "io_memory_yield")]
    use crate::MemoryYieldIO;

    const LIMIT: u64 = CHUNK_ALIGNMENT;

    fn io() -> (Arc<MemoryIO>, Arc<MultiplexIO>) {
        let inner = Arc::new(MemoryIO::new());
        let multiplex = Arc::new(MultiplexIO::new(
            inner.clone(),
            MultiplexOptions::new(LIMIT).unwrap(),
        ));
        (inner, multiplex)
    }

    fn write(file: &Arc<dyn File>, pos: u64, bytes: Vec<u8>) {
        let expected = bytes.len() as i32;
        let completion = Completion::new_write(move |result| {
            assert_eq!(result.unwrap(), expected);
        });
        drop(
            file.pwrite(pos, Arc::new(Buffer::new(bytes)), completion)
                .unwrap(),
        );
    }

    fn read(file: &Arc<dyn File>, pos: u64, len: usize) -> Vec<u8> {
        let buffer = Arc::new(Buffer::new_temporary(len));
        let output = buffer.clone();
        let completion = Completion::new_read(buffer, move |result| {
            let (_, bytes) = result.unwrap();
            assert_eq!(bytes as usize, len);
            None
        });
        drop(file.pread(pos, completion).unwrap());
        output.as_slice().to_vec()
    }

    #[test]
    fn rejects_unaligned_limits() {
        assert!(MultiplexOptions::new(0).is_err());
        assert!(MultiplexOptions::new(20 * 1024 * 1024).is_ok());
        assert!(MultiplexOptions::new(20 * 1024 * 1024 + 1).is_err());
    }

    #[test]
    fn write_and_read_cross_a_chunk_boundary() {
        let (inner, multiplex) = io();
        let file = multiplex
            .open_file("events.db", OpenFlags::Create, false)
            .unwrap();
        let bytes: Vec<_> = (0..128).map(|value| value as u8).collect();
        write(&file, LIMIT - 64, bytes.clone());

        assert_eq!(file.size().unwrap(), LIMIT + 64);
        assert_eq!(read(&file, LIMIT - 64, bytes.len()), bytes);
        assert_eq!(
            inner
                .open_file("events.db", OpenFlags::None, false)
                .unwrap()
                .size()
                .unwrap(),
            LIMIT
        );
        assert_eq!(
            inner
                .open_file("events.db.001", OpenFlags::None, false)
                .unwrap()
                .size()
                .unwrap(),
            64
        );
    }

    #[test]
    fn sparse_write_materializes_full_intermediate_chunks() {
        let (inner, multiplex) = io();
        let file = multiplex
            .open_file("events.db", OpenFlags::Create, false)
            .unwrap();
        write(&file, LIMIT * 2 + 7, vec![9, 8, 7]);

        assert_eq!(file.size().unwrap(), LIMIT * 2 + 10);
        for path in ["events.db", "events.db.001"] {
            assert_eq!(
                inner
                    .open_file(path, OpenFlags::None, false)
                    .unwrap()
                    .size()
                    .unwrap(),
                LIMIT
            );
        }
        assert_eq!(read(&file, LIMIT * 2 + 7, 3), vec![9, 8, 7]);
    }

    #[test]
    fn truncate_removes_later_chunks() {
        let (inner, multiplex) = io();
        let file = multiplex
            .open_file("events.db", OpenFlags::Create, false)
            .unwrap();
        write(&file, LIMIT - 2, vec![1, 2, 3, 4]);

        drop(
            file.truncate(LIMIT - 1, Completion::new_trunc(|_| {}))
                .unwrap(),
        );
        assert_eq!(file.size().unwrap(), LIMIT - 1);
        assert!(inner
            .open_file("events.db.001", OpenFlags::None, false)
            .is_err());
    }

    #[test]
    fn reopen_reads_the_same_logical_file() {
        let (_, multiplex) = io();
        let file = multiplex
            .open_file("events.db", OpenFlags::Create, false)
            .unwrap();
        write(&file, LIMIT - 2, vec![1, 2, 3, 4]);
        drop(file);

        let reopened = multiplex
            .open_file("events.db", OpenFlags::None, false)
            .unwrap();
        assert_eq!(reopened.size().unwrap(), LIMIT + 2);
        assert_eq!(read(&reopened, LIMIT - 2, 4), vec![1, 2, 3, 4]);
    }

    #[test]
    fn vectored_write_splits_buffers_at_the_boundary() {
        let (_, multiplex) = io();
        let file = multiplex
            .open_file("events.db", OpenFlags::Create, false)
            .unwrap();
        let completion = Completion::new_write(|result| assert_eq!(result.unwrap(), 6));
        drop(
            file.pwritev(
                LIMIT - 3,
                vec![
                    Arc::new(Buffer::new(vec![1, 2])),
                    Arc::new(Buffer::new(vec![3, 4, 5, 6])),
                ],
                completion,
            )
            .unwrap(),
        );

        assert_eq!(read(&file, LIMIT - 3, 6), vec![1, 2, 3, 4, 5, 6]);
    }

    #[test]
    fn reopen_rejects_a_different_chunk_size_after_rollover() {
        let (inner, multiplex) = io();
        let file = multiplex
            .open_file("events.db", OpenFlags::Create, false)
            .unwrap();
        write(&file, LIMIT - 2, vec![1, 2, 3, 4]);
        drop(file);

        let changed = MultiplexIO::new(
            inner,
            MultiplexOptions::new(LIMIT * 2).expect("larger limit is valid"),
        );
        assert!(changed
            .open_file("events.db", OpenFlags::None, false)
            .is_err());
    }

    #[test]
    fn short_earlier_chunk_is_exposed_as_a_sparse_fixed_slot() {
        let (inner, multiplex) = io();
        let first = inner
            .open_file("events.db", OpenFlags::Create, false)
            .unwrap();
        write(&first, 0, vec![1]);
        let second = inner
            .open_file("events.db.001", OpenFlags::Create, false)
            .unwrap();
        write(&second, 0, vec![2]);

        let file = multiplex
            .open_file("events.db", OpenFlags::None, false)
            .unwrap();
        assert_eq!(file.size().unwrap(), LIMIT + 1);
        assert_eq!(read(&file, LIMIT - 1, 2), vec![0, 2]);
    }

    #[test]
    fn extending_truncate_creates_zero_filled_chunks() {
        let (_, multiplex) = io();
        let file = multiplex
            .open_file("events.db", OpenFlags::Create, false)
            .unwrap();
        drop(
            file.truncate(
                LIMIT + 7,
                Completion::new_trunc(|result| {
                    result.unwrap();
                }),
            )
            .unwrap(),
        );

        assert_eq!(file.size().unwrap(), LIMIT + 7);
        assert_eq!(read(&file, LIMIT + 3, 4), vec![0; 4]);
    }

    #[test]
    fn remove_deletes_the_complete_chunk_family() {
        let (inner, multiplex) = io();
        let file = multiplex
            .open_file("events.db", OpenFlags::Create, false)
            .unwrap();
        write(&file, LIMIT - 2, vec![1, 2, 3, 4]);
        drop(file);

        multiplex.remove_file("events.db").unwrap();
        assert!(inner
            .open_file("events.db", OpenFlags::None, false)
            .is_err());
        assert!(inner
            .open_file("events.db.001", OpenFlags::None, false)
            .is_err());
    }

    #[cfg(feature = "io_memory_yield")]
    #[test]
    fn split_operations_complete_only_after_every_deferred_child() {
        let inner: Arc<dyn IO> = Arc::new(MemoryYieldIO::new());
        let multiplex = Arc::new(MultiplexIO::new(
            inner.clone(),
            MultiplexOptions::new(LIMIT).unwrap(),
        ));
        let file = multiplex
            .open_file("events.db", OpenFlags::Create, false)
            .unwrap();
        let completion = file
            .pwrite(
                LIMIT - 2,
                Arc::new(Buffer::new(vec![1, 2, 3, 4])),
                Completion::new_write(|result| assert_eq!(result.unwrap(), 4)),
            )
            .unwrap();
        assert!(!completion.finished());
        while !completion.finished() {
            inner.step().unwrap();
        }
        let output = Arc::new(Buffer::new_temporary(4));
        let completion = file
            .pread(
                LIMIT - 2,
                Completion::new_read(output.clone(), |result| {
                    assert_eq!(result.unwrap().1, 4);
                    None
                }),
            )
            .unwrap();
        while !completion.finished() {
            inner.step().unwrap();
        }
        assert_eq!(output.as_slice(), &[1, 2, 3, 4]);

        let completion = file
            .truncate(
                LIMIT * 2 + 7,
                Completion::new_trunc(|result| {
                    result.unwrap();
                }),
            )
            .unwrap();
        assert!(!completion.finished());
        while !completion.finished() {
            inner.step().unwrap();
        }
        assert_eq!(file.size().unwrap(), LIMIT * 2 + 7);
    }
}

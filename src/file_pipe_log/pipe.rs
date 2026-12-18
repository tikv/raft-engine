// Copyright (c) 2017-present, PingCAP, Inc. Licensed under Apache-2.0.

use std::collections::VecDeque;
use std::fs::File as StdFile;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crossbeam::utils::CachePadded;
use fail::fail_point;
use fs2::FileExt;
use log::error;
use parking_lot::{Mutex, MutexGuard, RwLock};

use crate::config::Config;
use crate::env::{FileSystem, Handle, Permission};
use crate::errors::is_no_space_err;
use crate::event_listener::EventListener;
use crate::metrics::*;
use crate::pipe_log::{
    FileBlockHandle, FileId, FileSeq, LogFileContext, LogQueue, PipeLog, ReactiveBytes,
};
use crate::{Error, Result, perf_context};

use super::format::{FileNameExt, LogFileFormat, build_reserved_file_name};
use super::log_file::{
    LogFileWriter, build_file_reader, build_file_writer, build_file_writer_with_size,
    needs_header_reset,
};

pub type PathId = usize;
pub type Paths = Vec<PathBuf>;

/// Main directory path id.
pub const DEFAULT_PATH_ID: PathId = 0;
/// FileSeq of logs must start from `1` by default to keep backward
/// compatibility.
pub const DEFAULT_FIRST_FILE_SEQ: FileSeq = 1;

pub struct File<F: FileSystem> {
    pub seq: FileSeq,
    pub handle: Arc<F::Handle>,
    pub format: LogFileFormat,
    pub path_id: PathId,
    pub reserved: bool,
}

struct WritableFile<F: FileSystem> {
    pub seq: FileSeq,
    pub writer: LogFileWriter<F>,
    pub format: LogFileFormat,
}

/// A file-based log storage that arranges files as one single queue.
pub(super) struct SinglePipe<F: FileSystem> {
    queue: LogQueue,
    paths: Paths,
    file_system: Arc<F>,
    listeners: Vec<Arc<dyn EventListener>>,
    default_format: LogFileFormat,
    target_file_size: usize,

    capacity: usize,
    active_files: CachePadded<RwLock<VecDeque<File<F>>>>,
    /// This contains both reserved files and files recycled from
    /// `active_files`.
    recycled_files: CachePadded<RwLock<VecDeque<File<F>>>>,

    /// The log file opened for write.
    ///
    /// `writable_file` must be locked first to acquire both `files` and
    /// `writable_file`
    writable_file: CachePadded<Mutex<WritableFile<F>>>,
}

impl<F: FileSystem> Drop for SinglePipe<F> {
    fn drop(&mut self) {
        let mut writable_file = self.writable_file.lock();
        if let Err(e) = writable_file.writer.try_close() {
            error!("error while closing the active writer: {e}");
        }
        let mut recycled_files = self.recycled_files.write();
        let mut next_reserved_seq = recycled_files
            .iter()
            .rev()
            .find_map(|f| if f.reserved { Some(f.seq + 1) } else { None })
            .unwrap_or(DEFAULT_FIRST_FILE_SEQ);
        while let Some(f) = recycled_files.pop_back() {
            if f.reserved {
                break;
            }
            let file_id = FileId::new(self.queue, f.seq);
            let path = file_id.build_file_path(&self.paths[f.path_id]);
            let dst = self.paths[0].join(build_reserved_file_name(next_reserved_seq));
            if let Err(e) = self.file_system.reuse(path, dst) {
                error!("error while renaming recycled file during shutdown: {}", e);
            } else {
                next_reserved_seq += 1;
            }
        }
    }
}

impl<F: FileSystem> SinglePipe<F> {
    /// Opens a new [`SinglePipe`].
    pub fn open(
        cfg: &Config,
        paths: Paths,
        file_system: Arc<F>,
        listeners: Vec<Arc<dyn EventListener>>,
        queue: LogQueue,
        mut active_files: Vec<File<F>>,
        recycled_files: Vec<File<F>>,
    ) -> Result<Self> {
        let alignment = || {
            fail_point!("file_pipe_log::open::force_set_alignment", |_| { 16 });
            0
        };
        let default_format = LogFileFormat::new(cfg.format_version, alignment());

        // Open or create active file.
        let no_active_files = active_files.is_empty();
        let created_path = if no_active_files {
            let path_id = find_available_dir(&paths, cfg.target_file_size.0 as usize);
            let file_id = FileId::new(queue, DEFAULT_FIRST_FILE_SEQ);
            let path = file_id.build_file_path(&paths[path_id]);
            active_files.push(File {
                seq: file_id.seq,
                handle: file_system.create(&path)?.into(),
                format: default_format,
                path_id,
                reserved: false,
            });
            Some(path)
        } else {
            None
        };
        let (file_seq, file_path_id, file_handle, initial_format) = {
            let f = active_files.last().unwrap();
            (f.seq, f.path_id, f.handle.clone(), f.format)
        };
        let mut reset_header = no_active_files;
        let open_writer = (|| -> Result<WritableFile<F>> {
            let file_size = file_handle.file_size()?;
            reset_header = no_active_files || needs_header_reset(file_size, initial_format);
            let file_format = if reset_header {
                default_format
            } else {
                initial_format
            };
            // Persist the header (and directory entry) both when writing a new
            // or reset header and when reopening an empty header-only file, so
            // retries after a partial open or failed cleanup cannot bypass
            // header durability.
            let sync_header =
                reset_header || file_size == LogFileFormat::encoded_len(file_format.version);
            let mut writer = build_file_writer_with_size(
                file_system.as_ref(),
                file_handle.clone(),
                file_format,
                file_size,
                reset_header,
            )?;
            if sync_header {
                // File header must be persisted so power loss before a new
                // entry is written does not leave an uninitialized or corrupt
                // header on disk.
                writer.try_sync()?;
                try_sync_dir(&paths[file_path_id])?;
            }
            Ok(WritableFile {
                seq: file_seq,
                writer,
                format: file_format,
            })
        })();
        let writable_file = match open_writer {
            Ok(w) => {
                active_files.last_mut().unwrap().format = w.format;
                w
            }
            Err(e) => {
                if let Some(path) = created_path {
                    drop(file_handle);
                    drop(active_files);
                    let _ = file_system.delete(&path);
                } else if reset_header {
                    let _ = file_handle.truncate(0);
                }
                return Err(e);
            }
        };

        let (len, recycled_len) = (active_files.len(), recycled_files.len());
        for f in active_files.iter() {
            for listener in &listeners {
                listener.post_new_log_file(FileId { queue, seq: f.seq });
            }
        }

        let pipe = Self {
            queue,
            paths,
            file_system,
            listeners,
            default_format,
            target_file_size: cfg.target_file_size.0 as usize,
            capacity: if queue == LogQueue::Append {
                cfg.recycle_capacity()
            } else {
                0
            },
            active_files: RwLock::new(active_files.into()).into(),
            recycled_files: RwLock::new(recycled_files.into()).into(),
            writable_file: Mutex::new(writable_file).into(),
        };
        pipe.flush_metrics(len);
        pipe.flush_recycle_metrics(recycled_len);
        Ok(pipe)
    }

    /// Synchronizes all metadatas associated with the working directory to the
    /// filesystem.
    fn sync_dir(&self, path_id: PathId) -> Result<()> {
        debug_assert!(!self.paths.is_empty());

        // Panic if sync calls fail, keep consistent with the behavior of
        // `LogFileWriter::sync()`.
        try_sync_dir(&self.paths[path_id]).unwrap();
        Ok(())
    }

    /// Recycles one obsolete file from the recycled file list and return its
    /// [`PathId`] and [`F::Handle`] if success.
    fn recycle_file(&self, seq: FileSeq) -> Option<Result<(PathId, F::Handle)>> {
        let new_file_id = FileId {
            seq,
            queue: self.queue,
        };
        let (recycle_file, recycle_len) = {
            let mut recycled_files = self.recycled_files.write();
            (recycled_files.pop_front(), recycled_files.len())
        };
        if let Some(f) = recycle_file {
            let fname = if f.reserved {
                build_reserved_file_name(f.seq)
            } else {
                FileId::new(self.queue, f.seq).build_file_name()
            };
            let src_path = self.paths[f.path_id].join(fname);
            let dst_path = new_file_id.build_file_path(&self.paths[f.path_id]);
            if let Err(e) = self.file_system.reuse(&src_path, &dst_path) {
                error!("error while trying to reuse recycled file, err: {e}");
                if let Err(e) = self.file_system.delete(&src_path) {
                    error!("error while trying to delete recycled file, err: {e}");
                }
            } else {
                self.flush_recycle_metrics(recycle_len);
                return match self.file_system.open(&dst_path, Permission::ReadWrite) {
                    Ok(handle) => Some(Ok((f.path_id, handle))),
                    Err(e) => Some(Err(e.into())),
                };
            }
        }
        None
    }

    /// Creates a new log file according to the given [`FileSeq`].
    fn new_file(&self, seq: FileSeq) -> Result<(PathId, F::Handle)> {
        let new_file_id = FileId {
            seq,
            queue: self.queue,
        };
        let path_id = find_available_dir(&self.paths, self.target_file_size);
        let path = new_file_id.build_file_path(&self.paths[path_id]);
        Ok((path_id, self.file_system.create(path)?))
    }

    /// Returns a shared [`LogFd`] for the specified file sequence number.
    fn get_fd(&self, file_seq: FileSeq) -> Result<Arc<F::Handle>> {
        let files = self.active_files.read();
        if !(files[0].seq..files[0].seq + files.len() as u64).contains(&file_seq) {
            return Err(Error::Corruption("file seqno out of range".to_owned()));
        }
        Ok(files[(file_seq - files[0].seq) as usize].handle.clone())
    }

    /// Creates a new file for write, and rotates the active log file.
    ///
    /// This operation is atomic in face of errors.
    fn rotate_imp(&self, writable_file: &mut MutexGuard<WritableFile<F>>) -> Result<()> {
        let _t = StopWatch::new((
            &*LOG_ROTATE_DURATION_HISTOGRAM,
            perf_context!(log_rotate_duration),
        ));
        let new_seq = writable_file.seq + 1;
        debug_assert!(new_seq > DEFAULT_FIRST_FILE_SEQ);

        writable_file.writer.close()?;

        let (path_id, handle) = self
            .recycle_file(new_seq)
            .unwrap_or_else(|| self.new_file(new_seq))?;
        let f = File::<F> {
            seq: new_seq,
            handle: handle.into(),
            format: self.default_format,
            path_id,
            reserved: false,
        };
        let mut new_file = WritableFile {
            seq: new_seq,
            writer: build_file_writer(
                self.file_system.as_ref(),
                f.handle.clone(),
                f.format,
                true, /* force_reset */
            )?,
            format: f.format,
        };
        // File header must be persisted. This way we can recover gracefully if power
        // loss before a new entry is written.
        new_file.writer.sync()?;
        self.sync_dir(path_id)?;

        **writable_file = new_file;
        let len = {
            let mut files = self.active_files.write();
            files.push_back(f);
            files.len()
        };
        self.flush_metrics(len);
        for listener in &self.listeners {
            listener.post_new_log_file(FileId {
                queue: self.queue,
                seq: new_seq,
            });
        }
        Ok(())
    }

    /// Synchronizes current states to related metrics.
    fn flush_metrics(&self, len: usize) {
        match self.queue {
            LogQueue::Append => LOG_FILE_COUNT.append.set(len as i64),
            LogQueue::Rewrite => LOG_FILE_COUNT.rewrite.set(len as i64),
        }
    }

    /// Synchronizes current recycled states to related metrics.
    fn flush_recycle_metrics(&self, len: usize) {
        match self.queue {
            LogQueue::Append => RECYCLED_FILE_COUNT.append.set(len as i64),
            LogQueue::Rewrite => RECYCLED_FILE_COUNT.rewrite.set(len as i64),
        }
    }
}

impl<F: FileSystem> SinglePipe<F> {
    fn read_bytes(&self, handle: FileBlockHandle) -> Result<Vec<u8>> {
        let fd = self.get_fd(handle.id.seq)?;
        // As the header of each log file already parsed in the processing of loading
        // log files, we just need to build the `LogFileReader`.
        let mut reader = build_file_reader(self.file_system.as_ref(), fd)?;
        reader.read(handle)
    }

    fn append<T: ReactiveBytes + ?Sized>(&self, bytes: &mut T) -> Result<FileBlockHandle> {
        fail_point!("file_pipe_log::append");
        let mut writable_file = self.writable_file.lock();
        if writable_file.writer.offset() >= self.target_file_size {
            self.rotate_imp(&mut writable_file)?;
        }

        let seq = writable_file.seq;
        let format = writable_file.format;
        let ctx = LogFileContext {
            id: FileId::new(self.queue, seq),
            version: format.version,
        };
        let writer = &mut writable_file.writer;

        #[cfg(feature = "failpoints")]
        {
            use crate::util::round_up;

            let corrupted_padding = || {
                fail_point!("file_pipe_log::append::corrupted_padding", |_| true);
                false
            };
            if format.version.has_log_signing() && format.alignment > 0 {
                let s_off = round_up(writer.offset(), format.alignment as usize);
                if s_off > writer.offset() {
                    let len = s_off - writer.offset();
                    let mut zeros = vec![0; len];
                    if corrupted_padding() {
                        zeros[len - 1] = 8_u8;
                    }
                    writer.write(&zeros, self.target_file_size)?;
                }
            }
        }
        let start_offset = writer.offset();
        if let Err(e) = writer.write(bytes.as_bytes(&ctx), self.target_file_size) {
            writer.truncate()?;
            if is_no_space_err(&e) {
                // TODO: There exists several corner cases should be tackled if
                // `bytes.len()` > `target_file_size`. For example,
                // - [1] main-dir has no recycled logs, and spill-dir have several recycled
                //   logs.
                // - [2] main-dir has several recycled logs, and sum(recycled_logs.size()) <
                //   expected_file_size, but no recycled logs exist in spill-dir.
                // - [3] Both main-dir and spill-dir have several recycled logs.
                // But as `bytes.len()` is always smaller than `target_file_size` in common
                // cases, this issue will be ignored temprorarily.
                self.rotate_imp(&mut writable_file)?;
                // If there still exists free space for this record, rotate the file
                // and return a special TryAgain Err (for retry) to the caller.
                return Err(Error::TryAgain(format!(
                    "error when append [{:?}:{seq}]: {e}",
                    self.queue,
                )));
            }
            return Err(Error::Io(e));
        }
        let handle = FileBlockHandle {
            id: FileId {
                queue: self.queue,
                seq,
            },
            offset: start_offset as u64,
            len: writer.offset() - start_offset,
        };
        for listener in &self.listeners {
            listener.on_append_log_file(handle);
        }
        Ok(handle)
    }

    fn sync(&self) -> Result<()> {
        let mut writable_file = self.writable_file.lock();
        let writer = &mut writable_file.writer;
        let _t = StopWatch::new(perf_context!(log_sync_duration));
        writer.sync().map_err(Error::Io)?;
        Ok(())
    }

    fn file_span(&self) -> (FileSeq, FileSeq) {
        let files = self.active_files.read();
        (files[0].seq, files[files.len() - 1].seq)
    }

    fn total_size(&self) -> usize {
        let (first_seq, last_seq) = self.file_span();
        (last_seq - first_seq + 1) as usize * self.target_file_size
    }

    fn rotate(&self) -> Result<()> {
        self.rotate_imp(&mut self.writable_file.lock())
    }

    fn purge_to(&self, file_seq: FileSeq) -> Result<usize> {
        let (len, purged_files) = {
            let mut files = self.active_files.write();
            if !(files[0].seq..files[0].seq + files.len() as u64).contains(&file_seq) {
                return Err(box_err!("FileSeq out of range, cannot be purged"));
            }
            let off = (file_seq - files[0].seq) as usize;
            let mut tail = files.split_off(off);
            std::mem::swap(&mut tail, &mut files);
            (files.len(), tail)
        };
        let purged_len = purged_files.len();
        if purged_len > 0 {
            let remains_capacity = self.capacity.saturating_sub(len);
            let mut recycled_len = self.recycled_files.read().len();
            let mut new_recycled = VecDeque::new();
            // We don't rename the append file because on some platform it could cause I/O
            // jitters. Instead we best-effort rename them during shutdown to reduce
            // recovery time.
            for f in purged_files {
                let file_id = FileId {
                    seq: f.seq,
                    queue: self.queue,
                };
                let path = file_id.build_file_path(&self.paths[f.path_id]);
                // Recycle purged files whose version meets the requirement.
                if f.format.version.has_log_signing() && recycled_len < remains_capacity {
                    new_recycled.push_back(f);
                    recycled_len += 1;
                    continue;
                }
                // Remove purged files which are out of capacity and files whose version is
                // marked not recycled.
                self.file_system.delete(path)?;
            }
            debug_assert!(recycled_len <= remains_capacity);
            self.recycled_files.write().append(&mut new_recycled);
            self.flush_recycle_metrics(recycled_len);
        }
        self.flush_metrics(len);
        Ok(purged_len)
    }
}

/// A [`PipeLog`] implementation that stores data in filesystem.
pub struct DualPipes<F: FileSystem> {
    pipes: [SinglePipe<F>; 2],

    dir_locks: Vec<StdFile>,

    cache_id: u64,
}

impl<F: FileSystem> Drop for DualPipes<F> {
    fn drop(&mut self) {
        for lock in &self.dir_locks {
            if let Err(e) = FileExt::unlock(lock) {
                error!("error while unlocking directory: {e}");
            }
        }
    }
}

impl<F: FileSystem> DualPipes<F> {
    /// Open a new [`DualPipes`]. Assumes the two [`SinglePipe`]s share the
    /// same directory, and that directory is locked by `dir_lock`.
    pub(super) fn open(
        dir_locks: Vec<StdFile>,
        appender: SinglePipe<F>,
        rewriter: SinglePipe<F>,
    ) -> Result<Self> {
        // TODO: remove this dependency.
        debug_assert_eq!(LogQueue::Append as usize, 0);
        debug_assert_eq!(LogQueue::Rewrite as usize, 1);

        static NEXT_CACHE_ID: AtomicU64 = AtomicU64::new(1);
        Ok(Self {
            pipes: [appender, rewriter],
            dir_locks,
            cache_id: NEXT_CACHE_ID.fetch_add(1, Ordering::Relaxed),
        })
    }

    #[cfg(test)]
    pub fn file_system(&self) -> Arc<F> {
        self.pipes[0].file_system.clone()
    }
}

impl<F: FileSystem> PipeLog for DualPipes<F> {
    #[inline]
    fn cache_id(&self) -> Option<u64> {
        Some(self.cache_id)
    }

    #[inline]
    fn read_bytes(&self, handle: FileBlockHandle) -> Result<Vec<u8>> {
        self.pipes[handle.id.queue as usize].read_bytes(handle)
    }

    #[inline]
    fn append<T: ReactiveBytes + ?Sized>(
        &self,
        queue: LogQueue,
        bytes: &mut T,
    ) -> Result<FileBlockHandle> {
        self.pipes[queue as usize].append(bytes)
    }

    #[inline]
    fn sync(&self, queue: LogQueue) -> Result<()> {
        self.pipes[queue as usize].sync()
    }

    #[inline]
    fn file_span(&self, queue: LogQueue) -> (FileSeq, FileSeq) {
        self.pipes[queue as usize].file_span()
    }

    #[inline]
    fn total_size(&self, queue: LogQueue) -> usize {
        self.pipes[queue as usize].total_size()
    }

    #[inline]
    fn rotate(&self, queue: LogQueue) -> Result<()> {
        self.pipes[queue as usize].rotate()
    }

    #[inline]
    fn purge_to(&self, file_id: FileId) -> Result<usize> {
        self.pipes[file_id.queue as usize].purge_to(file_id.seq)
    }
}

/// Synchronizes directory metadata to the filesystem.
#[allow(unused_variables)]
pub(super) fn try_sync_dir(path: &Path) -> std::io::Result<()> {
    // Skip syncing directory in Windows. Refer to badger's discussion for more
    // detail: https://github.com/dgraph-io/badger/issues/699
    #[cfg(not(windows))]
    StdFile::open(path).and_then(|d| d.sync_all())?;
    Ok(())
}

/// Fetch and return a valid `PathId` of the specific directories.
pub(crate) fn find_available_dir(paths: &Paths, target_size: usize) -> PathId {
    fail_point!("file_pipe_log::force_choose_dir", |s| s
        .map_or(DEFAULT_PATH_ID, |n| n.parse::<usize>().unwrap()));
    // Only if one single dir is set by `Config::dir`, can it skip the check of disk
    // space usage.
    if paths.len() > 1 {
        for (t, p) in paths.iter().enumerate() {
            if let Ok(disk_stats) = fs2::statvfs(p) {
                if target_size <= disk_stats.available_space() as usize {
                    return t;
                }
            }
        }
    }
    DEFAULT_PATH_ID
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use tempfile::Builder;

    use super::super::format::LogFileFormat;
    use super::super::pipe_builder::lock_dir;
    use super::*;
    use crate::env::{DefaultFileSystem, ObfuscatedFileSystem};
    use crate::pipe_log::Version;
    use crate::util::ReadableSize;

    fn new_test_pipe<F: FileSystem>(
        cfg: &Config,
        paths: Paths,
        queue: LogQueue,
        fs: Arc<F>,
    ) -> Result<SinglePipe<F>> {
        SinglePipe::open(cfg, paths, fs, Vec::new(), queue, Vec::new(), Vec::new())
    }

    fn new_test_pipes(cfg: &Config) -> Result<DualPipes<DefaultFileSystem>> {
        DualPipes::open(
            vec![lock_dir(&cfg.dir)?],
            new_test_pipe(
                cfg,
                vec![Path::new(&cfg.dir).to_path_buf()],
                LogQueue::Append,
                Arc::new(DefaultFileSystem),
            )?,
            new_test_pipe(
                cfg,
                vec![Path::new(&cfg.dir).to_path_buf()],
                LogQueue::Rewrite,
                Arc::new(DefaultFileSystem),
            )?,
        )
    }

    #[test]
    fn test_dir_lock() {
        let dir = Builder::new().prefix("test_dir_lock").tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let cfg = Config {
            dir: path.to_owned(),
            ..Default::default()
        };

        let _r1 = new_test_pipes(&cfg).unwrap();

        // Only one thread can hold file lock
        let r2 = new_test_pipes(&cfg);

        assert!(
            format!("{}", r2.err().unwrap())
                .contains("maybe another instance is using this directory")
        );
    }

    #[test]
    fn test_pipe_log() {
        let dir = Builder::new().prefix("test_pipe_log").tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let cfg = Config {
            dir: path.to_owned(),
            target_file_size: ReadableSize::kb(1),
            ..Default::default()
        };
        let queue = LogQueue::Append;

        let pipe_log = new_test_pipes(&cfg).unwrap();
        assert_eq!(pipe_log.file_span(queue), (1, 1));

        let header_size = LogFileFormat::encoded_len(cfg.format_version) as u64;

        // generate file 1, 2, 3
        let content: Vec<u8> = vec![b'a'; 1024];
        let file_handle = pipe_log.append(queue, &mut &content).unwrap();
        assert_eq!(file_handle.id.seq, 1);
        assert_eq!(file_handle.offset, header_size);
        assert_eq!(pipe_log.file_span(queue).1, 1);

        let file_handle = pipe_log.append(queue, &mut &content).unwrap();
        assert_eq!(file_handle.id.seq, 2);
        assert_eq!(file_handle.offset, header_size);
        assert_eq!(pipe_log.file_span(queue).1, 2);

        pipe_log.rotate(queue).unwrap();

        // purge file 1
        assert_eq!(pipe_log.purge_to(FileId { queue, seq: 2 }).unwrap(), 1);
        assert_eq!(pipe_log.file_span(queue).0, 2);

        // cannot purge active file
        assert!(pipe_log.purge_to(FileId { queue, seq: 4 }).is_err());

        // append position
        let s_content = b"short content".to_vec();
        let file_handle = pipe_log.append(queue, &mut &s_content).unwrap();
        assert_eq!(file_handle.id.seq, 3);
        assert_eq!(file_handle.offset, header_size);

        let file_handle = pipe_log.append(queue, &mut &s_content).unwrap();
        assert_eq!(file_handle.id.seq, 3);
        assert_eq!(file_handle.offset, header_size + s_content.len() as u64);

        let content_readed = pipe_log
            .read_bytes(FileBlockHandle {
                id: FileId { queue, seq: 3 },
                offset: header_size,
                len: s_content.len(),
            })
            .unwrap();
        assert_eq!(content_readed, s_content);
        // try to fetch abnormal entry
        let abnormal_content_readed = pipe_log.read_bytes(FileBlockHandle {
            id: FileId { queue, seq: 12 }, // abnormal seq
            offset: header_size,
            len: s_content.len(),
        });
        assert!(abnormal_content_readed.is_err());

        // leave only 1 file to truncate
        pipe_log.purge_to(FileId { queue, seq: 3 }).unwrap();
        assert_eq!(pipe_log.file_span(queue), (3, 3));
    }

    #[test]
    fn test_pipe_log_with_recycle() {
        let dir = Builder::new()
            .prefix("test_pipe_log_with_recycle")
            .tempdir()
            .unwrap();
        let path = dir.path().to_str().unwrap();
        let cfg = Config {
            dir: path.to_owned(),
            target_file_size: ReadableSize(1),
            // super large capacity for recycling
            purge_threshold: ReadableSize::mb(100),
            enable_log_recycle: true,
            format_version: Version::V2,
            ..Default::default()
        };
        let queue = LogQueue::Append;
        let fs = Arc::new(ObfuscatedFileSystem::default());
        let pipe_log =
            new_test_pipe(&cfg, vec![Path::new(&cfg.dir).to_path_buf()], queue, fs).unwrap();
        assert_eq!(pipe_log.file_span(), (1, 1));

        fn content(i: usize) -> Vec<u8> {
            vec![(i % (u8::MAX as usize)) as u8; 16]
        }
        let mut handles = Vec::new();
        for i in 0..10 {
            handles.push(pipe_log.append(&mut &content(i)).unwrap());
            pipe_log.sync().unwrap();
        }
        pipe_log.rotate().unwrap();
        let (first, last) = pipe_log.file_span();
        // Cannot purge already expired logs or not existsed logs.
        assert!(pipe_log.purge_to(first - 1).is_err());
        assert!(pipe_log.purge_to(last + 1).is_err());
        // Retire files.
        assert_eq!(pipe_log.purge_to(last).unwrap() as u64, last - first);
        // Try to read recycled file.
        for handle in handles.into_iter() {
            assert!(pipe_log.read_bytes(handle).is_err());
        }
        // Try to reuse.
        let mut handles = Vec::new();
        for i in 0..10 {
            handles.push(pipe_log.append(&mut &content(i + 1)).unwrap());
            pipe_log.sync().unwrap();
        }
        // Verify the data.
        for (i, handle) in handles.into_iter().enumerate() {
            assert_eq!(pipe_log.read_bytes(handle).unwrap(), content(i + 1));
        }
    }

    #[test]
    fn test_release_on_drop() {
        let dir = Builder::new()
            .prefix("test_release_on_drop")
            .tempdir()
            .unwrap();
        let path = dir.path().to_str().unwrap();
        let cfg = Config {
            dir: path.to_owned(),
            target_file_size: ReadableSize(1),
            ..Default::default()
        };
        let pipe_log = new_test_pipes(&cfg).unwrap();
        drop(pipe_log);
        assert!(new_test_pipes(&cfg).is_ok());
    }

    struct SyncCountingFileSystem {
        inner: DefaultFileSystem,
        synced_sizes: Arc<Mutex<std::collections::HashMap<PathBuf, Vec<usize>>>>,
    }

    impl SyncCountingFileSystem {
        fn new() -> Self {
            Self {
                inner: DefaultFileSystem,
                synced_sizes: Arc::new(Mutex::new(std::collections::HashMap::new())),
            }
        }

        fn synced_sizes(&self, path: &Path) -> Vec<usize> {
            self.synced_sizes
                .lock()
                .get(path)
                .cloned()
                .unwrap_or_default()
        }
    }

    struct SyncCountingHandle {
        inner: Arc<<DefaultFileSystem as FileSystem>::Handle>,
        path: PathBuf,
        synced_sizes: Arc<Mutex<std::collections::HashMap<PathBuf, Vec<usize>>>>,
    }

    impl crate::env::Handle for SyncCountingHandle {
        fn truncate(&self, offset: usize) -> std::io::Result<()> {
            self.inner.truncate(offset)
        }

        fn file_size(&self) -> std::io::Result<usize> {
            self.inner.file_size()
        }

        fn sync(&self) -> std::io::Result<()> {
            self.inner.sync()?;
            let size = self.inner.file_size()?;
            self.synced_sizes
                .lock()
                .entry(self.path.clone())
                .or_default()
                .push(size);
            Ok(())
        }
    }

    impl FileSystem for SyncCountingFileSystem {
        type Handle = SyncCountingHandle;
        type Reader = <DefaultFileSystem as FileSystem>::Reader;
        type Writer = <DefaultFileSystem as FileSystem>::Writer;

        fn create<P: AsRef<Path>>(&self, path: P) -> std::io::Result<Self::Handle> {
            let p = path.as_ref().to_path_buf();
            Ok(SyncCountingHandle {
                inner: Arc::new(self.inner.create(&p)?),
                path: p,
                synced_sizes: self.synced_sizes.clone(),
            })
        }

        fn open<P: AsRef<Path>>(&self, path: P, perm: Permission) -> std::io::Result<Self::Handle> {
            let p = path.as_ref().to_path_buf();
            Ok(SyncCountingHandle {
                inner: Arc::new(self.inner.open(&p, perm)?),
                path: p,
                synced_sizes: self.synced_sizes.clone(),
            })
        }

        fn delete<P: AsRef<Path>>(&self, path: P) -> std::io::Result<()> {
            self.inner.delete(path)
        }

        fn rename<P: AsRef<Path>>(&self, src_path: P, dst_path: P) -> std::io::Result<()> {
            self.inner.rename(src_path, dst_path)
        }

        fn new_reader(&self, handle: Arc<Self::Handle>) -> std::io::Result<Self::Reader> {
            self.inner.new_reader(handle.inner.clone())
        }

        fn new_writer(&self, handle: Arc<Self::Handle>) -> std::io::Result<Self::Writer> {
            self.inner.new_writer(handle.inner.clone())
        }
    }

    fn read_file_format(path: &Path) -> LogFileFormat {
        let bytes = std::fs::read(path).unwrap();
        let mut slice = bytes.as_slice();
        LogFileFormat::decode(&mut slice).unwrap()
    }

    #[test]
    fn test_open_persists_initial_file_header() {
        let dir = Builder::new()
            .prefix("test_open_persists_initial_file_header")
            .tempdir()
            .unwrap();
        let cfg = Config {
            dir: dir.path().to_str().unwrap().to_owned(),
            format_version: Version::V2,
            ..Default::default()
        };
        let fs = Arc::new(SyncCountingFileSystem::new());
        let engine = crate::Engine::open_with_file_system(cfg, fs.clone()).unwrap();

        let v2_len = LogFileFormat::encoded_len(Version::V2);
        let append_path =
            FileId::new(LogQueue::Append, DEFAULT_FIRST_FILE_SEQ).build_file_path(dir.path());
        let rewrite_path =
            FileId::new(LogQueue::Rewrite, DEFAULT_FIRST_FILE_SEQ).build_file_path(dir.path());

        assert_eq!(
            fs.synced_sizes(&append_path),
            vec![v2_len],
            "initial append log file header must be synced during open"
        );
        assert_eq!(
            fs.synced_sizes(&rewrite_path),
            vec![v2_len],
            "initial rewrite log file header must be synced during open"
        );
        assert_eq!(
            read_file_format(&append_path),
            LogFileFormat::new(Version::V2, 0)
        );
        assert_eq!(
            read_file_format(&rewrite_path),
            LogFileFormat::new(Version::V2, 0)
        );
        drop(engine);
    }

    #[test]
    fn test_broken_header_recovery_preserves_configured_format_and_syncs() {
        let dir = Builder::new()
            .prefix("test_broken_header_recovery_preserves_format")
            .tempdir()
            .unwrap();
        let cfg = Config {
            dir: dir.path().to_str().unwrap().to_owned(),
            format_version: Version::V2,
            recovery_mode: crate::RecoveryMode::TolerateTailCorruption,
            ..Default::default()
        };
        let engine = crate::Engine::open(cfg.clone()).unwrap();
        drop(engine);

        let append_path =
            FileId::new(LogQueue::Append, DEFAULT_FIRST_FILE_SEQ).build_file_path(dir.path());
        let rewrite_path =
            FileId::new(LogQueue::Rewrite, DEFAULT_FIRST_FILE_SEQ).build_file_path(dir.path());

        // Simulate a power-cut leaving zero-filled allocated header bytes on disk.
        let v2_len = LogFileFormat::encoded_len(Version::V2);
        std::fs::write(&append_path, vec![0u8; v2_len]).unwrap();
        std::fs::write(&rewrite_path, vec![0u8; v2_len]).unwrap();

        let fs = Arc::new(SyncCountingFileSystem::new());
        let engine = crate::Engine::open_with_file_system(cfg, fs.clone()).unwrap();

        assert_eq!(
            read_file_format(&append_path),
            LogFileFormat::new(Version::V2, 0)
        );
        assert_eq!(
            read_file_format(&rewrite_path),
            LogFileFormat::new(Version::V2, 0)
        );
        assert_eq!(
            fs.synced_sizes(&append_path),
            vec![0, v2_len],
            "recovered append log must sync truncate(0) before syncing rewritten V2 header"
        );
        assert_eq!(
            fs.synced_sizes(&rewrite_path),
            vec![0, v2_len],
            "recovered rewrite log must sync truncate(0) before syncing rewritten V2 header"
        );
        assert_eq!(
            std::fs::metadata(&append_path).unwrap().len() as usize,
            v2_len
        );
        assert_eq!(
            std::fs::metadata(&rewrite_path).unwrap().len() as usize,
            v2_len
        );
        drop(engine);
    }

    #[test]
    fn test_reopen_preserves_existing_valid_v1_header_under_v2_config() {
        let dir = Builder::new()
            .prefix("test_reopen_preserves_v1_header")
            .tempdir()
            .unwrap();
        let v1_cfg = Config {
            dir: dir.path().to_str().unwrap().to_owned(),
            format_version: Version::V1,
            enable_log_recycle: false,
            ..Default::default()
        };
        let engine = crate::Engine::open(v1_cfg).unwrap();
        drop(engine);

        let append_path =
            FileId::new(LogQueue::Append, DEFAULT_FIRST_FILE_SEQ).build_file_path(dir.path());
        let rewrite_path =
            FileId::new(LogQueue::Rewrite, DEFAULT_FIRST_FILE_SEQ).build_file_path(dir.path());
        let v1_len = LogFileFormat::encoded_len(Version::V1);
        assert_eq!(
            std::fs::metadata(&append_path).unwrap().len() as usize,
            v1_len
        );
        assert_eq!(
            std::fs::metadata(&rewrite_path).unwrap().len() as usize,
            v1_len
        );

        let v2_cfg = Config {
            dir: dir.path().to_str().unwrap().to_owned(),
            format_version: Version::V2,
            ..Default::default()
        };
        let engine = crate::Engine::open(v2_cfg).unwrap();
        assert_eq!(
            read_file_format(&append_path),
            LogFileFormat::new(Version::V1, 0)
        );
        assert_eq!(
            read_file_format(&rewrite_path),
            LogFileFormat::new(Version::V1, 0)
        );
        drop(engine);
    }

    struct PrefilledCreateFileSystem {
        inner: DefaultFileSystem,
        prefill_bytes: usize,
    }

    impl FileSystem for PrefilledCreateFileSystem {
        type Handle = <DefaultFileSystem as FileSystem>::Handle;
        type Reader = <DefaultFileSystem as FileSystem>::Reader;
        type Writer = <DefaultFileSystem as FileSystem>::Writer;

        fn create<P: AsRef<Path>>(&self, path: P) -> std::io::Result<Self::Handle> {
            std::fs::write(&path, vec![0xAAu8; self.prefill_bytes])?;
            self.inner.create(path)
        }

        fn open<P: AsRef<Path>>(&self, path: P, perm: Permission) -> std::io::Result<Self::Handle> {
            self.inner.open(path, perm)
        }

        fn delete<P: AsRef<Path>>(&self, path: P) -> std::io::Result<()> {
            self.inner.delete(path)
        }

        fn rename<P: AsRef<Path>>(&self, src_path: P, dst_path: P) -> std::io::Result<()> {
            self.inner.rename(src_path, dst_path)
        }

        fn new_reader(&self, handle: Arc<Self::Handle>) -> std::io::Result<Self::Reader> {
            self.inner.new_reader(handle)
        }

        fn new_writer(&self, handle: Arc<Self::Handle>) -> std::io::Result<Self::Writer> {
            self.inner.new_writer(handle)
        }
    }

    #[test]
    fn test_open_truncates_stale_tail_from_prefilled_create() {
        let dir = Builder::new()
            .prefix("test_open_truncates_stale_tail_from_prefilled_create")
            .tempdir()
            .unwrap();
        let cfg = Config {
            dir: dir.path().to_str().unwrap().to_owned(),
            format_version: Version::V2,
            ..Default::default()
        };
        let fs = Arc::new(PrefilledCreateFileSystem {
            inner: DefaultFileSystem,
            prefill_bytes: 512,
        });
        let pipe =
            new_test_pipe(&cfg, vec![dir.path().to_path_buf()], LogQueue::Append, fs).unwrap();
        drop(pipe);

        let append_path =
            FileId::new(LogQueue::Append, DEFAULT_FIRST_FILE_SEQ).build_file_path(dir.path());
        let v2_len = LogFileFormat::encoded_len(Version::V2);
        assert_eq!(
            std::fs::metadata(&append_path).unwrap().len() as usize,
            v2_len,
            "close must truncate stale trailing bytes from a non-empty newly created file"
        );
        assert_eq!(
            read_file_format(&append_path),
            LogFileFormat::new(Version::V2, 0)
        );
    }
}

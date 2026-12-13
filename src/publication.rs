//! Stage DuckDB files and publish only when the destination can be replaced safely.

use super::SolutionDataset;
use color_eyre::{Result, eyre::eyre};

impl SolutionDataset {
    /// Name of the DuckDB file inside a staging tempdir. The staging tempdir
    /// is created in the same directory as the final destination so that
    /// `std::fs::rename` from `staging_db_path` to the destination is an
    /// atomic move on the same filesystem.
    const STAGING_DB_FILENAME: &'static str = "stage.duckdb";

    pub(super) fn open_duckdb_write_connection(
        db_path: &std::path::Path,
    ) -> Result<(duckdb::Connection, tempfile::TempDir)> {
        let staging_parent = Self::duckdb_staging_parent(db_path);
        let staging_dir = tempfile::Builder::new()
            .prefix("plexos2duckdb-stage-")
            .tempdir_in(staging_parent)?;
        let staging_path = Self::staging_db_path(&staging_dir);
        let con = duckdb::Connection::open(staging_path)?;
        Ok((con, staging_dir))
    }

    fn staging_db_path(staging_dir: &tempfile::TempDir) -> std::path::PathBuf {
        staging_dir.path().join(Self::STAGING_DB_FILENAME)
    }

    pub(super) fn duckdb_staging_parent(db_path: &std::path::Path) -> std::path::PathBuf {
        db_path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| std::path::Path::new("."))
            .to_path_buf()
    }

    pub(super) fn check_destination_wal(db_path: &std::path::Path) -> Result<()> {
        let mut wal = db_path.as_os_str().to_owned();
        wal.push(".wal");
        let wal = std::path::Path::new(&wal);
        // Even a dangling link occupies the sidecar name. Never replay or remove a WAL.
        match wal.symlink_metadata() {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(eyre!("cannot check DuckDB WAL {}: {err}", wal.display())),
            Ok(_) => Err(eyre!(
                "refusing to publish DuckDB while WAL {} exists; close the writer and recover the original database first",
                wal.display()
            )),
        }
    }

    pub(super) fn lock_existing_destination(
        db_path: &std::path::Path,
    ) -> Result<Option<std::fs::File>> {
        let dest = match db_path.symlink_metadata() {
            Ok(meta) if meta.is_file() => meta,
            Ok(_) => {
                return Err(eyre!(
                    "refusing to replace non-regular file {}",
                    db_path.display()
                ));
            },
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        Self::check_destination_wal(db_path)?;
        Self::lock_destination(db_path, dest)
            .map(Some)
            .map_err(|err| {
                eyre!(
                    "cannot lock DuckDB destination {} for replacement (possibly in use): {err}",
                    db_path.display()
                )
            })
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn lock_destination(
        db_path: &std::path::Path,
        dest: std::fs::Metadata,
    ) -> Result<std::fs::File> {
        use std::os::unix::{
            fs::{MetadataExt, OpenOptionsExt},
            io::AsRawFd,
        };

        // DuckDB takes process-owned F_SETLK locks. Closing *any* descriptor for
        // that inode would release this process's locks, even on a failed probe.
        // Check our descriptors (including aliases) before opening the file.
        let fd_dir = if cfg!(target_os = "linux") {
            "/proc/self/fd"
        } else {
            "/dev/fd"
        };
        for entry in std::fs::read_dir(fd_dir)? {
            let fd = entry?
                .file_name()
                .to_string_lossy()
                .parse::<libc::c_int>()?;
            let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
            // SAFETY: fstat writes a stat on success; descriptors can disappear
            // during enumeration, in which case the kernel returns EBADF.
            if unsafe { libc::fstat(fd, stat.as_mut_ptr()) } == -1 {
                let err = std::io::Error::last_os_error();
                if err.raw_os_error() == Some(libc::EBADF) {
                    continue;
                }
                return Err(err.into());
            }
            // SAFETY: fstat succeeded above.
            let stat = unsafe { stat.assume_init() };
            if stat.st_dev == dest.dev() as _ && stat.st_ino == dest.ino() as _ {
                return Err(eyre!("destination is already open in this process"));
            }
        }

        // An open-file-description lock conflicts with DuckDB's record locks
        // (unlike flock), even in this process. Do not open through DuckDB:
        // that could initialize, recover or checkpoint the old file.
        let file = std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(db_path)?;
        // SAFETY: all fields of flock are integers. Start and length zero
        // cover the whole file, and the descriptor outlives the fcntl call.
        let mut lock: libc::flock = unsafe { std::mem::zeroed() };
        lock.l_type = libc::F_WRLCK as _;
        lock.l_whence = libc::SEEK_SET as _;
        if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_OFD_SETLK, &lock) } == -1 {
            return Err(std::io::Error::last_os_error().into());
        }
        let locked = file.metadata()?;
        let current = db_path.symlink_metadata()?;
        for meta in [dest, current] {
            if (locked.dev(), locked.ino()) != (meta.dev(), meta.ino()) {
                return Err(eyre!("destination changed during publication"));
            }
        }
        Ok(file)
    }

    #[cfg(windows)]
    fn lock_destination(db_path: &std::path::Path, _: std::fs::Metadata) -> Result<std::fs::File> {
        use std::os::windows::fs::OpenOptionsExt;
        // DuckDB writers allow deletion but deny read access. Deny new opens
        // for reading/writing ourselves, while still allowing the rename.
        const FILE_SHARE_DELETE: u32 = 4;
        Ok(std::fs::OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_DELETE)
            .open(db_path)?)
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
    fn lock_destination(_: &std::path::Path, _: std::fs::Metadata) -> Result<std::fs::File> {
        Err(eyre!(
            "cannot safely lock an existing DuckDB on this platform"
        ))
    }

    /// Finalize the staging DuckDB and move it into place at `db_path`.
    ///
    /// The staging file lives beside the destination so it can be published
    /// on the same filesystem without copying the completed database.
    ///
    /// Safety notes for future editors:
    /// * All views in the staging DB must use unqualified catalog names
    ///   (e.g. `raw.foo`, not `stage.raw.foo`). DuckDB derives the catalog
    ///   name from the filename at open time, so a qualified reference
    ///   would break once the file is renamed to `db_path`'s stem.
    /// * `con` is dropped before the rename so the file handle is closed
    ///   and any WAL sidecar is finalized/removed by the checkpoint.
    pub(super) fn persist_duckdb_database(
        con: duckdb::Connection,
        staging_dir: tempfile::TempDir,
        db_path: &std::path::Path,
        overwrite: bool,
    ) -> Result<()> {
        con.execute_batch("PRAGMA force_checkpoint;")?;
        con.execute_batch("CHECKPOINT;")?;
        drop(con);

        let staged = Self::staging_db_path(&staging_dir);
        let result = if overwrite && let Some(_guard) = Self::lock_existing_destination(db_path)? {
            // Recheck under the lock. It protects the old inode through rename,
            // not arbitrary concurrent changes to the directory entries.
            Self::check_destination_wal(db_path)?;
            std::fs::rename(&staged, db_path)
        } else {
            // Even with --force, never overwrite a file that appeared after the check.
            let temp_path = tempfile::TempPath::try_from_path(&staged)?;
            Self::check_destination_wal(db_path)?;
            temp_path
                .persist_noclobber(db_path)
                .map_err(|err| err.error)
        };
        result.map_err(|err| {
            eyre!(
                "failed to move staging DuckDB {} to {}: {err}",
                staged.display(),
                db_path.display(),
            )
        })
    }
}

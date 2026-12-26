use std::{io::Write, sync::Arc};

use color_eyre::{Result, eyre::eyre};

use super::SolutionDataset;

#[derive(Debug)]
pub(crate) enum PeriodData {
    File(std::fs::File),
    ZipEntry(ZipPeriodData),
    CompressedZipEntry(CompressedZipPeriodData),
}

impl PeriodData {
    pub(crate) fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> std::io::Result<()> {
        match self {
            Self::File(file) => SolutionDataset::read_exact_at(file, offset, buf),
            Self::ZipEntry(entry) => entry.read_exact_at(offset, buf),
            Self::CompressedZipEntry(entry) => entry.read_exact_at(offset, buf),
        }
    }
}

// Stream large ZIP members in bounded chunks instead of doing a file
// read or write for every small buffer used by the ZIP decoder.
const BIN_COPY_BUFFER_BYTES: usize = 512 * 1024;

#[derive(Debug, Clone)]
pub(crate) struct ZipPeriodData {
    pub(super) archive_file: Arc<std::fs::File>,
    pub(super) data_start: u64,
    pub(super) data_len: u64,
    pub(super) index: usize,
    pub(super) name: String,
}

impl ZipPeriodData {
    /// Random-access reads bypass the ZIP reader's CRC check, so stream the entry once
    /// through it (constant memory, nothing written to disk) before trusting its bytes.
    fn verify_checksum(&self) -> Result<()> {
        let mut archive = zip::ZipArchive::new(self.archive_file.try_clone()?)?;
        let file = archive.by_index(self.index)?;
        if file.data_start() != Some(self.data_start) || file.size() != self.data_len {
            return Err(eyre!(
                "Stored BIN file '{}' changed while converting the ZIP archive",
                self.name
            ));
        }
        let mut reader = std::io::BufReader::with_capacity(BIN_COPY_BUFFER_BYTES, file);
        let verified = std::io::copy(&mut reader, &mut std::io::sink()).map_err(|error| {
            eyre!(
                "Stored BIN file '{}' failed ZIP integrity check: {error}",
                self.name
            )
        })?;
        if verified != self.data_len {
            return Err(eyre!(
                "Stored BIN file '{}' length mismatch: ZIP directory says {} bytes, read {} bytes",
                self.name,
                self.data_len,
                verified
            ));
        }
        Ok(())
    }

    fn read_exact_at(&self, offset: u64, buf: &mut [u8]) -> std::io::Result<()> {
        let read_len = u64::try_from(buf.len()).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "buffer length does not fit in u64",
            )
        })?;
        let end_offset = offset.checked_add(read_len).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "period data read offset overflow",
            )
        })?;

        if end_offset > self.data_len {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "period data read exceeds ZIP entry bounds",
            ));
        }

        let archive_offset = self.data_start.checked_add(offset).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "archive read offset overflow",
            )
        })?;

        SolutionDataset::read_exact_at(&self.archive_file, archive_offset, buf)
    }
}

#[derive(Debug)]
pub(crate) struct CompressedZipPeriodData {
    pub(super) archive_file: Arc<std::fs::File>,
    pub(super) data_len: u64,
    pub(super) name: String,
}

impl CompressedZipPeriodData {
    fn read_exact_at(&self, _offset: u64, _buf: &mut [u8]) -> std::io::Result<()> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "compressed ZIP period data must be materialized before reading",
        ))
    }

    fn materialize_to(&self, path: &std::path::Path) -> Result<()> {
        let mut archive = zip::ZipArchive::new(self.archive_file.try_clone()?)?;
        let mut file = archive.by_name(&self.name)?;
        let output = std::fs::File::create(path)?;
        let mut writer = std::io::BufWriter::with_capacity(BIN_COPY_BUFFER_BYTES, output);
        let copied = std::io::copy(&mut file, &mut writer)?;
        // Drop would hide a failed final write from the workers reopening this BIN.
        writer.flush()?;
        if copied != self.data_len {
            return Err(eyre!(
                "Materialized BIN file '{}' length mismatch: ZIP directory says {} bytes, copied {} bytes",
                self.name,
                self.data_len,
                copied
            ));
        }
        Ok(())
    }
}

// Keep the staging directory alive for as long as workers can clone its files.
#[derive(Debug)]
pub(crate) struct MaterializedPeriodDataFiles {
    _dir: tempfile::TempDir,
    files: std::collections::BTreeMap<i64, std::fs::File>,
}

impl MaterializedPeriodDataFiles {
    fn new(dir: tempfile::TempDir, files: std::collections::BTreeMap<i64, std::fs::File>) -> Self {
        Self { _dir: dir, files }
    }

    pub(crate) fn get(&self, period_type_id: i64) -> Option<&std::fs::File> {
        self.files.get(&period_type_id)
    }
}

impl SolutionDataset {
    // Selection belongs to the caller: a metadata-only read must not require
    // any BIN, and many selected tables can refer to the same period.
    pub(crate) fn prepare_period_data(
        &self,
        selected: std::collections::BTreeMap<i64, &str>,
        staging_parent: &std::path::Path,
        mut report: impl FnMut(&str),
    ) -> Result<Option<MaterializedPeriodDataFiles>> {
        let mut compressed = Vec::new();
        for (id, table) in selected {
            let source = self
                .period_data
                .get(&id)
                .ok_or_else(|| eyre!("Missing t_data_{id}.BIN for '{table}'"))?;
            match source {
                PeriodData::File(_) => {},
                PeriodData::ZipEntry(entry) => {
                    report(&format!("Verifying stored BIN file {}", entry.name));
                    entry.verify_checksum()?;
                },
                // Streaming a compressed entry to disk also validates its CRC.
                PeriodData::CompressedZipEntry(entry) => compressed.push((id, entry)),
            }
        }
        if compressed.is_empty() {
            return Ok(None);
        }
        let materialized_dir = tempfile::Builder::new()
            .prefix("plexos2duckdb-bin-")
            .tempdir_in(staging_parent)?;
        let mut files = std::collections::BTreeMap::new();
        let total_periods = compressed.len();

        for (idx, (period_type_id, entry)) in compressed.into_iter().enumerate() {
            report(&format!(
                "Materializing compressed BIN file {} ({}/{})",
                entry.name,
                idx + 1,
                total_periods
            ));
            let materialized_path = materialized_dir
                .path()
                .join(format!("t_data_{period_type_id}.BIN"));
            entry.materialize_to(&materialized_path)?;
            files.insert(period_type_id, std::fs::File::open(&materialized_path)?);
        }

        Ok(Some(MaterializedPeriodDataFiles::new(
            materialized_dir,
            files,
        )))
    }

    pub(crate) fn open_period_data(
        &self,
        period: i64,
        prepared: Option<&MaterializedPeriodDataFiles>,
    ) -> Result<PeriodData> {
        // Each partition uses one period. An owned handle lets workers read rows
        // without storing references to the dataset or reopening paths by name.
        if let Some(file) = prepared.and_then(|files| files.get(period)) {
            return Ok(PeriodData::File(file.try_clone()?));
        }
        match self.period_data.get(&period) {
            Some(PeriodData::File(file)) => Ok(PeriodData::File(file.try_clone()?)),
            Some(PeriodData::ZipEntry(entry)) => Ok(PeriodData::ZipEntry(entry.clone())),
            Some(PeriodData::CompressedZipEntry(_)) => {
                Err(eyre!("t_data_{period}.BIN was not materialized"))
            },
            None => Err(eyre!("Missing t_data_{period}.BIN")),
        }
    }

    pub(crate) fn read_exact_at(
        file: &std::fs::File,
        offset: u64,
        buf: &mut [u8],
    ) -> std::io::Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt as _;
            file.read_exact_at(buf, offset)
        }

        #[cfg(windows)]
        {
            use std::os::windows::fs::FileExt as _;

            let mut read_total = 0usize;
            while read_total < buf.len() {
                let n = file.seek_read(&mut buf[read_total..], offset + read_total as u64)?;
                if n == 0 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "failed to fill whole buffer",
                    ));
                }
                read_total += n;
            }

            Ok(())
        }

        #[cfg(not(any(unix, windows)))]
        {
            use std::io::{Read as _, Seek as _, SeekFrom};

            let mut clone = file.try_clone()?;
            clone.seek(SeekFrom::Start(offset))?;
            clone.read_exact(buf)
        }
    }
}

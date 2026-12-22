use std::sync::Arc;

use color_eyre::{Result, eyre::eyre};

use super::{
    PeriodData, SolutionDataset,
    period_data::{CompressedZipPeriodData, ZipPeriodData},
    xml,
};
use crate::utils;

#[derive(Debug)]
pub(super) struct ZipXmlSource {
    identity: utils::FileIdentity,
    pub(super) archive: zip::ZipArchive<std::fs::File>,
    pub(super) index: usize,
    plexos_param_index: Option<usize>,
}

impl SolutionDataset {
    pub(super) fn with_zip_file_impl<P: AsRef<std::path::Path>>(
        self,
        path: P,
        mut report: Option<&mut dyn FnMut(&str)>,
    ) -> Result<Self> {
        let path = path.as_ref();
        let (mut source, period_data) =
            Self::read_zip_archive(path, &self.model_name_override, &mut report)?;
        let plexos_param_xml = if let Some(index) = source.plexos_param_index {
            Self::report_progress(&mut report, "Reading PLEXOS_Param.xml from ZIP archive");
            Some(
                std::io::read_to_string(source.archive.by_index(index)?)
                    .map_err(|error| eyre!("Failed to read PLEXOS_Param.xml: {error}"))?,
            )
        } else {
            None
        };
        Self::report_progress(&mut report, "Reading XML from ZIP archive");
        let file = source.archive.by_index(source.index)?;
        let mut dataset = self
            .with_file(path)
            .with_xml_reader_impl(std::io::BufReader::new(file), report)?;
        dataset.source_files.push(source.identity);
        dataset.period_data = period_data;
        dataset.plexos_param_xml = plexos_param_xml;
        Ok(dataset)
    }

    fn is_valid_bin_filename(name: &str) -> Option<i64> {
        // Only allow specific pattern: t_data_[digits].BIN
        // Returns the digit if valid, None otherwise
        lazy_static::lazy_static! {
            static ref RE: regex::Regex = regex::Regex::new(r"^t_data_(\d+)\.BIN$").unwrap();
        }

        RE.captures(name)
            .and_then(|cap| cap.get(1))
            .and_then(|m| m.as_str().parse::<i64>().ok())
    }

    pub(super) fn read_zip_archive(
        path: &std::path::Path,
        model_name: &str,
        report: &mut Option<&mut dyn FnMut(&str)>,
    ) -> Result<(ZipXmlSource, indexmap::IndexMap<i64, PeriodData>)> {
        Self::report_progress(report, "Opening ZIP archive");
        let archive_file = Arc::new(std::fs::File::open(path)?);

        let zip_stem = path
            .file_stem()
            .ok_or_else(|| eyre!("Invalid zip file name"))?
            .to_string_lossy()
            .to_string();

        let mut archive = zip::ZipArchive::new(archive_file.try_clone()?)?;

        Self::report_progress(report, "Selecting XML inside ZIP archive");
        #[derive(PartialEq, Eq, PartialOrd, Ord)]
        enum XmlMatch {
            ZipStem,
            ModelName,
            Other,
        }
        let mut xml_candidates = Vec::new();
        let mut plexos_param_index = None;

        let model_name = if model_name.is_empty() {
            zip_stem
                .trim_start_matches("Model ")
                .trim_end_matches(" Solution")
        } else {
            model_name
        }
        .to_lowercase();

        for i in 0..archive.len() {
            let file = archive.by_index(i)?;
            let file_name = file.name()?.into_owned();
            let file_name_lower = file_name.to_lowercase();
            if file_name_lower.rsplit('/').next() == Some("plexos_param.xml") {
                if plexos_param_index.replace(i).is_some() {
                    return Err(eyre!(
                        "Multiple PLEXOS_Param.xml files found in the ZIP archive"
                    ));
                }
                continue;
            }
            if file_name_lower.ends_with(".xml") {
                let stem = std::path::Path::new(&file_name)
                    .file_stem()
                    .unwrap_or_default()
                    .to_string_lossy();
                let priority = if stem == zip_stem {
                    XmlMatch::ZipStem
                } else if !model_name.is_empty() && stem.to_lowercase().contains(&model_name) {
                    XmlMatch::ModelName
                } else {
                    XmlMatch::Other
                };
                xml_candidates.push((priority, i));
            }
        }

        // Probe only through the root, in filename priority then archive order.
        xml_candidates.sort_unstable();
        let mut solution_xml_index = None;
        for (priority, index) in xml_candidates {
            let mut file = archive.by_index(index)?;
            if xml::has_solution_root(std::io::BufReader::new(&mut file))? {
                if priority != XmlMatch::ZipStem {
                    eprintln!(
                        "Warning: Expected solution XML named '{zip_stem}.xml', using '{}' instead.",
                        file.name()?
                    );
                }
                solution_xml_index = Some(index);
                break;
            }
        }
        let xml_index_to_use = solution_xml_index.ok_or_else(|| {
            eyre!("No XML file with a SolutionDataset root found in the ZIP archive")
        })?;

        Self::report_progress(report, "Indexing BIN files");
        let mut period_data = indexmap::IndexMap::new();

        let archive_len = archive.len();
        for i in 0..archive_len {
            let file = archive.by_index(i)?;
            let name = file.name()?.into_owned();

            if let Some(digit) = Self::is_valid_bin_filename(&name) {
                if file.compression() == zip::CompressionMethod::Stored {
                    let data_start = file.data_start().ok_or_else(|| {
                        eyre!("ZIP entry '{}' is missing a data start offset", name)
                    })?;
                    if file.compressed_size() != file.size() {
                        return Err(eyre!(
                            "Stored BIN file '{}' has inconsistent ZIP sizes: {} compressed, {} uncompressed",
                            name,
                            file.compressed_size(),
                            file.size()
                        ));
                    }
                    let entry = ZipPeriodData {
                        archive_file: archive_file.clone(),
                        data_start,
                        data_len: file.size(),
                        index: i,
                        name,
                    };
                    period_data.insert(digit, PeriodData::ZipEntry(entry));
                    continue;
                }

                if file.compression() != zip::CompressionMethod::Deflated {
                    return Err(eyre!(
                        "BIN file '{}' uses unsupported ZIP compression method {:?}; only stored and deflated BIN entries can be converted",
                        name,
                        file.compression()
                    ));
                }

                let entry = CompressedZipPeriodData {
                    archive_file: archive_file.clone(),
                    data_len: file.size(),
                    name,
                };
                period_data.insert(digit, PeriodData::CompressedZipEntry(entry));
            }
        }

        Ok((
            ZipXmlSource {
                identity: utils::FileIdentity::of_file(&archive_file)?,
                archive,
                index: xml_index_to_use,
                plexos_param_index,
            },
            period_data,
        ))
    }
}

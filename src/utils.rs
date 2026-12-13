use std::sync::OnceLock;

pub const PLEXOS2DUCKDB_CLI_VERSION: &str = env!("CARGO_PKG_VERSION");
pub const PLEXOS2DUCKDB_CLI_BUILD_DATE: &str = env!("VERGEN_BUILD_DATE");
pub const PLEXOS2DUCKDB_CLI_TARGET_TRIPLE: &str = env!("VERGEN_CARGO_TARGET_TRIPLE");
pub const PLEXOS2DUCKDB_CLI_BUILD_FEATURES: &str = env!("VERGEN_CARGO_FEATURES");

fn cli_version(git_describe: Option<&str>) -> String {
    match git_describe {
        Some(git_describe) => format!("{PLEXOS2DUCKDB_CLI_VERSION}-{git_describe}"),
        None => PLEXOS2DUCKDB_CLI_VERSION.to_owned(),
    }
}

fn build_info() -> String {
    let version = cli_version(option_env!("VERGEN_GIT_DESCRIBE"));
    format!("{version} ({PLEXOS2DUCKDB_CLI_BUILD_DATE} {PLEXOS2DUCKDB_CLI_TARGET_TRIPLE})",)
}

/// Compare source and destination files across symlinks and hard links.
/// On Unix, opening and closing the destination can release a DuckDB lock
/// held by this process. Use metadata alone there.
#[derive(Debug, PartialEq, Eq)]
pub struct FileIdentity(#[cfg(unix)] (u64, u64), #[cfg(windows)] same_file::Handle);

impl FileIdentity {
    pub fn of_path(path: &std::path::Path) -> std::io::Result<Option<Self>> {
        #[cfg(unix)]
        let identity = path.metadata().map(Self::from_metadata);
        #[cfg(windows)]
        let identity = same_file::Handle::from_path(path).map(Self);
        match identity {
            Ok(identity) => Ok(Some(identity)),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(err),
        }
    }

    pub(crate) fn of_file(file: &std::fs::File) -> std::io::Result<Self> {
        #[cfg(unix)]
        return file.metadata().map(Self::from_metadata);
        #[cfg(windows)]
        return same_file::Handle::from_file(file.try_clone()?).map(Self);
    }

    #[cfg(unix)]
    fn from_metadata(metadata: std::fs::Metadata) -> Self {
        use std::os::unix::fs::MetadataExt as _;
        Self((metadata.dev(), metadata.ino()))
    }
}

static VERSION: OnceLock<String> = OnceLock::new();

pub fn version() -> &'static str {
    VERSION.get_or_init(build_info)
}

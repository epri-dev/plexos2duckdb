# plexos2duckdb

[![Release](https://img.shields.io/github/v/release/epri-dev/plexos2duckdb)](https://github.com/epri-dev/plexos2duckdb/releases)
[![PyPI](https://img.shields.io/pypi/v/plexos2duckdb)](https://pypi.org/project/plexos2duckdb/)
[![License](https://img.shields.io/github/license/epri-dev/plexos2duckdb)](https://github.com/epri-dev/plexos2duckdb/blob/main/LICENSE)
[![Platform](https://img.shields.io/badge/Platform-Windows%20%7C%20MacOS%20%7C%20Linux-blue)](<>)
[![Downloads](https://img.shields.io/github/downloads/epri-dev/plexos2duckdb/total?color=brightgreen)](https://github.com/epri-dev/plexos2duckdb/releases)

> [!IMPORTANT]
>
> This software is in **beta pre-production**. Interfaces, behavior, and data format may change
> without notice before the production release.

`plexos2duckdb` is a software tool to convert PLEXOS solution files to a DuckDB database.

<img width="2204" height="884" alt="plexos2duckdb-cli-quickstart" src="https://github.com/user-attachments/assets/9442c3bb-5ba5-47bb-a41c-f1d31180bfba" />

## Installation

### Option 1: Install with uv (recommended)

On supported platforms, you can install the command-line tool directly from PyPI using
[`uv`](https://github.com/astral-sh/uv):

```shell
uv add --prerelease=allow plexos2duckdb
# or
uv pip install --prerelease=allow plexos2duckdb
```

Then verify the install:

```shell
plexos2duckdb --version
```

Note that this requires a published wheel for your platform.

If you are interested just in the CLI, you can use `uvx` to install in an isolated environment:

```shell
$ uvx --prerelease=allow plexos2duckdb --help

A tool to convert PLEXOS Solution files to a DuckDB database.

Usage: plexos2duckdb <COMMAND>

Commands:
  convert                     Convert a PLEXOS solution file to DuckDB
  inspect                     Show operational metadata from a generated DuckDB database
  generate-shell-completions  Generate shell completion scripts
  help                        Print this message or the help of the given subcommand(s)

Options:
  -h, --help     Print help
  -V, --version  Print version
```

### Option 2: Download pre-built binary

Pre-built binaries for the CLI are available from the
[GitHub Releases](https://github.com/epri-dev/plexos2duckdb/releases) page.

1. Go to the [latest release](https://github.com/epri-dev/plexos2duckdb/releases/latest) page on
   GitHub.
2. Download the appropriate binary for your operating system.
3. Extract the archive:

   ```shell
   tar -xzf plexos2duckdb-<platform>.tar.gz
   ```

   or on Windows:

   ```powershell
   Expand-Archive plexos2duckdb-<platform>.zip -DestinationPath .
   ```

4. Copy the binary to a directory in your `PATH`, e.g.:

   ```shell
   # MacOS/Linux
   cp plexos2duckdb ~/local/bin/
   # Windows
   copy plexos2duckdb.exe %USERPROFILE%\local\bin\
   ```

   You will have to make sure `~/local/bin/` is in your `PATH`.

## Quickstart

### CLI usage

> [!NOTE]
>
> The following assumes you have installed the CLI tool using one of the methods above and have
> `plexos2duckdb` in the `PATH` environment variable.

Verify installation is successful by checking the version:

```shell
plexos2duckdb --version
```

Run the help command to see available options:

```shell
plexos2duckdb --help
```

Convert a solution zip file to a duckdb database:

```shell
plexos2duckdb convert --input "Model-DayAhead-Solution.zip" --output "Model-DayAhead-Solution.duckdb"
```

For an extracted solution, pass the solution XML file as `--input`. Keep the matching
`t_data_0.BIN`, `t_data_1.BIN` and other period files beside it. The `print-summary`
command can read the XML without those files.

> [!WARNING]
>
> DuckDB uses the first nonempty part of the filename before a dot as the catalog name.
> Names such as `data.duckdb`, `RAW.db`, `processed.v1.duckdb`, and `report.duckdb` conflict
> with the generated schemas. Use `--output solution.duckdb` if the default name conflicts.
> Avoid those four names when renaming or attaching a database, too.

The output must be a different file from the input ZIP, XML, or any BIN and metadata files
used by the conversion. This also applies to hard links and symbolic links.

Use `--force` to replace a closed output database. Conversion refuses to replace a database
in use or publish alongside a DuckDB write-ahead log (`.wal`). If a log remains after a crash,
open and close the original database with DuckDB to let it recover before retrying. Keep the
log with its original database.

```shell
plexos2duckdb convert --input "Model-DayAhead-Solution.zip" --output "Model-DayAhead-Solution.duckdb" --force
```

Inspect an existing database to view metadata, source file info, model name, and table inventory
with row counts:

```shell
plexos2duckdb inspect --input "Model-DayAhead-Solution.duckdb"
```

Generate shell completions to stdout with the `generate-shell-completions` subcommand:

```shell
plexos2duckdb generate-shell-completions bash > ~/.local/share/bash-completion/completions/plexos2duckdb
plexos2duckdb generate-shell-completions zsh > ~/.zfunc/_plexos2duckdb
```

You may use any
[duckdb compatible database viewer](https://duckdb.org/docs/stable/core_extensions/ui) to
interactively explore the data with SQL:

<img width="1728" height="775" alt="image" src="https://github.com/user-attachments/assets/ad829556-bef1-4982-b7b3-f7a62d225985" />

### Python usage

Import the `PLEXOS2DuckDB` class from the `plexos2duckdb` package, create a client instance with the
path to your solution zip file, and call the `convert()` method to generate the DuckDB database.

<img width="2370" height="1104" alt="image" src="https://github.com/user-attachments/assets/31d8e400-1a07-44e4-a30c-805f56e8b960" />

You can also use the same client as a context manager to interact with the database connection
directly.

```python
from plexos2duckdb import PLEXOS2DuckDB

client = PLEXOS2DuckDB("./Model DAY_AHEAD Solution.zip")
output_path = client.convert() # "./Model DAY_AHEAD Solution.duckdb"

with client as db:
    # assumes output_path exists at "./Model DAY_AHEAD Solution.duckdb"
    print(db.connection.query("SELECT * FROM information_schema.tables"))
```

### External Parquet results

By default, the DuckDB file contains all results. To keep the time series in Parquet and the catalog
and views in DuckDB, pass an external directory to the converter.

```shell
plexos2duckdb convert --input "Model DAY_AHEAD Solution.zip" --output solution.duckdb \
  --external-data-parquet-dir exports
```

Relative directories resolve beside the output database. Keep the run directory with its database.

```text
solution.duckdb
exports/plexos2duckdb-data-<run>/
└── results/phase=ST/period=Interval/parent_class=System/collection=Generators/
    ├── property=Generation/part-00000.parquet
    └── property=Units Generating/part-00000.parquet
```

For a direct Hive scan, use the `results` directory from a single run. DuckDB also interprets
`key=value` directories **above** the dataset as partitions. If an ancestor such as `value=123` or
`block_id=999` could override a column, use the generated views instead.

```sql
SELECT parent_class, collection, property, count(*)
FROM read_parquet(
    main.plexos2duckdb_external_data_root() || '/results/**/*.parquet',
    hive_partitioning = true,
    hive_types_autocast = false
)
WHERE phase = 'ST' AND period = 'Interval'
GROUP BY ALL;
```

### Database

<img width="900" height="875" alt="image" src="https://github.com/user-attachments/assets/5e0f46b9-77ab-4238-84fa-0492042e13f1" />

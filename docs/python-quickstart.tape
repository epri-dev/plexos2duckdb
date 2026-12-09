# Run from the repository root with the current CLI and test fixture:
#   mise run plexos2duckdb:download-test-data
#   cargo build --locked --bin plexos2duckdb
#   betamax run docs/python-quickstart.tape --output /tmp/plexos2duckdb-python-quickstart.png

Set Shell "bash"
Set Columns 86
Set Rows 22
Set FontSize 20
Set Theme "Catppuccin Mocha"
Set TypingSpeed 8ms
Env PS1 "> "
Env UV_NO_PROGRESS "1"

# Use a copy of the fixture so the demo can convert it without touching the checkout.
Hide
Type "repo=$PWD; work=$(mktemp -d \"${TMPDIR:-/tmp}/plexos2duckdb-capture.XXXXXX\") && cp tests/data/plexos-solution-files/Model_Base_LT_Solution.zip \"$work/\" && cd \"$work\" && PATH=\"$repo/target/debug:$PATH\" PYTHONPATH=\"$repo/python\" IPYTHONDIR=\"$work/ipython\" uv run --no-project --with duckdb==2.0.1 --with rich --with ipython==9.19.1 ipython --no-banner --TerminalInteractiveShell.term_title_format=IPython"
Enter
Wait+Screen@20s /In \[1\]:/
Ctrl+L
Sleep 150ms
Show

Type "import plexos2duckdb"
Enter
Wait+Screen@10s /In \[2\]:/
Type "client = plexos2duckdb.PLEXOS2DuckDB(\"Model_Base_LT_Solution.zip\")"
Enter
Wait+Screen@10s /In \[3\]:/
Type "client.convert()"
Enter
Wait+Screen@20s /In \[4\]:/
Type "with client as db:"
Enter
Type "capacity = db.report.LT.Year.System.Generators.Installed_Capacity"
Enter
Type "print(capacity.select(\"parent_name, child_name, value, unit\"))"
Enter
Enter
Wait+Screen@15s /135\.0/
Wait+Screen@10s /In \[5\]:/
Sleep 200ms

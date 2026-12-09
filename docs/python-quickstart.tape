# Build the current CLI and render this tape from the repository root:
#   mise run plexos2duckdb:quickstart-assets

# Give the terminal content room at the edges without adding a window frame.
Set Preset Bare
Set Margin 24
Set Shell "bash"
Set Columns 86
Set Rows 22
# Render more pixels per character without widening the text layout.
Set FontSize 48
Set Theme "Catppuccin Mocha"
Set TypingSpeed 8ms
Env PS1 "> "
Env UV_NO_PROGRESS "1"

# Use a copy of the fixture so the demo can convert it without touching the checkout.
Hide
Type "repo=$PWD; work=$(mktemp -d \"${TMPDIR:-/tmp}/plexos2duckdb-capture.XXXXXX\") && cp tests/data/plexos-solution-files/Model_Base_LT_Solution.zip \"$work/\" && cd \"$work\" && PATH=\"$repo/target/debug:$PATH\" PYTHONPATH=\"$repo/python\" IPYTHONDIR=\"$work/ipython\" uv run --no-project --with duckdb==2.0.1 --with rich --with ipython==9.19.1 ipython --no-banner --TerminalInteractiveShell.term_title=False"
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

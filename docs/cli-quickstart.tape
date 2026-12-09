# Build the current CLI and render this tape from the repository root:
#   mise run plexos2duckdb:quickstart-assets

Require duckdb
Require fish
Require sed
Set Preset Bare
Set Margin 24
Set Shell "fish --no-config"
Set Columns 98
Set Rows 22
Set FontSize 38
Set Theme "Catppuccin Mocha"
Set Framerate 15
Set CursorBlink false
Set TypingSpeed 31ms
Env fish_greeting ""
Env fish_history ""

# Keep the prompt neutral and distinguish commands, flags, pipes, and quoted arguments.
Hide
Type@1ms "function fish_prompt; printf '%s ' '$'; end; set -g fish_autosuggestion_enabled 0; set -g fish_color_command green; set -g fish_color_option cyan; set -g fish_color_end magenta; set -g fish_color_quote yellow"
Enter
Wait+Line@10s /^\$$/

# Convert a fresh copy so the demo can run without overwriting an existing database.
Type@1ms "set -l repo \"$PWD\"; set -l temp_dir /tmp; if test -n \"$TMPDIR\"; set temp_dir \"$TMPDIR\"; end; set -l work (mktemp -d \"$temp_dir/plexos2duckdb-capture.XXXXXX\"); and cp tests/data/plexos-solution-files/Model_Base_LT_Solution.zip \"$work/solution.zip\"; and cd \"$work\"; and set -gx PATH \"$repo/target/debug\" $PATH; and printf '%s\n' 'capture ready'"
Enter
Wait+Screen@10s /(?m)^capture ready *$/
Wait+Line@10s /^\$$/
Ctrl+L
Sleep 150ms
Show

Type "plexos2duckdb --help"
Enter
Wait+Screen@10s "Usage: plexos2duckdb <COMMAND>"
Wait+Line@10s /^\$$/
Sleep 3400ms

Ctrl+L
Sleep 250ms
Type "plexos2duckdb convert --input solution.zip --output solution.duckdb"
Sleep 750ms
Enter
Wait+Screen@30s /DuckDB database created at: +solution\.duckdb/
Wait+Line@10s /^\$$/
Sleep 2200ms

# Show the metadata and first few inventory rows so they fit on screen.
Type "plexos2duckdb inspect --input solution.duckdb | sed -n '1,14p'"
Sleep 600ms
Enter
Wait+Screen@10s "LT__Day__System__Batteries__SoC"
Wait+Line@10s /^\$$/
Sleep 4200ms

# Use DuckDB's interactive highlighting for the same read-only query as the Python example.
Ctrl+L
Sleep 250ms
Type "duckdb -readonly -no-init -dark-mode -box solution.duckdb"
Enter
Wait+Line@10s /(^| )D$/
Type "SELECT child_name AS generator, value AS capacity, unit"
Enter
Type "FROM report.LT__Year__System__Generators__Installed_Capacity"
Enter
Type "ORDER BY child_name;"
Sleep 1200ms
Enter
Wait+Screen@10s /Wind +│ +100\.0 +│ +MW/
Wait+Line@10s /(^| )D$/
Sleep 5500ms

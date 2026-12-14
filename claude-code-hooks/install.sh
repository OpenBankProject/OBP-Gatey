#!/usr/bin/env bash
# Adds the two masking hooks to your Claude Code settings (~/.claude/settings.json), once. Run it again safely: it never adds them twice.
# Afterwards, masking is on only in Claude Code sessions started with GATEY_MASK_URL set.
set -euo pipefail

# Where these scripts are
hooks_dir=$(cd "$(dirname "$0")" && pwd)
# Your Claude Code settings file
settings_file="${CLAUDE_CONFIG_DIR:-$HOME/.claude}/settings.json"

# Start from an empty settings file if there is none
mkdir -p "$(dirname "$settings_file")"
[ -f "$settings_file" ] || echo '{}' > "$settings_file"

# Keep a copy of the settings as they were
backup_file="$settings_file.bak.$(date +%s)"
cp "$settings_file" "$backup_file"

# Add each hook unless it is already there
jq --arg unmask "$hooks_dir/unmask-tool-input.sh" --arg mask "$hooks_dir/mask-tool-output.sh" '
  .hooks.PreToolUse = ((.hooks.PreToolUse // []) | map(select(all(.hooks[]?; .command != $unmask))) + [{matcher: "*", hooks: [{type: "command", command: $unmask}]}])
  | .hooks.PostToolUse = ((.hooks.PostToolUse // []) | map(select(all(.hooks[]?; .command != $mask))) + [{matcher: "Bash|Read|Grep", hooks: [{type: "command", command: $mask}]}])
' "$backup_file" > "$settings_file"

echo "Added the Gatey masking hooks to $settings_file (the old version is in $backup_file)."
echo "Start Gatey's masking:   gatey mask        (or: cargo run --release -- mask)"
echo "Start Claude Code with:  GATEY_MASK_URL=http://127.0.0.1:8097 claude"

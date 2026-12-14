#!/usr/bin/env bash
# Claude Code PreToolUse hook: puts real values back in place of Gatey hashes (such as iban_hash_3f9a1c2e07) in a tool's input before it runs, using Gatey's /local/unmask.
# So a command such as grep iban_hash_3f9a1c2e07 app.log searches for the real IBAN, and a file Claude writes gets the real values.
# It does nothing unless Claude Code was started with GATEY_MASK_URL set.
set -u

# Masking is off unless GATEY_MASK_URL is set
[ -z "${GATEY_MASK_URL:-}" ] && exit 0

# Temporary files, removed when the script ends
input_file=$(mktemp)
unmasked_file=$(mktemp)
trap 'rm -f "$input_file" "$unmasked_file"' EXIT

# The hook's input from Claude Code: tool_name, tool_input and more
cat > "$input_file"

# No hash in the input: nothing to do, and the tool runs as it is
grep -qE '[a-z]+_hash_[0-9a-f]{10}' "$input_file" || exit 0

# Send the tool's input to Gatey; the answer has the same shape with real values back
if jq -c '.tool_input' "$input_file" | curl -sf --max-time 30 -H 'Content-Type: application/json' --data-binary @- "$GATEY_MASK_URL/local/unmask" -o "$unmasked_file"; then
  # Run the tool with the real values
  jq -c '{hookSpecificOutput: {hookEventName: "PreToolUse", updatedInput: .}}' "$unmasked_file"
else
  # Gatey did not answer: stop the tool, rather than run it with hashes (a grep would find nothing, a file would get hashes)
  jq -nc --arg url "$GATEY_MASK_URL" '{hookSpecificOutput: {hookEventName: "PreToolUse", permissionDecision: "deny", permissionDecisionReason: "Gatey masking at \($url) did not answer, so the hashes in this input cannot be turned back into real values. Start it with: gatey mask"}}'
fi

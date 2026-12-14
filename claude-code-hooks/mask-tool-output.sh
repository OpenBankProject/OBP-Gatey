#!/usr/bin/env bash
# Claude Code PostToolUse hook: masks identifiers in a tool's output before the model sees it, using Gatey's /local/mask.
# It does nothing unless Claude Code was started with GATEY_MASK_URL set, for example: GATEY_MASK_URL=http://127.0.0.1:8097 claude
# If Gatey cannot be reached, the output is withheld rather than sent unmasked.
set -u

# Masking is off unless GATEY_MASK_URL is set
[ -z "${GATEY_MASK_URL:-}" ] && exit 0

# Temporary files, removed when the script ends
input_file=$(mktemp)
masked_file=$(mktemp)
trap 'rm -f "$input_file" "$masked_file"' EXIT

# The hook's input from Claude Code: tool_name, tool_input, tool_response and more
cat > "$input_file"

# Send the tool's output to Gatey; the answer has the same shape with identifiers masked
if jq -c '.tool_response' "$input_file" | curl -sf --max-time 30 -H 'Content-Type: application/json' --data-binary @- "$GATEY_MASK_URL/local/mask" -o "$masked_file"; then
  # Give Claude Code the masked output in place of the original
  jq -c '{hookSpecificOutput: {hookEventName: "PostToolUse", updatedToolOutput: .}}' "$masked_file"
else
  # Gatey did not answer: replace every string in the output, keeping its shape, so nothing unmasked reaches the model
  jq -c '{hookSpecificOutput: {hookEventName: "PostToolUse", updatedToolOutput: (.tool_response | walk(if type == "string" then "[withheld: Gatey masking at \(env.GATEY_MASK_URL) did not answer. Start it with: gatey mask]" else . end))}}' "$input_file"
fi

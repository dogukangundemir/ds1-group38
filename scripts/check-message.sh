#!/bin/sh
# Check a commit message or pull request title: <type>(<component>): <what changed>
# Usage: scripts/check-message.sh "fix(election): handle leader timeout"
types="add|fix|update|remove|test|docs"
components="shared|discovery|election|multicast|auction|client|ci|repo"

case "$1" in
  "Revert "*) exit 0 ;; # written by git and GitHub
esac

if printf '%s\n' "$1" | grep -Eq "^($types)\(($components)\): [^ ].*[^. ]$" &&
  [ "$(printf '%s' "$1" | wc -m)" -le 72 ]; then
  exit 0
fi
echo "Wrong format: $1"
echo "Use <type>(<component>): <what changed>, max. 72 characters, no full stop."
echo "Example:    fix(election): handle leader timeout"
echo "Types:      $types"
echo "Components: $components"
exit 1

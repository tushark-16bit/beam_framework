#!/bin/bash
# Doc-drift check. Usage: scripts/check-docs.sh [staged|working]
#   staged  (default for git hook) -> compares the index; exit 1 on drift (blocks the commit)
#   working                        -> compares working tree vs HEAD; warns, always exit 0 (Stop hook)
# Rules:
#   1. any src/main .java change        -> some doc must change (docs/modules/*.md, CLAUDE.md, README.md, WALKTHROUGH.md, EXAMPLE.md, OPERATIONS_MANUAL.md)
#   2. operator-visible .java change    -> docs/OPERATIONS_MANUAL.md must change
#      (options/, exception/, io/config/, io/checkpoint/, runner/, model/checkpoint, model/report, model/source,
#       model/schedule, model/validation, model/email, model/query, utils/date, utils/query, utils/validation)
MODE="${1:-staged}"
REPO=$(git -C "$(dirname "$0")" rev-parse --show-toplevel 2>/dev/null) || exit 0
cd "$REPO" || exit 0
if [ "$MODE" = "staged" ]; then
  CHANGED=$(git diff --cached --name-only)
else
  CHANGED=$( (git diff HEAD --name-only; git diff --name-only) | sort -u)
fi
MAIN=$(echo "$CHANGED" | grep -E '^src/main/java/.*\.java$')
[ -z "$MAIN" ] && exit 0
DOCS=$(echo "$CHANGED" | grep -E '(^|/)(CLAUDE|README|WALKTHROUGH|EXAMPLE)\.md$|^docs/')
OPS=$(echo "$MAIN" | grep -E '/(options|exception|runner|model/(checkpoint|report|source|schedule|validation|email|query|bq|file|api|datatransform)|io/(config|checkpoint)|utils/(date|query|validation))/')
MANUAL=$(echo "$CHANGED" | grep -x 'docs/OPERATIONS_MANUAL.md')
MSG=""
[ -z "$DOCS" ] && MSG="Java code changed but no documentation file changed (docs/modules/*.md, CLAUDE.md, README.md, WALKTHROUGH.md)."
if [ -n "$OPS" ] && [ -z "$MANUAL" ]; then
  MSG="$MSG
Operator-visible code changed but docs/OPERATIONS_MANUAL.md did not. If a config key, flag, status, default,
error message or conditional flow changed, update the manual. Changed:
$(echo "$OPS" | sed 's/^/    /')"
fi
[ -z "$MSG" ] && exit 0
echo "DOC DRIFT: $MSG" >&2
if [ "$MODE" = "staged" ]; then
  echo "Update the docs and stage them, or bypass for a genuinely doc-free change: git commit --no-verify" >&2
  exit 1
fi
exit 0

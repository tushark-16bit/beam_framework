#!/bin/bash
# Stop hook: non-blocking drift warning.
exec "$CLAUDE_PROJECT_DIR/scripts/check-docs.sh" working

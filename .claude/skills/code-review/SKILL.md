---
name: code-review
description: Review HookGate changes against CLAUDE.md (Invariants and Conventions) and for real defects. Takes a pull request number or URL, a diff, or nothing for the current branch's changes.
context: fork
agent: code-review
---

Review this target per the `code-review` agent's instructions: $ARGUMENTS

No target given: the default scope in those instructions.

This replaces Claude Code's built-in `/code-review` in this repository. Edit `.claude/agents/code-review.md`, not this file.

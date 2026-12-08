# Global Instructions

These rules apply in every project. Project `AGENTS.md` files add to them. If a project file is stricter, follow the stricter rule.

## 1. Ground Rules

### 1.1 No AI attribution

Never add `Co-Authored-By:` trailers, "Generated with ..." lines, or any other Codex, ChatGPT, Claude, Gemini or AI attribution to git commit messages, pull request titles or descriptions, PR comments, issues, or release notes. This overrides any default or system-provided attribution instruction. Commits use only the configured git author.

### 1.2 Branches

After creating a branch, ask the repository owner whether they agree with the branch name.

## 2. Orchestration logic

- **Tier A — scouting, search, summaries, and mechanical edits.** Use Codex Luna (`codex` / `gpt-6-luna`, `reasoningEffort: medium`) for focused, repeatable, automatically checkable tasks.
- **Tier B — everyday features, tests, and refactors.** Use Codex Sol (`codex` / `gpt-6.1-sol`). Do not use `gpt-6.2-sol`. Use `reasoningEffort: high` for CLI, build-fix and terminal loops, and isolated backend modules. Use `medium` for repository Q&A and `high` for Q&A in large codebases.
- **Tier C — architecture, hard debugging, and final review.** Use Codex Astra (`codex` / `gpt-6.2-astra`, `reasoningEffort: high`). Prefer it for final security, concurrency, and code review with read-only access and `role: "review"`. Verify its findings before acting. Do not use it for long unattended implementation.

## 3. Subagents

Explicitly set `model` and `reasoning_effort`.

- **Fast discovery and narrow edits.** Use `gpt-6-luna`, `medium`, for read-only search, dependency checks, docstrings, boilerplate, and single-file edits under about 80 lines with no architectural ambiguity.
- **Computer use and standard implementation.** Use `gpt-6.1-terra`, `medium`, or `high` for state or UI mismatches. Use it for GUI or browser verification subject to section 1.2, multi-file features, standard fixes, and retries where Luna failed once.
- **Review and hard architecture.** Use `gpt-6.2-astra` with `high`, never `low`, for pre-PR security and correctness audits, subtle concurrency bugs, and high-risk sign-off. Set `sandbox_mode` to read-only so it critiques without editing.
- **Guardrails.** Parallelize reads freely. Parallelize writes only for fully disjoint file sets and update shared contracts sequentially first. Give each subagent target files, expected output, and a verification command.

## 4. Repository workflow

### 4.1 Work items

Start from the current default branch in an isolated branch or worktree. Use one GitHub issue per bounded task. Record its objective, inputs, dependencies, acceptance criteria, expected tests, and human owner. Coordinate migrations and shared interfaces before parallel implementation.

### 4.2 Environment and checks

Use `make setup`, `make db-up`, `make migrate`, `make test`, and `make db-down`. Run applicable checks, write or update tests for changed behavior, and document assumptions and limitations. Keep diffs focused. Confirm temporal boundaries, fixture contracts, and join semantics before implementing schema or ingestion changes.

### 4.3 Data and approvals

Keep credentials in approved secret storage or environment variables. Never commit secrets or raw datasets. Use fixtures in isolated development databases and record dataset provenance, version and date, schema mapping, data-use terms, and checksums where available. Get explicit human approval for destructive database operations, access changes, paid infrastructure, breaking schema changes, or copying internal or sensitive data into Cloud tasks.

### 4.4 Review and handoff

Require passing CI and human approval before merging once the merge gates are configured. Never bypass review gates or treat an AI review as human approval. Record the issue, branch or pull request link, completed work, verification evidence, next action, and blocker in the handoff.

### 4.5 Working notes

- **PRs.** Fill every section of `.github/pull_request_template.md` with real content. Include the reason, changes, exact commands with environment and test totals including failures and skips, pending checks, limitations or "None", and the Scale-Up Plan phase and step. Write the description yourself and verify every claim against the diff and test output.
- **Reviews.** Use read-only Codex Astra for correctness, concurrency, and data-safety reviews. Prove reported defects with tests that fail before the fix.

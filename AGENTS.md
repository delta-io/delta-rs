# Agent instructions for delta-rs

Read [CONTRIBUTING.md](CONTRIBUTING.md) before making changes. It is the
authoritative guide to setup, testing, commit structure, sign-off, and PR
expectations. This file only adds points that matter most when an agent
does the work.

## Before you start

- Read `CONTRIBUTING.md`, especially "Using AI-generated code" and "Making a
  pull request".
- Read `PROTOCOL.md` if the change touches the transaction log, protocol
  features, or stored metadata.
- The review rules that apply to a change are in
  `.github/copilot-instructions.md` and `.github/instructions/`.

## Working on a change

- Only submit work the human can explain and own. Summarise what was
  generated and how it was verified in the PR description.
- Bug fixes: write the reproduction test first in its own `test(...)` commit,
  confirm it fails, then add the `fix(...)` commit that makes it pass
  without changing the test. See "Bug fixes" in `CONTRIBUTING.md`.
- Write tests at the lowest level that can show the behavior: a Rust
  `#[test]` unit test before a `crates/core/tests/` integration test, a Rust
  test before a Python test, and no PySpark or cloud-backed test unless the
  bug needs that system.
- A new behavior test must fail when the new code path is disabled. A test
  that passes either way does not cover the change.
- Avoid unnecessary test cases and verbose comments. Keep public API changes
  documented in the crate's style.
- Do not add `unwrap`, `expect`, or direct indexing outside tests.
- Keep changes focused. Put unrelated refactors and new features in separate
  PRs.

## Commits and PRs

- Commits are signed off (`git commit -s`) and follow the commit template the
  human has configured. Use conventional commit subjects.
- PR titles are lower case and follow conventional commits.
- Open pull requests as drafts.
- Do not use unnecessary emojis in comments or descriptions.

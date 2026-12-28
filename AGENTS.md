## Rust Coding Standards

Follow the [Google Rust Style Guide](https://google.github.io/styleguide/rustguide.html) as the authoritative reference for formatting, API design, and implementation patterns. Where rules conflict with standard community conventions, prioritize the Google Rust Style Guide.


## Allowing Breaking Changes

- We are still at development phase, breaking changes are OK;
- Code readability, maintainability and concept consistency take priority;
- Edit SQL in place, no database migration now; 


## File Size & Modularity Guardrail

- **Maximum Line Limit:** Do not allow any single source code file to exceed **1,000 lines**.
- **Proactive Refactoring:** Before adding new code to a file approaching 800+ lines, or immediately after an edit pushes a file over 1,000 lines, refactor it into smaller, cohesive submodules.
- **Splitting Strategy (Rust):**
  - Convert monolithic files (e.g., `foo.rs`) into a module directory (`foo/mod.rs` with focused submodules like `foo/builder.rs`, `foo/error.rs`, `foo/tests.rs`) rather than dumping unrelated logic into one file.
  - Move large inline `#[cfg(test)]` blocks (e.g., > 200 lines) into a dedicated `tests.rs` submodule or integration tests under `tests/`.
  - Keep visibility tight (`pub(crate)` or private) across split submodules, re-exporting only the intended public API in `mod.rs`.
- **Verification:** Before finishing a task, verify line counts across modified files (e.g., `git diff --name-only -- '*.rs' | xargs -r wc -l | awk '$1 > 1000 && $2 != "total"'`) and split any file that violates the limit.


## Security & Credential Rules (MinIO)

- **NEVER** use, generate, or fall back to default MinIO credentials (`minioadmin` / `minioadmin`, or `minio` / `miniosecret`).
- **NEVER** hardcode `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `AWS_ACCESS_KEY_ID`, or `AWS_SECRET_ACCESS_KEY` in source code, Dockerfiles, Docker Compose manifests, or IaC templates.
- **ALWAYS** inject MinIO credentials via environment variables (e.g., `${MINIO_ROOT_USER}`), `.env` references (with placeholders like `CHANGE_ME_STRONG_SECRET` in `.env.example`), or secret managers.
- **ALWAYS** scope application-level access using least-privilege MinIO service accounts (access keys) rather than root credentials.

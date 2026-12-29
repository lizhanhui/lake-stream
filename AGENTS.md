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


## Imports & Module Paths

- **Prefer `use` imports over fully qualified paths:** Import types, traits, and functions at the top of the file (or inner module) using `use` statements rather than writing inline paths like `std::collections::HashMap` or `crate::error::Error` in code bodies and signatures.
- **Exceptions for clarity and collisions:**
- **Module-qualified functions:** Keep short module prefixes when idiomatic or needed for disambiguation (e.g., `io::Result`, `fmt::Display`, `fs::read_to_string`, `mem::replace`).
- **Name collisions:** Use module qualification or `as` aliasing (e.g., `use std::io::Result as IoResult;`) when two imported types share the same name.
- **Macros:** Qualify macro paths (e.g., `tracing::info!`) or import explicitly if used repeatedly.
- **Grouping & Ordering:** Group `use` declarations cleanly into three blocks separated by blank lines: `std`/`core`/`alloc`, external crates, and `crate`/`super`/`self`. Avoid glob imports (`use foo::*;`) outside of `tests` modules or explicit preludes.


## Struct Initialization in Function Arguments

- Extract complex or large structs first: Avoid constructing struct literals directly inside function arguments when doing so reduces readability or obscures debugging. Assign the struct to a descriptive local let variable before calling the function if any of the following apply:
	* More than 3–4 fields: Large struct literals inside foo(...) create deep indentation and make it harder to see where the function call starts and ends.
	* Complex field expressions: Initializing any field requires method chains, .await, ? error propagation, closures, or match blocks. Binding the struct to a local variable first ensures stack traces and compiler diagnostics point to a specific line.
	* Reused or inspected values: The struct needs to be logged, asserted on, cloned, or referenced again after the call.
- When inline is allowed: Inline struct initialization is acceptable only for small, self-contained literals (e.g., short options/config structs with ≤ 3–4 simple fields or ..Default::default()).

## Security & Credential Rules (MinIO)

- **NEVER** use, generate, or fall back to default MinIO credentials (`minioadmin` / `minioadmin`, or `minio` / `miniosecret`).
- **NEVER** hardcode `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `AWS_ACCESS_KEY_ID`, or `AWS_SECRET_ACCESS_KEY` in source code, Dockerfiles, Docker Compose manifests, or IaC templates.
- **ALWAYS** inject MinIO credentials via environment variables (e.g., `${MINIO_ROOT_USER}`), `.env` references (with placeholders like `CHANGE_ME_STRONG_SECRET` in `.env.example`), or secret managers.
- **ALWAYS** scope application-level access using least-privilege MinIO service accounts (access keys) rather than root credentials.

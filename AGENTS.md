## Rust Coding Standards

Follow the [Google Rust Style Guide](https://google.github.io/styleguide/rustguide.html) as the authoritative reference for formatting, API design, and implementation patterns. Where rules conflict with standard community conventions, prioritize the Google Rust Style Guide.


## Allowing Breaking Changes

- We are still at development phase, breaking changes are OK;
- Code readability, maintainability and concept consistency take priority;
- Edit SQL in place, no database migration now; 

## Security & Credential Rules (MinIO)

- **NEVER** use, generate, or fall back to default MinIO credentials (`minioadmin` / `minioadmin`, or `minio` / `miniosecret`).
- **NEVER** hardcode `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `AWS_ACCESS_KEY_ID`, or `AWS_SECRET_ACCESS_KEY` in source code, Dockerfiles, Docker Compose manifests, or IaC templates.
- **ALWAYS** inject MinIO credentials via environment variables (e.g., `${MINIO_ROOT_USER}`), `.env` references (with placeholders like `CHANGE_ME_STRONG_SECRET` in `.env.example`), or secret managers.
- **ALWAYS** scope application-level access using least-privilege MinIO service accounts (access keys) rather than root credentials.

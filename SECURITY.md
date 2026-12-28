# Security Policy

## Reporting a Vulnerability

Please do **not** open a public GitHub issue for security vulnerabilities.
Report them privately using [GitHub Security Advisories](https://github.com/4ster-light/sqlson/security/advisories/new).

Include a description of the issue, reproduction steps or proof of concept, and the affected `sqlson` version. We will acknowledge receipt and coordinate a fix before public disclosure.

## Threat Model & Hardening Guidance

`sqlson` is designed as a local CLI and embeddable SQL engine. Keep the following boundaries in mind when embedding `sqlson` in services or AI-agent workflows:

- **SQL `COPY FROM` / `COPY TO`:** By default (`CopyPolicy::AllowAll`), `COPY` reads and writes any filesystem path permitted by the OS, matching local CLI expectations. When executing untrusted or agent-generated SQL, configure `Engine::with_copy_policy(CopyPolicy::Disabled)` or `Engine::with_copy_policy(CopyPolicy::ConfinedTo(dir))`.
- **Memory-mapped CSV files (`ReadMode::Auto`):** Plain `.csv` files are memory-mapped read-only by default. External truncation or concurrent modification of a mapped file can trigger `SIGBUS`. Use `CsvOptions::with_read_mode(ReadMode::Buffered)` when querying directories whose files may be modified by other processes.
- **Resource limits:**
  - Lexer caps SQL input at `1 MiB` (`MAX_SQL_BYTES`) and `65,536` tokens (`MAX_TOKENS`).
  - Parser caps expression nesting (`64`), total expression nodes (`1,024`), and query nesting (`32`).
  - Gzip decompression defaults to `512 MiB` (`CsvOptions::max_decompressed_bytes`).
  - `.tbl` checkpoints are checksummed (`SQLSON_TABLE_V2`) and validate decoded counts against remaining payload bytes to prevent OOM allocations on corrupt files.
- **Single-writer `.sqlson/` directory:** Concurrent writes from multiple OS processes to the same directory are not coordinated. Run one writer process per directory.
- **REPL history:** Interactive history files are created with `0600` permissions on Unix and compacted automatically, but avoid putting secrets into SQL literals on shared systems.

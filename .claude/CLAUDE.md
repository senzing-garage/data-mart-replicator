# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Senzing MCP Server

When working on this project, always consult the Senzing MCP server for information about Senzing (SDK usage, data mapping, configuration, deployment, architecture, troubleshooting, best practices). Do not rely on training data for Senzing-specific details — use the MCP server tools as the authoritative source.

## Java Coding Standards

**IMPORTANT — apply when generating or modifying Java code:** All Java code
(new and existing) in this repository must conform to the formatting rules in
`.java-coding-standards/docs/java-coding-standards.md`. Apply these rules
**from the start** — do not write code first and reformat afterward. When in
doubt about a specific case (parameter alignment, method continuation,
ternary tier, javadoc reflow), read the full standards document or search
the FAQ:
`mcp__data-mart-replicator-faq__search_faqs(query="java formatting")`.

### Quick reference

- **80-character line limit** (enforced by checkstyle via `-Pcheckstyle`).
  Lines beyond 80 chars must be wrapped.
- **Allman braces** for class/interface/enum/method/constructor definitions
  (opening `{` on its own line, left-aligned with the declaration).
- **Same-line braces** for control flow: `if`/`else`/`for`/`while`/`do`/
  `try`/`catch`/`finally`/`switch`/`synchronized`, lambdas, array
  initializers, static init blocks.
- **Multi-line conditions**: when an `if`/`catch`/etc. condition wraps to
  multiple lines, the opening brace goes on its own line (Allman) to
  visually separate condition from body.
- **Method parameters** (priority order): single line if it fits; otherwise
  paren-aligned with types/names aligned in columns; otherwise next-line
  double-indented.
- **`throws` clauses** go on their own line, single-indented.
- **Continuation indentation**: +4 per wrap level (cumulating to
  8 spaces of displacement for the typical double-wrap; see the
  full standards doc for the per-level rule).
- **Operators on continuation lines**: break **before** `+`, `&&`, `||`, `?`,
  `:`, `.` (the operator starts the continuation line).
- **Short-circuit `if`**: `if (cond) statement;` on one line is preferred
  (Tier 1) when it fits; otherwise add braces.
- **Javadoc**: reflow prose and `@param`/`@return`/`@throws` to fill lines
  near 80 chars; do not leave 1-3 orphan words on a line.
- **CSOFF/CSON**: only for deliberately aligned multi-line output
  (column-formatted diagnostics, ASCII art, SQL DDL with aligned clauses)
  — never a general escape hatch.

### Verification

Run checkstyle: `mvn -Pcheckstyle validate` (must report `BUILD SUCCESS`
before opening a PR).

### Bulk formatting

`.java-coding-standards/tooling/scripts/format_file.py` is the
single end-user entry point — a thin wrapper that invokes the
tree-sitter-based AST formatter at `format_java.py` in-process.
Accepts one or more file or directory targets (directories are
recursively scanned for `.java` files):

```bash
# Format a single file in place.
python3 .java-coding-standards/tooling/scripts/format_file.py path/to/File.java

# Format every .java file under src/main/java/ in place.
python3 .java-coding-standards/tooling/scripts/format_file.py src/main/java
```

The same script is wired to the VSCode `Format Java file to
Senzing standards` task, the `emeraldwalk.runonsave` extension
(format-on-save), and the Claude Code `PostToolUse` hook — so
every save runs the canonical formatter. Same input → same
output, regardless of caller. The `building/java-formatting-
standards` FAQ summarizes day-to-day usage.

## FAQ MCP Server

This project ships a local FAQ MCP server registered in `.mcp.json` under
the name `data-mart-replicator-faq`. It serves both:

- **Shared FAQs** from the standards-repo submodule
  (`.java-coding-standards/docs/faqs/`) — coding standards, javadoc reflow
  rules, system-stubs/ResourceLock test pattern, FAQ-authoring conventions.
- **Project-local FAQs** from `.claude/faqs/<category>/<topic>.md` —
  project-specific architecture, concurrency, task scheduling, reports,
  data model, and message consumers.

The server merges both into one BM25-ranked search index. Tool surface:

- `mcp__data-mart-replicator-faq__get_faq_categories`
- `mcp__data-mart-replicator-faq__search_faqs(query=...)`
- `mcp__data-mart-replicator-faq__get_faq(title=...)`

**Use it BEFORE making design assumptions or troubleshooting.** This
project has complex concurrency, task scheduling, incremental report
updates, and distributed locking requirements; critical design invariants
for correctness and thread-safety are documented in the FAQs that cannot
be discovered by reading code alone. Specifically:

- Before making design decisions, modifying task handlers, changing
  database operations, or touching concurrency/locking code, call
  `search_faqs` for relevant topics.
- Before changing build, test, or release configuration (`pom.xml`,
  surefire, checkstyle, jacoco, spotbugs, release process), call
  `search_faqs` for relevant topics.
- Before modifying public APIs, search for any documented invariants or
  rationale.
- When a build, test, or dependency issue surfaces, search the FAQs first.
- When unsure what is documented, call `get_faq_categories` to enumerate
  what's available.

**After resolving a non-obvious issue**, ask the user whether to capture
the solution as a new FAQ. Project-specific lessons go in
`.claude/faqs/<category>/<topic>.md`. Lessons about the standards
themselves go via PR to the standards repo. Restart the session so the
server re-indexes.

Critical topics documented in project FAQs:
- INFO message parsing and task scheduling flow
- Follow-up task triggering and deduplication
- Entity delta computation and hash-based change detection
- Cross-source report updates with match key and ER code breakdowns
- Distributed locking and deadlock prevention
- Backpressure and throttling mechanisms
- Multi-process safety with lease-based coordination

## Project Overview

The Senzing Data Mart Replicator is a multi-threaded Java application that consumes Senzing INFO messages from message queues (Amazon SQS, RabbitMQ, or SQL-based), retrieves entity data via the Senzing SDK, and replicates statistics to a data mart database (PostgreSQL or SQLite).

**Main Entry Point:** `com.senzing.datamart.SzReplicator` (src/main/java/com/senzing/datamart/SzReplicator.java:119)

## Build and Test Commands

### Building
```bash
mvn install
```
This compiles the code, runs tests, and creates a shaded JAR with all dependencies.

### Running Tests
```bash
mvn test
```
Tests run in parallel by default (configured in pom.xml:165-169).

### Running a Single Test
```bash
mvn test -Dtest=ClassName
mvn test -Dtest=ClassName#methodName
```

### Generating Javadocs
```bash
mvn javadoc:javadoc
```
Output: `target/site/apidocs/`

### Running the Application
```bash
java -jar target/data-mart-replicator-server.jar --help
```

### Clean Build
```bash
mvn clean install
```

## Architecture

### Core Components

**Message Consumption Flow:**
1. `SzReplicator` (main thread) creates and starts a `MessageConsumer` (SQL/SQS/RabbitMQ)
2. `AbstractMessageConsumer` manages async worker pool and message batching
3. Messages are parsed and passed to `SzReplicatorService.process()`
4. Service schedules tasks via `SchedulingService` based on message content
5. Task handlers execute database operations in separate threads

**Key Packages:**
- `com.senzing.datamart` - Main application, service, options, URIs
- `com.senzing.datamart.handlers` - Task handlers (RefreshEntityHandler, report handlers)
- `com.senzing.datamart.model` - Domain models (entities, records, relationships, reports)
- `com.senzing.datamart.schema` - Database schema builders (PostgreSQL, SQLite)
- `com.senzing.listener.communication` - Message consumers and factory
- `com.senzing.listener.service` - Abstract listener service and task processing
- `com.senzing.listener.service.scheduling` - Task scheduling coordination
- `com.senzing.listener.service.locking` - Distributed locking for data consistency

### Message Consumers (Pluggable)

Three implementations via factory pattern:
- **SQLConsumer** - Reads from `sz_message_queue` table in data mart database
- **SQSConsumer** - Consumes from Amazon SQS queues
- **RabbitMQConsumer** - Consumes from RabbitMQ exchanges

Consumer selection determined by command-line options in `SzReplicatorOption`.

### Concurrency Model

From SzReplicator.java:729-732:
- Message consumption threads: `coreConcurrency * 2`
- Task scheduling threads: `coreConcurrency * 2`
- Database pool size: `coreConcurrency` (max: `poolSize * 3`)
- Default core concurrency: 8 threads

### Database Interaction

**Connection Management:**
- Uses `ConnectionPool` from senzing-commons with configurable sizing
- Transaction isolation: READ_COMMITTED for PostgreSQL
- Pattern: Get connection → Begin transaction → Lock rows → Update → Commit/Rollback → Close

**Schema Management:**
- Auto-created on first run via `SchemaBuilder` implementations
- Separate builders for PostgreSQL (with triggers) and SQLite
- Tables: entities, records, relationships, reports, locks, message queue

**SQL Patterns:**
- PostgreSQL: `INSERT ... ON CONFLICT DO UPDATE` for upserts
- Batch operations for efficient bulk updates
- Distributed locking via `sz_dm_locks` table (RefreshEntityHandler.java:1187)

### Senzing SDK Integration

**Initialization:**
- Uses `SzAutoCoreEnvironment` for automatic configuration management
- Configured with instance name, concurrency, and verbosity flags
- Environment wrapped in proxy to prevent premature destruction

**Entity Retrieval:**
- `engine.getEntity(entityId, flags)` returns JSON
- Flags control what data is included (records, relationships, matching info)
- Response parsed to `SzResolvedEntity` domain model
- Delta computation detects changes by comparing entity hashes

### Task Handlers

**Primary Handler:** `RefreshEntityHandler` (lines 81-204)
- Retrieves entity from Senzing SDK
- Computes deltas against existing data mart state
- Updates entity, record, and relationship tables
- Schedules report update tasks
- Uses database locking to prevent race conditions

**Report Handlers:** Update summary statistics
- `SourceSummaryReportHandler` - Per-datasource statistics
- `CrossSummaryReportHandler` - Cross-datasource match statistics
- `SizeBreakdownReportHandler` - Entity size distribution
- `RelationBreakdownReportHandler` - Relationship type distribution

Background thread (`ReportUpdater`) periodically schedules pending report updates.

## Key Design Patterns

- **Factory Pattern:** `MessageConsumerFactory` creates appropriate consumer
- **Strategy Pattern:** Pluggable consumers, schedulers, schema builders
- **Registry Pattern:** `ConnectionProvider.REGISTRY` for component binding
- **Template Method:** `AbstractListenerService` defines task scheduling skeleton
- **Thread Pool Pattern:** `AsyncWorkerPool` for concurrent processing
- **State Machine:** `MessageConsumer.State` and `ListenerService.State` enums
- **Command Pattern:** Task/Action for deferred execution

## Configuration

**Environment Variables:**
- All command-line options have environment variable equivalents
- Format: `SENZING_DATA_MART_*` or `SENZING_*`
- Example: `--concurrency` → `SENZING_DATA_MART_CONCURRENCY`

**Senzing Initialization:**
- Via `--core-settings {json-text}` (inline JSON)
- Via `--core-settings {file-path}` (path to JSON file)
- Environment: `SENZING_TOOLS_CORE_SETTINGS` or `SENZING_ENGINE_CONFIGURATION_JSON`

## Testing Notes

- Framework: JUnit 5 (Jupiter)
- Parallel execution enabled at class level
- Test files mirror src structure in src/test/java
- Use `mvn test -Dtest=ClassName` to run individual tests

### JUnit @Order Annotation Convention

When using JUnit's `@Order` annotation on test methods, always increment by 100 instead of 1. This allows inserting new tests between existing ones without renumbering all subsequent tests.

Example:

```java
@Test
@Order(100)
void testFirst() { }

@Test
@Order(200)
void testSecond() { }

@Test
@Order(300)
void testThird() { }
```

### Generating Coverage Report

```bash
mvn test jacoco:report -P jacoco
```
The JaCoCo profile must be activated with `-P jacoco`. The coverage report is generated at `target/site/jacoco/index.html`.

## Testing Configuration

Tests use JUnit Jupiter with parallel execution enabled (configured in
`pom.xml` surefire plugin), but both the method and class defaults are
`same_thread`, so tests run sequentially unless a class opts in with
`@Execution(ExecutionMode.CONCURRENT)`.

### System Stubs, ExecutionMode, and ResourceLock

Tests that **stub environment variables** or **capture stdout / stderr**
must follow the project's `system-stubs` + `@Execution(SAME_THREAD)` +
`@ResourceLock` pattern to avoid build-log noise and inter-class capture
races. Before writing such a test, search the FAQ:
`mcp__data-mart-replicator-faq__search_faqs(query="system stubs")`.

Headline rules:

- Use `system-stubs-jupiter` **programmatically at the method level**
  (`new EnvironmentVariables(...).execute(...)`, `new SystemOut().execute(...)`,
  `new SystemErr().execute(...)`) — never the `@ExtendWith` annotation form.
- Tag the test (or the class) with `@Execution(ExecutionMode.SAME_THREAD)`
  — `System.setOut` / `setErr` are JVM-wide, so concurrent redirects race.
- Add `@ResourceLock(Resources.SYSTEM_OUT)` and/or
  `@ResourceLock(Resources.SYSTEM_ERR)` for cross-class mutual exclusion.
  When both are present, **always declare `SYSTEM_OUT` first, `SYSTEM_ERR`
  second** to avoid deadlock.
- If the production code starts a background thread in its constructor,
  place the `new ...()` call **inside** the `stub.execute(...)` lambda so
  the redirect is active before the thread starts.

Full pattern, examples, and the JVM-warning suppression details are in the
shared `testing/system-stubs-and-output-capture` FAQ.

## Dependencies

**Core:**
- `sz-sdk` 4.4.0+ - Senzing Core SDK (4.4.0 required by `sz-sdk-auto` 1.1.x;
  match key escaping needs 4.3.0+)
- `sz-sdk-auto` 1.1.1 - Auto-configuration
- `senzing-commons` 4.0.4 - Shared utilities

**Database:**
- `postgresql` 42.7.14 - PostgreSQL JDBC driver
- `sqlite-jdbc` 3.53.4.0 - SQLite JDBC driver

**Messaging:**
- `amqp-client` 5.37.0 - RabbitMQ client
- `sqs` 2.57.8 - AWS SQS SDK

**Serialization:**
- `jackson-*` 2.22.x - JSON processing

## Important Implementation Details

### Transaction Management
Always use this pattern (RefreshEntityHandler.java:89-204):
```java
Connection conn = null;
try {
    conn = provider.getConnection();
    // perform operations
    conn.commit();
} catch (Exception e) {
    if (conn != null) conn.rollback();
    throw e;
} finally {
    if (conn != null) conn.close();
}
```

### Backpressure and Throttling
`AbstractMessageConsumer` implements backpressure (lines 1015-1030):
- Pauses consumption when pending queue exceeds maximum
- Resumes when queue drains below threshold
- Prevents memory exhaustion under high message load

### Distributed Locking
Use `LockingService` to prevent concurrent modifications:
- Enroll entity IDs before modification
- Held for transaction duration
- Prevents race conditions in multi-instance deployments

### Error Handling
- Batch-level retry: if any message in batch fails, entire batch retried
- Transaction rollback on exception
- Detailed logging with context for debugging

## Current Development Status

- Main branch: `main`
- Upgraded from Senzing SDK 3.x to 4.x
- Minimum Senzing version: 4.4.0 (as of 2.1.0; 2.0.x supported 4.3.0)
- URI classes renamed from `*Url` to `*Uri` (e.g., `PostgreSqlUrlTest.java` → `PostgreSqlUriTest.java`)

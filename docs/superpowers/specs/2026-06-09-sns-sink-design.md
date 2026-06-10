# SNS Sink — Design Spec

**Date:** 2026-06-09
**Status:** Approved (design); pending implementation plan
**Scope:** Add an AWS SNS batch sink alongside the existing SQS sink.

## Background

This repository is a fork of `com.fabiogouw:spark-aws-messaging`, a Java library
implementing a Spark DataSource V2 batch sink that writes DataFrame rows to AWS SQS
(short name `"sqs"`). The existing `SQSSinkOptions.Service` enum already contains a
stubbed `SNS` value that is parsed but never used downstream — the original author
signposted SNS support without wiring it up.

This spec adds a fully functional SNS sink, exposed as a separate `"sns"` format.

## Goals

- Let users publish DataFrame rows to an SNS topic via `df.write().format("sns")`.
- Mirror the SQS sink's delivery semantics (at-least-once, non-atomic, buffered batch).
- Support standard and FIFO topics.

## Non-goals

- **Publishing the artifact** to any Maven repository (internal or public). Out of scope;
  the existing `publishing {}` block is left untouched.
- Refactoring or otherwise touching the existing SQS sink classes (zero-risk constraint),
  **with one conditional exception**: if the Spark 4.0 integration test proves the SQS sink's
  deprecated `WriteBuilder.buildForBatch()` path no longer works on 4.0, a minimal,
  backward-compatible migration of `SQSSinkWriteBuilder` to the `build()` → `Write.toBatch()`
  form is in scope (see §7). No behavioral change, gated on the test result.
- Wiring the existing SQS `Service` enum to anything. It stays as-is.

## Design Decisions

These were settled during brainstorming:

| # | Decision | Choice |
|---|----------|--------|
| 1 | API surface | New `"sns"` short name (not a `service` option on `"sqs"`) |
| 2 | Code structure | Parallel `sns` package; SQS chain copied, not refactored |
| 3 | Topic identification | `topicArn` option (full ARN); only `sns:Publish` IAM needed |
| 4 | Batching | `publishBatch`, mirroring SQS; AWS SDK bump required; cap at 10 entries/call |
| 5 | FIFO | `group_id` + `dedup_id` columns (full FIFO coverage) |
| 6 | Testing | Unit tests + full integration across all supported Spark versions |
| 7 | Spark 4.0 | Support Spark 4.0 (Java 17, Scala 2.13). SNS sink uses the modern `WriteBuilder.build()` → `Write.toBatch()` API and therefore targets **Spark 3.2+** (drops 3.1.x — its runtime has no `Write` class); single Java-8 artifact serves 3.2 through 4.0. SQS keeps its existing 3.1.2+ coverage |

## 1. Public API (caller-facing contract)

```java
df.write().format("sns").mode("append")
  .option("topicArn", "arn:aws:sns:us-east-1:123456789012:my-topic")
  .option("region", "us-east-1")                   // default us-east-1
  .option("batchSize", "10")                       // default 1000, effectively capped at 10
  .option("endpoint", "http://localstack:4566")    // optional, mainly LocalStack
  .save();
```

**DataFrame columns** (same convention as SQS, plus `dedup_id`):

- `value` (string, **required**) → SNS message body.
- `msg_attributes` (`map<string,string>`, optional) → SNS message attributes, each typed `String`.
- `group_id` (string, optional) → `MessageGroupId` (FIFO topics).
- `dedup_id` (string, optional) → `MessageDeduplicationId` (FIFO topics without content-based dedup).

No `queueOwnerAWSAccountId` option — the topic ARN already carries the account, so
cross-account publishing works with only the `sns:Publish` permission.

## 2. Package & classes

New package `com.fabiogouw.spark.awsmessaging.sns`, mirroring the SQS chain one-for-one.
The SQS package is **not modified**.

| Class | Role |
|-------|------|
| `SNSSinkProvider` | `TableProvider` + `DataSourceRegister`; short name `"sns"`; `inferSchema` declares `value:string`; `supportsExternalMetadata() = true` |
| `SNSSinkTable` | `SupportsWrite`; advertises `BATCH_WRITE` only; `name() = "AWS-SNS"` |
| `SNSSinkWriteBuilder` | reads `option(...)`s; resolves the four column indices by name (`value` required; `msg_attributes`/`group_id`/`dedup_id` optional → `-1` when absent); builds `SNSSinkOptions`. Implements the **modern** `WriteBuilder.build(): Write` (not the deprecated `buildForBatch()`) so the sink is valid on Spark 3.2+ through 4.0 |
| `SNSSinkWrite` | `Write`; `toBatch()` returns `SNSSinkBatchWrite`. This is the one structural divergence from the SQS chain (which has no `Write` class) — it exists to use the non-deprecated write API that Spark 4.0 requires |
| `SNSSinkBatchWrite` | `BatchWrite`; `commit()`/`abort()` are deliberate no-ops (non-atomic) |
| `SNSSinkDataWriterFactory` | per-partition on executors; builds `AmazonSNS` (endpoint config for LocalStack, else region); passes `topicArn` straight through — **no resolution call** (unlike SQS's `GetQueueUrl`) |
| `SNSSinkDataWriter` | buffers `PublishBatchRequestEntry`; flushes via `publishBatch` |
| `SNSSinkOptions` | `Serializable` (constructed on driver, shipped to executors); fields include `topicArn` and `dedupIdColumnIndex` |
| `SNSSinkBatchResultException` | mirror of `SQSSinkBatchResultException`, using SNS's `BatchResultErrorEntry` |
| `SNSSinkWriterCommitMessage` | mirror of `SQSSinkWriterCommitMessage` |

`META-INF/services/org.apache.spark.sql.sources.DataSourceRegister` gains a second line:

```
com.fabiogouw.spark.awsmessaging.sqs.SQSSinkProvider
com.fabiogouw.spark.awsmessaging.sns.SNSSinkProvider
```

## 3. Delivery semantics & error handling

- **At-least-once, non-atomic** — identical to SQS. No commit/abort means a retried Spark
  task re-publishes rows already sent; duplicates are expected and not a bug.
- **Buffer-and-flush** — `SNSSinkDataWriter` accumulates entries and flushes when the buffer
  reaches `min(batchSize, 10)`. SNS `PublishBatch` hard-caps at **10 entries per call**, so
  the writer caps defensively. This is the single intentional divergence from the SQS writer's
  uncapped buffer. A final flush happens on `commit()`.
- **All-or-nothing per call** — if `publishBatch` returns any `getFailed()` entries, the writer
  throws `SNSSinkBatchResultException`, failing the task. Same shape as the SQS sink.
- **Attribute mapping** — `msg_attributes` map entries → `MessageAttributeValue` with
  `DataType("String")`. `group_id` / `dedup_id` are set on the entry only when those columns
  are present in the DataFrame.

## 4. Build / dependency changes

`spark-aws-messaging/build.gradle`:

- **Bump `com.amazonaws:aws-java-sdk-bom`** from `1.12.13` to the latest `1.12.x`
  (must be `>= 1.12.115`, the version that introduced SNS `publishBatch`). This bump also
  moves the SQS SDK, since they share the BOM.
- **Add** `implementation 'com.amazonaws:aws-java-sdk-sns'`. The `copyToLib` task stages its
  jar under `build/libs/deps/` automatically (it copies `runtimeClasspath`).

### Spark 4.0 compatibility (single-artifact strategy)

Spark 4.0 changes the runtime baseline: **Java 17 minimum** (drops Java 8/11) and
**Scala 2.13 only** (drops 2.12). The strategy is to keep shipping **one artifact** that runs
on both Spark 3.x and 4.0, rather than cross-building:

- **Java bytecode** — keep `options.release = 8`. A Java-8 classfile loads and runs unmodified on
  the Java 17 JVM that Spark 4.0 uses, and Java 8 is still needed for Spark 3.x. No change.
- **Scala** — the library is **pure Java**; the published jar contains no Scala, so Spark's Scala
  binary version is irrelevant to the artifact. Compile-time Spark dependencies stay at
  `spark-*_2.12:3.3.2` (`compileOnly` / `implementation`). The same jar is submitted to both
  Scala 2.12 (3.x) and Scala 2.13 (4.0) clusters. No cross-build, no `_2.13` variant.
- **Constraint this imposes** — the sink may only use DataSource V2 Java APIs present in **both**
  3.2+ and 4.0. The new SNS classes use the modern `build()` → `Write.toBatch()` form (valid since
  3.2), which satisfies this. Note this sets the SNS sink's floor at **Spark 3.2** — the `Write`
  interface does not exist on 3.1.x, so SNS does not support Spark 3.1.x (SQS, which uses the older
  `buildForBatch()`, still does). The Spark 4.0 integration test (§5) is the proof that the single
  jar works end-to-end on the 4.0 runtime.
- **AWS SDK on Java 17** — the integration test must confirm the AWS SDK v1 `1.12.x` jars load
  cleanly under the Java 17 runtime inside the Spark 4.0 container.

## 5. Testing

**Unit (no Docker):**

- `SNSSinkDataWriterTest` — mock `AmazonSNS`; verify buffering, the `min(batchSize, 10)` flush
  threshold, the `publishBatch` call shape, and that a non-empty `getFailed()` triggers
  `SNSSinkBatchResultException`.
- `SNSSinkDataWriterFactoryTest` — verify `AmazonSNS` client/endpoint resolution
  (region vs endpoint config).

**Integration (Docker / Testcontainers):**

> **Image-source change (2026-06-09):** The `bitnami/spark` Docker Hub images the original SQS
> tests depended on were removed in Bitnami's 2025 Docker Hub migration (`bitnami/spark` now has
> 0 tags; images live under `bitnamilegacy/*` or a paid catalog). Per decision, **both** suites
> standardize on the official **`apache/spark`** images. `apache/spark` only publishes **3.4.0+**,
> so the test matrix becomes **{3.4.4, 3.5.1, 4.0.0}** for both SQS and SNS — Spark **3.1.2 and
> 3.3.2 are dropped** (no such `apache/spark` tags). This reduces the SQS sink's *tested* floor
> (it still targets 3.1.x in principle). apache/spark differs from bitnami: user `spark` (UID 185),
> `SPARK_HOME=/opt/spark`, `spark-submit` at `/opt/spark/bin/spark-submit` (not on `PATH`),
> entrypoint `/opt/entrypoint.sh`. The harness keeps the container alive with `withCommand("sleep",
> "infinity")`, stages resources/jars under `/tmp/`, sets `AWS_ACCESS_KEY_ID` /
> `AWS_SECRET_ACCESS_KEY` / `AWS_REGION`, and invokes the full `spark-submit` path.

- New `SnsSparkIntegrationTest` base class plus `SnsSpark3_4_4` / `SnsSpark3_5_1` / `SnsSpark4_0_0`
  subclasses (one per `apache/spark` image). SNS targets Spark 3.2+ (modern write API, see §7);
  3.4.4 is the lowest `apache/spark` tag and comfortably exceeds that floor.
- **SQS suite** is migrated to the same `apache/spark` images: base `SparkIntegrationTest` reworked
  for apache/spark conventions, subclasses become `Spark3_4_4` / `Spark3_5_1` / `Spark4_0_0`.
- **Spark 4.0 coverage** — the `Spark4_0_0`/`SnsSpark4_0_0` subclasses use `apache/spark:4.0.0`
  (Scala 2.13 on Java 17); they are the proof that the single Java-8 artifact works on the 4.0
  runtime, and the SQS one reveals whether the SQS sink's deprecated `buildForBatch()` still
  functions on 4.0 (see §7).
- LocalStack started with `SNS` + `SQS`. Verification pattern: create an SNS topic, subscribe an
  SQS queue to it with raw message delivery, run the PySpark job, then read the queue to assert
  what arrived (body, attributes, FIFO group/dedup).
- New PySpark scripts under `src/test/resources/`:
  - `sns_write.py` — basic `value`-only publish.
  - `sns_write_with_groupid.py` — FIFO with `group_id` + `dedup_id`.
  - `sns_write_with_msgattribs.py` — `msg_attributes` map.
- The Spark container must also mount the `aws-java-sdk-sns` jar (added to the `--jars` list
  alongside core and sqs).

**Hardcoded version literals (gotcha):**

- The BOM bump changes the AWS SDK jar filenames. Update the literal jar names in
  `SparkIntegrationTest` (`aws-java-sdk-core-*`, `aws-java-sdk-sqs-*`) to match the new BOM,
  and reference `aws-java-sdk-sns-<newver>.jar` in the SNS integration test.

## 6. Documentation

- `README.md` — add an SNS usage section (format, options, column contract, IAM = `sns:Publish`),
  and note the supported Spark versions now include 4.0.
- `CLAUDE.md` — flip the "SNS is not implemented" gotcha to document the now-functional SNS sink,
  its DataFrame contract, the `topicArn` option, the 10-entry batch cap, and the IAM requirement.
  Also update the "Cross-Spark-version testing" note to list the Spark 4.0 subclass and record
  the Java 17 / Scala 2.13 single-artifact strategy.

## 7. Conditional SQS WriteBuilder migration (Spark 4.0)

The existing `SQSSinkWriteBuilder` implements the **deprecated** `WriteBuilder.buildForBatch()`.
The new SNS sink avoids this by using `build()` → `Write.toBatch()`. The SQS sink is otherwise
out of scope, but its 4.0 compatibility is unverified here.

- **If** the Spark 4.0 SQS integration test passes unchanged → no SQS code change; done.
- **If** it fails because `buildForBatch()` is no longer honored on 4.0 → perform a minimal,
  backward-compatible migration: `SQSSinkWriteBuilder.build()` returns a thin `SQSSinkWrite`
  (`Write`) whose `toBatch()` returns the existing `SQSSinkBatchWrite`. No behavioral change, no
  change to delivery semantics, and it remains valid on Spark 3.x (the API exists since 3.2).

This keeps the "don't touch SQS" intent as the default and only expands scope if the runtime
evidence demands it.

> **Resolved (2026-06-09):** The SQS `apache/spark:4.0.0` integration test **passes unchanged** —
> `buildForBatch()` is deprecated but still honored on Spark 4.0. **No SQS migration was needed;**
> the SQS sink is untouched.

## Open Questions

- ~~Exact `bitnami/spark` 4.0 image tag~~ — **Resolved:** `bitnami/spark` images were removed from
  Docker Hub (2025 Bitnami migration). Both suites now use `apache/spark:{3.4.4, 3.5.1, 4.0.0}`
  (see §5). `apache/spark:4.0.0` exists and is used for the 4.0 tests.
- ~~Does the SQS sink's `buildForBatch()` still work on Spark 4.0?~~ **Resolved: yes** — the SQS
  `apache/spark:4.0.0` integration test passes unchanged (see §7). No migration needed.
- ~~AWS SDK v1 `1.12.x` under Java 17~~ **Resolved:** the SNS and SQS `apache/spark:4.0.0`
  integration tests (Java 17 runtime) pass, confirming the SDK jars load and run fine.
- **LocalStack pinned to `3.4.0`** — `localstack/localstack:latest` (2026.x) now requires a
  license token (exits code 55). `3.4.0` runs SNS+SQS community services without a token.
  Testcontainers bumped to `1.20.6` with a `docker-java.properties` (`api.version=1.41`) shim.
- Publishing remains explicitly out of scope.

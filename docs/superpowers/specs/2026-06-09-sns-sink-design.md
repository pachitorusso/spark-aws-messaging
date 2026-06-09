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
- Refactoring or otherwise touching the existing SQS sink classes (zero-risk constraint).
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
| 6 | Testing | Unit tests + full integration across all three Spark versions |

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
| `SNSSinkWriteBuilder` | reads `option(...)`s; resolves the four column indices by name (`value` required; `msg_attributes`/`group_id`/`dedup_id` optional → `-1` when absent); builds `SNSSinkOptions` |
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

## 5. Testing

**Unit (no Docker):**

- `SNSSinkDataWriterTest` — mock `AmazonSNS`; verify buffering, the `min(batchSize, 10)` flush
  threshold, the `publishBatch` call shape, and that a non-empty `getFailed()` triggers
  `SNSSinkBatchResultException`.
- `SNSSinkDataWriterFactoryTest` — verify `AmazonSNS` client/endpoint resolution
  (region vs endpoint config).

**Integration (Docker / Testcontainers, all three Spark versions):**

- New `SnsSparkIntegrationTest` base class plus `Spark3_1_2` / `Spark3_3_2` / `Spark3_5_1`
  subclasses, mirroring the SQS integration-test pattern (one subclass per `bitnami/spark` image).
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

- `README.md` — add an SNS usage section (format, options, column contract, IAM = `sns:Publish`).
- `CLAUDE.md` — flip the "SNS is not implemented" gotcha to document the now-functional SNS sink,
  its DataFrame contract, the `topicArn` option, the 10-entry batch cap, and the IAM requirement.

## Open Questions

None outstanding. Publishing was explicitly removed from scope.

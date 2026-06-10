# SNS Sink — Implementation Notes / Handoff

**Date:** 2026-06-10
**Branch:** `feat/sns-sink` (11 commits ahead of `main`)
**PR:** https://github.com/pachitorusso/spark-aws-messaging/pull/1 (open, base `main`)
**Status:** Complete. Full `./gradlew build` green (all unit + integration tests).

Companion docs: design spec `docs/superpowers/specs/2026-06-09-sns-sink-design.md`,
plan `docs/superpowers/plans/2026-06-09-sns-sink.md`.

## What was built

An AWS **SNS** DataSource V2 batch sink (`df.write().format("sns")`) alongside the existing SQS
sink, plus Spark 4.0 support and an updated integration-test stack.

New package `com.fabiogouw.spark.awsmessaging.sns` (mirrors the SQS chain):
`SNSSinkProvider` (short name `"sns"`) → `SNSSinkTable` → `SNSSinkWriteBuilder` → `SNSSinkWrite`
→ `SNSSinkBatchWrite` → `SNSSinkDataWriterFactory` → `SNSSinkDataWriter`, plus `SNSSinkOptions`,
`SNSSinkWriterCommitMessage`, `SNSSinkBatchResultException`. Registered as a second line in
`META-INF/services/org.apache.spark.sql.sources.DataSourceRegister`.

Key differences from the SQS sink (intentional):
- **Modern write API:** `WriteBuilder.build()` → `Write.toBatch()` (not the deprecated
  `buildForBatch()`). This is why the SNS sink requires **Spark 3.2+** (the `Write` interface
  doesn't exist on 3.1.x) and works through **Spark 4.0**.
- **Destination:** `topicArn` option (full ARN; no name→URL resolution). IAM = `sns:Publish` only.
- **Send:** buffered `publishBatch`, effective batch capped at **10** (SNS hard limit) via
  `Math.min(batchSize, 10)`. Partial-batch failure → `SNSSinkBatchResultException` (task fails).
- **FIFO:** `group_id` → `MessageGroupId`, `dedup_id` → `MessageDeduplicationId`.

DataFrame contract: `value` (string, required), `msg_attributes` (`map<string,string>`, optional),
`group_id` (optional), `dedup_id` (optional). Delivery is at-least-once and non-atomic, same as SQS.

Build change: AWS SDK BOM `1.12.13 → 1.12.470` (for `publishBatch`) + `aws-java-sdk-sns`.

## Deviations from the original plan (external infra changed since the repo was last maintained)

1. **Bitnami images removed from Docker Hub** (2025 migration; `bitnami/spark` now has 0 tags).
   → Both suites switched to official **`apache/spark`**. It only publishes **3.4.0+**, so the
   test matrix is **{3.4.4, 3.5.1, 4.0.0}** and the old SQS **3.1.2 / 3.3.2** subclasses were
   dropped (no such tags). apache/spark conventions: user `spark` (UID 185), `spark-submit` at
   `/opt/spark/bin/spark-submit` (not on PATH), entrypoint `/opt/entrypoint.sh`; harness keeps the
   container alive with `withCommand("sleep","infinity")`, stages files under `/tmp/`, sets
   `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`/`AWS_REGION`/`HOME=/tmp`.
2. **`localstack:latest` now requires a license** (exits code 55). → Pinned
   **`localstack/localstack:3.4.0`** (runs SNS+SQS community services with no token). Testcontainers
   bumped to `1.20.6`; added `src/test/resources/docker-java.properties` (`api.version=1.41`) shim.
   Queue URLs from the `SQS_ENDPOINT_STRATEGY=off` strategy use the in-network host `localstack`,
   translated to host-accessible `host:mappedPort` before host-side reads.
3. **Spec §7 resolved:** the SQS `apache/spark:4.0.0` integration test passes unchanged, so SQS's
   deprecated `buildForBatch()` still works on Spark 4.0. **No SQS sink code change was made.**

## How to build/test (this machine)

No system JDK; Temurin 17 is at `$HOME/.sdkman/candidates/java/current`. The `publishing` block
is evaluated eagerly, so dummy OSSRH props are required for any task.

```bash
export JAVA_HOME="$HOME/.sdkman/candidates/java/current"; export PATH="$JAVA_HOME/bin:$PATH"
# unit tests only (no Docker):
./gradlew :spark-aws-messaging:test --tests "*SNSSink*Test" -PossrhUsername=unused -PossrhPassword=unused
# one integration version (Docker):
./gradlew :spark-aws-messaging:test --tests "*SnsSpark3_5_1IntegrationTest" -PossrhUsername=unused -PossrhPassword=unused
# everything:
./gradlew build -PossrhUsername=unused -PossrhPassword=unused
```
Run Gradle/Docker with the sandbox disabled (network + `~/.gradle` + Docker socket).

## Test results (verified)

- 20 unit tests pass (SNS options/writer/factory + existing SQS unit tests).
- Integration tests pass for **SNS** and **SQS** on apache/spark **3.4.4, 3.5.1, 4.0.0**
  (LocalStack 3.4.0; SNS verified by subscribing an SQS queue to the topic with raw delivery).
- Full `./gradlew build` succeeds.

## Open follow-ups (not done)

- **`main` divergence:** local `main` has 5 doc/spec commits committed before branching that were
  never pushed; `origin/main` predates them (so they're included in PR #1). Decide whether to push
  `main` separately.
- **`build.gradle` publishing block:** consider guarding it (`project.hasProperty('ossrhUsername')`)
  so a plain `./gradlew build` works without the dummy props.
- **`CLAUDE.md` is untracked** (local-only). It was updated on disk; commit it if you want it in git.
- **Publishing to a Maven repo was explicitly out of scope** (dropped during brainstorming).

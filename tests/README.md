# AresaDB Test Suite

Integration and property tests live alongside the unit tests baked into each source module.

## Layout

| File | Purpose |
|------|---------|
| `integration_tests.rs` | End-to-end coverage across storage, query, and graph traversal |
| `property_tests.rs` | Proptest-driven invariants |
| `stress_tests.rs` | Concurrent read/write, large dataset, bulk insert |
| `cloud_gcs.rs` | GCS backend (fake-gcs-server emulator) |
| `cloud_s3.rs` | S3 backend (MinIO emulator) |
| `cloud_tiered.rs` | Tiered storage (evict / promote / cloud read / cache) — parameterized across both backends |
| `cloud_real.rs` | Gated smoke tests against real GCS / S3 |

## Running everything (no cloud)

```bash
cargo test
```

This runs all unit tests plus the integration / property / stress suites. The cloud test files **skip cleanly** when their emulator env vars are unset, so they're safe to include.

## Running cloud integration tests locally

Cloud tests exercise `src/storage/bucket.rs` and the tiered-storage cloud paths against live emulators. No credentials, no cost.

### Prereqs

- Docker (or a compatible container runtime)
- Use BuildKit on Linux amd64 or arm64 (including Docker Desktop's Linux VM).
  The first run pulls the base images and builds the MinIO test image from
  checksum-pinned upstream MinIO and `mc` GitHub releases. Subsequent runs
  reuse the images.

### Start emulators

```bash
./scripts/start_emulators.sh
```

This spins up:
- **MinIO** on `http://localhost:9000` (S3-compatible, console on `:9001`)
- **fake-gcs-server** on `http://localhost:4443` (GCS-compatible)

Both store data in `tmpfs` — nothing persists between runs.

### Run the tests

```bash
export AWS_ENDPOINT_URL=http://localhost:9000
export AWS_ACCESS_KEY_ID=aresadb-test
export AWS_SECRET_ACCESS_KEY=aresadb-test-secret
export AWS_REGION=us-east-1
export STORAGE_EMULATOR_HOST=http://localhost:4443
export ARESADB_TEST_S3_BUCKET=aresadb-tests
export ARESADB_TEST_GCS_BUCKET=aresadb-tests

cargo test --test cloud_gcs --test cloud_s3 --test cloud_tiered
```

### Tear down

```bash
./scripts/stop_emulators.sh
```

### Note on the GCS emulator

`object_store` 0.9 uses the GCS XML API. `fake-gcs-server` 1.54 rejects
plain PUTs with `invalid uploadType`. The test-only `gcs-xml` adapter
selects the emulator's signed-URL upload handler and forwards the returned
ETag and generation as headers. It does not sign requests or test IAM.
The startup script requires a successful PUT, byte-for-byte GET and DELETE.
The cloud CI job sets `ARESADB_REQUIRE_EMULATORS=1` so missing configuration
fails the tests. Local `cargo test` without emulator endpoints still opts out.

## Running real-cloud smoke tests

These tests close the remaining confidence gap that emulators can't cover — OAuth token refresh, IAM, production network paths. They're off by default and must be explicitly opted in.

### GCS

```bash
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/service-account.json
export ARESADB_REAL_GCS_BUCKET=my-test-bucket
unset STORAGE_EMULATOR_HOST   # make sure we're not hitting the emulator

cargo test --test cloud_real smoke_test_real_gcs -- --nocapture
```

### S3

```bash
export AWS_ACCESS_KEY_ID=...
export AWS_SECRET_ACCESS_KEY=...
export AWS_REGION=us-east-1
export ARESADB_REAL_S3_BUCKET=my-test-bucket
unset AWS_ENDPOINT_URL

cargo test --test cloud_real smoke_test_real_s3 -- --nocapture
```

Each smoke test uses a unique UUID-namespaced prefix and cleans up after itself.

## CI

The `cloud-integration` job in `.github/workflows/ci.yml` runs the emulator-based tests on every push and PR. Real-cloud smoke tests are not run in CI by default; see `docs/cloud-testing-setup.md` for instructions on wiring them up with repository secrets.

# Slate Cache

Small Spring Boot/Maven example that uses SlateDB as a persistent transaction checksum cache backed by MinIO.

SlateDB is an embedded library, not a standalone database server. In this project Docker Compose starts MinIO as an S3-compatible object store, creates a bucket, and then runs a Spring Boot application that opens SlateDB against that bucket through the Java bindings.

## System Requirements

- Java 25. The project is compiled with `maven.compiler.release=25`.
- Maven 3.9 or newer.
- Docker with Docker Compose v2.
- Network access to Maven Central the first time dependencies are downloaded.
- Ports `9000` and `9001` available for MinIO.
- At least one architecture supported by the SlateDB native library: Linux/macOS/Windows on `x86_64` or `aarch64`.

The Docker Compose application container uses `maven:3.9.11-eclipse-temurin-25`, so local Java 25 is only required when building or running outside Docker.

## Run With Docker Compose

```bash
docker compose up --build slatedb-cache-example
```

MinIO is available at:

- S3 API: `http://localhost:9000`
- Console: `http://localhost:9001`
- User/password: `minioadmin` / `minioadmin`

The app starts immediately, opens a dated SlateDB path, processes the dummy transaction list, and then repeats every minute.

Expected log output includes entries like:

```text
SlateDB native library extracted: resource=linux-x86-64/libslatedb_uniffi.so, target=...
Transaction replication scheduler initialized: baseDbPath=transaction-cache-example, objectStore=s3://slatedb, cacheZone=UTC, operationTimeout=PT30S
Starting transaction replication run: dbPath=transaction-cache-example/2026-07-10, objectStore=s3://slatedb, transactionCount=6
SlateDB opened for transaction cache: dbPath=transaction-cache-example/2026-07-10
Processing transaction: id=txn-1001, debitAccount=ACC-001, creditAccount=ACC-900, amount=1250.00, currency=USD, postedAt=2026-07-10T04:00:00Z
Replicate transaction: id=txn-1001, checksum=...
Duplicate transaction found: id=txn-1004, checksum=...
Transaction replication run completed: dbPath=transaction-cache-example/2026-07-10, replicatedThisRun=4, duplicatesThisRun=2, totalReplicated=4, totalDuplicates=2, durationMs=...
```

## Run Locally

Start MinIO first:

```bash
docker compose up -d minio minio-init
```

Then run the Spring Boot app with the same object-store settings. Keep both uppercase AWS-style variables and lowercase `object_store` variables; the SlateDB object-store layer reads these from the process environment.

```bash
AWS_ACCESS_KEY_ID=minioadmin \
AWS_SECRET_ACCESS_KEY=minioadmin \
AWS_DEFAULT_REGION=us-east-1 \
AWS_REGION=us-east-1 \
AWS_ENDPOINT_URL=http://localhost:9000 \
AWS_ENDPOINT_URL_S3=http://localhost:9000 \
AWS_VIRTUAL_HOSTED_STYLE_REQUEST=false \
AWS_ALLOW_HTTP=true \
ALLOW_HTTP=true \
aws_endpoint_url=http://localhost:9000 \
aws_endpoint_url_s3=http://localhost:9000 \
aws_virtual_hosted_style_request=false \
allow_http=true \
JAVA_TOOL_OPTIONS=--enable-native-access=ALL-UNNAMED \
SLATEDB_OBJECT_STORE_URL=s3://slatedb \
SLATEDB_DB_PATH=transaction-cache-example \
SLATEDB_OPERATION_TIMEOUT=30s \
SLATEDB_CACHE_ZONE=UTC \
TRANSACTIONS_SCHEDULER_FIXED_RATE_MS=60000 \
mvn spring-boot:run
```

Build without running the scheduler:

```bash
mvn clean package
```

The scheduled task runs once per minute. The app adds the current date to the configured base path, so a cache path looks like `transaction-cache-example/2026-07-10`. The first run for a date creates checksum entries for new transactions and detects duplicates inside the dummy list:

```text
Starting transaction replication run: dbPath=transaction-cache-example/2026-07-10, objectStore=s3://slatedb, transactionCount=6
Replicate transaction: id=txn-1001, checksum=...
Replicate transaction: id=txn-1002, checksum=...
Replicate transaction: id=txn-1003, checksum=...
Duplicate transaction found: id=txn-1004, checksum=...
Replicate transaction: id=txn-1005, checksum=...
Duplicate transaction found: id=txn-1006, checksum=...
Transaction replication run completed: dbPath=transaction-cache-example/2026-07-10, replicatedThisRun=4, duplicatesThisRun=2, totalReplicated=4, totalDuplicates=2, durationMs=...
```

## How It Works

The Spring Boot application has three main pieces:

- `src/main/java/com/cache/app/SlateCacheExample.java`: application entrypoint with scheduling enabled.
- `src/main/java/com/cache/app/SlateDbProperties.java`: binds `slatedb.*` properties from `src/main/resources/application.properties`.
- `src/main/java/com/cache/app/TransactionReplicationTask.java`: scheduled task that runs the transaction de-duplication loop every minute.

The task implements transaction de-duplication with SlateDB:

1. The application creates a list of dummy financial transactions.
2. For each transaction, it builds a deterministic SHA-256 checksum from the transaction fields that define duplicate identity.
3. The checksum is used as the SlateDB cache key: `transaction-checksum:<sha256>`.
4. If the key already exists, the transaction is treated as a duplicate and the app prints `Duplicate transaction found`.
5. If the key does not exist, the app writes the checksum to SlateDB and prints `Replicate transaction`.
6. Spring runs the same task again every `transactions.scheduler.fixed-rate-ms`, which defaults to `60000` milliseconds.
7. The effective SlateDB path includes the current date from `slatedb.cache-zone`, so a new daily cache is used after the date changes. Old dated paths remain in MinIO but are no longer used by the app.

SlateDB persists the checksum cache through the object store configured by `ObjectStore.resolve("s3://slatedb")`. The Java process does not talk to a SlateDB server. It loads the SlateDB Java binding, writes database metadata and WAL/SST objects through the S3 API, and MinIO stores those objects under the `slatedb` bucket.

## SlateDB Storage Layout

For a log line like:

```text
Opening SlateDB dbPath=transaction-cache-example/2026-07-10 objectStore=s3://slatedb
```

the effective object-store location is:

```text
s3://slatedb/transaction-cache-example/2026-07-10
```

Everything under that dated path is managed by SlateDB. The application does not create one object per transaction checksum. Instead, it writes key/value entries into SlateDB, and SlateDB stores those entries using its internal LSM-tree layout.

Common folders or object groups inside the dated path are:

- `manifest`: database metadata that records the current state of the database, including which WAL and SST files are part of the latest committed view.
- `wal`: write-ahead log files. Recent writes are appended here first so they can be recovered safely if the app stops before data is compacted.
- `compacted`: compacted sorted-string-table data. These SST objects contain the persisted key/value entries after SlateDB flushes and compacts the WAL/memtable data.
- Other metadata objects: small internal files used by SlateDB for versioning, checkpoints, coordination, or future compatibility.

The transaction checksum keys look like `transaction-checksum:<sha256>`, and the values contain the transaction data written by the example. Those keys and values are encoded inside SlateDB WAL/SST objects; they are not directly visible as individual MinIO files.

Because the app adds the date to the DB path, the cache boundary is the dated folder. On `2026-07-10`, the app reads and writes under `transaction-cache-example/2026-07-10`. On `2026-07-11`, it switches to `transaction-cache-example/2026-07-11`, so checksums from the previous date are no longer used for duplicate detection. Old folders remain in MinIO until you delete them or apply a bucket lifecycle policy.

## Configuration

Application settings are maintained in `src/main/resources/application.properties`:

```properties
spring.application.name=slate-cache

slatedb.object-store-url=s3://slatedb
slatedb.db-path=transaction-cache-example
slatedb.operation-timeout=30s
slatedb.cache-zone=UTC

transactions.scheduler.enabled=true
transactions.scheduler.initial-delay-ms=0
transactions.scheduler.fixed-rate-ms=60000
```

Docker Compose overrides these with equivalent environment variables where needed. AWS/MinIO connection variables are still provided as environment variables because the SlateDB object-store layer reads them from the process environment.

The SlateDB Java binding ships native libraries inside the Maven jar. With `slatedb-uniffi` `0.14.1`, the generated loader still calls `System.loadLibrary("slatedb_uniffi")`; it does not extract the bundled `.so`/`.dylib`/`.dll` automatically. `SlateDbNativeLibrary` extracts the platform-specific library at startup and sets `uniffi.component.slatedb.libraryOverride` so UniFFI can load it from the filesystem.

The Compose services are:

- `minio`: local S3-compatible storage used by SlateDB.
- `minio-init`: one-shot setup container that creates the `slatedb` bucket.
- `slatedb-cache-example`: Maven container that runs the Spring Boot app with AWS-compatible environment variables pointed at MinIO.

## Useful Commands

Run only storage:

```bash
docker compose up -d minio minio-init
```

Run the scheduler app in a one-off container:

```bash
docker compose run --rm slatedb-cache-example
```

Build locally:

```bash
mvn clean package
```

Reset local object-store data:

```bash
docker compose down -v
```

Stop Compose services without deleting volumes:

```bash
docker compose down
```

package com.cache.app;

import io.slatedb.uniffi.Db;
import io.slatedb.uniffi.DbBuilder;
import io.slatedb.uniffi.ObjectStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
@ConditionalOnProperty(prefix = "transactions.scheduler", name = "enabled", havingValue = "true", matchIfMissing = true)
public final class TransactionReplicationTask {
    private static final Logger log = LoggerFactory.getLogger(TransactionReplicationTask.class);

    private final SlateDbProperties properties;
    private final AtomicBoolean running = new AtomicBoolean(false);

    private int duplicateCount;
    private int replicatedCount;

    public TransactionReplicationTask(SlateDbProperties properties) {
        this.properties = properties;
        SlateDbNativeLibrary.initialize();
        log.info("Transaction replication scheduler initialized: baseDbPath={}, objectStore={}, cacheZone={}, operationTimeout={}",
                properties.dbPath(),
                properties.objectStoreUrl(),
                properties.cacheZone(),
                properties.operationTimeout());
    }

    @Scheduled(
            fixedRateString = "${transactions.scheduler.fixed-rate-ms}",
            initialDelayString = "${transactions.scheduler.initial-delay-ms}"
    )
    public void run() throws Exception {
        if (!running.compareAndSet(false, true)) {
            log.warn("Previous transaction replication run is still active; skipping this tick");
            return;
        }

        int runDuplicates = 0;
        int runReplicated = 0;
        String dbPath = datedDbPath();
        List<FinancialTransaction> transactions = dummyTransactions();
        long startedAt = System.nanoTime();

        log.info("Starting transaction replication run: dbPath={}, objectStore={}, transactionCount={}",
                dbPath,
                properties.objectStoreUrl(),
                transactions.size());

        try {
            try (ObjectStore store = ObjectStore.resolve(properties.objectStoreUrl());
                 DbBuilder builder = new DbBuilder(dbPath, store);
                 Db db = await(builder.build())) {
                log.info("SlateDB opened for transaction cache: dbPath={}", dbPath);

                for (FinancialTransaction transaction : transactions) {
                    log.info("Processing transaction: id={}, debitAccount={}, creditAccount={}, amount={}, currency={}, postedAt={}",
                            transaction.id(),
                            transaction.debitAccount(),
                            transaction.creditAccount(),
                            transaction.amount(),
                            transaction.currency(),
                            transaction.postedAt());
                    if (replicateIfNew(db, transaction)) {
                        runReplicated++;
                    } else {
                        runDuplicates++;
                    }
                }

                await(db.shutdown());
                log.info("SlateDB shutdown completed for transaction cache: dbPath={}", dbPath);
            }

            replicatedCount += runReplicated;
            duplicateCount += runDuplicates;
            log.info("Transaction replication run completed: dbPath={}, replicatedThisRun={}, duplicatesThisRun={}, totalReplicated={}, totalDuplicates={}, durationMs={}",
                    dbPath,
                    runReplicated,
                    runDuplicates,
                    replicatedCount,
                    duplicateCount,
                    elapsedMillis(startedAt));
        } finally {
            running.set(false);
        }
    }

    private boolean replicateIfNew(Db db, FinancialTransaction transaction) throws Exception {
        String checksum = transaction.checksum();
        byte[] key = cacheKey(checksum);
        byte[] cached = await(db.get(key));

        if (cached != null) {
            log.info("Duplicate transaction found: id={}, checksum={}", transaction.id(), checksum);
            return false;
        }

        await(db.put(key, encode(transaction.cacheValue())));
        log.info("Replicate transaction: id={}, checksum={}", transaction.id(), checksum);
        return true;
    }

    private String datedDbPath() {
        String currentDate = LocalDate.now(properties.cacheZone()).toString();
        String basePath = properties.dbPath().replaceAll("/+$", "");
        return basePath + "/" + currentDate;
    }

    private static long elapsedMillis(long startedAt) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);
    }

    private static List<FinancialTransaction> dummyTransactions() {
        FinancialTransaction rent = new FinancialTransaction(
                "txn-1001",
                "ACC-001",
                "ACC-900",
                "1250.00",
                "USD",
                Instant.parse("2026-07-10T04:00:00Z"),
                "July office rent");
        FinancialTransaction payroll = new FinancialTransaction(
                "txn-1002",
                "ACC-001",
                "ACC-410",
                "3250.50",
                "USD",
                Instant.parse("2026-07-10T04:05:00Z"),
                "Payroll batch A");
        FinancialTransaction supplier = new FinancialTransaction(
                "txn-1003",
                "ACC-001",
                "ACC-710",
                "780.25",
                "USD",
                Instant.parse("2026-07-10T04:10:00Z"),
                "Supplier invoice SI-77");

        return List.of(
                rent,
                payroll,
                supplier,
                rent.withId("txn-1004"),
                new FinancialTransaction(
                        "txn-1005",
                        "ACC-002",
                        "ACC-710",
                        "780.25",
                        "USD",
                        Instant.parse("2026-07-10T04:12:00Z"),
                        "Supplier invoice SI-78"),
                payroll.withId("txn-1006"));
    }

    private static byte[] cacheKey(String checksum) {
        return encode("transaction-checksum:" + checksum);
    }

    private static String sha256(String value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(encode(value)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }

    private static byte[] encode(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private <T> T await(CompletableFuture<T> future) throws Exception {
        try {
            return future.get(properties.operationTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            throw new IllegalStateException("SlateDB operation timed out after " + properties.operationTimeout(), e);
        }
    }

    private record FinancialTransaction(
            String id,
            String debitAccount,
            String creditAccount,
            String amount,
            String currency,
            Instant postedAt,
            String description) {

        private String checksum() {
            return sha256(deduplicationPayload());
        }

        private String deduplicationPayload() {
            return String.join("|", debitAccount, creditAccount, amount, currency, postedAt.toString(), description);
        }

        private String cacheValue() {
            return id + "|" + deduplicationPayload();
        }

        private FinancialTransaction withId(String newId) {
            return new FinancialTransaction(newId, debitAccount, creditAccount, amount, currency, postedAt, description);
        }
    }
}

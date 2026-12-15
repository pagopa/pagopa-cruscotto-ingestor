package it.pagopa.cruscotto.ingestion.fdr.persistence;

import it.pagopa.cruscotto.ingestion.config.DbSchemaConfig;
import it.pagopa.cruscotto.ingestion.fdr.storage.FdrBlobNameParser;
import it.pagopa.cruscotto.ingestion.fdr.storage.FdrDataset;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.util.Locale;

/**
 * Refuses to write a day that has no partition of its own.
 *
 * <p>Both business tables have a DEFAULT partition, and that is exactly why this exists. Without
 * the DEFAULT, a day outside the 2026-2028 horizon would fail the INSERT and the problem would be
 * obvious; with it, the rows are accepted <strong>in silence</strong> and land in a partition that
 * cannot be pruned, grows without bound, slows every query on the table, and — the part that bites
 * later — is not the partition a reingestion truncates, so re-running that day would duplicate it
 * instead of replacing it.
 *
 * <p>The check is by partition name, and the name is ours: the Liquibase changeSet creates
 * {@code FDR_FLUSSI_RENDICONTAZIONE_20260915} with {@code format('%I', ...)}, hence quoted and
 * upper-case. Matching the convention rather than the partition bounds keeps the query simple and
 * version-independent; the trade is that the day FDR moves to monthly partitions — a declared
 * future option — this guard must move with it. That is not a hidden cost: a monthly layout also
 * changes what a reingestion truncates, so the two have to be decided together anyway.
 *
 * <p>Once per file, not per batch: it is a single catalogue lookup against a day that cannot
 * change while the file is being written.
 */
@Service
@ConditionalOnProperty(prefix = "fdr", name = "enabled", havingValue = "true")
public class FdrPartitionGuard {

    private static final String PARTITION_EXISTS_SQL =
            "SELECT count(*) FROM pg_catalog.pg_class c "
                    + "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                    + "WHERE n.nspname = ? AND c.relname = ? AND c.relispartition";

    private final JdbcTemplate jdbcTemplate;
    private final String schema;

    public FdrPartitionGuard(JdbcTemplate jdbcTemplate, DbSchemaConfig dbSchemaConfig) {
        this.jdbcTemplate = jdbcTemplate;
        this.schema = dbSchemaConfig.getSchemaName();
    }

    /**
     * @throws FdrPersistenceException with {@link FdrPersistenceException.Kind#MISSING_PARTITION}
     *                                 when the day would fall into the DEFAULT partition
     */
    public void requireExplicitPartition(FdrDataset dataset, LocalDate day) {
        String partition = partitionName(dataset, day);
        Long found = jdbcTemplate.queryForObject(PARTITION_EXISTS_SQL, Long.class,
                schema.toLowerCase(Locale.ROOT), partition);
        if (found == null || found == 0) {
            throw new FdrPersistenceException(FdrPersistenceException.Kind.MISSING_PARTITION,
                    "No explicit partition " + schema + "." + partition + " for FDR day " + day
                            + ": writing would silently fall into the DEFAULT partition");
        }
    }

    /**
     * Whether the day already holds business rows of this dataset.
     *
     * <p>This is the one question that tells a safe resume from a duplicating one. FDR writes with
     * a faithful INSERT — no upsert, no deduplication — and a dataset is committed
     * <strong>file by file</strong>, so a run that stops on the seventh of eleven files leaves the
     * first six in the database. Re-reading that dataset from its first file does not update those
     * rows, it writes them again, and <em>no counter says so</em>: X and N of the new attempt
     * agree with each other because they describe the processing, not the table. The table itself
     * is the only honest witness, which is why this asks it instead of trusting
     * {@code FDR_INGESTION_STATUS} or {@code FDR_INGESTION_FILE} — both can be stale after a crash,
     * precisely in the case that matters.
     *
     * <p>The query goes through the <strong>parent</strong> table with the day as a predicate, not
     * through the named partition, and that is deliberate twice over: partition pruning makes it
     * as cheap either way, and the parent also covers the DEFAULT partition — rows that landed
     * there count as present, because a reingestion's {@code TRUNCATE} of the explicit partition
     * would not remove them either.
     *
     * <p>Cost is one bounded lookup per dataset and day: {@code LIMIT 1} stops at the first row, so
     * it never scans a partition that holds millions.
     *
     * <p><strong>A read alone would be a race</strong>, and it is not one here only because of what
     * surrounds it: the day is owned, and every business write is fenced inside its own transaction.
     * A worker that took over after this check cannot slip rows in behind us — our next write is
     * refused — and a worker that took over before it sees those rows and refuses in turn. The
     * check is therefore safe <em>given</em> the lease, never on its own.
     */
    public boolean hasRowsFor(FdrDataset dataset, LocalDate day) {
        String sql = "SELECT 1 FROM " + schema + "." + tableName(dataset)
                + " WHERE DATE_INSERTED = ? LIMIT 1";
        return !jdbcTemplate.queryForList(sql, Integer.class, java.sql.Date.valueOf(day)).isEmpty();
    }

    /** {@code FDR_FLUSSI_RENDICONTAZIONE} + {@code _20260915}, as the changeSet names them. */
    public static String partitionName(FdrDataset dataset, LocalDate day) {
        return tableName(dataset) + "_" + FdrBlobNameParser.DAY_FORMAT.format(day);
    }

    /** The business table of a dataset. The {@code FDR_} prefix is on the table, not on the file. */
    public static String tableName(FdrDataset dataset) {
        return dataset == FdrDataset.FLUSSI_RENDICONTAZIONE
                ? "FDR_FLUSSI_RENDICONTAZIONE"
                : "FDR_IUV_RENDICONTATI";
    }
}

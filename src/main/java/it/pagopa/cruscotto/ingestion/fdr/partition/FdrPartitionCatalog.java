package it.pagopa.cruscotto.ingestion.fdr.partition;

import it.pagopa.cruscotto.ingestion.config.DbSchemaConfig;
import it.pagopa.cruscotto.ingestion.fdr.persistence.FdrPartitionGuard;
import it.pagopa.cruscotto.ingestion.fdr.storage.FdrDataset;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.time.LocalDate;
import java.util.List;
import java.util.Locale;

/**
 * Letture dal catalogo di PostgreSQL sulle partizioni delle due tabelle business.
 *
 * <p>Il catalogo e' l'<strong>unica fonte di verita'</strong> su quali partizioni esistono e su
 * cosa contengono. Non c'e' un registro di stato che lo rispecchi, di proposito: una tabella che
 * ripetesse cio' che {@code pg_inherits} gia' sa non potrebbe esserne l'autorita', e potrebbe solo
 * divergere. {@code FDR_PARTITION_OPERATION} registra la <em>storia</em> — cosa e' stato fatto e
 * quando — che e' l'unica cosa che il catalogo non ricorda, perche' una partizione eliminata non
 * lascia traccia.
 *
 * <p>I bound si leggono con {@code pg_get_expr(relpartbound)}, mai dal nome: il nome e' una
 * convenzione, i bound sono un fatto. Lo stesso criterio e' gia' usato da
 * {@code StagingErrorCleanupService}, per la stessa ragione.
 */
@Repository
@ConditionalOnProperty(prefix = "fdr", name = "enabled", havingValue = "true")
public class FdrPartitionCatalog {

    /**
     * Le partizioni di un padre. {@code same_owner} confronta il proprietario con quello del padre:
     * una partizione creata da un altro utente non e' una cosa che il job debba eliminare.
     */
    private static final String PARTITIONS_SQL =
            "SELECT c.relname AS name, pg_catalog.pg_get_expr(c.relpartbound, c.oid) AS bound, "
                    + "(c.relowner = p.relowner) AS same_owner "
                    + "FROM pg_catalog.pg_inherits i "
                    + "JOIN pg_catalog.pg_class c ON c.oid = i.inhrelid "
                    + "JOIN pg_catalog.pg_class p ON p.oid = i.inhparent "
                    + "JOIN pg_catalog.pg_namespace n ON n.oid = p.relnamespace "
                    + "WHERE n.nspname = ? AND p.relname = ? AND c.relkind IN ('r', 'p') "
                    + "ORDER BY c.relname";

    private final JdbcTemplate jdbcTemplate;
    private final String schema;

    public FdrPartitionCatalog(JdbcTemplate jdbcTemplate, DbSchemaConfig dbSchemaConfig) {
        this.jdbcTemplate = jdbcTemplate;
        this.schema = dbSchemaConfig.getSchemaName();
    }

    /** Tutte le partizioni del padre, DEFAULT compresa, nell'ordine del nome. */
    public List<FdrPartitionInfo> partitionsOf(FdrDataset dataset) {
        String parent = FdrPartitionGuard.tableName(dataset).toLowerCase(Locale.ROOT);
        return jdbcTemplate.query(PARTITIONS_SQL,
                (rs, i) -> FdrPartitionInfo.fromCatalog(
                        rs.getString("name"), rs.getString("bound"), rs.getBoolean("same_owner")),
                schema.toLowerCase(Locale.ROOT), parent);
    }

    /**
     * Quante righe contiene la partizione. E' un {@code count(*)} esatto: serve a due cose in cui
     * un'approssimazione non basta — dire quante righe un DROP sta per cancellare, e provare che
     * una partizione da eliminare e' davvero vuota.
     */
    public long countRows(String partitionName) {
        Long rows = jdbcTemplate.queryForObject(
                "SELECT count(*) FROM " + FdrPartitionNames.qualified(schema, partitionName), Long.class);
        return rows == null ? 0L : rows;
    }

    /** Dimensione totale (tabella, indici, TOAST) in byte; zero se la relazione non si risolve. */
    public long sizeBytes(String partitionName) {
        Long size = jdbcTemplate.queryForObject(
                "SELECT pg_catalog.pg_total_relation_size(pg_catalog.to_regclass(?))",
                Long.class, FdrPartitionNames.qualified(schema, partitionName));
        return size == null ? 0L : size;
    }

    /**
     * Se la DEFAULT contiene righe di quel giorno.
     *
     * <p>Serve prima di creare una partizione: PostgreSQL rifiuta di crearne una per un intervallo
     * che la DEFAULT gia' popola ("updated partition constraint for default partition would be
     * violated by some row"), e quell'errore arriva solo a DDL tentata. Saperlo prima permette di
     * saltare il giorno con un motivo leggibile invece di fallire. Le righe <strong>non vengono
     * spostate</strong>: non e' una decisione del job.
     */
    public boolean defaultHoldsRowsFor(FdrPartitionInfo defaultPartition, LocalDate day) {
        return !jdbcTemplate.queryForList(
                "SELECT 1 FROM " + FdrPartitionNames.qualified(schema, defaultPartition.name())
                        + " WHERE DATE_INSERTED = ? LIMIT 1",
                Integer.class, java.sql.Date.valueOf(day)).isEmpty();
    }
}

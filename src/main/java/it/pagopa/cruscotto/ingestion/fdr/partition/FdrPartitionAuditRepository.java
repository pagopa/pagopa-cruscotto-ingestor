package it.pagopa.cruscotto.ingestion.fdr.partition;

import it.pagopa.cruscotto.ingestion.config.DbSchemaConfig;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;

/**
 * Lo storico della manutenzione: {@code FDR_PARTITION_MAINTENANCE_RUN} (una riga per esecuzione) e
 * {@code FDR_PARTITION_OPERATION} (una riga per decisione significativa su una partizione).
 *
 * <p><strong>Cosa NON e'.</strong> Non e' un registro di stato delle partizioni: non c'e' una colonna
 * "stato corrente" ne' un "ultimo controllo", e non si scrive una riga per ogni partizione soltanto
 * <em>osservata</em>. L'esistenza fisica la dice il catalogo; qui sta cio' che il catalogo non puo'
 * dire — cosa e' stato fatto, quando, da chi, con quanti dati dentro — e la riga di un'operazione non
 * viene mai aggiornata, perche' descrive un atto gia' concluso.
 *
 * <p><strong>Perche' le due righe di un DROP stanno nella transazione del DROP.</strong> Le DDL di
 * PostgreSQL sono transazionali, quindi {@link #record} chiamato dentro la stessa transazione rende
 * impossibile sia un DROP senza traccia sia una traccia senza DROP. E' il punto in cui il modulo
 * differisce da {@code FDR_INGESTION_FILE}, dove la riga si chiude <em>dopo</em> il commit business
 * perche' dato e audit non possono condividere una transazione: qui possono, e quindi devono.
 * Se l'inserimento dell'audit fallisce, fallisce anche la DDL — ed e' la cosa giusta: un DROP non
 * tracciabile non va eseguito.
 *
 * <p>Gli istanti sono quelli del pod (a differenza della durata dei file, che e' calcolata dal
 * database): una operazione di manutenzione gira interamente su un pod, e qui interessa l'ora in cui
 * il job ha deciso e agito.
 */
@Repository
@ConditionalOnProperty(prefix = "fdr", name = "enabled", havingValue = "true")
public class FdrPartitionAuditRepository {

    private static final int CODE_MAX = 128;
    private static final int MESSAGE_MAX = 1000;
    private static final int ELIGIBILITY_MAX = 255;

    /** Chi ha avviato l'esecuzione. {@code MIGRATION} lo scrive solo il changeSet di pulizia iniziale. */
    public enum TriggerType { SCHEDULED, MANUAL, MIGRATION }

    /** Stato di una esecuzione. {@code INTERRUPTED} lo assegna l'esecuzione successiva a una morta. */
    public enum RunStatus { RUNNING, COMPLETED, COMPLETED_WITH_WARNING, FAILED, INTERRUPTED }

    /** Cosa e' stato (o sarebbe stato) fatto a una partizione. */
    public enum Operation { CREATE, DROP }

    /** {@code DRY_RUN}: deciso e non eseguito. {@code SKIPPED}: un motivo ha impedito l'esecuzione. */
    public enum Outcome { COMPLETED, FAILED, SKIPPED, DRY_RUN }

    /** Lo stato di configurazione al momento dell'esecuzione: serve a rileggere perche' si e' agito cosi'. */
    public record RunStart(String runId, TriggerType trigger, String instanceId, String correlationId,
                           Instant startedAt, String timezone, int retentionMonths, int lookaheadMonths,
                           LocalDate cutoff, LocalDate futureHorizon, boolean dryRun,
                           boolean createEnabled, boolean dropEnabled) {
    }

    /** Contatori di chiusura. {@code skipped} conta i soli impedimenti, non le decisioni di configurazione. */
    public record RunSummary(int partitionsFound, int createCandidates, int dropCandidates, int created,
                             int dropped, int skipped, int failed, long defaultFlussiRows,
                             long defaultIuvRows) {
    }

    /** Una decisione su una partizione. Per un DROP portano anche eleggibilita', cutoff e righe cancellate. */
    public record OperationRecord(String runId, String tableName, String partitionName, LocalDate day,
                                  LocalDate from, LocalDate to, Operation operation, Outcome outcome,
                                  Long rowsBefore, Long sizeBytesBefore, Instant startedAt,
                                  Instant completedAt, long durationMs, String skipReason,
                                  String errorCode, String errorMessage, String eligibilityReason,
                                  LocalDate cutoff, Long rowsDeleted) {
    }

    private final JdbcTemplate jdbcTemplate;
    private final String schema;

    public FdrPartitionAuditRepository(JdbcTemplate jdbcTemplate, DbSchemaConfig dbSchemaConfig) {
        this.jdbcTemplate = jdbcTemplate;
        this.schema = dbSchemaConfig.getSchemaName();
    }

    /**
     * Apre la riga dell'esecuzione, in stato {@code RUNNING}, <strong>prima</strong> di qualunque DDL.
     *
     * <p>Se questo INSERT fallisce l'eccezione sale e il job non esegue nulla: una manutenzione che
     * non sa tracciare se stessa non deve cominciare, perche' e' proprio il DROP a non essere
     * ricostruibile dopo.
     */
    public void openRun(RunStart run) {
        jdbcTemplate.update(
                "INSERT INTO " + schema + ".FDR_PARTITION_MAINTENANCE_RUN "
                        + "(ID, RUN_ID, TRIGGER_TYPE, STATUS, INSTANCE_ID, CORRELATION_ID, STARTED_AT, "
                        + "TIMEZONE, RETENTION_MONTHS, LOOKAHEAD_MONTHS, CUTOFF_DATE, FUTURE_HORIZON, "
                        + "DRY_RUN, CREATE_ENABLED, DROP_ENABLED, CREATED_AT, UPDATED_AT) "
                        + "VALUES (nextval('" + schema + ".SQ_FDR_PARTITION_MAINTENANCE_RUN'), "
                        + "?, ?, 'RUNNING', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                new Object[] {
                        run.runId(), run.trigger().name(), bound(run.instanceId(), 64),
                        bound(run.correlationId(), 100), Timestamp.from(run.startedAt()),
                        bound(run.timezone(), 64), run.retentionMonths(), run.lookaheadMonths(),
                        java.sql.Date.valueOf(run.cutoff()), java.sql.Date.valueOf(run.futureHorizon()),
                        run.dryRun(), run.createEnabled(), run.dropEnabled(),
                        Timestamp.from(run.startedAt()), Timestamp.from(run.startedAt())},
                // I tipi sono dichiarati per colonna. Per i TIMESTAMP si usa Types.TIMESTAMP e non
                // TIMESTAMP_WITH_TIMEZONE anche se la colonna e' timestamptz: il tipo dichiarato
                // descrive il valore LEGATO, e PgJDBC rifiuta un Timestamp con quello con fuso. Un
                // mock di JdbcTemplate accetta qualunque array di tipi, quindi nessun test con
                // database finto se ne accorgerebbe: e' un difetto gia' costato una giornata.
                new int[] {
                        Types.VARCHAR, Types.VARCHAR, Types.VARCHAR, Types.VARCHAR, Types.TIMESTAMP,
                        Types.VARCHAR, Types.INTEGER, Types.INTEGER, Types.DATE, Types.DATE,
                        Types.BOOLEAN, Types.BOOLEAN, Types.BOOLEAN, Types.TIMESTAMP, Types.TIMESTAMP});
    }

    /** Chiude la riga con un solo UPDATE: stato, contatori e durata insieme, mai in due passi. */
    public void closeRun(String runId, RunStatus status, RunSummary summary, Instant now, long durationMs,
                         String errorCode, String errorMessage) {
        jdbcTemplate.update(
                "UPDATE " + schema + ".FDR_PARTITION_MAINTENANCE_RUN SET STATUS = ?, COMPLETED_AT = ?, "
                        + "DURATION_MS = ?, PARTITIONS_FOUND = ?, CREATE_CANDIDATES = ?, "
                        + "DROP_CANDIDATES = ?, PARTITIONS_CREATED = ?, PARTITIONS_DROPPED = ?, "
                        + "PARTITIONS_SKIPPED = ?, PARTITIONS_FAILED = ?, DEFAULT_FLUSSI_ROWS = ?, "
                        + "DEFAULT_IUV_ROWS = ?, ERROR_CODE = ?, ERROR_MESSAGE = ?, UPDATED_AT = ? "
                        + "WHERE RUN_ID = ?",
                new Object[] {
                        status.name(), Timestamp.from(now), durationMs, summary.partitionsFound(),
                        summary.createCandidates(), summary.dropCandidates(), summary.created(),
                        summary.dropped(), summary.skipped(), summary.failed(), summary.defaultFlussiRows(),
                        summary.defaultIuvRows(), bound(errorCode, CODE_MAX), bound(errorMessage, MESSAGE_MAX),
                        Timestamp.from(now), runId},
                new int[] {
                        Types.VARCHAR, Types.TIMESTAMP, Types.BIGINT, Types.INTEGER, Types.INTEGER,
                        Types.INTEGER, Types.INTEGER, Types.INTEGER, Types.INTEGER, Types.INTEGER,
                        Types.BIGINT, Types.BIGINT, Types.VARCHAR, Types.VARCHAR, Types.TIMESTAMP,
                        Types.VARCHAR});
    }

    /**
     * Registra una decisione su una partizione.
     *
     * <p>Chiamato <strong>dentro la transazione della DDL</strong> per un esito {@code COMPLETED};
     * fuori, dopo il rollback, per un esito {@code FAILED}; senza alcuna DDL per
     * {@code SKIPPED}/{@code DRY_RUN}. Un {@code FAILED} non deve mai essere scritto dentro la
     * transazione che e' stata annullata: sparirebbe con lei.
     */
    public void record(OperationRecord op) {
        jdbcTemplate.update(
                "INSERT INTO " + schema + ".FDR_PARTITION_OPERATION "
                        + "(ID, RUN_ID, TABLE_NAME, PARTITION_NAME, PARTITION_DATE, PARTITION_FROM, "
                        + "PARTITION_TO, OPERATION, OUTCOME, ROWS_BEFORE, SIZE_BYTES_BEFORE, STARTED_AT, "
                        + "COMPLETED_AT, DURATION_MS, SKIP_REASON, ERROR_CODE, ERROR_MESSAGE, "
                        + "ELIGIBILITY_REASON, CUTOFF_DATE, ROWS_DELETED, CREATED_AT) "
                        + "VALUES (nextval('" + schema + ".SQ_FDR_PARTITION_OPERATION'), "
                        + "?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                new Object[] {
                        op.runId(), op.tableName(), op.partitionName(), java.sql.Date.valueOf(op.day()),
                        java.sql.Date.valueOf(op.from()), java.sql.Date.valueOf(op.to()),
                        op.operation().name(), op.outcome().name(), op.rowsBefore(), op.sizeBytesBefore(),
                        Timestamp.from(op.startedAt()), Timestamp.from(op.completedAt()), op.durationMs(),
                        bound(op.skipReason(), CODE_MAX), bound(op.errorCode(), CODE_MAX),
                        bound(op.errorMessage(), MESSAGE_MAX), bound(op.eligibilityReason(), ELIGIBILITY_MAX),
                        op.cutoff() == null ? null : java.sql.Date.valueOf(op.cutoff()), op.rowsDeleted(),
                        Timestamp.from(op.completedAt())},
                new int[] {
                        Types.VARCHAR, Types.VARCHAR, Types.VARCHAR, Types.DATE, Types.DATE, Types.DATE,
                        Types.VARCHAR, Types.VARCHAR, Types.BIGINT, Types.BIGINT, Types.TIMESTAMP,
                        Types.TIMESTAMP, Types.BIGINT, Types.VARCHAR, Types.VARCHAR, Types.VARCHAR,
                        Types.VARCHAR, Types.DATE, Types.BIGINT, Types.TIMESTAMP});
    }

    /**
     * Chiude come {@code INTERRUPTED} le esecuzioni rimaste in {@code RUNNING} da oltre la soglia.
     *
     * <p>Non inventa operazioni: una esecuzione morta a meta' ha lasciato dietro di se' solo le righe
     * di {@code FDR_PARTITION_OPERATION} che ha davvero committato, e quelle restano com'erano.
     * Marcarla serve a non lasciare per sempre una riga che dice "sta girando" su qualcosa che non
     * gira. La si chiude all'esecuzione <em>successiva</em> e non con un reaper dedicato: il job
     * gira ogni notte, quindi basta, e un meccanismo in piu' sarebbe un'altra cosa da far funzionare.
     *
     * @return quante esecuzioni sono state chiuse
     */
    public int interruptStaleRuns(Instant startedBefore, Instant now) {
        return jdbcTemplate.update(
                "UPDATE " + schema + ".FDR_PARTITION_MAINTENANCE_RUN SET STATUS = 'INTERRUPTED', "
                        + "COMPLETED_AT = ?, ERROR_CODE = 'STALE_RUNNING', "
                        + "ERROR_MESSAGE = 'The run stayed in RUNNING past the stale threshold: the process "
                        + "most likely died before closing it', UPDATED_AT = ? "
                        + "WHERE STATUS = 'RUNNING' AND STARTED_AT < ?",
                Timestamp.from(now), Timestamp.from(now), Timestamp.from(startedBefore));
    }

    /** Accorcia il testo diagnostico alla colonna: qui e' lecito, e' testo nostro e non dato del sorgente. */
    static String bound(String text, int max) {
        if (text == null || text.length() <= max) {
            return text;
        }
        return text.substring(0, max);
    }
}

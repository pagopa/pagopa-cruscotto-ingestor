package it.pagopa.cruscotto.ingestion.fdr.partition;

import it.pagopa.cruscotto.ingestion.config.DbSchemaConfig;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.Operation;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.OperationRecord;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.Outcome;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.RunStart;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.RunStatus;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.RunSummary;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.TriggerType;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.core.JdbcTemplate;

import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * Ancora la forma degli INSERT/UPDATE dell'audit.
 *
 * <p>Un {@code JdbcTemplate} finto accetta qualunque combinazione di segnaposto, argomenti e tipi:
 * un parametro in piu' o in meno, o un tipo sbagliato, passerebbe verde e esploderebbe contro
 * PostgreSQL vero alla prima esecuzione notturna. Il difetto e' gia' capitato in questo modulo con
 * {@code Types.TIMESTAMP_WITH_TIMEZONE}, e cio' che qui si puo' fare e' contare: i tre numeri
 * devono coincidere per ogni statement.
 */
class FdrPartitionAuditRepositoryTest {

    private static final Instant NOW = Instant.parse("2026-12-16T02:00:00Z");

    private final JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
    private final FdrPartitionAuditRepository repository =
            new FdrPartitionAuditRepository(jdbcTemplate, new DbSchemaConfig());

    private final ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
    private final ArgumentCaptor<Object[]> args = ArgumentCaptor.forClass(Object[].class);
    private final ArgumentCaptor<int[]> types = ArgumentCaptor.forClass(int[].class);

    @Test
    void openRunHaTantiSegnapostoQuantiArgomentiETipi() {
        repository.openRun(new RunStart("run-1", TriggerType.SCHEDULED, "pod-1", "corr-1", NOW, "Europe/Rome",
                7, 1, LocalDate.of(2026, 5, 16), LocalDate.of(2027, 1, 16), true, true, false));

        verify(jdbcTemplate).update(sql.capture(), args.capture(), types.capture());
        assertConsistent();
        assertThat(sql.getValue()).contains("'RUNNING'").contains("SQ_FDR_PARTITION_MAINTENANCE_RUN");
    }

    @Test
    void closeRunHaTantiSegnapostoQuantiArgomentiETipi() {
        repository.closeRun("run-1", RunStatus.COMPLETED, new RunSummary(10, 2, 3, 2, 0, 0, 0, 0, 0), NOW, 1234,
                null, null);

        verify(jdbcTemplate).update(sql.capture(), args.capture(), types.capture());
        assertConsistent();
        assertThat(sql.getValue()).endsWith("WHERE RUN_ID = ?");
    }

    @Test
    void recordHaTantiSegnapostoQuantiArgomentiETipi() {
        repository.record(sampleOperation(Outcome.COMPLETED));

        verify(jdbcTemplate).update(sql.capture(), args.capture(), types.capture());
        assertConsistent();
        assertThat(sql.getValue()).contains("FDR_PARTITION_OPERATION").contains("SQ_FDR_PARTITION_OPERATION");
    }

    /**
     * Mai {@code TIMESTAMP_WITH_TIMEZONE}: il tipo dichiarato descrive il valore LEGATO e PgJDBC rifiuta
     * un {@code Timestamp} con quello, anche se la colonna e' {@code timestamptz}.
     */
    @Test
    void nessunTipoDichiaratoETimestampConFuso() {
        repository.openRun(new RunStart("r", TriggerType.SCHEDULED, "p", "c", NOW, "Europe/Rome", 7, 1,
                LocalDate.of(2026, 5, 16), LocalDate.of(2027, 1, 16), false, true, false));
        repository.record(sampleOperation(Outcome.SKIPPED));
        repository.closeRun("r", RunStatus.FAILED, new RunSummary(0, 0, 0, 0, 0, 0, 1, 0, 0), NOW, 1, "E", "m");

        ArgumentCaptor<int[]> all = ArgumentCaptor.forClass(int[].class);
        verify(jdbcTemplate, org.mockito.Mockito.times(3))
                .update(sql.capture(), args.capture(), all.capture());
        for (int[] t : all.getAllValues()) {
            for (int type : t) {
                assertThat(type).isNotEqualTo(Types.TIMESTAMP_WITH_TIMEZONE);
            }
        }
    }

    /** Ogni Timestamp e' associato a Types.TIMESTAMP: non un Date, non un VARCHAR. */
    @Test
    void gliIstantiSonoLegatiComeTimestamp() {
        repository.record(sampleOperation(Outcome.COMPLETED));

        verify(jdbcTemplate).update(sql.capture(), args.capture(), types.capture());
        for (int i = 0; i < args.getValue().length; i++) {
            if (args.getValue()[i] instanceof Timestamp) {
                assertThat(types.getValue()[i]).as("colonna %d", i).isEqualTo(Types.TIMESTAMP);
            }
        }
    }

    /** Le righe di sola osservazione non hanno conteggi: restano NULL, non zero. */
    @Test
    void unaOperazioneNonEseguitaNonInventaConteggi() {
        repository.record(sampleOperation(Outcome.DRY_RUN));

        verify(jdbcTemplate).update(sql.capture(), args.capture(), types.capture());
        // ROWS_BEFORE, SIZE_BYTES_BEFORE e ROWS_DELETED sono le posizioni 8, 9 e 18.
        assertThat(args.getValue()[8]).isNull();
        assertThat(args.getValue()[9]).isNull();
        assertThat(args.getValue()[18]).isNull();
    }

    /** Il testo diagnostico viene accorciato alla colonna: e' testo nostro, non dato del sorgente. */
    @Test
    void ilMessaggioDiErroreVieneAccorciatoAllaColonna() {
        String lungo = "x".repeat(5000);
        repository.closeRun("r", RunStatus.FAILED, new RunSummary(0, 0, 0, 0, 0, 0, 1, 0, 0), NOW, 1,
                "c".repeat(500), lungo);

        verify(jdbcTemplate).update(sql.capture(), args.capture(), types.capture());
        assertThat(((String) args.getValue()[12])).hasSize(128);
        assertThat(((String) args.getValue()[13])).hasSize(1000);
    }

    @Test
    void boundNonTocca() {
        assertThat(FdrPartitionAuditRepository.bound(null, 10)).isNull();
        assertThat(FdrPartitionAuditRepository.bound("corto", 10)).isEqualTo("corto");
        assertThat(FdrPartitionAuditRepository.bound("0123456789", 10)).isEqualTo("0123456789");
        assertThat(FdrPartitionAuditRepository.bound("01234567890", 10)).isEqualTo("0123456789");
    }

    /**
     * Chiudere le esecuzioni rimaste RUNNING non inventa operazioni e non tocca quelle gia' chiuse:
     * il filtro e' sullo stato e sull'istante d'inizio, e restituisce quante ne ha chiuse.
     */
    @Test
    void leRunMorteSiChiudonoSoloSeRunningEOltreLaSoglia() {
        Instant soglia = NOW.minusSeconds(1800);
        org.mockito.Mockito.when(jdbcTemplate.update(org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.<Object>any(), org.mockito.ArgumentMatchers.<Object>any(),
                org.mockito.ArgumentMatchers.<Object>any())).thenReturn(2);

        int closed = repository.interruptStaleRuns(soglia, NOW);

        assertThat(closed).isEqualTo(2);
        ArgumentCaptor<Object> a = ArgumentCaptor.forClass(Object.class);
        verify(jdbcTemplate).update(sql.capture(), a.capture(), a.capture(), a.capture());
        assertThat(sql.getValue())
                .contains("SET STATUS = 'INTERRUPTED'")
                .contains("WHERE STATUS = 'RUNNING' AND STARTED_AT < ?");
        assertThat(a.getAllValues()).contains(Timestamp.from(soglia));
    }

    private void assertConsistent() {
        long placeholders = sql.getValue().chars().filter(c -> c == '?').count();
        assertThat(args.getValue()).as("argomenti").hasSize((int) placeholders);
        assertThat(types.getValue()).as("tipi").hasSize((int) placeholders);
    }

    private static OperationRecord sampleOperation(Outcome outcome) {
        boolean executed = outcome == Outcome.COMPLETED;
        return new OperationRecord("run-1", "FDR_IUV_RENDICONTATI", "FDR_IUV_RENDICONTATI_20260515",
                LocalDate.of(2026, 5, 15), LocalDate.of(2026, 5, 15), LocalDate.of(2026, 5, 16), Operation.DROP,
                outcome, executed ? 0L : null, executed ? 8192L : null, NOW, NOW, 5, null, null, null,
                "BEYOND_RETENTION_CUTOFF", LocalDate.of(2026, 5, 16), executed ? 0L : null);
    }
}

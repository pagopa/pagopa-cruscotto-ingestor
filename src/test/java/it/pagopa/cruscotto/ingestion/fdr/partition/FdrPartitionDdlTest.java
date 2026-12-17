package it.pagopa.cruscotto.ingestion.fdr.partition;

import it.pagopa.cruscotto.ingestion.config.DbSchemaConfig;
import it.pagopa.cruscotto.ingestion.fdr.persistence.FdrPartitionGuard;
import it.pagopa.cruscotto.ingestion.fdr.storage.FdrDataset;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Duration;
import java.time.LocalDate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * Ancora il testo esatto delle tre DDL.
 *
 * <p>Una DDL non accetta parametri legati, quindi l'SQL si costruisce per concatenazione e il test
 * sul testo e' l'unica difesa: verifica che i nomi siano quotati, che i bound siano quelli del
 * giorno giusto e che non compaia mai un {@code CASCADE}.
 */
class FdrPartitionDdlTest {

    private final JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
    private final FdrPartitionDdl ddl = new FdrPartitionDdl(jdbcTemplate, new DbSchemaConfig());

    @Test
    void laCreazioneUsaIlNomeDelChangeSetEIBoundDelGiorno() {
        String name = ddl.createPartition(FdrDataset.IUV_RENDICONTATI, LocalDate.of(2026, 9, 15));

        assertThat(name).isEqualTo("FDR_IUV_RENDICONTATI_20260915");
        assertThat(executed()).isEqualTo(
                "CREATE TABLE sert_ingestor.\"FDR_IUV_RENDICONTATI_20260915\" PARTITION OF "
                        + "sert_ingestor.FDR_IUV_RENDICONTATI FOR VALUES FROM ('2026-09-15') TO ('2026-09-16')");
    }

    /** Il bound superiore a fine mese e a fine anno e' il primo del successivo, non un giorno 32. */
    @Test
    void ilBoundSuperioreAttraversaIlCambioAnno() {
        ddl.createPartition(FdrDataset.FLUSSI_RENDICONTAZIONE, LocalDate.of(2026, 12, 31));

        assertThat(executed())
                .contains("FDR_FLUSSI_RENDICONTAZIONE_20261231")
                .contains("FROM ('2026-12-31') TO ('2027-01-01')");
    }

    @Test
    void ilBoundSuperioreDiFebbraioBisestile() {
        ddl.createPartition(FdrDataset.FLUSSI_RENDICONTAZIONE, LocalDate.of(2028, 2, 29));

        assertThat(executed()).contains("FROM ('2028-02-29') TO ('2028-03-01')");
    }

    /** Il nome della partizione creata e' lo stesso che la guardia di scrittura andra' a cercare. */
    @Test
    void ilNomeCreatoCoincideConQuelloCheLaGuardiaCerca() {
        for (FdrDataset ds : FdrDataset.values()) {
            LocalDate day = LocalDate.of(2026, 12, 20);
            assertThat(ddl.createPartition(ds, day))
                    .isEqualTo(FdrPartitionGuard
                            .partitionName(ds, day));
        }
    }

    @Test
    void ilDropEQuotatoESenzaCascade() {
        ddl.dropPartition("FDR_IUV_RENDICONTATI_20260515");

        assertThat(executed()).isEqualTo("DROP TABLE sert_ingestor.\"FDR_IUV_RENDICONTATI_20260515\"");
        assertThat(executed()).doesNotContainIgnoringCase("CASCADE");
    }

    /** Il raddoppio delle virgolette interne e' la regola di quote_ident: un nome non puo' chiudere la citazione. */
    @Test
    void unNomeConVirgoletteNonPuoChiudereLaCitazione() {
        ddl.dropPartition("X\"; DROP TABLE y; --");

        assertThat(executed()).isEqualTo("DROP TABLE sert_ingestor.\"X\"\"; DROP TABLE y; --\"");
    }

    @Test
    void ilLockEsclusivoPrecedeLEliminazione() {
        ddl.lockExclusive("FDR_IUV_RENDICONTATI_20260515");

        assertThat(executed()).isEqualTo(
                "LOCK TABLE sert_ingestor.\"FDR_IUV_RENDICONTATI_20260515\" IN ACCESS EXCLUSIVE MODE");
    }

    /**
     * Il lock sul padre nomina la tabella come la nomina la creazione (minuscola, non quotata): un nome
     * quotato maiuscolo non esisterebbe e il lock fallirebbe sempre, rendendo impossibile ogni DROP.
     */
    @Test
    void ilLockDelPadreEsclusivoNominaLaTabellaPadre() {
        ddl.lockParentExclusive(FdrDataset.IUV_RENDICONTATI);

        assertThat(executed()).isEqualTo("LOCK TABLE sert_ingestor.FDR_IUV_RENDICONTATI IN ACCESS EXCLUSIVE MODE");
    }

    @Test
    void ilLockDelPadreDeiFlussiNominaLaTabellaDeiFlussi() {
        ddl.lockParentExclusive(FdrDataset.FLUSSI_RENDICONTAZIONE);

        assertThat(executed())
                .isEqualTo("LOCK TABLE sert_ingestor.FDR_FLUSSI_RENDICONTAZIONE IN ACCESS EXCLUSIVE MODE")
                .doesNotContain("CASCADE");
    }

    /** SET LOCAL, non SET: il tetto deve valere per la sola transazione e non restare sulla connessione del pool. */
    @Test
    void ilTettoDiAttesaEResoLocaleAllaTransazione() {
        ddl.setLockTimeout(Duration.ofSeconds(10));

        assertThat(executed()).isEqualTo("SET LOCAL lock_timeout = '10000ms'");
    }

    @Test
    void ilTettoSiEsprimeSempreInMillisecondi() {
        ddl.setLockTimeout(Duration.ofMillis(250));

        assertThat(executed()).isEqualTo("SET LOCAL lock_timeout = '250ms'");
    }

    private String executed() {
        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        verify(jdbcTemplate).execute(sql.capture());
        return sql.getValue();
    }
}

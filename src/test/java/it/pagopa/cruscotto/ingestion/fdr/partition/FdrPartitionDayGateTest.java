package it.pagopa.cruscotto.ingestion.fdr.partition;

import it.pagopa.cruscotto.ingestion.config.DbSchemaConfig;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Ancora la domanda che precede ogni DROP: qualcuno sta lavorando su quella giornata?
 *
 * <p>Il criterio comune e' che nel dubbio <strong>non si elimina</strong>: uno stato sconosciuto, un
 * lease vivo, uno stato non concluso sono tutti impedimenti.
 */
class FdrPartitionDayGateTest {

    private static final LocalDate DAY = LocalDate.of(2026, 5, 15);

    private final JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
    private final FdrPartitionDayGate gate = new FdrPartitionDayGate(jdbcTemplate, new DbSchemaConfig());

    @Test
    void unaGiornataMaiRichiestaNonHaImpedimenti() throws SQLException {
        givenRows();

        assertThat(gate.blockerFor(DAY)).isEmpty();
    }

    @Test
    void ISoliStatiConclusiNonImpediscono() throws SQLException {
        givenRows(new String[] {"COMPLETED", "false"}, new String[] {"COMPLETED_WITH_WARNING", "false"},
                new String[] {"FAILED", "false"}, new String[] {"MISSING", "false"});

        assertThat(gate.blockerFor(DAY)).isEmpty();
    }

    @Test
    void unaRigaNonConclusaImpedisce() throws SQLException {
        for (String status : new String[] {"PENDING", "PROCESSING", "WAITING_RETRY"}) {
            givenRows(new String[] {"COMPLETED", "false"}, new String[] {status, "false"});

            assertThat(gate.blockerFor(DAY))
                    .as("stato %s", status)
                    .contains(FdrPartitionDayGate.DAY_NOT_SETTLED);
        }
    }

    /** Un lease vivo vince anche su uno stato che sembrerebbe concluso: c'e' un worker proprietario adesso. */
    @Test
    void unLeaseVivoImpediscePerQualunqueStato() throws SQLException {
        givenRows(new String[] {"COMPLETED", "true"});

        assertThat(gate.blockerFor(DAY)).contains(FdrPartitionDayGate.LEASE_ALIVE);
    }

    /**
     * La colonna non ha un CHECK: un valore che l'enum non conosce e' possibile, e nel dubbio non si
     * cancella. Includere un caso nullo evita che una eccezione nel parsing diventi un via libera.
     */
    @Test
    void unoStatoSconosciutoOMancanteImpedisce() throws SQLException {
        givenRows(new String[] {"STATO_INVENTATO", "false"});
        assertThat(gate.blockerFor(DAY)).contains(FdrPartitionDayGate.DAY_NOT_SETTLED);

        givenRows(new String[] {null, "false"});
        assertThat(gate.blockerFor(DAY)).contains(FdrPartitionDayGate.DAY_NOT_SETTLED);
    }

    /**
     * Il {@code FOR UPDATE} e' il meccanismo, non un dettaglio: senza, fra la lettura e il DROP un
     * claim potrebbe prendere la giornata. Se qualcuno lo toglie "per alleggerire" la query resta
     * corretta e il test e' l'unico a dire che la garanzia e' sparita.
     */
    @SuppressWarnings("unchecked")
    @Test
    void leRigheVengonoBloccate() throws SQLException {
        givenRows();

        gate.blockerFor(DAY);

        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        verify(jdbcTemplate).query(sql.capture(), any(RowMapper.class), any(Object[].class));
        assertThat(sql.getValue())
                .contains("FOR UPDATE")
                .contains("FROM sert_ingestor.FDR_INGESTION_STATUS")
                .contains("BUSINESS_DAY = ?")
                .contains("LEASE_EXPIRES_AT > now()");
    }

    @SuppressWarnings("unchecked")
    private void givenRows(String[]... rows) throws SQLException {
        List<ResultSet> sets = new ArrayList<>();
        for (String[] r : rows) {
            ResultSet rs = mock(ResultSet.class);
            when(rs.getString("STATUS")).thenReturn(r[0]);
            when(rs.getBoolean("lease_alive")).thenReturn(Boolean.parseBoolean(r[1]));
            sets.add(rs);
        }
        when(jdbcTemplate.query(anyString(), any(RowMapper.class), any(Object[].class)))
                .thenAnswer(inv -> {
                    RowMapper<?> mapper = inv.getArgument(1);
                    List<Object> mapped = new ArrayList<>();
                    for (int i = 0; i < sets.size(); i++) {
                        mapped.add(mapper.mapRow(sets.get(i), i));
                    }
                    return mapped;
                });
    }

    /** Il tipo di ritorno e' un Optional: vuoto vuol dire "si puo' procedere". */
    @Test
    void ilRisultatoEUnOptional() throws SQLException {
        givenRows();

        Optional<String> result = gate.blockerFor(DAY);

        assertThat(result).isNotPresent();
    }
}

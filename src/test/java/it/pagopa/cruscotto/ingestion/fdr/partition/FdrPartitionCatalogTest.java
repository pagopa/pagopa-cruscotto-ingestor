package it.pagopa.cruscotto.ingestion.fdr.partition;

import it.pagopa.cruscotto.ingestion.config.DbSchemaConfig;
import it.pagopa.cruscotto.ingestion.fdr.storage.FdrDataset;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Ancora cio' che il catalogo viene interrogato per fare e come: i bound si leggono, il padre si
 * cerca col nome vero, e ogni nome che finisce in un SQL e' quotato.
 *
 * <p>Con un database finto non si prova che PostgreSQL risponda come ci si aspetta — quello e' un
 * test da fare su un database vero — ma si prova la parte che qui puo' rompersi in silenzio: la
 * forma delle query e il modo in cui le righe diventano decisioni.
 */
class FdrPartitionCatalogTest {

    private final JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
    private final FdrPartitionCatalog catalog = new FdrPartitionCatalog(jdbcTemplate, new DbSchemaConfig());

    @SuppressWarnings("unchecked")
    @Test
    void leRigheDelCatalogoDiventanoPartizioniConIBoundLetti() throws SQLException {
        ResultSet daily = row("FDR_IUV_RENDICONTATI_20260915",
                "FOR VALUES FROM ('2026-09-15') TO ('2026-09-16')", true);
        ResultSet def = row("fdr_iuv_rendicontati_default", "DEFAULT", true);
        ResultSet foreign = row("FDR_IUV_RENDICONTATI_20260917",
                "FOR VALUES FROM ('2026-09-17') TO ('2026-09-18')", false);
        when(jdbcTemplate.query(anyString(), any(RowMapper.class), any(Object[].class)))
                .thenAnswer(inv -> {
                    RowMapper<FdrPartitionInfo> mapper = inv.getArgument(1);
                    return List.of(mapper.mapRow(daily, 0), mapper.mapRow(def, 1), mapper.mapRow(foreign, 2));
                });

        List<FdrPartitionInfo> partitions = catalog.partitionsOf(FdrDataset.IUV_RENDICONTATI);

        assertThat(partitions).hasSize(3);
        assertThat(partitions.get(0).from()).isEqualTo(LocalDate.of(2026, 9, 15));
        assertThat(partitions.get(0).isDaily()).isTrue();
        assertThat(partitions.get(1).isDefault()).isTrue();
        assertThat(partitions.get(2).ownedByParentOwner())
                .as("il proprietario diverso dal padre arriva fino al planner").isFalse();
    }

    /**
     * Il padre si cerca col nome MINUSCOLO (e' stato creato senza virgolette), lo schema pure. Le
     * partizioni giornaliere sono invece maiuscole: sono due convenzioni nella stessa famiglia, ed e'
     * esattamente dove un nome costruito "per simmetria" sbaglierebbe.
     */
    @SuppressWarnings("unchecked")
    @Test
    void ilPadreSiCercaConIlNomeMinuscolo() {
        when(jdbcTemplate.query(anyString(), any(RowMapper.class), any(Object[].class))).thenReturn(List.of());

        catalog.partitionsOf(FdrDataset.FLUSSI_RENDICONTAZIONE);

        ArgumentCaptor<Object> args = ArgumentCaptor.forClass(Object.class);
        verify(jdbcTemplate).query(anyString(), any(RowMapper.class), args.capture(), args.capture());
        assertThat(args.getAllValues()).containsExactly("sert_ingestor", "fdr_flussi_rendicontazione");
    }

    /** I bound si leggono con pg_get_expr, e il proprietario si confronta con quello del padre. */
    @SuppressWarnings("unchecked")
    @Test
    void laQueryLeggeIBoundEIlProprietario() {
        when(jdbcTemplate.query(anyString(), any(RowMapper.class), any(Object[].class))).thenReturn(List.of());

        catalog.partitionsOf(FdrDataset.IUV_RENDICONTATI);

        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        verify(jdbcTemplate).query(sql.capture(), any(RowMapper.class), any(Object[].class));
        assertThat(sql.getValue())
                .contains("pg_get_expr(c.relpartbound, c.oid)")
                .contains("c.relowner = p.relowner")
                .contains("pg_inherits")
                .contains("relkind IN ('r', 'p')");
    }

    /** Il nome vero della partizione va quotato nel conteggio, o la maiuscola lo fa "non esistere". */
    @Test
    void ilConteggioQuotaIlNomeDellaPartizione() {
        when(jdbcTemplate.queryForObject(anyString(), eq(Long.class))).thenReturn(42L);

        long rows = catalog.countRows("FDR_IUV_RENDICONTATI_20260915");

        assertThat(rows).isEqualTo(42L);
        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        verify(jdbcTemplate).queryForObject(sql.capture(), eq(Long.class));
        assertThat(sql.getValue()).isEqualTo(
                "SELECT count(*) FROM sert_ingestor.\"FDR_IUV_RENDICONTATI_20260915\"");
    }

    @Test
    void unaRispostaNullaDelConteggioEZero() {
        when(jdbcTemplate.queryForObject(anyString(), eq(Long.class))).thenReturn(null);

        assertThat(catalog.countRows("X")).isZero();
    }

    @Test
    void laDimensioneUsaIlNomeQualificatoEQuotato() {
        when(jdbcTemplate.queryForObject(anyString(), eq(Long.class), any(Object[].class))).thenReturn(1024L);

        assertThat(catalog.sizeBytes("FDR_IUV_RENDICONTATI_20260915")).isEqualTo(1024L);

        ArgumentCaptor<Object> arg = ArgumentCaptor.forClass(Object.class);
        verify(jdbcTemplate).queryForObject(anyString(), eq(Long.class), arg.capture());
        assertThat(arg.getValue()).isEqualTo("sert_ingestor.\"FDR_IUV_RENDICONTATI_20260915\"");
    }

    @Test
    void unaDimensioneNullaEZero() {
        when(jdbcTemplate.queryForObject(anyString(), eq(Long.class), any(Object[].class))).thenReturn(null);

        assertThat(catalog.sizeBytes("X")).isZero();
    }

    @Test
    void laDefaultConRigheDelGiornoLoDice() {
        FdrPartitionInfo def = FdrPartitionInfo.defaultPartition("fdr_iuv_rendicontati_default", true);
        when(jdbcTemplate.queryForList(anyString(), eq(Integer.class), any(Object[].class))).thenReturn(List.of(1));

        assertThat(catalog.defaultHoldsRowsFor(def, LocalDate.of(2026, 12, 20))).isTrue();

        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        verify(jdbcTemplate).queryForList(sql.capture(), eq(Integer.class), any(Object[].class));
        assertThat(sql.getValue())
                .contains("sert_ingestor.\"fdr_iuv_rendicontati_default\"")
                .contains("DATE_INSERTED = ?")
                .contains("LIMIT 1");
    }

    @Test
    void laDefaultSenzaRigheDelGiornoLoDice() {
        FdrPartitionInfo def = FdrPartitionInfo.defaultPartition("fdr_iuv_rendicontati_default", true);
        when(jdbcTemplate.queryForList(anyString(), eq(Integer.class), any(Object[].class))).thenReturn(List.of());

        assertThat(catalog.defaultHoldsRowsFor(def, LocalDate.of(2026, 12, 20))).isFalse();
    }

    private static ResultSet row(String name, String bound, boolean sameOwner) throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        when(rs.getString("name")).thenReturn(name);
        when(rs.getString("bound")).thenReturn(bound);
        when(rs.getBoolean("same_owner")).thenReturn(sameOwner);
        return rs;
    }
}

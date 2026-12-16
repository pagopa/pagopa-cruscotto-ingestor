package it.pagopa.cruscotto.ingestion.fdr.partition;

import it.pagopa.cruscotto.ingestion.fdr.storage.FdrDataset;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Ancora la lettura dei bound dal catalogo, che e' cio' su cui poggia ogni decisione di eliminare.
 *
 * <p>Il criterio comune: un'espressione che non si riconosce con certezza non deve mai diventare una
 * partizione "eliminabile". Rifiutare e riportare e' sempre piu' sicuro che interpretare.
 */
class FdrPartitionInfoTest {

    private static final String DAILY = "FOR VALUES FROM ('2026-09-15') TO ('2026-09-16')";

    @Test
    void unIntervalloGiornalieroSiLeggeDaiBound() {
        FdrPartitionInfo p = FdrPartitionInfo.fromCatalog("FDR_IUV_RENDICONTATI_20260915", DAILY, true);

        assertThat(p.from()).isEqualTo(LocalDate.of(2026, 9, 15));
        assertThat(p.to()).isEqualTo(LocalDate.of(2026, 9, 16));
        assertThat(p.isDaily()).isTrue();
        assertThat(p.isDefault()).isFalse();
        assertThat(p.hasBounds()).isTrue();
    }

    /** La DEFAULT non ha bound e non contiene nessun giorno "per intervallo". */
    @Test
    void laDefaultNonHaBound() {
        FdrPartitionInfo p = FdrPartitionInfo.fromCatalog("fdr_iuv_rendicontati_default", "DEFAULT", true);

        assertThat(p.isDefault()).isTrue();
        assertThat(p.hasBounds()).isFalse();
        assertThat(p.isDaily()).isFalse();
        assertThat(p.covers(LocalDate.of(2026, 9, 15))).isFalse();
    }

    /** Il maiuscolo/minuscolo di PostgreSQL non va "normalizzato": il nome e' quello vero. */
    @Test
    void ilNomeVieneConservatoCosiCheLoDaIlCatalogo() {
        assertThat(FdrPartitionInfo.fromCatalog("FDR_IUV_RENDICONTATI_20260915", DAILY, true).name())
                .isEqualTo("FDR_IUV_RENDICONTATI_20260915");
        assertThat(FdrPartitionInfo.fromCatalog("fdr_iuv_rendicontati_default", "DEFAULT", true).name())
                .isEqualTo("fdr_iuv_rendicontati_default");
    }

    /**
     * Un'espressione sconosciuta produce una partizione SENZA bound, non una DEFAULT e non
     * un'eccezione: il planner la riporta come anomalia e non la tocca. Lanciare farebbe saltare
     * l'intera manutenzione per colpa di una partizione, indovinare potrebbe eliminarne una vera.
     */
    @Test
    void unaEspressioneSconosciutaNonDiventaMaiEliminabile() {
        for (String expression : new String[] {
                "FOR VALUES IN ('a', 'b')",
                "FOR VALUES FROM (MINVALUE) TO ('2026-01-01')",
                "FOR VALUES FROM ('15/09/2026') TO ('16/09/2026')",
                "FOR VALUES WITH (modulus 4, remainder 0)",
                "",
                null}) {
            FdrPartitionInfo p = FdrPartitionInfo.fromCatalog("X", expression, true);
            assertThat(p.hasBounds()).as("bound di '%s'", expression).isFalse();
            assertThat(p.isDefault()).as("non e' una DEFAULT: '%s'", expression).isFalse();
            assertThat(p.isDaily()).isFalse();
        }
    }

    /** Un 30 febbraio non esce dal catalogo, ma il parser non deve lanciare su cio' che esiste per essere riportato. */
    @Test
    void unaDataImpossibileNonFaLanciareIlParser() {
        FdrPartitionInfo p = FdrPartitionInfo.fromCatalog("X",
                "FOR VALUES FROM ('2026-02-30') TO ('2026-03-01')", true);

        assertThat(p.hasBounds()).isFalse();
    }

    @Test
    void unaPartizioneMensileNonEGiornaliera() {
        FdrPartitionInfo p = FdrPartitionInfo.fromCatalog("X",
                "FOR VALUES FROM ('2026-09-01') TO ('2026-10-01')", true);

        assertThat(p.hasBounds()).isTrue();
        assertThat(p.isDaily()).isFalse();
    }

    /** Estremo inferiore incluso, superiore escluso: stessa semantica di PostgreSQL. */
    @Test
    void coversRispettaGliEstremi() {
        FdrPartitionInfo p = FdrPartitionInfo.fromCatalog("X", DAILY, true);

        assertThat(p.covers(LocalDate.of(2026, 9, 14))).isFalse();
        assertThat(p.covers(LocalDate.of(2026, 9, 15))).as("estremo inferiore: incluso").isTrue();
        assertThat(p.covers(LocalDate.of(2026, 9, 16))).as("estremo superiore: escluso").isFalse();
    }

    /** Anche una partizione larga "copre" i suoi giorni: serve a non riprovare un CREATE che si sovrapporrebbe. */
    @Test
    void unaPartizioneMensileCopreTuttiIGiorniDelMese() {
        FdrPartitionInfo p = FdrPartitionInfo.fromCatalog("X",
                "FOR VALUES FROM ('2026-09-01') TO ('2026-10-01')", true);

        assertThat(p.covers(LocalDate.of(2026, 9, 1))).isTrue();
        assertThat(p.covers(LocalDate.of(2026, 9, 30))).isTrue();
        assertThat(p.covers(LocalDate.of(2026, 10, 1))).isFalse();
    }

    /**
     * Il nome deve coincidere con la convenzione del changeSet 01, e il controllo e' maiuscolo: la
     * stessa partizione scritta in minuscolo e' un nome diverso per PostgreSQL, e se il job la
     * considerasse "conforme" costruirebbe poi una DDL su un nome che non esiste.
     */
    @Test
    void ilNomeConformeEQuelloMaiuscoloDelChangeSet() {
        FdrPartitionInfo giusto = FdrPartitionInfo.fromCatalog("FDR_IUV_RENDICONTATI_20260915", DAILY, true);
        FdrPartitionInfo minuscolo = FdrPartitionInfo.fromCatalog("fdr_iuv_rendicontati_20260915", DAILY, true);
        FdrPartitionInfo altroGiorno = FdrPartitionInfo.fromCatalog("FDR_IUV_RENDICONTATI_20260916", DAILY, true);
        FdrPartitionInfo altraTabella = FdrPartitionInfo.fromCatalog("FDR_FLUSSI_RENDICONTAZIONE_20260915", DAILY, true);

        assertThat(giusto.followsNamingConvention(FdrDataset.IUV_RENDICONTATI)).isTrue();
        assertThat(minuscolo.followsNamingConvention(FdrDataset.IUV_RENDICONTATI)).isFalse();
        assertThat(altroGiorno.followsNamingConvention(FdrDataset.IUV_RENDICONTATI))
                .as("bound di un giorno, nome di un altro").isFalse();
        assertThat(altraTabella.followsNamingConvention(FdrDataset.IUV_RENDICONTATI)).isFalse();
    }

    @Test
    void laDefaultNonSegueMaLaConvenzioneGiornaliera() {
        FdrPartitionInfo p = FdrPartitionInfo.defaultPartition("fdr_iuv_rendicontati_default", true);

        assertThat(p.followsNamingConvention(FdrDataset.IUV_RENDICONTATI)).isFalse();
    }
}

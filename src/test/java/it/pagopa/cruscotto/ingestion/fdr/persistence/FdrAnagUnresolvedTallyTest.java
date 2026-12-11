package it.pagopa.cruscotto.ingestion.fdr.persistence;

import it.pagopa.cruscotto.ingestion.fdr.anagrafica.FdrAnagType;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Il conteggio dei codici anagrafici rimasti senza id.
 *
 * <p>Tutto ruota attorno a una distinzione che un numero solo non regge: i <em>codici</em> dicono
 * quanto e' largo il problema, le <em>righe</em> quanto e' profondo.
 */
class FdrAnagUnresolvedTallyTest {

    @Test
    void senzaRegistrazioniIlRiepilogoEVuoto() {
        FdrAnagUnresolvedSummary summary = new FdrAnagUnresolvedTally().toSummary();

        assertThat(summary.isEmpty()).isTrue();
        assertThat(summary.totalCodes()).isZero();
        assertThat(summary.impactedRows()).isZero();
        assertThat(summary.sample()).isEmpty();
        assertThat(summary.codesTruncated()).isFalse();
    }

    /**
     * Lo stesso codice su mille righe e' <strong>un</strong> codice e <strong>mille</strong> righe.
     *
     * <p>E' il caso piu' comune e anche il piu' facile da sbagliare: contare le righe come codici
     * distinti direbbe che il registro ha mille problemi quando ne ha uno, e il contrario
     * farebbe sembrare marginale un guasto che ha svuotato una giornata.
     */
    @Test
    void unCodiceRipetutoValeUnCodiceEMolteRighe() {
        FdrAnagUnresolvedTally tally = new FdrAnagUnresolvedTally();
        for (int i = 0; i < 1_000; i++) {
            tally.record(FdrAnagType.PA_EMITTENTE, "00242200517");
            tally.endRow(true);
        }

        FdrAnagUnresolvedSummary summary = tally.toSummary();

        assertThat(summary.codesOf(FdrAnagType.PA_EMITTENTE)).isEqualTo(1);
        assertThat(summary.rowsOf(FdrAnagType.PA_EMITTENTE)).isEqualTo(1_000);
        assertThat(summary.impactedRows()).isEqualTo(1_000);
    }

    /**
     * Una riga a cui mancano due id e' <strong>una</strong> riga impattata.
     *
     * <p>Sommare i contatori per tipo la conterebbe due volte, prendere il massimo ignorerebbe le
     * righe che falliscono su un tipo diverso. Nessuna delle due e' il numero che serve, ed e' il
     * motivo per cui {@code impactedRows} e' un contatore a parte.
     */
    @Test
    void unaRigaConDueIdMancantiRestaUnaRigaImpattata() {
        FdrAnagUnresolvedTally tally = new FdrAnagUnresolvedTally();
        tally.record(FdrAnagType.PA_EMITTENTE, "00242200517");
        tally.record(FdrAnagType.PSP, "ABI08811");
        tally.endRow(true);
        tally.record(FdrAnagType.INTERMEDIARIO_PSP, "04774801007");
        tally.endRow(true);

        FdrAnagUnresolvedSummary summary = tally.toSummary();

        assertThat(summary.impactedRows())
                .as("due righe, non tre: la prima ne aveva due di mancanti")
                .isEqualTo(2);
        assertThat(summary.rowsOf(FdrAnagType.PA_EMITTENTE)).isEqualTo(1);
        assertThat(summary.rowsOf(FdrAnagType.PSP)).isEqualTo(1);
        assertThat(summary.rowsOf(FdrAnagType.INTERMEDIARIO_PSP)).isEqualTo(1);
        assertThat(summary.totalCodes()).isEqualTo(3);
    }

    @Test
    void unaRigaRisoltaNonVieneContata() {
        FdrAnagUnresolvedTally tally = new FdrAnagUnresolvedTally();
        tally.endRow(false);
        tally.endRow(false);

        assertThat(tally.toSummary().isEmpty()).isTrue();
    }

    /** Il campione si ferma a dieci: serve a riconoscere la forma, non a ricostruire i dati. */
    @Test
    void ilCampioneSiFermaADieci() {
        FdrAnagUnresolvedTally tally = new FdrAnagUnresolvedTally();
        for (int i = 0; i < 50; i++) {
            tally.record(FdrAnagType.PSP, "ABI" + i);
            tally.endRow(true);
        }

        FdrAnagUnresolvedSummary summary = tally.toSummary();

        assertThat(summary.sample()).hasSize(FdrAnagUnresolvedTally.MAX_SAMPLES);
        assertThat(summary.sample().get(0)).isEqualTo("PSP:ABI0");
        assertThat(summary.codesOf(FdrAnagType.PSP))
                .as("il campione e' limitato, il conteggio no")
                .isEqualTo(50);
    }

    /**
     * Oltre il tetto il conteggio dei codici diventa una soglia minima, e lo dichiara.
     *
     * <p>Col registro giu' per un'intera giornata i codici distinti di una PA reale sono oltre
     * tredicimila: tenerli tutti per un dato diagnostico non vale il rischio. Il punto non e' il
     * tetto in se' ma che venga <em>detto</em> — un conteggio tappato che si spaccia per totale e'
     * peggio di nessun conteggio.
     */
    @Test
    void oltreIlTettoIlConteggioDeiCodiciSiDichiaraParziale() {
        FdrAnagUnresolvedTally tally = new FdrAnagUnresolvedTally();
        int oltre = FdrAnagUnresolvedTally.MAX_TRACKED_CODES + 500;
        for (int i = 0; i < oltre; i++) {
            tally.record(FdrAnagType.PA_EMITTENTE, "PA" + i);
            tally.endRow(true);
        }

        FdrAnagUnresolvedSummary summary = tally.toSummary();

        assertThat(summary.codesTruncated()).isTrue();
        assertThat(summary.codesOf(FdrAnagType.PA_EMITTENTE))
                .isEqualTo(FdrAnagUnresolvedTally.MAX_TRACKED_CODES);
        assertThat(summary.rowsOf(FdrAnagType.PA_EMITTENTE))
                .as("le righe restano esatte anche quando i codici sono tappati")
                .isEqualTo(oltre);
    }

    @Test
    void iTipiRestanoSeparati() {
        FdrAnagUnresolvedTally tally = new FdrAnagUnresolvedTally();
        tally.record(FdrAnagType.PA_EMITTENTE, "00242200517");
        tally.record(FdrAnagType.PSP, "00242200517");
        tally.endRow(true);

        FdrAnagUnresolvedSummary summary = tally.toSummary();

        assertThat(summary.codesOf(FdrAnagType.PA_EMITTENTE)).isEqualTo(1);
        assertThat(summary.codesOf(FdrAnagType.PSP))
                .as("lo stesso testo su due registri e' due codici diversi")
                .isEqualTo(1);
        assertThat(summary.codesOf(FdrAnagType.INTERMEDIARIO_PSP)).isZero();
    }
}

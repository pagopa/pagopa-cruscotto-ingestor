package it.pagopa.cruscotto.ingestion.fdr.anagrafica;

import it.pagopa.cruscotto.ingestion.fdr.file.FdrBusinessRow;
import it.pagopa.cruscotto.ingestion.fdr.file.FdrFlussoRow;
import it.pagopa.cruscotto.ingestion.service.AnagraficaService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * La risoluzione dei codici FDR attraverso i registri SERT.
 *
 * <p>Il comportamento che questi test difendono si riassume in due frasi: un codice sconosciuto
 * <strong>non</strong> diventa un id nullo — viene registrato — e un guasto del registro
 * <strong>non</strong> arriva mai al chiamante.
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class FdrAnagraficaResolverServiceTest {

    private static final LocalDate DAY = LocalDate.of(2026, 9, 15);
    private static final String RUN = "fdr-1-2026-09-15";

    @Mock
    private AnagraficaService anagraficaService;

    private FdrAnagraficaResolverService resolver;

    @BeforeEach
    void setUp() {
        resolver = new FdrAnagraficaResolverService(anagraficaService);
    }

    private static FdrFlussoRow riga(String idDominio, String psp, String intPsp) {
        return new FdrFlussoRow(DAY, LocalDateTime.of(2026, 9, 15, 8, 0), "2026-09-15ABI-1",
                LocalDateTime.of(2026, 9, 15, 8, 0), LocalDateTime.of(2026, 9, 15, 8, 0),
                "causale", 1, new BigDecimal("1.00"), idDominio, psp, intPsp,
                "0a1b2c3d-0000-0000-0000-000000000001", "[]");
    }

    @Test
    void risolveITreCodiciDiUnaRiga() {
        when(anagraficaService.resolvePaEmittenteId(RUN, "00242200517")).thenReturn(41_945L);
        when(anagraficaService.resolvePspId(RUN, "ABI08811")).thenReturn(17L);
        when(anagraficaService.resolveIntermediarioPspId(RUN, "04774801007")).thenReturn(3L);

        FdrAnagLookup lookup = resolver.resolve(
                List.of(riga("00242200517", "ABI08811", "04774801007")), RUN);

        assertThat(lookup.paEmittenteId("00242200517")).isEqualTo(41_945);
        assertThat(lookup.pspId("ABI08811")).isEqualTo((short) 17);
        assertThat(lookup.intermediarioPspId("04774801007")).isEqualTo((short) 3);
        assertThat(lookup.unresolved()).isZero();
    }

    /**
     * Un codice che il registro non conosce <strong>non</strong> è un errore.
     *
     * <p>È la regola che è facile invertire. {@code AnagraficaService} lo registra — id e codice,
     * descrizione lasciata nulla — e restituisce l'id appena creato: da qui non si vede differenza
     * fra "c'era già" e "l'ho appena creato", e non deve vedersi. Quello che il test difende è che
     * il resolver <em>chiami</em> il registro invece di saltare il codice perché sconosciuto, che
     * sarebbe il modo naturale di sbagliare.
     *
     * <p>Non è teorico: nei dati FDR misurati ci sono undici PSP e un intermediario che SERT non ha
     * mai registrato.
     */
    @Test
    void unCodiceNonCensitoVieneRegistratoENonLasciatoNullo() {
        when(anagraficaService.resolvePspId(RUN, "ABI36935")).thenReturn(310L);

        FdrAnagLookup lookup = resolver.resolve(List.of(riga(null, "ABI36935", null)), RUN);

        verify(anagraficaService).resolvePspId(RUN, "ABI36935");
        assertThat(lookup.pspId("ABI36935")).isEqualTo((short) 310);
        assertThat(lookup.unresolved()).isZero();
    }

    @Test
    void unCodiceAssenteDalFileNonInterrogaIlRegistro() {
        FdrAnagLookup lookup = resolver.resolve(
                List.of(riga(null, "   ", "")), RUN);

        verify(anagraficaService, never()).resolvePaEmittenteId(anyString(), any());
        verify(anagraficaService, never()).resolvePspId(anyString(), any());
        verify(anagraficaService, never()).resolveIntermediarioPspId(anyString(), any());
        assertThat(lookup.paEmittenteId(null)).isNull();
        assertThat(lookup.unresolved())
                .as("un codice che non c'e' non e' un codice non risolto")
                .isZero();
    }

    /**
     * I codici distinti si interrogano una volta sola per batch.
     *
     * <p>È la ragione per cui esiste un lookup di batch invece di una chiamata per riga: un flusso
     * ha un solo {@code ID_DOMINIO} e un solo PSP, quindi mille righe portano una manciata di
     * codici. Sulla giornata misurata la forma per riga avrebbe significato ~2,4 milioni di
     * interrogazioni invece di decine.
     */
    @Test
    void iCodiciRipetutiNelBatchSiRisolvonoUnaVoltaSola() {
        when(anagraficaService.resolvePaEmittenteId(eq(RUN), anyString())).thenReturn(41_945L);
        when(anagraficaService.resolvePspId(eq(RUN), anyString())).thenReturn(17L);

        List<FdrBusinessRow> batch = List.of(
                riga("00242200517", "ABI08811", null),
                riga("00242200517", "ABI08811", null),
                riga("00242200517", "ABI08811", null));

        resolver.resolve(batch, RUN);

        verify(anagraficaService, times(1)).resolvePaEmittenteId(RUN, "00242200517");
        verify(anagraficaService, times(1)).resolvePspId(RUN, "ABI08811");
    }

    /**
     * Oltre il tetto dello {@code SMALLINT} non si restringe: si lascia l'id nullo e si conta.
     *
     * <p>{@code ANAG_PSP.ID} e {@code ANAG_INTERMEDIARIO_PSP.ID} sono {@code SMALLINT}, e
     * {@code AnagraficaService} espone dei delegati che fanno un {@code (short) id} nudo. Con un id
     * oltre 32.767 quel cast produce un numero negativo che punta a una riga diversa o a nessuna —
     * ed è il difetto peggiore, perché nessuna eccezione lo segnala. Che la sequenza oggi sia a 309
     * non cambia il fatto che il controllo debba esserci: {@code ANAG_PA_EMITTENTE.ID} è stato
     * allargato a {@code INTEGER} dalla migration 36 proprio perché aveva sfondato.
     */
    @Test
    void unIdOltreIlTettoSmallintNonVieneRistretto() {
        when(anagraficaService.resolvePspId(RUN, "ABI08811")).thenReturn(40_000L);

        FdrAnagLookup lookup = resolver.resolve(List.of(riga(null, "ABI08811", null)), RUN);

        assertThat(lookup.pspId("ABI08811"))
                .as("40.000 non entra in uno SMALLINT: meglio nessun id di uno sbagliato")
                .isNull();
        assertThat(lookup.unresolved()).isEqualTo(1);
    }

    @Test
    void unIdOltreIlTettoIntegerNonVieneRistretto() {
        when(anagraficaService.resolvePaEmittenteId(RUN, "00242200517"))
                .thenReturn(Integer.MAX_VALUE + 1L);

        FdrAnagLookup lookup = resolver.resolve(List.of(riga("00242200517", null, null)), RUN);

        assertThat(lookup.paEmittenteId("00242200517")).isNull();
        assertThat(lookup.unresolved()).isEqualTo(1);
    }

    @Test
    void unIdAlLimiteDelloSmallintVieneAccettato() {
        when(anagraficaService.resolvePspId(RUN, "ABI08811")).thenReturn((long) Short.MAX_VALUE);

        FdrAnagLookup lookup = resolver.resolve(List.of(riga(null, "ABI08811", null)), RUN);

        assertThat(lookup.pspId("ABI08811")).isEqualTo(Short.MAX_VALUE);
        assertThat(lookup.unresolved()).isZero();
    }

    /**
     * Un guasto del registro non arriva mai al chiamante, e il perché vale più del come.
     *
     * <p>Nel percorso SERT un errore anagrafico è fail-fast e non costa niente: il checkpoint non
     * avanza e la finestra si rilegge. <strong>In FDR rileggere significa riscrivere</strong> — la
     * scrittura è un INSERT fedele senza deduplica — quindi un guasto che rendesse ritentabile la
     * giornata raddoppierebbe tutte le righe già committate, e nessun contatore se ne accorgerebbe
     * perché X ed N tornerebbero comunque a combaciare.
     */
    @Test
    void unGuastoDelRegistroNonFermaLaScrittura() {
        when(anagraficaService.resolvePaEmittenteId(RUN, "00242200517"))
                .thenThrow(new IllegalStateException("registro irraggiungibile"));
        when(anagraficaService.resolvePspId(RUN, "ABI08811")).thenReturn(17L);

        FdrAnagLookup lookup = resolver.resolve(
                List.of(riga("00242200517", "ABI08811", null)), RUN);

        assertThat(lookup.paEmittenteId("00242200517")).isNull();
        assertThat(lookup.pspId("ABI08811"))
                .as("il guasto su un tipo non deve impedire gli altri")
                .isEqualTo((short) 17);
        assertThat(lookup.unresolved()).isEqualTo(1);
        assertThat(lookup.hasUnresolved()).isTrue();
    }

    @Test
    void nessunPercorsoSollevaVersoIlChiamante() {
        when(anagraficaService.resolvePaEmittenteId(anyString(), any()))
                .thenThrow(new RuntimeException("giu'"));
        when(anagraficaService.resolvePspId(anyString(), any()))
                .thenThrow(new RuntimeException("giu'"));
        when(anagraficaService.resolveIntermediarioPspId(anyString(), any()))
                .thenThrow(new RuntimeException("giu'"));

        assertThatCode(() -> resolver.resolve(
                List.of(riga("00242200517", "ABI08811", "04774801007")), RUN))
                .doesNotThrowAnyException();
    }

    @Test
    void unBatchVuotoONulloNonInterrogaNulla() {
        assertThat(resolver.resolve(List.of(), RUN)).isSameAs(FdrAnagLookup.EMPTY);
        assertThat(resolver.resolve(null, RUN)).isSameAs(FdrAnagLookup.EMPTY);
        verify(anagraficaService, never()).resolvePaEmittenteId(anyString(), any());
    }

    /** Il risolutore inerte dei test di scrittura non deve risolvere nulla. */
    @Test
    void ilRisolutoreInerteLasciaTuttiGliIdNulli() {
        FdrAnagLookup lookup = FdrAnagraficaResolver.NONE.resolve(
                List.of(riga("00242200517", "ABI08811", "04774801007")), RUN);

        assertThat(lookup.paEmittenteId("00242200517")).isNull();
        assertThat(lookup.pspId("ABI08811")).isNull();
        assertThat(lookup.unresolved()).isZero();
    }
}

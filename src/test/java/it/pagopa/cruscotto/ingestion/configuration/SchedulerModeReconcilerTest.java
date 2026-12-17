package it.pagopa.cruscotto.ingestion.configuration;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import it.pagopa.cruscotto.ingestion.fdr.config.FdrProperties;
import it.pagopa.cruscotto.ingestion.massivesearch.config.MassiveSearchProperties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.quartz.JobDetail;
import org.quartz.JobKey;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Verifica la riconciliazione del job store persistente con gli interruttori attivi.
 *
 * <p>Il punto dell'intera classe e' l'<strong>indipendenza</strong>: tre sottosistemi, tre
 * interruttori, e spegnerne uno non deve togliere i job degli altri due. Prima un unico
 * {@code app.mode} li accoppiava, e i job di manutenzione seguivano la sorte dell'ingestione.</p>
 */
class SchedulerModeReconcilerTest {

    private final Scheduler scheduler = mock(Scheduler.class);

    private ListAppender<ILoggingEvent> appender;
    private Logger logger;

    @BeforeEach
    void captureLog() {
        logger = (Logger) LoggerFactory.getLogger(SchedulerModeReconciler.class);
        appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
    }

    @AfterEach
    void releaseLog() {
        logger.detachAppender(appender);
    }

    private List<String> messaggi() {
        return appender.list.stream().map(ILoggingEvent::getFormattedMessage).toList();
    }

    private SchedulerModeReconciler reconciler(boolean schedulerEnabled, boolean ingestion,
                                               boolean fdr, boolean massiveSearch)
            throws SchedulerException {
        return reconciler(schedulerEnabled, ingestion, true, fdr, massiveSearch);
    }

    private SchedulerModeReconciler reconciler(boolean schedulerEnabled, boolean ingestion,
                                               boolean maintenance, boolean fdr, boolean massiveSearch)
            throws SchedulerException {
        when(scheduler.deleteJob(any())).thenReturn(true);
        AppModeProperties props = new AppModeProperties();
        props.setSchedulerEnabled(schedulerEnabled);
        props.setIngestionEnabled(ingestion);
        props.setMaintenanceEnabled(maintenance);
        FdrProperties fdrProperties = new FdrProperties();
        fdrProperties.setEnabled(fdr);
        MassiveSearchProperties massiveSearchProperties = new MassiveSearchProperties();
        massiveSearchProperties.getScheduler().setEnabled(massiveSearch);
        return new SchedulerModeReconciler(scheduler, props, fdrProperties, massiveSearchProperties);
    }

    private void nonPotati(List<String> nomi) throws SchedulerException {
        for (String name : nomi) {
            verify(scheduler, never()).deleteJob(JobKey.jobKey(name));
        }
    }

    private void potati(List<String> nomi) throws SchedulerException {
        for (String name : nomi) {
            verify(scheduler).deleteJob(JobKey.jobKey(name));
        }
    }

    /**
     * <strong>E' il test che ancora la ragione della modifica.</strong>
     *
     * <p>Con ingestione, FDR e ricerca massiva tutti spenti, i sei job di manutenzione non vengono
     * toccati: rispondono soltanto al proprio interruttore. Prima stavano nel gruppo
     * dell'ingestione, quindi spegnere l'ingestione per fare spazio sul database portava via anche
     * {@code stagingErrorCleanupJob} — cioe' il job che pota {@code STG_INGEST_ERROR}, la tabella
     * che ha gia' mandato un ambiente in sola lettura. Nessun errore lo segnalava: i job sparivano
     * dal job store e basta.</p>
     *
     * <p>Che la manutenzione sia <em>spegnibile</em> non indebolisce l'invariante: va spenta per
     * una decisione esplicita, mai trascinata da un altro interruttore.</p>
     */
    @Test
    void laManutenzioneNonSegueGliAltriInterruttori() throws Exception {
        reconciler(true, false, false, false).afterSingletonsInstantiated();

        nonPotati(SchedulerModeReconciler.HOUSEKEEPING_JOB_NAMES);
    }

    /**
     * Il proprio interruttore invece la pota, e non tocca nient'altro.
     *
     * <p>E' la combinazione che il toggle deve poter esprimere: un ambiente dove l'ingestione e'
     * ferma per scelta e la manutenzione non ha quasi nulla da fare, con in piu' la
     * riconciliazione delle anagrafiche che contro una master ADX vuota cancellerebbe l'intero
     * registro.</p>
     */
    @Test
    void laManutenzioneVienePotataDalProprioInterruttore() throws Exception {
        reconciler(true, false, false, true, true).afterSingletonsInstantiated();

        potati(SchedulerModeReconciler.HOUSEKEEPING_JOB_NAMES);
        nonPotati(SchedulerModeReconciler.FDR_JOB_NAMES);
        nonPotati(List.of(SchedulerModeReconciler.MASSIVE_SEARCH_SCANNER_JOB));
    }

    /**
     * Il verso che conta davvero: spegnere la manutenzione non porta via l'ingestione.
     *
     * <p>E' la combinazione pericolosa — si ingerisce e non si pota — ed e' <strong>permessa di
     * proposito</strong>: per una finestra breve puo' servire. Il presidio e' un {@code WARN}
     * all'avvio, non un divieto, e un divieto sarebbe peggio perche' impedirebbe una
     * configurazione legittima per proteggere da una dimenticanza.</p>
     */
    @Test
    void spegnereLaManutenzioneNonToccaLIngestione() throws Exception {
        reconciler(true, true, false, true, true).afterSingletonsInstantiated();

        potati(SchedulerModeReconciler.HOUSEKEEPING_JOB_NAMES);
        nonPotati(SchedulerModeReconciler.INGESTION_JOB_NAMES);
    }

    /**
     * Il riepilogo esce <strong>anche quando non c'e' niente da potare</strong>.
     *
     * <p>E' il caso che prima non lasciava traccia: con tutti gli interruttori accesi il reconciler
     * non emetteva una riga, quindi «ha girato e non aveva niente da fare» era indistinguibile da
     * «non ha girato». Quando il toggle sembra non aver avuto effetto, e' la prima domanda — e su
     * questo workflow il dubbio si e' gia' presentato.</p>
     */
    @Test
    void ilRiepilogoEsceAncheSenzaNienteDaPotare() throws Exception {
        reconciler(true, true, true, true, true).afterSingletonsInstantiated();

        verify(scheduler, never()).deleteJob(any());
        assertEquals(1, messaggi().size(), "una riga sola, non zero e non una per gruppo");
        assertTrue(messaggi().get(0).contains("Reconciled"), messaggi().toString());
    }

    /**
     * Potando piu' gruppi il riepilogo resta <strong>uno solo</strong>.
     *
     * <p>Prima usciva una volta per gruppo potato, cioe' fino a quattro righe quasi identiche
     * nello stesso avvio. Qui si spengono tre gruppi su quattro e si pretende un solo riepilogo,
     * oltre alle righe per singolo job rimosso che servono a sapere <em>cosa</em> e' sparito.</p>
     */
    @Test
    void piuGruppiPotatiProduconoUnSoloRiepilogo() throws Exception {
        reconciler(true, false, false, false, true).afterSingletonsInstantiated();

        long riepiloghi = messaggi().stream().filter(m -> m.contains("Reconciled")).count();
        assertEquals(1, riepiloghi, messaggi().toString());
    }

    /**
     * La combinazione pericolosa viene segnalata, e <strong>non bloccata</strong>.
     *
     * <p>Ingestione accesa con manutenzione spenta: lo staging cresce di migliaia di righe al
     * minuto e nessuno lo pota. E' permessa di proposito — per una finestra breve puo' servire —
     * quindi l'unico presidio e' questa riga. Senza di essa, chi riaccende la sola ingestione in
     * un ambiente dove la manutenzione e' spenta di default non ha modo di accorgersene.</p>
     */
    @Test
    void ingerireSenzaPotareVieneSegnalato() throws Exception {
        reconciler(true, true, false, true, true).afterSingletonsInstantiated();

        assertTrue(messaggi().stream().anyMatch(m -> m.contains("maintenance switched off")),
                messaggi().toString());
    }

    /** Nel caso normale quella segnalazione non deve comparire, o smetterebbe di significare qualcosa. */
    @Test
    void conLaManutenzioneAccesaNonCeNessunaSegnalazione() throws Exception {
        reconciler(true, true, true, true, true).afterSingletonsInstantiated();

        assertTrue(messaggi().stream().noneMatch(m -> m.contains("maintenance switched off")),
                messaggi().toString());
    }

    /**
     * Anche la pausa generale lascia una riga, ed e' la ragione per cui {@code summarise} viene
     * chiamato prima del {@code return}: un ambiente in pausa e uno in cui il reconciler non e'
     * mai partito si somiglierebbero troppo.
     *
     * <p>Gli interruttori scelti sono di proposito la <strong>combinazione pericolosa</strong> —
     * ingestione accesa, manutenzione spenta — perche' a scheduler fermo non si ingerisce e non si
     * pota: non c'e' niente da segnalare. Una riga sola, e non e' l'avvertimento. Protegge
     * l'ordine fra il {@code return} della pausa e la chiamata a
     * {@code warnIfIngestingWithoutMaintenance()}: invertirli produrrebbe un allarme per un
     * ambiente spento.</p>
     */
    @Test
    void laPausaGeneralePrecedeLAvvertimentoENonLoFaScattare() throws Exception {
        reconciler(false, true, false, true, true).afterSingletonsInstantiated();

        verify(scheduler, never()).deleteJob(any());
        assertEquals(1, messaggi().size(), messaggi().toString());
        assertTrue(messaggi().get(0).contains("paused"), messaggi().toString());
    }

    /**
     * La pausa generale vince anche sulla manutenzione, e <strong>non pota</strong>.
     *
     * <p>A scheduler spento il job store va lasciato intatto: e' una pausa, non una potatura, e
     * riaccendendo si deve ritrovare cio' che c'era. Vale per tutti i gruppi, manutenzione
     * compresa, anche quando il suo interruttore e' a {@code false}.</p>
     */
    @Test
    void aSchedulerSpentoNonSiPotaNienteNemmenoLaManutenzione() throws Exception {
        reconciler(false, false, false, false, false).afterSingletonsInstantiated();

        nonPotati(SchedulerModeReconciler.HOUSEKEEPING_JOB_NAMES);
        nonPotati(SchedulerModeReconciler.INGESTION_JOB_NAMES);
        nonPotati(SchedulerModeReconciler.FDR_JOB_NAMES);
    }

    @Test
    void spegnereLIngestioneNonToccaFdrNeLaRicercaMassiva() throws Exception {
        reconciler(true, false, true, true).afterSingletonsInstantiated();

        potati(SchedulerModeReconciler.INGESTION_JOB_NAMES);
        nonPotati(SchedulerModeReconciler.FDR_JOB_NAMES);
        nonPotati(List.of(SchedulerModeReconciler.MASSIVE_SEARCH_SCANNER_JOB));
    }

    /**
     * La combinazione che prima era <strong>inesprimibile</strong>: FDR acceso con l'ingestione ADX
     * spenta. E' quella che serve per lavorare su FDR senza far crescere le tabelle dell'ingestione,
     * ed e' la ragione per cui {@code fdr.enabled} non dipende piu' da {@code ingestionActive()}.
     */
    @Test
    void fdrPuoRestareAccesoConLIngestioneSpenta() throws Exception {
        reconciler(true, false, true, true).afterSingletonsInstantiated();

        nonPotati(SchedulerModeReconciler.FDR_JOB_NAMES);
    }

    @Test
    void spegnereFdrNonToccaLIngestione() throws Exception {
        reconciler(true, true, false, true).afterSingletonsInstantiated();

        potati(SchedulerModeReconciler.FDR_JOB_NAMES);
        nonPotati(SchedulerModeReconciler.INGESTION_JOB_NAMES);
    }

    /**
     * La manutenzione delle partizioni appartiene al gruppo FDR, e solo a quello.
     *
     * <p>Non e' "manutenzione" nel senso dei sei job che non vengono mai potati: quelli non scrivono
     * dato business e servono a tutti i sottosistemi, questo scrive DDL sulle tabelle FDR e i suoi
     * bean esistono solo con {@code fdr.enabled=true}. Con FDR spento il suo JobDetail durevole
     * resterebbe nello store a scattare contro un bean mai creato.
     *
     * <p>Il prezzo e' dichiarato nella Javadoc di {@code FDR_JOB_NAMES}: spegnere FDR ferma anche la
     * potatura delle sue partizioni. Non e' un rischio di crescita, perche' con FDR spento non si
     * scrive nulla.
     */
    @Test
    void laManutenzioneDellePartizioniSegueFdrENonLIngestione() throws Exception {
        String job = "fdrPartitionMaintenanceJob";
        assertTrue(SchedulerModeReconciler.FDR_JOB_NAMES.contains(job));
        assertFalse(SchedulerModeReconciler.INGESTION_JOB_NAMES.contains(job));
        assertFalse(SchedulerModeReconciler.HOUSEKEEPING_JOB_NAMES.contains(job));

        reconciler(true, false, true, true).afterSingletonsInstantiated();

        nonPotati(List.of(job));
    }

    @Test
    void conFdrSpentoLaManutenzioneDellePartizioniVienePotata() throws Exception {
        reconciler(true, true, false, true).afterSingletonsInstantiated();

        potati(List.of("fdrPartitionMaintenanceJob"));
    }

    /**
     * Lo scanner e' un JobDetail durevole come gli altri: senza potatura, spegnere la ricerca
     * massiva lascerebbe il suo trigger a scattare nello store. Il bean non viene piu' creato —
     * {@code @ConditionalOnProperty} — quindi sarebbe un errore a ogni scatto.
     */
    @Test
    void spegnereLaRicercaMassivaPotaIlSuoScanner() throws Exception {
        reconciler(true, true, true, false).afterSingletonsInstantiated();

        potati(List.of(SchedulerModeReconciler.MASSIVE_SEARCH_SCANNER_JOB));
        nonPotati(SchedulerModeReconciler.INGESTION_JOB_NAMES);
        nonPotati(SchedulerModeReconciler.FDR_JOB_NAMES);
    }

    @Test
    void tuttoAccesoNonPotaNiente() throws Exception {
        reconciler(true, true, true, true).afterSingletonsInstantiated();

        verify(scheduler, never()).deleteJob(any());
    }

    /**
     * La pausa generale non e' una potatura: il job store resta intatto, cosi' riaccendendo si
     * ritrova cio' che c'era. Vale anche con tutti gli altri interruttori spenti.
     */
    @Test
    void laPausaGeneraleLasciaIlJobStoreIntatto() throws Exception {
        reconciler(false, false, false, false).afterSingletonsInstantiated();

        verify(scheduler, never()).deleteJob(any());
    }

    /**
     * I due gruppi non devono sovrapporsi, e non e' pignoleria: un nome in entrambe le liste
     * significherebbe che un job di manutenzione viene potato insieme all'ingestione — cioe'
     * esattamente il difetto corretto, reintrodotto da una svista di copia-incolla.
     */
    @Test
    void iGruppiNonSiSovrappongono() {
        Set<String> intersezione = new HashSet<>(SchedulerModeReconciler.INGESTION_JOB_NAMES);
        intersezione.retainAll(SchedulerModeReconciler.HOUSEKEEPING_JOB_NAMES);

        assertTrue(intersezione.isEmpty(),
            "job presenti sia fra quelli dell'ingestione sia fra quelli di manutenzione: " + intersezione);

        List<String> tutti = new ArrayList<>(SchedulerModeReconciler.INGESTION_JOB_NAMES);
        tutti.addAll(SchedulerModeReconciler.HOUSEKEEPING_JOB_NAMES);
        tutti.addAll(SchedulerModeReconciler.FDR_JOB_NAMES);
        assertEquals(tutti.size(), new HashSet<>(tutti).size(), "nomi duplicati fra i gruppi: " + tutti);
    }

    /**
     * Ogni job registrato deve appartenere a un gruppo, e gli altri test di questa classe non
     * possono accorgersene: iterano sulle liste stesse, quindi un job nuovo dimenticato li lascia
     * tutti verdi.
     *
     * <p>E' gia' successo: {@code statisticsRefreshJob} fu aggiunto a {@code QuartzConfiguration}
     * senza finire qui, e in modalita' MASSIVE_SEARCH il suo trigger sopravviveva al cambio
     * facendo partire un ANALYZE su tutti i padri partizionati — proprio mentre l'ingestor si
     * credeva fermo.</p>
     *
     * <p><strong>Appartenere al gruppo della manutenzione e' una risposta valida</strong>, e vuol
     * dire «deliberatamente mai potato». La protezione resta: quello che il test impedisce e' che
     * un job nuovo non sia classificato <em>affatto</em>.</p>
     */
    @Test
    void ogniJobRegistratoAppartieneAUnGruppo() {
        Set<String> registrati = Arrays.stream(QuartzConfiguration.class.getDeclaredMethods())
            .filter(m -> JobDetail.class.equals(m.getReturnType()))
            .filter(m -> m.getParameterCount() == 0)
            // Convenzione verificata su tutti i JobDetail: withIdentity("xJob") <- metodo xJobDetail().
            .map(m -> m.getName().replaceAll("Detail$", ""))
            .collect(Collectors.toSet());

        assertFalse(registrati.isEmpty(), "nessun JobDetail trovato: convenzione di naming cambiata?");

        Set<String> classificati = new HashSet<>(SchedulerModeReconciler.INGESTION_JOB_NAMES);
        classificati.addAll(SchedulerModeReconciler.HOUSEKEEPING_JOB_NAMES);
        classificati.addAll(SchedulerModeReconciler.FDR_JOB_NAMES);
        classificati.add(SchedulerModeReconciler.MASSIVE_SEARCH_SCANNER_JOB);

        registrati.removeAll(classificati);
        assertTrue(registrati.isEmpty(),
            "job registrati ma non classificati in alcun gruppo: " + registrati);
    }
}

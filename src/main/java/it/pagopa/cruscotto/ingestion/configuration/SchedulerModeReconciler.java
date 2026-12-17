package it.pagopa.cruscotto.ingestion.configuration;

import it.pagopa.cruscotto.ingestion.fdr.config.FdrProperties;
import it.pagopa.cruscotto.ingestion.massivesearch.config.MassiveSearchProperties;
import it.pagopa.cruscotto.ingestion.util.LogDetails;
import it.pagopa.cruscotto.ingestion.util.LogFields;
import it.pagopa.cruscotto.ingestion.util.MdcScope;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.quartz.JobKey;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.stereotype.Component;

/**
 * Allinea il job store Quartz persistente agli interruttori attivi, all'avvio.
 *
 * <p>Il job store JDBC e' condiviso e durevole: i trigger pianificati da un avvio precedente
 * sopravvivono a un redeploy e continuerebbero a scattare a prescindere da cio' che questo avvio
 * registra. <strong>Senza questa classe spegnere un sottosistema non avrebbe effetto</strong> —
 * e' il difetto che il toggle ha gia' avuto: si cambiava configurazione, la pipeline passava
 * verde, e i job continuavano a girare.</p>
 *
 * <h2>Un gruppo per interruttore</h2>
 *
 * <p>Ogni gruppo ha il proprio interruttore e viene potato quando quello e' spento, senza che gli
 * altri ne risentano:</p>
 * <ul>
 *   <li>{@link #INGESTION_JOB_NAMES} &rarr; {@code app.ingestion-enabled};</li>
 *   <li>{@link #HOUSEKEEPING_JOB_NAMES} &rarr; {@code app.maintenance-enabled};</li>
 *   <li>{@link #FDR_JOB_NAMES} &rarr; {@code fdr.enabled};</li>
 *   <li>{@link #MASSIVE_SEARCH_SCANNER_JOB} &rarr; {@code massive-search.scheduler.enabled}.</li>
 * </ul>
 *
 * <p>L'indipendenza e' il punto, non la simmetria. Il difetto che ha portato a questa forma era un
 * unico interruttore che accoppiava ingestione e manutenzione: spegnere l'ingestione per fare
 * spazio sul database portava via anche {@code stagingErrorCleanupJob}, cioe' il job che lo spazio
 * lo libera, e nessun errore lo segnalava. Separarli non toglie il controllo sulla manutenzione —
 * resta spegnibile — ma pretende che sia una decisione, non un effetto collaterale.</p>
 *
 * <p>Di quell'accoppiamento resta una sola traccia, come <strong>avvertimento e non come
 * vincolo</strong>: ingestione accesa con manutenzione spenta viene segnalata a {@code WARN}
 * all'avvio. Vedi {@link #warnIfIngestingWithoutMaintenance()}.</p>
 *
 * <p>Gira prima che lo scheduler parta (e' uno {@link SmartInitializingSingleton}), quindi i
 * trigger obsoleti vengono tolti prima di poter scattare. {@link Scheduler#deleteJob} rimuove
 * anche i trigger del job ed e' un no-op quando il job non c'e': l'operazione e' idempotente e si
 * puo' eseguire su ogni nodo del cluster. A scheduler spento il job store viene lasciato
 * <strong>intatto</strong> — e' una pausa, non una potatura, e riaccendendolo si ritrova ciò che
 * c'era.</p>
 */
@Slf4j
@Component
public class SchedulerModeReconciler implements SmartInitializingSingleton {

    /**
     * I job che ingeriscono da ADX e scrivono righe business.
     *
     * <p>Sono questi, e <strong>solo</strong> questi, a far crescere il database: e' il gruppo che
     * si spegne quando lo spazio stringe o durante un rilascio. Devono combaciare con le identita'
     * dei JobDetail registrati in {@link QuartzConfiguration}.</p>
     */
    static final List<String> INGESTION_JOB_NAMES = List.of(
        "positionImportJob", "positionTokensImportJob", "positionTransfersImportJob",
        "extraInfoImportJob", "eventsWfImportJob", "reconciliationJob");

    /**
     * I job di manutenzione e di arricchimento, potati su {@code app.maintenance-enabled}.
     *
     * <p>Nessuno di questi scrive dato business. Quattro cancellano — partizioni di staging
     * scadute, righe vecchie dell'execution log, metadati di Spring Batch, token esauriti — e
     * {@code statisticsRefreshJob} esegue {@code ANALYZE}: sul database fanno spazio, non lo
     * consumano. {@code anagDescriptionImportJob} riempie le descrizioni delle anagrafiche, che
     * servono sia alla ricerca massiva sia a FDR: legarlo all'ingestione ADX avrebbe lasciato
     * senza descrizioni i codici che <strong>FDR</strong> registra.</p>
     *
     * <p>Serviti da tutti i sottosistemi, quindi <strong>non seguono nessuno di essi</strong>: e'
     * per questo che hanno un interruttore proprio invece di stare in uno degli altri gruppi.</p>
     *
     * <h2>Cosa si perde spegnendoli, oltre alla potatura</h2>
     *
     * <p>{@code anagDescriptionImportJob} non e' solo arricchimento: contiene la riconciliazione
     * che <strong>cancella</strong> dalle anagrafiche i codici PA assenti dalla master ADX
     * ({@code ingestion.anag-description.pa-emittente-reconcile-delete}). Contro una master vuota
     * quel ramo cancella tutto, quindi spegnere questo gruppo lo ferma — effetto desiderabile dove
     * la master non e' popolata, ma e' una conseguenza da conoscere, non lo scopo
     * dell'interruttore.</p>
     *
     * <p>Un test strutturale pretende che nessun nome compaia anche nel gruppo dell'ingestione.</p>
     */
    static final List<String> HOUSEKEEPING_JOB_NAMES = List.of(
        "anagDescriptionImportJob", "tokenRegistryCleanupJob", "stagingErrorCleanupJob",
        "batchMetadataCleanupJob", "executionLogCleanupJob", "statisticsRefreshJob");

    /**
     * I job FDR, potati sul proprio interruttore e <strong>soltanto</strong> su quello.
     *
     * <p>Prima dipendevano anche dall'ingestione ADX, e questo rendeva inesprimibile la
     * combinazione «FDR acceso, ingestione spenta» — che e' precisamente quella che serve per
     * lavorare su FDR senza far crescere le tabelle dell'ingestione.</p>
     *
     * <p>La potatura resta indispensabile: il job store e' persistente, quindi spegnere la feature
     * lascerebbe quattro job durevoli e i loro trigger a scattare contro bean che non vengono piu'
     * creati. Il guasto sarebbe uno stack trace al minuto su un nodo convinto che FDR sia spento.</p>
     *
     * <p>Il quarto, {@code fdrPartitionMaintenanceJob}, e' la manutenzione delle partizioni delle
     * due tabelle business: vive qui e non fra i job di manutenzione perche' agisce su tabelle che
     * esistono solo con FDR, quindi con FDR spento non ha nulla su cui lavorare. La conseguenza
     * va saputa: spegnere FDR per fare spazio non fa eseguire la retention delle sue partizioni,
     * e nessun errore lo segnala. Con FDR spento non cresce niente, quindi il costo e' non
     * recuperare spazio, non consumarne.</p>
     */
    static final List<String> FDR_JOB_NAMES = List.of(
        "fdrDailyJob", "fdrCommandPollerJob", "fdrRetryPollerJob", "fdrPartitionMaintenanceJob");

    /** Deve combaciare con l'identita' del JobDetail in {@code MassiveSearchSchedulerConfiguration}. */
    static final String MASSIVE_SEARCH_SCANNER_JOB = "massiveSearchExecutionScannerJob";

    private final Scheduler scheduler;
    private final AppModeProperties appModeProperties;
    private final FdrProperties fdrProperties;
    private final MassiveSearchProperties massiveSearchProperties;

    public SchedulerModeReconciler(Scheduler scheduler, AppModeProperties appModeProperties,
                                   FdrProperties fdrProperties,
                                   MassiveSearchProperties massiveSearchProperties) {
        this.scheduler = scheduler;
        this.appModeProperties = appModeProperties;
        this.fdrProperties = fdrProperties;
        this.massiveSearchProperties = massiveSearchProperties;
    }

    @Override
    public void afterSingletonsInstantiated() {
        if (!appModeProperties.isSchedulerEnabled()) {
            // Pausa generale: non gira niente comunque, e il job store resta com'e' per quando si
            // riaccende. Potare qui sarebbe distruttivo senza alcun guadagno.
            summarise(0, true);
            return;
        }
        int removed = 0;
        if (!appModeProperties.isIngestionEnabled()) {
            removed += prune(INGESTION_JOB_NAMES, "ingestion");
        }
        if (!appModeProperties.isMaintenanceEnabled()) {
            removed += prune(HOUSEKEEPING_JOB_NAMES, "maintenance");
        }
        warnIfIngestingWithoutMaintenance();
        if (!fdrProperties.isEnabled()) {
            removed += prune(FDR_JOB_NAMES, "fdr");
        }
        if (!massiveSearchProperties.getScheduler().isEnabled()) {
            // Simmetrico agli altri, e non e' pedanteria: lo scanner e' un JobDetail durevole,
            // quindi senza potatura spegnere la ricerca massiva lascerebbe il suo trigger a
            // scattare nello store esattamente come accadrebbe a FDR.
            removed += prune(List.of(MASSIVE_SEARCH_SCANNER_JOB), "massive-search-scanner");
        }
        summarise(removed, false);
    }

    /**
     * Il riepilogo di fine riconciliazione, emesso <strong>sempre</strong>.
     *
     * <p>Prima questa riga usciva una volta per gruppo potato, quindi: quattro righe quasi identiche
     * quando si spegneva tutto, e <strong>nessuna</strong> quando era tutto acceso. Proprio il caso
     * normale non lasciava traccia, e «il reconciler ha girato e non aveva niente da fare» era
     * indistinguibile da «il reconciler non ha girato» — che e' la prima domanda quando il toggle
     * sembra non aver avuto effetto, ed e' un dubbio che su questo workflow si e' gia' presentato.</p>
     *
     * <p>Una riga sola, con lo stato dei quattro interruttori: non e' invasiva (una per avvio) ed e'
     * l'unico punto in cui quello stato e' osservabile, visto che gli interruttori si leggono
     * all'avvio e non cambiano piu'.</p>
     */
    private void summarise(int removed, boolean paused) {
        try (MdcScope phase = MdcScope.phase("SCHEDULER_MODE_RECONCILED");
             LogDetails details = LogDetails.open()
                     .with("scheduler_enabled", appModeProperties.isSchedulerEnabled())
                     .with("ingestion_enabled", appModeProperties.isIngestionEnabled())
                     .with("maintenance_enabled", appModeProperties.isMaintenanceEnabled())
                     .with("fdr_enabled", fdrProperties.isEnabled())
                     .with("massive_search_enabled", massiveSearchProperties.getScheduler().isEnabled())
                     .with("removed_jobs", removed)) {
            if (paused) {
                // Non e' un errore ne' una potatura: lo si dice perche' altrimenti un ambiente in
                // pausa e uno con il reconciler mai partito si somigliano troppo.
                log.info("Left the job store untouched: the scheduler is paused");
            } else {
                log.info("Reconciled the scheduler with the active switches");
            }
        }
    }

    /**
     * Segnala la combinazione che ha gia' riempito un ambiente: si ingerisce e non si pota.
     *
     * <p>L'ingestione scrive in {@code STG_INGEST_ERROR} a ritmo di migliaia di righe al minuto, e
     * con la manutenzione spenta nessuno tronca piu' le partizioni scadute: lo spazio sale finche'
     * il server non passa in sola lettura. <strong>Non la impediamo</strong>, perche' per una
     * finestra breve puo' essere voluta — non far girare {@code ANALYZE} durante un backfill, per
     * esempio — ma l'errore tipico e' arrivarci per dimenticanza, riaccendendo la sola ingestione
     * dal toggle e lasciando la manutenzione al valore spento dell'ambiente.</p>
     *
     * <p>A {@code WARN} e non a {@code ERROR}: nulla si e' rotto, e lo standard di logging riserva
     * {@code ERROR} alle anomalie bloccanti. Una riga sola, all'avvio.</p>
     */
    private void warnIfIngestingWithoutMaintenance() {
        if (!appModeProperties.isIngestionEnabled() || appModeProperties.isMaintenanceEnabled()) {
            return;
        }
        // Gli attributi si leggono dalle proprieta' e non si cablano a true/false: se un domani la
        // guardia cambiasse, un valore cablato racconterebbe una cosa diversa da quella accaduta.
        try (MdcScope phase = MdcScope.phase("SCHEDULER_MODE_RISKY_COMBINATION");
             LogDetails details = LogDetails.open()
                     .with("ingestion_enabled", appModeProperties.isIngestionEnabled())
                     .with("maintenance_enabled", appModeProperties.isMaintenanceEnabled())) {
            log.warn("Scheduled ADX ingestion with maintenance switched off: staging and execution "
                    + "log will grow unpruned");
        }
    }

    /** @return quanti job sono stati effettivamente rimossi dal job store. */
    private int prune(List<String> jobNames, String label) {
        int removed = 0;
        for (String name : jobNames) {
            try {
                if (scheduler.deleteJob(JobKey.jobKey(name))) {
                    removed++;
                    try (MdcScope phase = MdcScope.phase("SCHEDULER_MODE_PRUNE");
                         LogDetails details = LogDetails.open()
                                 .with("group", label)
                                 .with("job_name", name)) {
                        log.info("Removed a job whose subsystem is switched off");
                    }
                }
            } catch (SchedulerException e) {
                try (MdcScope phase = MdcScope.phase("SCHEDULER_MODE_PRUNE_FAILED");
                     LogDetails details = LogDetails.open()
                             .with("group", label)
                             .with("job_name", name)
                             .with(LogFields.ERROR_DETAIL, e.getMessage())) {
                    log.warn("Could not remove a job whose subsystem is switched off", e);
                }
            }
        }
        return removed;
    }
}

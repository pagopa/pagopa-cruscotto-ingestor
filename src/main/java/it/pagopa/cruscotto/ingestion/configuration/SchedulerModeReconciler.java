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
 * <h2>Un gruppo per interruttore, e uno che non si pota mai</h2>
 *
 * <p>Ogni sottosistema ha il proprio interruttore e viene potato quando quello e' spento, senza
 * che gli altri due ne risentano:</p>
 * <ul>
 *   <li>{@link #INGESTION_JOB_NAMES} &rarr; {@code app.ingestion-enabled};</li>
 *   <li>{@link #FDR_JOB_NAMES} &rarr; {@code fdr.enabled};</li>
 *   <li>{@link #MASSIVE_SEARCH_SCANNER_JOB} &rarr; {@code massive-search.scheduler.enabled}.</li>
 * </ul>
 *
 * <p>{@link #HOUSEKEEPING_JOB_NAMES} non compare: <strong>non viene potato da niente</strong> e
 * gira sempre, con lo scheduler acceso. La ragione e' il difetto che questa simmetria corregge —
 * quei job stavano nel gruppo dell'ingestione, quindi spegnere l'ingestione per fare spazio sul
 * database spegneva anche {@code stagingErrorCleanupJob}, cioe' il job che lo spazio lo libera.
 * Sono housekeeping e servono a tutti e tre i sottosistemi: non hanno ragione di seguire la sorte
 * di uno solo.</p>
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
     * I job di manutenzione e di arricchimento: <strong>non si potano mai</strong>.
     *
     * <p>Nessuno di questi scrive dato business. Quattro cancellano — partizioni di staging
     * scadute, righe vecchie dell'execution log, metadati di Spring Batch, token esauriti — e
     * {@code statisticsRefreshJob} esegue {@code ANALYZE}: sul database fanno spazio, non lo
     * consumano. {@code anagDescriptionImportJob} riempie le descrizioni delle anagrafiche, che
     * servono sia alla ricerca massiva sia a FDR: legarlo all'ingestione ADX avrebbe lasciato
     * senza descrizioni i codici che <strong>FDR</strong> registra.</p>
     *
     * <p>La lista esiste per essere leggibile e verificabile, non per essere potata: un test
     * strutturale pretende che nessun nome compaia anche nel gruppo dell'ingestione.</p>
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
            return;
        }
        if (!appModeProperties.isIngestionEnabled()) {
            prune(INGESTION_JOB_NAMES, "ingestion");
        }
        if (!fdrProperties.isEnabled()) {
            prune(FDR_JOB_NAMES, "fdr");
        }
        if (!massiveSearchProperties.getScheduler().isEnabled()) {
            // Simmetrico agli altri due, e non e' pedanteria: lo scanner e' un JobDetail durevole,
            // quindi senza potatura spegnere la ricerca massiva lascerebbe il suo trigger a
            // scattare nello store esattamente come accadrebbe a FDR.
            prune(List.of(MASSIVE_SEARCH_SCANNER_JOB), "massive-search-scanner");
        }
    }

    private void prune(List<String> jobNames, String label) {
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
        try (MdcScope phase = MdcScope.phase("SCHEDULER_MODE_RECONCILED");
             LogDetails details = LogDetails.open()
                     .with("group", label)
                     .with("ingestion_enabled", appModeProperties.isIngestionEnabled())
                     .with("fdr_enabled", fdrProperties.isEnabled())
                     .with("removed_jobs", removed)) {
            log.info("Reconciled the scheduler with the active switches");
        }
    }
}

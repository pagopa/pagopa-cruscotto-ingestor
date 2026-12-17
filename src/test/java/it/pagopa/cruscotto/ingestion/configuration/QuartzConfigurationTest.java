package it.pagopa.cruscotto.ingestion.configuration;

import it.pagopa.cruscotto.ingestion.config.DbSchemaConfig;
import it.pagopa.cruscotto.ingestion.entity.EntityName;
import it.pagopa.cruscotto.ingestion.fdr.config.FdrProperties;
import it.pagopa.cruscotto.ingestion.ingestor.IngestionConfig;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.quartz.CronTrigger;
import org.quartz.DisallowConcurrentExecution;
import org.quartz.JobDetail;
import org.quartz.Trigger;

import java.util.List;
import java.util.Properties;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Blocca le due proprieta' Quartz da cui dipende la correttezza del deploy a piu' pod, e la
 * registrazione dei job FDR.
 *
 * <p><strong>Perche' valgono un test dedicato.</strong> Sono righe di configurazione il cui effetto
 * non si vede ne' in sviluppo (un pod solo) ne' in una suite: con un pod il comportamento e'
 * identico che siano impostate o no. Si manifestano in produzione, dove sono tre, e si manifestano
 * come <em>doppia esecuzione</em> — cioe' come dati duplicati, non come un errore. Il commento nel
 * codice le spiega, ma un commento non impedisce a nessuno di cambiare il valore.</p>
 *
 * <ul>
 *   <li>{@code isClustered=false} farebbe partire ogni trigger su <strong>tutti e tre</strong> i
 *       pod contemporaneamente: ogni finestra ingerita tre volte, e il
 *       {@code @DisallowConcurrentExecution} non protegge, perche' vale per JVM.</li>
 *   <li>{@code instanceId} non univoco farebbe registrare tutti i nodi sotto lo stesso id in
 *       {@code QRTZ_SCHEDULER_STATE}: il cluster manager non li distingue piu', il recupero al
 *       riavvio puo' rilanciare trigger ancora in corso su un altro pod, e il rilevamento dei nodi
 *       morti smette di funzionare. {@code AUTO} lascia derivare a Quartz un id univoco per pod.</li>
 * </ul>
 */
class QuartzConfigurationTest {

    private Properties props;

    @BeforeEach
    void setUp() {
        props = configurationWith(new FdrProperties()).quartzProperties();
    }

    @Test
    void loSchedulerEclusterizzato() {
        assertEquals("true", props.getProperty("org.quartz.jobStore.isClustered"),
                "senza clustering ogni trigger partirebbe su tutti i pod: stessa finestra ingerita N volte");
    }

    @Test
    void ogniNodoEsponeUnInstanceIdUnivoco() {
        assertEquals("AUTO", props.getProperty("org.quartz.scheduler.instanceId"),
                "con un instanceId fisso i pod non sono distinguibili in QRTZ_SCHEDULER_STATE: "
                        + "il recovery al riavvio puo' rilanciare trigger ancora in corso altrove");
    }

    /** Il prefisso deve portare lo schema: senza, Quartz cercherebbe le QRTZ_* nel search_path. */
    @Test
    void ilPrefissoDelleTabellePortaLoSchema() {
        assertEquals("cruscotto.QRTZ_", props.getProperty("org.quartz.jobStore.tablePrefix"));
    }

    /** Un pool a zero thread avvierebbe lo scheduler senza che nessun job possa mai girare. */
    @Test
    void ilPoolHaAlmenoUnThread() {
        int threadCount = Integer.parseInt(props.getProperty("org.quartz.threadPool.threadCount"));

        assertTrue(threadCount >= 1, "threadCount deve essere almeno 1, trovato " + threadCount);
    }

    // ─── FDR ─────────────────────────────────────────────────────────────────────

    /**
     * Il default e' il comportamento di oggi: un ambiente che non sa nulla di {@code fdr.*} non
     * deve ritrovarsi job nuovi.
     *
     * <p>Vale anche al livello sotto, ed e' la parte meno ovvia: i bean dei tre job sono
     * {@code @ConditionalOnProperty}, quindi a feature spenta non esistono. Un trigger registrato
     * lo stesso punterebbe a un job che Quartz non riesce a istanziare.
     */
    @Test
    void aFeatureSpentaNessunJobFdrEregistrato() {
        QuartzConfiguration configuration = configurationWith(new FdrProperties());

        assertThat(namesOf(configuration.buildJobDetails())).doesNotContain("fdrDailyJob",
                "fdrCommandPollerJob", "fdrRetryPollerJob", "fdrPartitionMaintenanceJob");
        assertThat(triggerNamesOf(configuration)).doesNotContain("fdrDailyTrigger",
                "fdrCommandPollerTrigger", "fdrRetryPollerTrigger", "fdrPartitionMaintenanceTrigger");
    }

    /**
     * Accendere FDR non accende da solo i tre scheduler: ciascuno ha il proprio interruttore.
     *
     * <p>Serve per poter attivare l'ingestione senza il poller dei comandi, o il contrario, senza
     * dover spegnere l'intera feature.
     */
    @Test
    void laFeatureAccesaNonAccendeDaSolaITreScheduler() {
        FdrProperties properties = new FdrProperties();
        properties.setEnabled(true);

        assertThat(triggerNamesOf(configurationWith(properties)))
                .doesNotContain("fdrDailyTrigger", "fdrCommandPollerTrigger",
                        "fdrRetryPollerTrigger");
    }

    @Test
    void ogniSchedulerFdrSiAccendeDaSolo() {
        assertThat(triggerNamesOf(configurationWith(fdrWith(true, false, false))))
                .contains("fdrDailyTrigger")
                .doesNotContain("fdrCommandPollerTrigger", "fdrRetryPollerTrigger");
        assertThat(triggerNamesOf(configurationWith(fdrWith(false, true, false))))
                .contains("fdrCommandPollerTrigger")
                .doesNotContain("fdrDailyTrigger", "fdrRetryPollerTrigger");
        assertThat(triggerNamesOf(configurationWith(fdrWith(false, false, true))))
                .contains("fdrRetryPollerTrigger")
                .doesNotContain("fdrDailyTrigger", "fdrCommandPollerTrigger");
    }

    @Test
    void ilCronDelDailyVieneDallaConfigurazione() {
        FdrProperties properties = fdrWith(true, false, false);
        properties.getDaily().setCron("0 */2 * * * ?");

        CronTrigger trigger = (CronTrigger) triggerNamed(configurationWith(properties),
                "fdrDailyTrigger");

        assertThat(trigger.getCronExpression()).isEqualTo("0 */2 * * * ?");
    }

    /**
     * Il fuso e' esplicito, e deve restarlo.
     *
     * <p>Senza, Quartz userebbe quello della JVM: "le 05:00" diventerebbe un orario che dipende
     * dall'immagine di base del container e che puo' cambiare a un aggiornamento, senza che nulla
     * lo segnali. Per un'elaborazione che deve stare dopo la pubblicazione dei file e prima
     * dell'orario di lavoro, un'ora di scarto conta.
     */
    @Test
    void iTriggerFdrPortanoUnFusoEsplicito() {
        FdrProperties properties = fdrWith(true, true, true);
        properties.getDaily().setTimezone("Europe/Rome");
        QuartzConfiguration configuration = configurationWith(properties);

        for (String name : List.of("fdrDailyTrigger", "fdrCommandPollerTrigger",
                "fdrRetryPollerTrigger")) {
            CronTrigger trigger = (CronTrigger) triggerNamed(configuration, name);
            assertThat(trigger.getTimeZone())
                    .as("fuso del trigger %s", name)
                    .isEqualTo(TimeZone.getTimeZone("Europe/Rome"));
        }
    }

    /**
     * Il poller dei retry ha un cron suo, distinto dall'intervallo fra due tentativi.
     *
     * <p>Il trigger governa <em>ogni quanto si guarda</em>, l'intervallo <em>quanto si aspetta</em>,
     * e sono due decisioni diverse. L'asserzione non cabla la durata — e' una scelta del cliente,
     * oggi mezz'ora — ma pretende che le due non coincidano: un poller alla stessa cadenza
     * dell'intervallo trasformerebbe l'attesa in un ritardo medio di mezzo intervallo.
     */
    @Test
    void ilPollerDeiRetryHaUnCronDistintoDallIntervallo() {
        FdrProperties properties = fdrWith(false, false, true);

        CronTrigger trigger = (CronTrigger) triggerNamed(configurationWith(properties),
                "fdrRetryPollerTrigger");

        assertThat(trigger.getCronExpression()).isEqualTo(properties.getRetry().getPollCron());
        assertThat(properties.getRetry().getInterval())
                .isEqualTo(new FdrProperties().getRetry().getInterval());
        assertThat(trigger.getCronExpression())
                .as("il poll deve essere piu' fitto dell'intervallo, non uguale")
                .isNotEqualTo("0 */" + properties.getRetry().getInterval().toMinutes()
                        + " * * * ?");
    }

    /**
     * Nomi distinti, su tutto lo scheduler.
     *
     * <p>Quartz identifica job e trigger per nome e gruppo: due omonimi non danno un errore, il
     * secondo <strong>sostituisce</strong> il primo — e con {@code setOverwriteExistingJobs(true)}
     * lo fa anche fra un deploy e l'altro. Il risultato sarebbe un job che smette di girare senza
     * che nulla lo dica.
     */
    @Test
    void nomiDiJobETriggerSonoTuttiDistinti() {
        QuartzConfiguration configuration = configurationWith(fdrWith(true, true, true));

        assertThat(namesOf(configuration.buildJobDetails())).doesNotHaveDuplicates();
        assertThat(triggerNamesOf(configuration)).doesNotHaveDuplicates();
    }

    /**
     * Ogni job FDR vieta la sovrapposizione con se stesso.
     *
     * <p>In DEV il cron del DAILY e' di un paio di minuti e una giornata ne dura di piu': senza,
     * due esecuzioni sulla stessa giornata si sovrapporrebbero regolarmente. Il cluster non basta —
     * impedisce che due <em>pod</em> ricevano lo stesso scatto, non che due scatti successivi si
     * accavallino sullo stesso pod.
     */
    @Test
    void iJobFdrNonSiSovrappongonoASeStessi() {
        for (Class<?> job : List.of(
                it.pagopa.cruscotto.ingestion.fdr.scheduler.QuartzFdrDailyJob.class,
                it.pagopa.cruscotto.ingestion.fdr.scheduler.QuartzFdrCommandPollerJob.class,
                it.pagopa.cruscotto.ingestion.fdr.scheduler.QuartzFdrRetryPollerJob.class,
                it.pagopa.cruscotto.ingestion.fdr.scheduler.QuartzFdrPartitionMaintenanceJob.class)) {
            assertThat(job.isAnnotationPresent(DisallowConcurrentExecution.class))
                    .as("%s senza @DisallowConcurrentExecution", job.getSimpleName())
                    .isTrue();
        }
    }

    /**
     * I job FDR sono durevoli: esistono anche quando nessun trigger li punta.
     *
     * <p>Senza, Quartz cancellerebbe il JobDetail allo spegnimento del proprio interruttore, e
     * riaccenderlo richiederebbe di ricrearlo.
     */
    @Test
    void iJobFdrSonoDurevoli() {
        QuartzConfiguration configuration = configurationWith(fdrWith(false, false, false));
        FdrProperties enabled = new FdrProperties();
        enabled.setEnabled(true);

        for (JobDetail detail : configurationWith(enabled).buildJobDetails()) {
            assertThat(detail.isDurable()).as("%s non durevole", detail.getKey().getName()).isTrue();
        }
        assertThat(configuration.buildTriggers()).isNotNull();
    }

    // ─── Manutenzione delle partizioni ───────────────────────────────────────────

    /**
     * Il job di manutenzione esiste con FDR acceso, ma il suo trigger nasce solo con il proprio
     * interruttore.
     *
     * <p>E' la stessa regola degli altri tre job FDR, con una differenza che conta: questo scrive DDL.
     * Accendere la feature per provare la discovery non deve far partire da solo un job che crea (e un
     * giorno elimina) partizioni, quindi {@code fdr.partition.enabled} parte a {@code false} e va
     * acceso di proposito, insieme al changeSet che crea le due tabelle di audit.
     */
    @Test
    void laManutenzioneDellePartizioniHaIlSuoInterruttore() {
        FdrProperties off = fdrWith(false, false, false);
        QuartzConfiguration withoutTrigger = configurationWith(off);

        assertThat(namesOf(withoutTrigger.buildJobDetails()))
                .as("il JobDetail e' durevole: esiste anche senza trigger")
                .contains("fdrPartitionMaintenanceJob");
        assertThat(triggerNamesOf(withoutTrigger)).doesNotContain("fdrPartitionMaintenanceTrigger");

        FdrProperties on = fdrWith(false, false, false);
        on.getPartition().setEnabled(true);

        assertThat(triggerNamesOf(configurationWith(on)))
                .contains("fdrPartitionMaintenanceTrigger")
                .doesNotContain("fdrDailyTrigger", "fdrCommandPollerTrigger", "fdrRetryPollerTrigger");
    }

    /** L'interruttore della manutenzione non vale se la feature FDR e' spenta: i bean non esisterebbero. */
    @Test
    void laManutenzioneNonSiRegistraConLaFeatureSpenta() {
        FdrProperties properties = new FdrProperties();
        properties.getPartition().setEnabled(true);

        QuartzConfiguration configuration = configurationWith(properties);

        assertThat(namesOf(configuration.buildJobDetails())).doesNotContain("fdrPartitionMaintenanceJob");
        assertThat(triggerNamesOf(configuration)).doesNotContain("fdrPartitionMaintenanceTrigger");
    }

    /**
     * Cron e fuso vengono dalla configurazione della manutenzione, non da quella del DAILY.
     *
     * <p>Sono due orari distinti di proposito (03:00 contro 05:00): la manutenzione deve concludersi
     * prima che parta l'elaborazione della giornata, non contendersi con lei le stesse partizioni.
     * Un trigger che leggesse per errore {@code fdr.daily.*} si accenderebbe alle 05:00 insieme al
     * DAILY, ed e' esattamente la sovrapposizione che la separazione degli orari evita.
     */
    @Test
    void ilTriggerDellaManutenzioneUsaIlProprioCronEIlProprioFuso() {
        FdrProperties properties = fdrWith(true, false, false);
        properties.getDaily().setCron("0 0 5 * * ?");
        properties.getDaily().setTimezone("Europe/Rome");
        properties.getPartition().setEnabled(true);
        properties.getPartition().setCron("0 30 3 * * ?");
        properties.getPartition().setTimezone("UTC");

        CronTrigger trigger = (CronTrigger) triggerNamed(configurationWith(properties),
                "fdrPartitionMaintenanceTrigger");

        assertThat(trigger.getCronExpression()).isEqualTo("0 30 3 * * ?");
        assertThat(trigger.getTimeZone()).isEqualTo(TimeZone.getTimeZone("UTC"));
    }

    /** I default sono quelli della baseline: ogni giorno alle 03:00 di Roma, distinto dal DAILY delle 05:00. */
    @Test
    void ilCronDiDefaultDellaManutenzioneNonCoincideConQuelloDelDaily() {
        FdrProperties properties = fdrWith(true, false, false);
        properties.getPartition().setEnabled(true);
        QuartzConfiguration configuration = configurationWith(properties);

        CronTrigger maintenance = (CronTrigger) triggerNamed(configuration, "fdrPartitionMaintenanceTrigger");
        CronTrigger daily = (CronTrigger) triggerNamed(configuration, "fdrDailyTrigger");

        assertThat(maintenance.getCronExpression()).isEqualTo("0 0 3 * * ?");
        assertThat(maintenance.getTimeZone()).isEqualTo(TimeZone.getTimeZone("Europe/Rome"));
        assertThat(maintenance.getCronExpression()).isNotEqualTo(daily.getCronExpression());
    }

    /** Anche con tutti e quattro gli scheduler accesi, nessun nome si ripete: un omonimo sovrascrive in silenzio. */
    @Test
    void conTuttiEQuattroGliSchedulerAccesiINomiRestanoDistinti() {
        FdrProperties properties = fdrWith(true, true, true);
        properties.getPartition().setEnabled(true);
        QuartzConfiguration configuration = configurationWith(properties);

        assertThat(namesOf(configuration.buildJobDetails())).doesNotHaveDuplicates()
                .contains("fdrPartitionMaintenanceJob");
        assertThat(triggerNamesOf(configuration)).doesNotHaveDuplicates()
                .contains("fdrPartitionMaintenanceTrigger");
    }

    // ─── Utilita' ────────────────────────────────────────────────────────────────

    /**
     * Una configurazione con i soli job ADX spenti.
     *
     * <p>Spegnerli non e' una semplificazione: toglie di mezzo la parte AS-IS e lascia nei trigger
     * solo quello che questo test deve osservare. Le loro voci vanno comunque dichiarate, perche'
     * l'assenza di una voce e' un errore di configurazione e non un "disabilitato" — ed e' una
     * distinzione che l'AS-IS fa di proposito.
     */
    private static QuartzConfiguration configurationWith(FdrProperties fdrProperties) {
        IngestionConfig ingestionConfig = new IngestionConfig();
        for (EntityName entity : EntityName.values()) {
            IngestionConfig.JobCronConfig job = new IngestionConfig.JobCronConfig();
            job.setEnabled(false);
            ingestionConfig.getQuartz().getJobs().put(entity, job);
        }
        ingestionConfig.getTokenRegistryCleanup().setEnabled(false);
        ingestionConfig.getStagingErrorCleanup().setEnabled(false);
        ingestionConfig.getBatchMetadataCleanup().setEnabled(false);
        ingestionConfig.getStatisticsRefresh().setEnabled(false);

        DbSchemaConfig dbSchemaConfig = new DbSchemaConfig();
        dbSchemaConfig.setSchema("cruscotto");

        return new QuartzConfiguration(ingestionConfig, dbSchemaConfig, new AppModeProperties(),
                fdrProperties);
    }

    private static FdrProperties fdrWith(boolean daily, boolean command, boolean retryPoll) {
        FdrProperties properties = new FdrProperties();
        properties.setEnabled(true);
        properties.getDaily().setEnabled(daily);
        properties.getCommand().setEnabled(command);
        properties.getRetry().setPollEnabled(retryPoll);
        return properties;
    }

    private static List<String> namesOf(List<JobDetail> details) {
        return details.stream().map(detail -> detail.getKey().getName()).toList();
    }

    private static List<String> triggerNamesOf(QuartzConfiguration configuration) {
        return configuration.buildTriggers().stream()
                .map(trigger -> trigger.getKey().getName())
                .toList();
    }

    private static Trigger triggerNamed(QuartzConfiguration configuration, String name) {
        return configuration.buildTriggers().stream()
                .filter(trigger -> trigger.getKey().getName().equals(name))
                .findFirst()
                .orElseThrow(() -> new AssertionError("trigger non registrato: " + name));
    }

    /**
     * Fixture con manutenzione e cron veri, perche' {@link #configurationWith(FdrProperties)}
     * disattiva tutto e quindi non puo' dire niente su quali trigger nascano.
     *
     * <p>I cleanup restano ai propri default, che sono accesi con il loro cron: e' la
     * configurazione reale, ed e' quella su cui ha senso osservare l'effetto dell'interruttore di
     * gruppo.</p>
     */
    private static QuartzConfiguration configurationConManutenzioneAttiva(boolean ingestionEnabled) {
        return configurazione(ingestionEnabled, true);
    }

    private static QuartzConfiguration configurazione(boolean ingestionEnabled, boolean maintenanceEnabled) {
        IngestionConfig ingestionConfig = new IngestionConfig();
        for (EntityName entity : EntityName.values()) {
            IngestionConfig.JobCronConfig job = new IngestionConfig.JobCronConfig();
            job.setEnabled(true);
            job.setCron("0 0/5 * * * ?");
            ingestionConfig.getQuartz().getJobs().put(entity, job);
        }

        DbSchemaConfig dbSchemaConfig = new DbSchemaConfig();
        dbSchemaConfig.setSchema("cruscotto");

        AppModeProperties appMode = new AppModeProperties();
        appMode.setIngestionEnabled(ingestionEnabled);
        appMode.setMaintenanceEnabled(maintenanceEnabled);

        return new QuartzConfiguration(ingestionConfig, dbSchemaConfig, appMode, new FdrProperties());
    }

    /**
     * <strong>Il test che ancora la ragione della modifica, dal lato della registrazione.</strong>
     *
     * <p>Con l'ingestione spenta i suoi job e i suoi trigger non nascono, ma manutenzione e
     * anagrafiche restano pianificate perche' hanno un interruttore proprio. Prima stavano nello
     * stesso gruppo: spegnere l'ingestione per fare spazio sul database portava via anche il job
     * che pota {@code STG_INGEST_ERROR}, cioe' precisamente quello che serviva.</p>
     *
     * <p>Che la manutenzione sia <em>spegnibile</em> non rimette in discussione questo: va spenta
     * per una decisione esplicita, mai come effetto collaterale di un altro interruttore. Il
     * test gemello e' {@link #laManutenzioneSiSpegneSoloConIlProprioInterruttore()}.</p>
     *
     * <p>{@code executionLogCleanupJob} compare fra i JobDetail ma non fra i trigger: il suo
     * interruttore e' un campo {@code @Value} che qui non viene iniettato. E' la fixture, non il
     * comportamento — per questo l'asserzione sui trigger nomina gli altri.</p>
     */
    @Test
    void laManutenzioneRestaPianificataConLIngestioneSpenta() {
        QuartzConfiguration configuration = configurationConManutenzioneAttiva(false);

        assertThat(namesOf(configuration.buildJobDetails()))
                .containsAll(SchedulerModeReconciler.HOUSEKEEPING_JOB_NAMES)
                .doesNotContainAnyElementsOf(SchedulerModeReconciler.INGESTION_JOB_NAMES);
        assertThat(triggerNamesOf(configuration))
                .contains("stagingErrorCleanupTrigger", "tokenRegistryCleanupTrigger",
                        "batchMetadataCleanupTrigger", "statisticsRefreshTrigger",
                        "anagDescriptionImportTrigger")
                .doesNotContain("positionImportTrigger", "positionTokensImportTrigger",
                        "positionTransfersImportTrigger", "extraInfoImportTrigger",
                        "eventsWfImportTrigger", "reconciliationTrigger");
    }

    /**
     * Il verso opposto: la manutenzione si spegne, l'ingestione resta.
     *
     * <p>Non e' la simmetria a interessare, ma che i due interruttori siano <strong>davvero</strong>
     * scollegati: questa e' la combinazione che riempie il database — si ingerisce e non si pota —
     * ed e' permessa di proposito, perche' per una finestra breve puo' servire. A renderla visibile
     * e' il {@code WARN} del reconciler, non un divieto qui.</p>
     */
    @Test
    void laManutenzioneSiSpegneSoloConIlProprioInterruttore() {
        QuartzConfiguration configuration = configurazione(true, false);

        assertThat(namesOf(configuration.buildJobDetails()))
                .containsAll(SchedulerModeReconciler.INGESTION_JOB_NAMES)
                .doesNotContainAnyElementsOf(SchedulerModeReconciler.HOUSEKEEPING_JOB_NAMES);
        assertThat(triggerNamesOf(configuration))
                .contains("positionImportTrigger", "eventsWfImportTrigger")
                .doesNotContain("stagingErrorCleanupTrigger", "tokenRegistryCleanupTrigger",
                        "batchMetadataCleanupTrigger", "statisticsRefreshTrigger",
                        "anagDescriptionImportTrigger");
    }

    /** Riaccendendo l'interruttore di gruppo i job dell'ingestione tornano, senza toccare il resto. */
    @Test
    void conLIngestioneAccesaISuoiJobTornano() {
        QuartzConfiguration configuration = configurationConManutenzioneAttiva(true);

        assertThat(namesOf(configuration.buildJobDetails()))
                .containsAll(SchedulerModeReconciler.INGESTION_JOB_NAMES)
                .containsAll(SchedulerModeReconciler.HOUSEKEEPING_JOB_NAMES);
        assertThat(triggerNamesOf(configuration))
                .contains("positionImportTrigger", "eventsWfImportTrigger",
                        "stagingErrorCleanupTrigger", "anagDescriptionImportTrigger");
    }
}

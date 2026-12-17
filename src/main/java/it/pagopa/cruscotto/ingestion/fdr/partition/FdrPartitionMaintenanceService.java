package it.pagopa.cruscotto.ingestion.fdr.partition;

import it.pagopa.cruscotto.ingestion.fdr.config.FdrInstanceId;
import it.pagopa.cruscotto.ingestion.fdr.config.FdrProperties;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.Operation;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.OperationRecord;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.Outcome;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.RunStart;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.RunStatus;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.RunSummary;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.TriggerType;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionPlanner.Anomaly;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionPlanner.CreateItem;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionPlanner.DropItem;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionPlanner.Plan;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionPlanner.Window;
import it.pagopa.cruscotto.ingestion.fdr.persistence.FdrPartitionGuard;
import it.pagopa.cruscotto.ingestion.fdr.storage.FdrDataset;
import it.pagopa.cruscotto.ingestion.util.LogDetails;
import it.pagopa.cruscotto.ingestion.util.LogFields;
import it.pagopa.cruscotto.ingestion.util.MdcScope;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * La manutenzione notturna delle partizioni giornaliere FDR.
 *
 * <p>Ogni esecuzione fa quattro cose, sempre nello stesso ordine: (1) legge il catalogo, (2) ne
 * ricava un piano ({@link FdrPartitionPlanner}), (3) crea le partizioni mancanti e pianifica — o,
 * se abilitato, esegue — l'eliminazione di quelle oltre retention, (4) controlla che la DEFAULT sia
 * vuota. Il catalogo e' l'unica fonte di verita'; lo storico in {@code FDR_PARTITION_*} dice cosa il
 * job ha fatto, non cosa esiste.
 *
 * <h2>Le regole che tengono tutto in piedi</h2>
 * <ul>
 *   <li><strong>La coppia e' atomica.</strong> FLUSSI e IUV di una giornata si creano — o si
 *       eliminano — nella <em>stessa transazione</em>, con i loro record di audit. Due statement con
 *       un commit in mezzo lascerebbero una giornata con una tabella sola, che e' lo stato peggiore
 *       perche' sembra a posto. Possibile perche' le DDL di PostgreSQL sono transazionali.</li>
 *   <li><strong>Niente DDL senza traccia.</strong> Se la riga dell'esecuzione non si riesce ad
 *       aprire, il job non esegue nulla; se il record di una DDL non si riesce a scrivere, la DDL si
 *       annulla con lui (stessa transazione). Un DROP non ricostruibile non deve esistere.</li>
 *   <li><strong>Il fallimento si registra dopo il rollback.</strong> Un {@code FAILED} scritto dentro
 *       la transazione annullata sparirebbe con lei: lo si scrive fuori, e dice soltanto che
 *       l'operazione <em>non</em> e' avvenuta.</li>
 *   <li><strong>Idempotente per costruzione.</strong> Il piano e' un diff col catalogo: una seconda
 *       esecuzione di fila non trova niente da fare, e un job fermo per giorni non ha bisogno di un
 *       recupero.</li>
 *   <li><strong>Eliminare e' un gesto a parte.</strong> Con {@code dry-run} non si esegue alcuna DDL;
 *       con {@code drop-enabled=false} si crea ma non si elimina. In entrambi i casi i candidati si
 *       registrano, perche' e' cosi' che si vede cosa succederebbe prima di accenderlo.</li>
 * </ul>
 *
 * <p>Gli esiti non eseguiti per scelta di configurazione ({@code DRY_RUN}, {@code DROP_DISABLED})
 * vengono itemizzati solo per un <strong>campione</strong> ({@value #DECISION_SAMPLE} giornate per
 * tipo e per esecuzione) e contati per intero nella riga dell'esecuzione. La ragione e' di volume:
 * il primo giorno i candidati al DROP sono centinaia e, essendo sempre gli stessi, ogni notte
 * ripeterebbero la stessa informazione. Il numero esatto sta nei contatori; il campione basta a
 * vedere di che forma sono.
 */
@Slf4j
@Service
@ConditionalOnProperty(prefix = "fdr", name = "enabled", havingValue = "true")
public class FdrPartitionMaintenanceService {

    /** Giornate itemizzate per tipo di decisione non eseguita e per esecuzione. */
    static final int DECISION_SAMPLE = 20;

    /** Profondita' massima della ricerca dello SQLSTATE nella catena delle cause. */
    private static final int MAX_CAUSE_DEPTH = 10;

    /**
     * Dopo questo numero di creazioni fallite di fila il job si ferma. Un lock che non si ottiene
     * una volta non si ottiene nemmeno la volta dopo, e insistere accoderebbe ogni tentativo dietro
     * la stessa query lunga. Il resto si ritenta alla prossima esecuzione.
     */
    static final int MAX_CONSECUTIVE_FAILURES = 3;

    /** Il motivo con cui si registra una creazione saltata perche' la DEFAULT contiene gia' quel giorno. */
    static final String DEFAULT_HOLDS_ROWS = "DEFAULT_HOLDS_ROWS_FOR_DAY";
    static final String DROP_DISABLED = "DROP_DISABLED";
    static final String CREATE_DISABLED = "CREATE_DISABLED";
    static final String BEYOND_RETENTION = "BEYOND_RETENTION_CUTOFF";

    /** L'esito di una esecuzione, per chi la lancia e per i test. */
    public record Result(String runId, RunStatus status, RunSummary summary) {
    }

    /** Contatori in corso d'esecuzione. Contano <em>partizioni</em>, non giornate. */
    private static final class Tally {
        int found;
        int createCandidates;
        int dropCandidates;
        int created;
        int dropped;
        int skipped;
        int failed;
        int anomalies;
        long defaultFlussiRows;
        long defaultIuvRows;
        int createSample;
        int dropSample;

        RunSummary toSummary() {
            return new RunSummary(found, createCandidates, dropCandidates, created, dropped, skipped,
                    failed, defaultFlussiRows, defaultIuvRows);
        }
    }

    private final FdrProperties properties;
    private final FdrPartitionCatalog catalog;
    private final FdrPartitionDdl ddl;
    private final FdrPartitionDayGate dayGate;
    private final FdrPartitionAuditRepository audit;
    private final TransactionTemplate transactionTemplate;
    private final Clock clock;

    @Autowired
    public FdrPartitionMaintenanceService(FdrProperties properties, FdrPartitionCatalog catalog,
                                          FdrPartitionDdl ddl, FdrPartitionDayGate dayGate,
                                          FdrPartitionAuditRepository audit,
                                          PlatformTransactionManager transactionManager) {
        this(properties, catalog, ddl, dayGate, audit, transactionManager, Clock.systemUTC());
    }

    /** Per i test: l'orologio fisso e' l'unico modo di provare il calendario senza aspettare il mese giusto. */
    FdrPartitionMaintenanceService(FdrProperties properties, FdrPartitionCatalog catalog,
                                   FdrPartitionDdl ddl, FdrPartitionDayGate dayGate,
                                   FdrPartitionAuditRepository audit,
                                   PlatformTransactionManager transactionManager, Clock clock) {
        this.properties = properties;
        this.catalog = catalog;
        this.ddl = ddl;
        this.dayGate = dayGate;
        this.audit = audit;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.clock = clock;
    }

    /**
     * Una esecuzione della manutenzione.
     *
     * @throws RuntimeException se la riga dell'esecuzione non si riesce ad aprire (nessuna DDL e'
     *                          stata eseguita) o per un guasto inatteso; in quel caso l'esecuzione
     *                          viene chiusa come {@code FAILED} e l'eccezione rilanciata, perche' il
     *                          job store deve poter distinguere un job riuscito da uno fallito
     */
    public Result run(TriggerType trigger) {
        FdrProperties.Partition cfg = properties.getPartition();
        Instant started = clock.instant();
        // "Oggi" si legge nel fuso configurato e mai da LocalDate.now(): fra le 00:00 e le 02:00 di
        // Roma la data UTC e' ancora quella di ieri, e il job delle 03:00 ragionerebbe sul giorno
        // sbagliato proprio nei giorni in cui conta di piu' (cambio mese, cambio anno).
        LocalDate today = LocalDate.ofInstant(started, ZoneId.of(cfg.getTimezone()));
        Window window = FdrPartitionPlanner.windowFor(today, cfg.getRetentionMonths(), cfg.getLookaheadMonths());
        String runId = UUID.randomUUID().toString();
        long startedNanos = System.nanoTime();

        closeStaleRuns(cfg, started);
        // Se questo INSERT fallisce l'eccezione sale e non si esegue nessuna DDL: vedi la Javadoc.
        audit.openRun(new RunStart(runId, trigger, FdrInstanceId.get(), currentCorrelationId(), started,
                cfg.getTimezone(), cfg.getRetentionMonths(), cfg.getLookaheadMonths(), window.cutoff(),
                window.lastKeptDay(), cfg.isDryRun(), cfg.isCreateEnabled(), cfg.isDropEnabled()));

        Tally tally = new Tally();
        try {
            execute(runId, cfg, window, tally);
        } catch (RuntimeException e) {
            closeAfterFailure(runId, tally, startedNanos, e);
            throw e;
        }
        return close(runId, trigger, cfg, window, tally, startedNanos);
    }

    private void execute(String runId, FdrProperties.Partition cfg, Window window, Tally tally) {
        Map<FdrDataset, List<FdrPartitionInfo>> snapshot = new EnumMap<>(FdrDataset.class);
        for (FdrDataset dataset : FdrDataset.values()) {
            snapshot.put(dataset, catalog.partitionsOf(dataset));
        }
        Plan plan = FdrPartitionPlanner.plan(window, snapshot);

        tally.found = plan.partitionsFound();
        tally.createCandidates = plan.creates().stream().mapToInt(c -> c.missing().size()).sum();
        tally.dropCandidates = plan.drops().size() * FdrDataset.values().length;

        reportAnomalies(runId, plan, tally);
        runCreates(runId, cfg, plan, snapshot, tally);
        runDrops(runId, cfg, window, plan, tally);
        monitorDefault(snapshot, tally);
    }

    // ------------------------------------------------------------------ anomalie

    /**
     * Le partizioni che il job non tocca e che qualcuno deve guardare.
     *
     * <p>Solo i due impedimenti a un DROP su una partizione conforme (coppia incompleta, proprietario
     * diverso) diventano righe di audit, perche' sono le uniche con una giornata e dei bound da
     * registrare; le altre — bound illeggibili, intervallo non giornaliero, nome fuori convenzione —
     * compaiono nel log e nel contatore. Tutte rendono l'esecuzione
     * {@code COMPLETED_WITH_WARNING}, e tornano a ogni notte finche' qualcuno non le risolve: e' voluto,
     * un'anomalia persistente non deve smettere di essere visibile solo perche' e' vecchia.
     */
    private void reportAnomalies(String runId, Plan plan, Tally tally) {
        tally.anomalies = plan.anomalies().size();
        tally.skipped += plan.anomalies().size();
        for (Anomaly anomaly : plan.anomalies()) {
            boolean dropBlocker = FdrPartitionPlanner.PAIR_INCOMPLETE.equals(anomaly.code())
                    || FdrPartitionPlanner.OWNER_MISMATCH.equals(anomaly.code());
            if (dropBlocker && tally.dropSample < DECISION_SAMPLE) {
                tally.dropSample++;
                Instant now = clock.instant();
                audit.record(new OperationRecord(runId, FdrPartitionGuard.tableName(anomaly.dataset()),
                        anomaly.partition(), anomaly.day(), anomaly.day(), anomaly.day().plusDays(1),
                        Operation.DROP, Outcome.SKIPPED, null, null, now, now, 0, anomaly.code(), null,
                        null, null, null, null));
            }
        }
        if (!plan.anomalies().isEmpty()) {
            Anomaly first = plan.anomalies().get(0);
            try (LogDetails ignored = LogDetails.open()
                    .with("run_id", runId)
                    .with("anomalies", plan.anomalies().size())
                    .with("first_code", first.code())
                    .with("first_partition", first.partition())) {
                log.warn("Found FDR partitions the maintenance does not touch");
            }
        }
    }

    // ------------------------------------------------------------------ creazione

    private void runCreates(String runId, FdrProperties.Partition cfg, Plan plan,
                            Map<FdrDataset, List<FdrPartitionInfo>> snapshot, Tally tally) {
        int consecutiveFailures = 0;
        for (CreateItem item : plan.creates()) {
            if (cfg.isDryRun()) {
                itemiseCreate(runId, item, Outcome.DRY_RUN, null, tally);
            } else if (!cfg.isCreateEnabled()) {
                itemiseCreate(runId, item, Outcome.SKIPPED, CREATE_DISABLED, tally);
            } else if (defaultHoldsRows(item, snapshot)) {
                skipCreateBecauseOfDefault(runId, item, tally);
            } else if (createPair(runId, cfg, item, tally)) {
                consecutiveFailures = 0;
            } else if (++consecutiveFailures >= MAX_CONSECUTIVE_FAILURES) {
                try (LogDetails ignored = LogDetails.open()
                        .with("run_id", runId)
                        .with("consecutive_failures", consecutiveFailures)) {
                    log.error("Stopped creating FDR partitions after repeated failures");
                }
                return;
            }
        }
    }

    /**
     * La DEFAULT ha gia' righe di quel giorno? PostgreSQL rifiuterebbe il CREATE ("updated partition
     * constraint for default partition would be violated by some row"), ma solo a DDL tentata e con
     * un messaggio che non nomina il giorno. Si guarda prima, e solo per i giorni da creare.
     */
    private boolean defaultHoldsRows(CreateItem item, Map<FdrDataset, List<FdrPartitionInfo>> snapshot) {
        for (FdrDataset dataset : item.missing()) {
            Optional<FdrPartitionInfo> def = snapshot.get(dataset).stream()
                    .filter(FdrPartitionInfo::isDefault).findFirst();
            if (def.isPresent() && catalog.defaultHoldsRowsFor(def.orElseThrow(), item.day())) {
                return true;
            }
        }
        return false;
    }

    private void skipCreateBecauseOfDefault(String runId, CreateItem item, Tally tally) {
        Instant now = clock.instant();
        for (FdrDataset dataset : item.missing()) {
            audit.record(operation(runId, dataset, item.day(), Operation.CREATE, Outcome.SKIPPED, now, now, 0)
                    .withSkip(DEFAULT_HOLDS_ROWS).build());
            tally.skipped++;
        }
        try (LogDetails ignored = LogDetails.open()
                .with("run_id", runId)
                .with("day", item.day().toString())) {
            log.warn("Skipped creating an FDR partition because the DEFAULT already holds rows for that day");
        }
    }

    /** @return se la coppia e' stata creata */
    private boolean createPair(String runId, FdrProperties.Partition cfg, CreateItem item, Tally tally) {
        Instant startedAt = clock.instant();
        long t0 = System.nanoTime();
        try {
            transactionTemplate.executeWithoutResult(status -> {
                ddl.setLockTimeout(cfg.getLockTimeout());
                for (FdrDataset dataset : item.missing()) {
                    ddl.createPartition(dataset, item.day());
                    // Dentro la transazione della DDL: se questo INSERT fallisce, il CREATE si annulla.
                    audit.record(operation(runId, dataset, item.day(), Operation.CREATE, Outcome.COMPLETED,
                            startedAt, clock.instant(), elapsedMs(t0)).build());
                }
            });
        } catch (RuntimeException e) {
            tally.failed += item.missing().size();
            recordFailures(runId, item.day(), item.missing(), Operation.CREATE, startedAt, t0, e);
            logFailure("Failed to create FDR day partitions", runId, item.day(), e);
            return false;
        }
        tally.created += item.missing().size();
        try (LogDetails details = LogDetails.open()
                .with(LogFields.DEPENDENCY, "postgres")
                .with("run_id", runId)
                .with("day", item.day().toString())
                .with("partitions", item.missing().size())
                .with(LogFields.ELAPSED_MS, elapsedMs(t0))) {
            log.info("Created FDR day partitions");
        }
        return true;
    }

    private void itemiseCreate(String runId, CreateItem item, Outcome outcome, String skipReason, Tally tally) {
        if (tally.createSample >= DECISION_SAMPLE) {
            return;
        }
        tally.createSample++;
        Instant now = clock.instant();
        for (FdrDataset dataset : item.missing()) {
            OperationBuilder b = operation(runId, dataset, item.day(), Operation.CREATE, outcome, now, now, 0);
            audit.record((skipReason == null ? b : b.withSkip(skipReason)).build());
        }
    }

    // ------------------------------------------------------------------ eliminazione

    private void runDrops(String runId, FdrProperties.Partition cfg, Window window, Plan plan, Tally tally) {
        for (DropItem item : plan.drops()) {
            if (cfg.isDryRun()) {
                itemiseDrop(runId, window, item, Outcome.DRY_RUN, null, tally);
            } else if (!cfg.isDropEnabled()) {
                itemiseDrop(runId, window, item, Outcome.SKIPPED, DROP_DISABLED, tally);
            } else {
                dropPair(runId, cfg, window, item, tally);
            }
        }
    }

    private void itemiseDrop(String runId, Window window, DropItem item, Outcome outcome, String skipReason,
                             Tally tally) {
        if (tally.dropSample >= DECISION_SAMPLE) {
            return;
        }
        tally.dropSample++;
        Instant now = clock.instant();
        for (Map.Entry<FdrDataset, FdrPartitionInfo> e : item.partitions().entrySet()) {
            OperationBuilder b = operation(runId, e.getKey(), item.day(), Operation.DROP, outcome, now, now, 0)
                    .withName(e.getValue().name())
                    .withEligibility(BEYOND_RETENTION, window.cutoff());
            audit.record((skipReason == null ? b : b.withSkip(skipReason)).build());
        }
    }

    /**
     * Elimina la coppia di una giornata, se e solo se nessuno ci sta lavorando.
     *
     * <p>L'ordine dei lock e' <em>stato prima, dati dopo</em>, lo stesso di un writer (che rinnova il
     * lease con una UPDATE su {@code FDR_INGESTION_STATUS} e solo poi inserisce): due ordini opposti
     * sarebbero la ricetta di un deadlock fra il DROP e una scrittura.
     *
     * <p><strong>Ordine dei lock: padre, poi partizioni, poi DROP.</strong> Il {@code DROP} di una
     * partizione prende un lock esclusivo anche sulla tabella <em>padre</em>. Una lettura non potata
     * sul padre - per esempio la ricerca per IUV senza limite di data - blocca prima il padre e poi
     * tutte le partizioni. Se qui si bloccasse la partizione per prima, le due sequenze si
     * incrocerebbero e PostgreSQL rileverebbe un deadlock, annullando una delle due sessioni: se tocca
     * a noi il giorno risulta FAILED e si riprova la notte dopo, se tocca alla lettura l'utente vede
     * un errore.
     *
     * <p>Misurato, non supposto (PostgreSQL 16.15, due sessioni sullo schema di prova): con l'ordine
     * "partizione, DROP" il deadlock si e' verificato 3 volte su 3, e con cinque letture concorrenti
     * sul blocco vero del changeSet 13 una lettura e' stata annullata e un giorno e' andato perso. Con
     * "padre, partizione, DROP" nessuno dei due. Se la lettura e' gia' in corso quando parte la
     * manutenzione, entrambi gli ordini scadono con {@code lock_timeout}: il giorno risulta FAILED e si
     * riprova, che e' il comportamento voluto.
     *
     * <p>Il costo e' che il padre resta esclusivo fino al commit di questa transazione, cioe' per la
     * durata di un solo giorno (millisecondi); era gia' cosi', perche' il DROP lo prende comunque. Per
     * questo il lock sul padre sta <em>dopo</em> il controllo di "giornata in uso": un giorno che si
     * salta non deve fermare le query.
     */
    private void dropPair(String runId, FdrProperties.Partition cfg, Window window, DropItem item, Tally tally) {
        Instant startedAt = clock.instant();
        long t0 = System.nanoTime();
        DropOutcome outcome;
        try {
            outcome = transactionTemplate.execute(status -> {
                ddl.setLockTimeout(cfg.getLockTimeout());
                Optional<String> blocker = dayGate.blockerFor(item.day());
                if (blocker.isPresent()) {
                    status.setRollbackOnly();
                    return new DropOutcome(blocker, Map.of());
                }
                return new DropOutcome(Optional.empty(), dropInsideTransaction(runId, window, item, startedAt, t0));
            });
        } catch (RuntimeException e) {
            tally.failed += item.partitions().size();
            recordFailures(runId, item.day(), item.partitions().keySet(), Operation.DROP, startedAt, t0, e);
            logFailure("Failed to drop FDR day partitions", runId, item.day(), e);
            return;
        }
        if (outcome != null && outcome.blocker().isPresent()) {
            skipDropBecauseInUse(runId, item, outcome.blocker().orElseThrow(), tally);
            return;
        }
        tally.dropped += item.partitions().size();
        logDropped(runId, item.day(), outcome == null ? Map.of() : outcome.rows(), t0);
    }

    /** Cosa e' uscito dalla transazione: o un impedimento (e nulla e' stato fatto) o le righe cancellate. */
    private record DropOutcome(Optional<String> blocker, Map<FdrDataset, Long> rows) {
    }

    /**
     * Il log esce DOPO il commit, non dentro la transazione: un "Dropped" scritto prima del commit
     * direbbe una cosa non ancora vera se il commit fallisse. Il conteggio delle righe sta qui perche'
     * e' l'unica occasione in cui qualcuno puo' vedere quante ne sono andate perse.
     */
    private static void logDropped(String runId, LocalDate day, Map<FdrDataset, Long> rows, long t0) {
        try (LogDetails details = LogDetails.open()
                .with(LogFields.DEPENDENCY, "postgres")
                .with("run_id", runId)
                .with("day", day.toString())
                .with("flussi_rows", rows.getOrDefault(FdrDataset.FLUSSI_RENDICONTAZIONE, 0L))
                .with("iuv_rows", rows.getOrDefault(FdrDataset.IUV_RENDICONTATI, 0L))
                .with(LogFields.ELAPSED_MS, elapsedMs(t0))) {
            log.info("Dropped FDR day partitions beyond retention");
        }
    }

    private Map<FdrDataset, Long> dropInsideTransaction(String runId, Window window, DropItem item,
                                                        Instant startedAt, long t0) {
        Map<FdrDataset, Long> rows = new EnumMap<>(FdrDataset.class);
        Map<FdrDataset, Long> sizes = new EnumMap<>(FdrDataset.class);
        // Prima i padri, poi le partizioni: il DROP prende comunque il padre in modo esclusivo, e
        // prenderlo per ultimo darebbe l'ordine opposto a una lettura non potata (vedi dropPair).
        // L'ordine e' quello dell'enum, non quello della mappa: due righe di manutenzione non devono
        // mai poter prendere i due padri in ordine diverso.
        for (FdrDataset dataset : FdrDataset.values()) {
            if (item.partitions().containsKey(dataset)) {
                ddl.lockParentExclusive(dataset);
            }
        }
        // Lock esclusivo PRIMA di contare: altrimenti fra il conteggio e il DROP una scrittura
        // potrebbe aggiungere una riga che il record non conoscerebbe.
        for (FdrPartitionInfo p : item.partitions().values()) {
            ddl.lockExclusive(p.name());
        }
        for (Map.Entry<FdrDataset, FdrPartitionInfo> e : item.partitions().entrySet()) {
            rows.put(e.getKey(), catalog.countRows(e.getValue().name()));
            sizes.put(e.getKey(), catalog.sizeBytes(e.getValue().name()));
        }
        for (FdrPartitionInfo p : item.partitions().values()) {
            ddl.dropPartition(p.name());
        }
        for (Map.Entry<FdrDataset, FdrPartitionInfo> e : item.partitions().entrySet()) {
            FdrDataset dataset = e.getKey();
            audit.record(operation(runId, dataset, item.day(), Operation.DROP, Outcome.COMPLETED, startedAt,
                    clock.instant(), elapsedMs(t0))
                    .withName(e.getValue().name())
                    .withEligibility(BEYOND_RETENTION, window.cutoff())
                    .withRows(rows.get(dataset), sizes.get(dataset), rows.get(dataset))
                    .build());
        }
        return rows;
    }

    private void skipDropBecauseInUse(String runId, DropItem item, String reason, Tally tally) {
        Instant now = clock.instant();
        for (Map.Entry<FdrDataset, FdrPartitionInfo> e : item.partitions().entrySet()) {
            audit.record(operation(runId, e.getKey(), item.day(), Operation.DROP, Outcome.SKIPPED, now, now, 0)
                    .withName(e.getValue().name())
                    .withSkip(reason)
                    .build());
            tally.skipped++;
        }
        // WARN, non INFO: un giorno vecchio piu' di sette mesi ancora in lavorazione e' un'anomalia.
        try (LogDetails ignored = LogDetails.open()
                .with("run_id", runId)
                .with("day", item.day().toString())
                .with(LogFields.REASON, reason)) {
            log.warn("Skipped dropping an FDR day that is still in use");
        }
    }

    // ------------------------------------------------------------------ DEFAULT

    /**
     * Conta le righe delle due DEFAULT e le segnala se non sono vuote.
     *
     * <p>La DEFAULT e' una rete di sicurezza, non una destinazione: righe li' vogliono dire che un
     * giorno e' stato scritto senza una partizione sua (orizzonte non esteso, partizione mancante).
     * Non si spostano: sarebbe una decisione sul dato che il job non ha titolo di prendere.
     */
    private void monitorDefault(Map<FdrDataset, List<FdrPartitionInfo>> snapshot, Tally tally) {
        for (FdrDataset dataset : FdrDataset.values()) {
            long rows = snapshot.get(dataset).stream().filter(FdrPartitionInfo::isDefault).findFirst()
                    .map(p -> catalog.countRows(p.name())).orElse(0L);
            if (dataset == FdrDataset.FLUSSI_RENDICONTAZIONE) {
                tally.defaultFlussiRows = rows;
            } else {
                tally.defaultIuvRows = rows;
            }
            if (rows > 0) {
                try (LogDetails ignored = LogDetails.open()
                        .with(LogFields.TABLE, FdrPartitionGuard.tableName(dataset))
                        .with(LogFields.ROWS, rows)) {
                    log.warn("The FDR DEFAULT partition holds rows: some day was written without a dedicated partition");
                }
            }
        }
    }

    // ------------------------------------------------------------------ chiusura

    private Result close(String runId, TriggerType trigger, FdrProperties.Partition cfg, Window window,
                         Tally tally, long startedNanos) {
        RunStatus status = statusOf(tally);
        RunSummary summary = tally.toSummary();
        long durationMs = elapsedMs(startedNanos);
        audit.closeRun(runId, status, summary, clock.instant(), durationMs,
                status == RunStatus.FAILED ? "PARTITION_OPERATION_FAILED" : null,
                status == RunStatus.FAILED ? tally.failed + " partition operation(s) failed" : null);
        try (LogDetails ignored = LogDetails.open()
                .with("run_id", runId)
                .with("trigger", trigger.name())
                .with("dry_run", cfg.isDryRun())
                .with("create_enabled", cfg.isCreateEnabled())
                .with("drop_enabled", cfg.isDropEnabled())
                .with("cutoff", window.cutoff().toString())
                .with("future_horizon", window.lastKeptDay().toString())
                .with("partitions_found", summary.partitionsFound())
                .with("create_candidates", summary.createCandidates())
                .with("drop_candidates", summary.dropCandidates())
                .with("created", summary.created())
                .with("dropped", summary.dropped())
                .with("skipped", summary.skipped())
                .with("failed", summary.failed())
                .with("default_rows", summary.defaultFlussiRows() + summary.defaultIuvRows())
                .with("status", status.name())
                .with(LogFields.ELAPSED_MS, durationMs)) {
            log.info("Completed FDR partition maintenance");
        }
        return new Result(runId, status, summary);
    }

    /** Un fallimento di DDL vince su tutto; avvisi e anomalie vengono dopo; il resto e' pulito. */
    private static RunStatus statusOf(Tally tally) {
        if (tally.failed > 0) {
            return RunStatus.FAILED;
        }
        if (tally.skipped > 0 || tally.defaultFlussiRows > 0 || tally.defaultIuvRows > 0) {
            return RunStatus.COMPLETED_WITH_WARNING;
        }
        return RunStatus.COMPLETED;
    }

    /**
     * Chiude come {@code FAILED} una esecuzione che ha sollevato un'eccezione inattesa.
     *
     * <p>Se la chiusura stessa fallisce, l'errore viene agganciato come {@code suppressed} a quello
     * vero e <strong>non lo sostituisce</strong>: a chi legge deve arrivare la causa, non un guasto
     * dell'audit. La riga resta {@code RUNNING} e la esecuzione successiva la marchera' come
     * {@code INTERRUPTED}.
     */
    private void closeAfterFailure(String runId, Tally tally, long startedNanos, RuntimeException cause) {
        try {
            audit.closeRun(runId, RunStatus.FAILED, tally.toSummary(), clock.instant(), elapsedMs(startedNanos),
                    errorCodeOf(cause), cause.getMessage());
        } catch (RuntimeException closeFailure) {
            cause.addSuppressed(closeFailure);
        }
        logFailure("FDR partition maintenance failed", runId, null, cause);
    }

    private void closeStaleRuns(FdrProperties.Partition cfg, Instant now) {
        int interrupted = audit.interruptStaleRuns(now.minus(cfg.getStaleRunAfter()), now);
        if (interrupted > 0) {
            try (LogDetails ignored = LogDetails.open().with("interrupted_runs", interrupted)) {
                log.warn("Closed FDR partition maintenance runs that never finished");
            }
        }
    }

    // ------------------------------------------------------------------ utilita'

    /**
     * Registra i fallimenti DOPO il rollback, in una transazione separata. Un errore dell'audit qui
     * non nasconde quello vero: lo si aggancia come suppressed e si prosegue, perche' per un
     * {@code FAILED} nulla e' stato eseguito e non c'e' niente di irreversibile da proteggere.
     */
    private void recordFailures(String runId, LocalDate day, Iterable<FdrDataset> datasets, Operation op,
                                Instant startedAt, long t0, RuntimeException cause) {
        for (FdrDataset dataset : datasets) {
            try {
                audit.record(operation(runId, dataset, day, op, Outcome.FAILED, startedAt, clock.instant(),
                        elapsedMs(t0))
                        .withError(errorCodeOf(cause), cause.getMessage())
                        .build());
            } catch (RuntimeException auditFailure) {
                cause.addSuppressed(auditFailure);
            }
        }
    }

    /**
     * Codice d'errore da scrivere nell'audit: lo SQLSTATE se la catena delle cause ne porta uno,
     * altrimenti il nome semplice della classe.
     *
     * <p><strong>Perche' non basta il nome della classe.</strong> Spring avvolge quasi ogni guasto
     * del driver in {@code UncategorizedSQLException} (o in una {@code DataAccessException}
     * generica): un lock non ottenuto ({@code 55P03}), una dipendenza che impedisce il DROP
     * ({@code 2BP01}) e un deadlock ({@code 40P01}) finirebbero tutti nella stessa colonna con lo
     * stesso valore, e chi legge l'audit non potrebbe distinguerli senza i log. Il changeSet 13
     * scrive gia' lo SQLSTATE in {@code ERROR_CODE}: il percorso a runtime deve parlare allo
     * stesso modo, altrimenti la stessa colonna ha due vocabolari a seconda di chi ha scritto la
     * riga.
     *
     * <p>Misurato su PostgreSQL 16.15 con il servizio vero: il secondo DROP fallito per una vista
     * dipendente veniva registrato come {@code UncategorizedSQLException}, con lo SQLSTATE
     * {@code 2BP01} presente solo dentro il messaggio.
     *
     * <p>La visita e' limitata e protetta dai cicli: una catena circolare di cause e' rara ma non
     * impossibile, e questo codice gira mentre si sta gia' gestendo un errore.
     */
    static String errorCodeOf(Throwable cause) {
        Throwable current = cause;
        for (int depth = 0; current != null && depth < MAX_CAUSE_DEPTH; depth++) {
            if (current instanceof SQLException sql && sql.getSQLState() != null && !sql.getSQLState().isBlank()) {
                return sql.getSQLState();
            }
            Throwable next = current.getCause();
            if (next == current) {
                break;
            }
            current = next;
        }
        return cause.getClass().getSimpleName();
    }

    private static void logFailure(String message, String runId, LocalDate day, RuntimeException e) {
        try (MdcScope ignored = MdcScope.open().with(LogFields.EVENT_OUTCOME, "failure");
             LogDetails details = LogDetails.open()
                     .with(LogFields.DEPENDENCY, "postgres")
                     .with("run_id", runId)
                     .with("day", day == null ? null : day.toString())) {
            log.error(message, e);
        }
    }

    private static String currentCorrelationId() {
        return org.slf4j.MDC.get(LogFields.CORRELATION_ID);
    }

    private static long elapsedMs(long startedNanos) {
        return (System.nanoTime() - startedNanos) / 1_000_000L;
    }

    private static OperationBuilder operation(String runId, FdrDataset dataset, LocalDate day, Operation op,
                                              Outcome outcome, Instant startedAt, Instant completedAt,
                                              long durationMs) {
        return new OperationBuilder(runId, dataset, day, op, outcome, startedAt, completedAt, durationMs);
    }

    /** Costruisce un {@link OperationRecord}: sono diciannove campi e quasi tutti opzionali. */
    private static final class OperationBuilder {
        private final String runId;
        private final FdrDataset dataset;
        private final LocalDate day;
        private final Operation operation;
        private final Outcome outcome;
        private final Instant startedAt;
        private final Instant completedAt;
        private final long durationMs;
        private String partitionName;
        private Long rowsBefore;
        private Long sizeBytes;
        private Long rowsDeleted;
        private String skipReason;
        private String errorCode;
        private String errorMessage;
        private String eligibility;
        private LocalDate cutoff;

        OperationBuilder(String runId, FdrDataset dataset, LocalDate day, Operation operation, Outcome outcome,
                         Instant startedAt, Instant completedAt, long durationMs) {
            this.runId = runId;
            this.dataset = dataset;
            this.day = day;
            this.operation = operation;
            this.outcome = outcome;
            this.startedAt = startedAt;
            this.completedAt = completedAt;
            this.durationMs = durationMs;
            this.partitionName = FdrPartitionGuard.partitionName(dataset, day);
        }

        OperationBuilder withName(String name) {
            this.partitionName = name;
            return this;
        }

        OperationBuilder withSkip(String reason) {
            this.skipReason = reason;
            return this;
        }

        OperationBuilder withError(String code, String message) {
            this.errorCode = code;
            this.errorMessage = message;
            return this;
        }

        OperationBuilder withEligibility(String reason, LocalDate cutoffDate) {
            this.eligibility = reason;
            this.cutoff = cutoffDate;
            return this;
        }

        OperationBuilder withRows(Long before, Long size, Long deleted) {
            this.rowsBefore = before;
            this.sizeBytes = size;
            this.rowsDeleted = deleted;
            return this;
        }

        OperationRecord build() {
            return new OperationRecord(runId, FdrPartitionGuard.tableName(dataset), partitionName, day, day,
                    day.plusDays(1), operation, outcome, rowsBefore, sizeBytes, startedAt, completedAt,
                    durationMs, skipReason, errorCode, errorMessage, eligibility, cutoff, rowsDeleted);
        }
    }
}

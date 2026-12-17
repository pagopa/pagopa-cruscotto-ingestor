package it.pagopa.cruscotto.ingestion.runmode;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import it.pagopa.cruscotto.ingestion.configuration.AppModeProperties;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.springframework.stereotype.Component;

/**
 * Prometheus gauges for the run mode: {@code ingestor.scheduler.up} (1 when the scheduler is running)
 * and {@code ingestor.scheduler.executing.jobs} (jobs executing on this node), both tagged with the
 * active mode. Lets a dashboard/alert tell whether the ingestor is working without reading the DB log.
 */
@Component
public class RunModeMetrics {

    private final Scheduler scheduler;

    public RunModeMetrics(MeterRegistry registry, AppModeProperties appModeProperties,
                          it.pagopa.cruscotto.ingestion.fdr.config.FdrProperties fdrProperties,
                          Scheduler scheduler) {
        this.scheduler = scheduler;
        // Tre etichette al posto della vecchia "mode", che descriveva un unico interruttore a tre
        // valori e non esiste piu'. La cardinalita' resta 1 per pod: sono fissate alla costruzione
        // e non cambiano a caldo, perche' gli interruttori si leggono solo all'avvio.
        //
        // "maintenance" merita di stare qui quanto le altre due: e' l'unica etichetta che permette
        // di accorgersi da fuori che un ambiente sta ingerendo senza potare, cioe' la combinazione
        // che riempie il database.
        Tags tags = Tags.of(
                "ingestion", Boolean.toString(appModeProperties.isIngestionEnabled()),
                "maintenance", Boolean.toString(appModeProperties.isMaintenanceEnabled()),
                "fdr", Boolean.toString(fdrProperties.isEnabled()));
        registry.gauge("ingestor.scheduler.up", tags, this, RunModeMetrics::schedulerUp);
        registry.gauge("ingestor.scheduler.executing.jobs", tags, this, RunModeMetrics::executingJobs);
    }

    private double schedulerUp() {
        try {
            return scheduler.isStarted() && !scheduler.isInStandbyMode() && !scheduler.isShutdown() ? 1d : 0d;
        } catch (SchedulerException e) {
            return 0d;
        }
    }

    private double executingJobs() {
        try {
            return scheduler.getCurrentlyExecutingJobs().size();
        } catch (SchedulerException e) {
            return -1d;
        }
    }
}
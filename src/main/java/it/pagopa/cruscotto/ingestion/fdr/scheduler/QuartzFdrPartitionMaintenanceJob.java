package it.pagopa.cruscotto.ingestion.fdr.scheduler;

import it.pagopa.cruscotto.ingestion.fdr.config.FdrProperties;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.TriggerType;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionMaintenanceService;
import it.pagopa.cruscotto.ingestion.util.LogDetails;
import it.pagopa.cruscotto.ingestion.util.LogFields;
import lombok.extern.slf4j.Slf4j;
import org.quartz.DisallowConcurrentExecution;
import org.quartz.JobExecutionContext;
import org.quartz.JobExecutionException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.quartz.QuartzJobBean;
import org.springframework.stereotype.Component;

/**
 * Il trigger della manutenzione notturna delle partizioni FDR.
 *
 * <p>Sottile come gli altri tre job FDR: decide solo <em>quando</em>, il <em>cosa</em> sta in
 * {@link FdrPartitionMaintenanceService}. Quartz e' clusterizzato, quindi il trigger scatta su un
 * solo pod; {@code @DisallowConcurrentExecution} copre il caso di una esecuzione che duri piu'
 * dell'intervallo. La sicurezza vera contro la concorrenza con DAILY, retry e reingestione pero' non
 * sta qui — Quartz non vede un worker che ha preso il possesso di una giornata — ma nel controllo
 * sullo stato della giornata prima di ogni DROP (vedi {@code FdrPartitionDayGate}).
 *
 * <p>Condizionato due volte, come ogni job FDR: alla feature e al proprio interruttore. Il bean
 * esiste a feature accesa; che venga pianificato lo decide {@code fdr.partition.enabled}.
 *
 * <h2>Perche' l'interruttore si ricontrolla anche qui</h2>
 *
 * <p>Il flag decide se il trigger entra nella lista costruita all'avvio, ma il job store di Quartz e'
 * persistente e Spring <strong>non rimuove</strong> cio' che e' nello store e assente dalla lista:
 * portare {@code fdr.partition.enabled} da {@code true} a {@code false} lascerebbe il trigger a
 * scattare ogni notte. Per gli altri job FDR e' un limite noto e innocuo; per questo no, perche' e'
 * l'unico che scrive DDL, e un interruttore spento che continua a eseguire DDL con la
 * configurazione residua e' esattamente la situazione che un interruttore deve escludere. Il
 * controllo costa una lettura di configurazione e lascia una riga di avvertimento, cosi' un trigger
 * orfano si vede invece di restare invisibile. A rimuoverlo davvero e' la potatura di gruppo
 * ({@code fdr.enabled=false}), non questo job.
 */
@Slf4j
@Component
@ConditionalOnProperty(prefix = "fdr", name = "enabled", havingValue = "true")
@DisallowConcurrentExecution
public class QuartzFdrPartitionMaintenanceJob extends QuartzJobBean {

    @Autowired
    private FdrPartitionMaintenanceService maintenanceService;

    @Autowired
    private FdrQuartzJobExecutor jobExecutor;

    @Autowired
    private FdrProperties properties;

    @Override
    protected void executeInternal(JobExecutionContext context) throws JobExecutionException {
        // Il nome finisce in event_action ed e' cio' su cui si filtrano i log.
        jobExecutor.run("FDR_PARTITION_MAINTENANCE", () -> {
            if (!properties.getPartition().isEnabled()) {
                // WARN e non INFO: e' un imprevisto che l'applicazione gestisce da sola ma che
                // qualcuno deve poter notare, perche' significa che nello store resta un trigger
                // che la configurazione attuale non pianificherebbe piu'.
                try (LogDetails ignored = LogDetails.open()
                        .with(LogFields.REASON, "partition_maintenance_switched_off")) {
                    log.warn("Skipped FDR partition maintenance because its switch is off");
                }
                return;
            }
            maintenanceService.run(TriggerType.SCHEDULED);
        });
    }
}

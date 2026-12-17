package it.pagopa.cruscotto.ingestion.fdr.scheduler;

import it.pagopa.cruscotto.ingestion.fdr.config.FdrProperties;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.TriggerType;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionMaintenanceService;
import it.pagopa.cruscotto.ingestion.util.LogFields;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.quartz.DisallowConcurrentExecution;
import org.quartz.JobExecutionContext;
import org.quartz.JobExecutionException;
import org.slf4j.MDC;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Il contorno Quartz della manutenzione delle partizioni: cosa lancia, con quale origine, sotto quale
 * contesto di log, e cosa succede quando il servizio fallisce.
 *
 * <p>Il lavoro vero sta in {@code FdrPartitionMaintenanceServiceTest}; qui si verifica solo che il job
 * lo avvii nel modo giusto e che un guasto arrivi a Quartz, perche' e' dall'eccezione che il job store
 * distingue un giro riuscito da uno fallito.
 */
class QuartzFdrPartitionMaintenanceJobTest {

    private final FdrPartitionMaintenanceService service = mock(FdrPartitionMaintenanceService.class);
    private final QuartzFdrPartitionMaintenanceJob job = new QuartzFdrPartitionMaintenanceJob();

    private final FdrProperties properties = new FdrProperties();

    @BeforeEach
    void setUp() {
        properties.getPartition().setEnabled(true);
        ReflectionTestUtils.setField(job, "maintenanceService", service);
        ReflectionTestUtils.setField(job, "jobExecutor", new FdrQuartzJobExecutor());
        ReflectionTestUtils.setField(job, "properties", properties);
    }

    /** L'origine e' SCHEDULED: MANUAL e MIGRATION sono altri percorsi e non devono confondersi nelle statistiche. */
    @Test
    void lanciaLaManutenzioneConOrigineSchedulata() throws JobExecutionException {
        job.executeInternal(mock(JobExecutionContext.class));

        verify(service).run(TriggerType.SCHEDULED);
    }

    /**
     * Il corpo gira dentro il contesto di log del job, con il nome che serve a filtrare: e' su
     * {@code event_action} che si cercano le esecuzioni notturne in mezzo agli altri tre job FDR.
     */
    @Test
    void ilCorpoGiraSottoIlContestoDiLogDellaManutenzione() throws JobExecutionException {
        List<String> seen = new ArrayList<>();
        when(service.run(any())).thenAnswer(inv -> {
            seen.add(MDC.get(LogFields.EVENT_ACTION));
            seen.add(MDC.get(LogFields.CORRELATION_ID));
            return null;
        });

        job.executeInternal(mock(JobExecutionContext.class));

        assertThat(seen.get(0)).isEqualTo("FDR_PARTITION_MAINTENANCE");
        assertThat(seen.get(1)).isNotBlank();
        assertThat(MDC.get(LogFields.EVENT_ACTION)).as("ripulito a fine giro").isNull();
    }

    /** Il guasto risale a Quartz con la causa originale: ingoiarlo renderebbe invisibile ogni notte fallita. */
    @Test
    void unGuastoDelServizioRisaleAQuartzConLaCausa() {
        IllegalStateException cause = new IllegalStateException("catalogo non raggiungibile");
        when(service.run(any())).thenThrow(cause);

        assertThatThrownBy(() -> job.executeInternal(mock(JobExecutionContext.class)))
                .isInstanceOf(JobExecutionException.class)
                .hasCause(cause);
    }

    /**
     * Un trigger orfano non esegue nulla.
     *
     * <p>Portare {@code fdr.partition.enabled} a {@code false} toglie il trigger dalla lista costruita
     * all'avvio ma non lo cancella dal job store persistente, quindi continuerebbe a scattare. E' il
     * solo job FDR che scrive DDL: con l'interruttore spento non deve eseguire nemmeno la lettura del
     * catalogo, figurarsi una {@code CREATE TABLE} con la configurazione residua.
     */
    @Test
    void conLInterruttoreSpentoUnTriggerOrfanoNonEseguePiuNulla() throws JobExecutionException {
        properties.getPartition().setEnabled(false);

        job.executeInternal(mock(JobExecutionContext.class));

        verifyNoInteractions(service);
    }

    /** Saltare non e' fallire: Quartz deve vedere un giro riuscito, o riproverebbe e segnalerebbe un errore che non c'e'. */
    @Test
    void ilSaltoPerInterruttoreSpentoNonSollevaEccezioni() {
        properties.getPartition().setEnabled(false);

        assertThatCode(() -> job.executeInternal(mock(JobExecutionContext.class))).doesNotThrowAnyException();
    }

    /** L'interruttore si rilegge a ogni scatto: riaccenderlo senza riavviare il pod riabilita il job. */
    @Test
    void lInterruttoreSiRileggeAOgniScatto() throws JobExecutionException {
        properties.getPartition().setEnabled(false);
        job.executeInternal(mock(JobExecutionContext.class));
        properties.getPartition().setEnabled(true);
        job.executeInternal(mock(JobExecutionContext.class));

        verify(service, times(1)).run(TriggerType.SCHEDULED);
    }

    /**
     * Due scatti non si sovrappongono sullo stesso pod. Il cluster impedisce che due pod ricevano lo
     * stesso scatto, non che due scatti successivi si accavallino: una manutenzione che dura piu' di
     * un'ora non deve incontrare la successiva.
     */
    @Test
    void vietaLaSovrapposizioneConSeStesso() {
        assertThat(QuartzFdrPartitionMaintenanceJob.class.isAnnotationPresent(DisallowConcurrentExecution.class))
                .isTrue();
    }

    /** Il bean esiste solo con la feature FDR accesa, come gli altri tre job: senza, il trigger punterebbe a nulla. */
    @Test
    void ilBeanEsisteSoloConFdrAcceso() {
        ConditionalOnProperty condition =
                QuartzFdrPartitionMaintenanceJob.class.getAnnotation(ConditionalOnProperty.class);

        assertThat(condition).isNotNull();
        assertThat(condition.prefix()).isEqualTo("fdr");
        assertThat(condition.name()).containsExactly("enabled");
        assertThat(condition.havingValue()).isEqualTo("true");
    }
}

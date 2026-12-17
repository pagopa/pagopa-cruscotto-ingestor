package it.pagopa.cruscotto.ingestion.fdr.partition;

import it.pagopa.cruscotto.ingestion.fdr.config.FdrProperties;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.Operation;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.OperationRecord;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.Outcome;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.RunStart;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.RunStatus;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.RunSummary;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionAuditRepository.TriggerType;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionMaintenanceService.Result;
import it.pagopa.cruscotto.ingestion.fdr.persistence.FdrPartitionGuard;
import it.pagopa.cruscotto.ingestion.fdr.storage.FdrDataset;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.UncategorizedSQLException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;

import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Ancora le regole della manutenzione: atomicita' della coppia, audit nella stessa transazione della
 * DDL, FAILED scritto solo dopo il rollback, niente DDL in dry-run, niente DROP senza il via libera.
 *
 * <p><strong>Cosa questi test NON provano.</strong> Qui il database e la transazione sono finti: si
 * verifica <em>l'ordine e la forma</em> delle chiamate, non che PostgreSQL annulli davvero una
 * {@code CREATE TABLE} dentro un rollback o che due sessioni si accodino sui lock. Quelle sono
 * proprieta' del database, e vanno provate su un PostgreSQL isolato prima di accendere il DROP.
 *
 * <p>Il calendario e' quello di un orologio fisso: oggi e' il 16/12/2026 a Roma, quindi la
 * retention parte dal 16/05/2026 (primo giorno tenuto) e l'orizzonte futuro arriva al 16/01/2027.
 */
class FdrPartitionMaintenanceServiceTest {

    private static final Instant NOW = Instant.parse("2026-12-16T02:00:00Z");
    private static final LocalDate CUTOFF = LocalDate.of(2026, 5, 16);
    private static final LocalDate LAST_KEPT = LocalDate.of(2027, 1, 16);

    private final FdrPartitionCatalog catalog = mock(FdrPartitionCatalog.class);
    private final FdrPartitionDdl ddl = mock(FdrPartitionDdl.class);
    private final FdrPartitionDayGate gate = mock(FdrPartitionDayGate.class);
    private final FdrPartitionAuditRepository audit = mock(FdrPartitionAuditRepository.class);
    private final PlatformTransactionManager tm = mock(PlatformTransactionManager.class);
    private final List<SimpleTransactionStatus> statuses = new ArrayList<>();

    @BeforeEach
    void setUp() {
        when(tm.getTransaction(any())).thenAnswer(inv -> {
            SimpleTransactionStatus status = new SimpleTransactionStatus();
            statuses.add(status);
            return status;
        });
        when(gate.blockerFor(any())).thenReturn(Optional.empty());
        // Un catalogo "a regime": dal primo giorno tenuto all'ultimo dell'orizzonte, per entrambe le tabelle.
        givenCatalog(CUTOFF, LAST_KEPT);
    }

    // ------------------------------------------------------------------ a regime e idempotenza

    @Test
    void aRegimeNonCeNienteDaFareELaRunESenzaAvvisi() {
        Result result = service(props(false, true, true)).run(TriggerType.SCHEDULED);

        assertThat(result.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(result.summary().createCandidates()).isZero();
        assertThat(result.summary().dropCandidates()).isZero();
        verifyNoInteractions(tm);
        verify(ddl, never()).createPartition(any(), any());
        verify(ddl, never()).dropPartition(anyString());
    }

    /**
     * Idempotenza vera, non una ripetizione a vuoto: la prima esecuzione crea il giorno mancante, il
     * catalogo poi lo contiene, la seconda non trova niente da fare. E' il motivo per cui un job
     * fermo per giorni non ha bisogno di una procedura di recupero: il piano e' un diff.
     */
    @Test
    void laSecondaEsecuzioneDiFilaNonFaNiente() {
        givenCatalog(CUTOFF, LAST_KEPT.minusDays(1));
        FdrPartitionMaintenanceService service = service(props(false, true, true));

        Result first = service.run(TriggerType.SCHEDULED);
        assertThat(first.summary().created()).isEqualTo(2);

        givenCatalog(CUTOFF, LAST_KEPT);
        Result second = service.run(TriggerType.SCHEDULED);

        assertThat(second.summary().created()).isZero();
        assertThat(second.status()).isEqualTo(RunStatus.COMPLETED);
        verify(ddl, times(2)).createPartition(any(), eq(LAST_KEPT));
    }

    // ------------------------------------------------------------------ dry-run

    /** Con dry-run non parte nessuna transazione e nessuna DDL, nemmeno con CREATE e DROP abilitati. */
    @Test
    void ilDryRunNonEseguemaiDdl() {
        givenCatalog(CUTOFF.minusDays(2), LAST_KEPT.minusDays(2));

        Result result = service(props(true, true, true)).run(TriggerType.SCHEDULED);

        verifyNoInteractions(tm);
        verify(ddl, never()).createPartition(any(), any());
        verify(ddl, never()).lockExclusive(anyString());
        verify(ddl, never()).dropPartition(anyString());
        assertThat(result.summary().createCandidates()).isEqualTo(4);
        assertThat(result.summary().dropCandidates()).isEqualTo(4);
        assertThat(result.summary().created()).isZero();
        assertThat(result.summary().dropped()).isZero();
        assertThat(records()).hasSize(8).allMatch(r -> r.outcome() == Outcome.DRY_RUN);
        assertThat(result.status()).as("una decisione di configurazione non e' un avviso")
                .isEqualTo(RunStatus.COMPLETED);
    }

    // ------------------------------------------------------------------ creazione

    @Test
    void laCoppiaSiCreaNellaStessaTransazioneConLaSuaTraccia() {
        givenCatalog(CUTOFF, LAST_KEPT.minusDays(1));

        Result result = service(props(false, true, false)).run(TriggerType.SCHEDULED);

        InOrder order = inOrder(tm, ddl, audit);
        order.verify(tm).getTransaction(any());
        order.verify(ddl).setLockTimeout(Duration.ofSeconds(10));
        order.verify(ddl).createPartition(FdrDataset.FLUSSI_RENDICONTAZIONE, LAST_KEPT);
        order.verify(audit).record(argThat(r -> r.operation() == Operation.CREATE
                && r.outcome() == Outcome.COMPLETED && r.tableName().equals("FDR_FLUSSI_RENDICONTAZIONE")));
        order.verify(ddl).createPartition(FdrDataset.IUV_RENDICONTATI, LAST_KEPT);
        order.verify(audit).record(argThat(r -> r.operation() == Operation.CREATE
                && r.outcome() == Outcome.COMPLETED && r.tableName().equals("FDR_IUV_RENDICONTATI")));
        order.verify(tm).commit(any());
        assertThat(result.summary().created()).isEqualTo(2);
        assertThat(result.status()).isEqualTo(RunStatus.COMPLETED);
    }

    /** Se manca una sola delle due tabelle si crea quella, non entrambe. */
    @Test
    void siCreaSoloLaPartizioneMancante() {
        givenCatalog(CUTOFF, LAST_KEPT);
        List<FdrPartitionInfo> iuv = new ArrayList<>(catalog.partitionsOf(FdrDataset.IUV_RENDICONTATI));
        iuv.removeIf(p -> p.covers(LAST_KEPT));
        when(catalog.partitionsOf(FdrDataset.IUV_RENDICONTATI)).thenReturn(iuv);

        Result result = service(props(false, true, false)).run(TriggerType.SCHEDULED);

        verify(ddl).createPartition(FdrDataset.IUV_RENDICONTATI, LAST_KEPT);
        verify(ddl, never()).createPartition(eq(FdrDataset.FLUSSI_RENDICONTAZIONE), any());
        assertThat(result.summary().created()).isEqualTo(1);
    }

    /**
     * Il FAILED si scrive DOPO il rollback: dentro la transazione annullata sparirebbe con lei. Se la
     * seconda tabella fallisce, anche il CREATE gia' riuscito sulla prima si annulla: nessuna giornata
     * con una tabella sola.
     */
    @Test
    void unaCreazioneFallitaSiRegistraDopoIlRollback() {
        givenCatalog(CUTOFF, LAST_KEPT.minusDays(1));
        doThrow(new DataAccessResourceFailureException("lock timeout")).when(ddl)
                .createPartition(eq(FdrDataset.IUV_RENDICONTATI), any());

        Result result = service(props(false, true, false)).run(TriggerType.SCHEDULED);

        InOrder order = inOrder(tm, audit);
        order.verify(tm).rollback(any());
        order.verify(audit, times(2)).record(argThat(r -> r.outcome() == Outcome.FAILED
                && r.operation() == Operation.CREATE && "DataAccessResourceFailureException".equals(r.errorCode())));
        assertThat(result.status()).isEqualTo(RunStatus.FAILED);
        assertThat(result.summary().failed()).isEqualTo(2);
        assertThat(result.summary().created()).isZero();
    }

    /**
     * Se il record non si riesce a scrivere dentro la transazione, la DDL si annulla con lui: una
     * partizione senza traccia non deve esistere.
     */
    @Test
    void ilGuastoDellAuditDentroLaTransazioneAnnullaLaDdl() {
        givenCatalog(CUTOFF, LAST_KEPT.minusDays(1));
        doThrow(new DataAccessResourceFailureException("audit down")).doNothing().when(audit).record(any());

        Result result = service(props(false, true, false)).run(TriggerType.SCHEDULED);

        verify(tm).rollback(any());
        verify(tm, never()).commit(any());
        assertThat(result.status()).isEqualTo(RunStatus.FAILED);
        assertThat(result.summary().created()).isZero();
    }

    /** Un lock che non si ottiene una volta non si ottiene la volta dopo: dopo tre giorni di fila si smette. */
    @Test
    void dopoTreFallimentiDiFilaLaCreazioneSiFerma() {
        givenCatalog(CUTOFF, LAST_KEPT.minusDays(5));
        doThrow(new DataAccessResourceFailureException("lock timeout")).when(ddl).createPartition(any(), any());

        Result result = service(props(false, true, false)).run(TriggerType.SCHEDULED);

        verify(ddl, times(FdrPartitionMaintenanceService.MAX_CONSECUTIVE_FAILURES)).createPartition(any(), any());
        assertThat(result.summary().failed()).isEqualTo(FdrPartitionMaintenanceService.MAX_CONSECUTIVE_FAILURES * 2);
        assertThat(result.status()).isEqualTo(RunStatus.FAILED);
    }

    /**
     * Un successo azzera il conteggio: i fallimenti contano se sono <em>consecutivi</em>. Cinque giorni
     * da creare, esito F F S F F: senza l'azzeramento il terzo fallimento (il quarto giorno) fermerebbe
     * il job prima di arrivare all'ultimo; con l'azzeramento si arriva in fondo.
     */
    @Test
    void unSuccessoAzzeraIFallimentiConsecutivi() {
        givenCatalog(CUTOFF, LAST_KEPT.minusDays(5));
        for (int back : new int[] {4, 3, 1, 0}) {
            doThrow(new DataAccessResourceFailureException("lock timeout")).when(ddl)
                    .createPartition(eq(FdrDataset.FLUSSI_RENDICONTAZIONE), eq(LAST_KEPT.minusDays(back)));
        }

        Result result = service(props(false, true, false)).run(TriggerType.SCHEDULED);

        verify(ddl, atLeast(1)).createPartition(FdrDataset.FLUSSI_RENDICONTAZIONE, LAST_KEPT);
        assertThat(result.summary().failed()).as("quattro giorni, due tabelle ciascuno").isEqualTo(8);
        assertThat(result.summary().created()).as("il giorno di mezzo si crea").isEqualTo(2);
    }

    /** Righe della DEFAULT in quel giorno: PostgreSQL rifiuterebbe il CREATE, quindi non lo si tenta. */
    @Test
    void unaDefaultConRigheDelGiornoImpedisceLaCreazione() {
        givenCatalog(CUTOFF, LAST_KEPT.minusDays(1));
        when(catalog.defaultHoldsRowsFor(any(FdrPartitionInfo.class), eq(LAST_KEPT))).thenReturn(true);

        Result result = service(props(false, true, false)).run(TriggerType.SCHEDULED);

        verify(ddl, never()).createPartition(any(), any());
        assertThat(records()).hasSize(2).allMatch(r -> r.outcome() == Outcome.SKIPPED
                && FdrPartitionMaintenanceService.DEFAULT_HOLDS_ROWS.equals(r.skipReason()));
        assertThat(result.summary().skipped()).isEqualTo(2);
        assertThat(result.status()).isEqualTo(RunStatus.COMPLETED_WITH_WARNING);
    }

    @Test
    void conLaCreazioneDisabilitataSiRegistraSenzaDdl() {
        givenCatalog(CUTOFF, LAST_KEPT.minusDays(1));

        Result result = service(props(false, false, false)).run(TriggerType.SCHEDULED);

        verifyNoInteractions(tm);
        verify(ddl, never()).createPartition(any(), any());
        assertThat(records()).hasSize(2).allMatch(r -> r.outcome() == Outcome.SKIPPED
                && FdrPartitionMaintenanceService.CREATE_DISABLED.equals(r.skipReason()));
        assertThat(result.status()).as("e' una scelta, non un avviso").isEqualTo(RunStatus.COMPLETED);
    }

    // ------------------------------------------------------------------ eliminazione

    /**
     * Il DROP e' spento di default. I candidati si vedono, non si eliminano, e il campione e' limitato:
     * il primo giorno sono centinaia e sempre gli stessi, e ogni notte ripeterebbero la stessa riga.
     */
    @Test
    void conIlDropDisabilitatoNonSiEliminaEIlCampioneELimitato() {
        givenCatalog(CUTOFF.minusDays(30), LAST_KEPT);

        Result result = service(props(false, true, false)).run(TriggerType.SCHEDULED);

        verify(ddl, never()).dropPartition(anyString());
        verify(ddl, never()).lockExclusive(anyString());
        assertThat(result.summary().dropCandidates()).as("il conteggio e' esatto").isEqualTo(60);
        assertThat(result.summary().dropped()).isZero();
        List<OperationRecord> drops = records();
        assertThat(drops).hasSize(FdrPartitionMaintenanceService.DECISION_SAMPLE * 2)
                .allMatch(r -> r.operation() == Operation.DROP && r.outcome() == Outcome.SKIPPED
                        && FdrPartitionMaintenanceService.DROP_DISABLED.equals(r.skipReason()));
        assertThat(result.status()).isEqualTo(RunStatus.COMPLETED);
    }

    @Test
    void ilDropAbilitatoBloccaContaEliminaETracciaNellaStessaTransazione() {
        LocalDate day = CUTOFF.minusDays(1);
        givenCatalog(day, LAST_KEPT);
        when(catalog.countRows(FdrPartitionGuard.partitionName(FdrDataset.FLUSSI_RENDICONTAZIONE, day)))
                .thenReturn(7L);
        when(catalog.countRows(FdrPartitionGuard.partitionName(FdrDataset.IUV_RENDICONTATI, day)))
                .thenReturn(42L);
        when(catalog.sizeBytes(anyString())).thenReturn(1000L);

        Result result = service(props(false, true, true)).run(TriggerType.SCHEDULED);

        InOrder order = inOrder(tm, ddl, gate, audit);
        order.verify(tm).getTransaction(any());
        order.verify(ddl).setLockTimeout(Duration.ofSeconds(10));
        order.verify(gate).blockerFor(day);
        // I padri PRIMA delle partizioni, sempre FLUSSI poi IUV: l'ordine opposto a una lettura non
        // potata (padre, poi figlie) darebbe un deadlock con il DROP, che prende comunque il padre.
        order.verify(ddl).lockParentExclusive(FdrDataset.FLUSSI_RENDICONTAZIONE);
        order.verify(ddl).lockParentExclusive(FdrDataset.IUV_RENDICONTATI);
        order.verify(ddl, times(2)).lockExclusive(anyString());
        order.verify(ddl, times(2)).dropPartition(anyString());
        order.verify(audit, times(2)).record(argThat(r -> r.outcome() == Outcome.COMPLETED));
        order.verify(tm).commit(any());

        List<OperationRecord> completed = records();
        assertThat(completed).hasSize(2).allMatch(r -> r.operation() == Operation.DROP
                && FdrPartitionMaintenanceService.BEYOND_RETENTION.equals(r.eligibilityReason())
                && CUTOFF.equals(r.cutoff()) && r.sizeBytesBefore() == 1000L
                && r.rowsBefore().equals(r.rowsDeleted()));
        assertThat(completed).extracting(OperationRecord::rowsBefore).containsExactly(7L, 42L);
        assertThat(result.summary().dropped()).isEqualTo(2);
        assertThat(result.status()).isEqualTo(RunStatus.COMPLETED);
    }

    /** Un giorno ancora in lavorazione non si elimina: la transazione si annulla e non resta nulla di fatto. */
    @Test
    void unGiornoInLavorazioneNonSiElimina() {
        LocalDate day = CUTOFF.minusDays(1);
        givenCatalog(day, LAST_KEPT);
        when(gate.blockerFor(day)).thenReturn(Optional.of(FdrPartitionDayGate.LEASE_ALIVE));

        Result result = service(props(false, true, true)).run(TriggerType.SCHEDULED);

        // un giorno che si salta non deve fermare le query sui padri: il lock esclusivo si prende solo
        // per un giorno che si sta davvero per eliminare
        verify(ddl, never()).lockParentExclusive(any());
        verify(ddl, never()).lockExclusive(anyString());
        verify(ddl, never()).dropPartition(anyString());
        assertThat(statuses).hasSize(1);
        assertThat(statuses.get(0).isRollbackOnly()).isTrue();
        assertThat(records()).hasSize(2).allMatch(r -> r.outcome() == Outcome.SKIPPED
                && FdrPartitionDayGate.LEASE_ALIVE.equals(r.skipReason()) && r.operation() == Operation.DROP);
        assertThat(result.summary().skipped()).isEqualTo(2);
        assertThat(result.status()).isEqualTo(RunStatus.COMPLETED_WITH_WARNING);
    }

    /** Il secondo DROP che fallisce annulla anche il primo, e non si scrive mai un COMPLETED. */
    @Test
    void unDropFallitoNonLasciaNessunCompleted() {
        LocalDate day = CUTOFF.minusDays(1);
        givenCatalog(day, LAST_KEPT);
        doThrow(new DataAccessResourceFailureException("lock timeout")).when(ddl)
                .dropPartition(FdrPartitionGuard.partitionName(FdrDataset.IUV_RENDICONTATI, day));

        Result result = service(props(false, true, true)).run(TriggerType.SCHEDULED);

        verify(tm).rollback(any());
        assertThat(records()).hasSize(2).allMatch(r -> r.outcome() == Outcome.FAILED
                && r.operation() == Operation.DROP);
        assertThat(result.summary().failed()).isEqualTo(2);
        assertThat(result.summary().dropped()).isZero();
        assertThat(result.status()).isEqualTo(RunStatus.FAILED);
    }

    /**
     * Nell'audit il codice d'errore di un guasto SQL e' lo SQLSTATE, non il nome della classe con
     * cui Spring lo avvolge. {@code UncategorizedSQLException} e' lo stesso per un lock non
     * ottenuto, una dipendenza che impedisce il DROP o un deadlock: chi legge la tabella non
     * avrebbe modo di distinguerli, mentre il changeSet 13 scrive gia' lo SQLSTATE nella stessa
     * colonna e i due percorsi devono parlare allo stesso modo.
     */
    @Test
    void unGuastoSqlSiRegistraConIlSuoSqlState() {
        LocalDate day = CUTOFF.minusDays(1);
        givenCatalog(day, LAST_KEPT);
        SQLException dependent = new SQLException("cannot drop table because other objects depend on it", "2BP01");
        doThrow(new UncategorizedSQLException("drop", "DROP TABLE x", dependent)).when(ddl)
                .dropPartition(FdrPartitionGuard.partitionName(FdrDataset.IUV_RENDICONTATI, day));

        service(props(false, true, true)).run(TriggerType.SCHEDULED);

        assertThat(records()).hasSize(2).allMatch(r -> r.outcome() == Outcome.FAILED
                && "2BP01".equals(r.errorCode()));
    }

    /** Senza uno SQLSTATE nella catena delle cause resta il nome della classe, come prima. */
    @Test
    void unGuastoNonSqlSiRegistraConIlNomeDellaClasse() {
        SQLException senzaStato = new SQLException("no state");
        assertThat(FdrPartitionMaintenanceService.errorCodeOf(new IllegalStateException("x", senzaStato)))
                .isEqualTo("IllegalStateException");
        assertThat(FdrPartitionMaintenanceService.errorCodeOf(new IllegalStateException("plain")))
                .isEqualTo("IllegalStateException");
    }

    /** Un ciclo nella catena delle cause non deve far girare la ricerca all'infinito. */
    @Test
    void laRicercaDelloSqlStateReggeUnaCatenaCircolare() {
        IllegalStateException a = new IllegalStateException("a");
        IllegalArgumentException b = new IllegalArgumentException("b", a);
        a.initCause(b);

        assertThat(FdrPartitionMaintenanceService.errorCodeOf(a)).isEqualTo("IllegalStateException");
    }

    // ------------------------------------------------------------------ anomalie e DEFAULT

    @Test
    void unaCoppiaIncompletaNonSiEliminaESiRegistra() {
        LocalDate old = CUTOFF.minusDays(2);
        givenCatalog(CUTOFF, LAST_KEPT);
        List<FdrPartitionInfo> flussi = new ArrayList<>(catalog.partitionsOf(FdrDataset.FLUSSI_RENDICONTAZIONE));
        flussi.add(daily(FdrDataset.FLUSSI_RENDICONTAZIONE, old));
        when(catalog.partitionsOf(FdrDataset.FLUSSI_RENDICONTAZIONE)).thenReturn(flussi);

        Result result = service(props(false, true, true)).run(TriggerType.SCHEDULED);

        verify(ddl, never()).dropPartition(anyString());
        assertThat(records()).singleElement().satisfies(r -> {
            assertThat(r.outcome()).isEqualTo(Outcome.SKIPPED);
            assertThat(r.skipReason()).isEqualTo(FdrPartitionPlanner.PAIR_INCOMPLETE);
        });
        assertThat(result.status()).isEqualTo(RunStatus.COMPLETED_WITH_WARNING);
    }

    /** Bound illeggibili: non si tocca, e la run lo dice a ogni notte finche' qualcuno non lo risolve. */
    @Test
    void unaPartizioneDaNonToccareRendeLaRunConAvviso() {
        List<FdrPartitionInfo> flussi = new ArrayList<>(catalog.partitionsOf(FdrDataset.FLUSSI_RENDICONTAZIONE));
        flussi.add(FdrPartitionInfo.fromCatalog("FDR_FLUSSI_RENDICONTAZIONE_STRANA", "FOR VALUES IN ('a')", true));
        when(catalog.partitionsOf(FdrDataset.FLUSSI_RENDICONTAZIONE)).thenReturn(flussi);

        Result result = service(props(false, true, true)).run(TriggerType.SCHEDULED);

        verify(ddl, never()).dropPartition(anyString());
        assertThat(result.summary().skipped()).isEqualTo(1);
        assertThat(result.status()).isEqualTo(RunStatus.COMPLETED_WITH_WARNING);
    }

    @Test
    void leRigheNellaDefaultRendonoLaRunConAvvisoESiContano() {
        when(catalog.countRows("fdr_iuv_rendicontati_default")).thenReturn(5L);

        Result result = service(props(false, true, true)).run(TriggerType.SCHEDULED);

        assertThat(result.summary().defaultIuvRows()).isEqualTo(5L);
        assertThat(result.summary().defaultFlussiRows()).isZero();
        assertThat(result.status()).isEqualTo(RunStatus.COMPLETED_WITH_WARNING);
    }

    // ------------------------------------------------------------------ tracciabilita' e guasti

    /** Senza la riga dell'esecuzione non si tocca niente: un job che non sa tracciarsi non deve cominciare. */
    @Test
    void senzaLaRigaDellaRunNonSiEseguonoDdl() {
        givenCatalog(CUTOFF.minusDays(2), LAST_KEPT.minusDays(2));
        DataAccessResourceFailureException down = new DataAccessResourceFailureException("audit down");
        doThrow(down).when(audit).openRun(any());

        assertThatThrownBy(() -> service(props(false, true, true)).run(TriggerType.SCHEDULED)).isSameAs(down);

        verifyNoInteractions(tm);
        verifyNoInteractions(ddl);
        verifyNoInteractions(catalog);
        verify(audit, never()).closeRun(any(), any(), any(), any(), anyLong(), any(), any());
    }

    /** Le run rimaste RUNNING si chiudono prima di aprirne una nuova, con la soglia contata dall'ora corrente. */
    @Test
    void leRunMorteSiChiudonoPrimaDiAprireLaNuova() {
        service(props(true, true, true)).run(TriggerType.SCHEDULED);

        InOrder order = inOrder(audit);
        order.verify(audit).interruptStaleRuns(NOW.minus(Duration.ofMinutes(30)), NOW);
        order.verify(audit).openRun(any());
    }

    /** Oggi si legge nel fuso configurato: alle 00:30 di Roma del 1/1 la data UTC e' ancora il 31/12. */
    @Test
    void oggiSiLeggeNelFusoConfiguratoNonInUtc() {
        Clock beforeMidnightUtc = Clock.fixed(Instant.parse("2026-12-31T23:30:00Z"), ZoneOffset.UTC);
        FdrPartitionMaintenanceService service = new FdrPartitionMaintenanceService(props(true, true, true), catalog,
                ddl, gate, audit, tm, beforeMidnightUtc);

        service.run(TriggerType.SCHEDULED);

        ArgumentCaptor<RunStart> start = ArgumentCaptor.forClass(RunStart.class);
        verify(audit).openRun(start.capture());
        assertThat(start.getValue().cutoff()).isEqualTo(LocalDate.of(2026, 6, 1));
        assertThat(start.getValue().futureHorizon()).isEqualTo(LocalDate.of(2027, 2, 1));
        assertThat(start.getValue().timezone()).isEqualTo("Europe/Rome");
    }

    @Test
    void ilRunIdDellaChiusuraEQuelloDellApertura() {
        Result result = service(props(true, true, true)).run(TriggerType.MANUAL);

        ArgumentCaptor<RunStart> start = ArgumentCaptor.forClass(RunStart.class);
        verify(audit).openRun(start.capture());
        verify(audit).closeRun(eq(start.getValue().runId()), eq(RunStatus.COMPLETED), any(RunSummary.class),
                any(Instant.class), anyLong(), isNull(), isNull());
        assertThat(result.runId()).isEqualTo(start.getValue().runId());
        assertThat(start.getValue().trigger()).isEqualTo(TriggerType.MANUAL);
    }

    @Test
    void unaEccezioneInattesaChiudeLaRunComeFailedERilancia() {
        IllegalStateException boom = new IllegalStateException("catalog down");
        when(catalog.partitionsOf(any())).thenThrow(boom);

        assertThatThrownBy(() -> service(props(false, true, true)).run(TriggerType.SCHEDULED)).isSameAs(boom);

        verify(audit).closeRun(anyString(), eq(RunStatus.FAILED), any(RunSummary.class), any(Instant.class),
                anyLong(), eq("IllegalStateException"), eq("catalog down"));
    }

    /**
     * Lo SQLSTATE vale anche per la riga di testata della run, non solo per le operazioni: i due
     * punti che scrivono un codice d'errore devono usare lo stesso vocabolario.
     */
    @Test
    void laRunFallitaPerUnGuastoSqlSiChiudeConLoSqlState() {
        SQLException deadlock = new SQLException("deadlock detected", "40P01");
        UncategorizedSQLException boom = new UncategorizedSQLException("catalog", "SELECT 1", deadlock);
        when(catalog.partitionsOf(any())).thenThrow(boom);

        assertThatThrownBy(() -> service(props(false, true, true)).run(TriggerType.SCHEDULED)).isSameAs(boom);

        verify(audit).closeRun(anyString(), eq(RunStatus.FAILED), any(RunSummary.class), any(Instant.class),
                anyLong(), eq("40P01"), anyString());
    }

    /** Se anche la chiusura fallisce, a chi legge arriva la causa vera, con il guasto dell'audit in allegato. */
    @Test
    void ilGuastoDellaChiusuraNonSostituisceLaCausa() {
        IllegalStateException boom = new IllegalStateException("catalog down");
        when(catalog.partitionsOf(any())).thenThrow(boom);
        DataAccessResourceFailureException auditDown = new DataAccessResourceFailureException("audit down");
        doThrow(auditDown).when(audit).closeRun(any(), any(), any(), any(), anyLong(), any(), any());

        assertThatThrownBy(() -> service(props(false, true, true)).run(TriggerType.SCHEDULED))
                .isSameAs(boom)
                .hasSuppressedException(auditDown);
    }

    @Test
    void unGuastoDelloStoricoDopoUnFallimentoNonNascondeLaCausa() {
        givenCatalog(CUTOFF, LAST_KEPT.minusDays(1));
        DataAccessResourceFailureException ddlDown = new DataAccessResourceFailureException("lock timeout");
        doThrow(ddlDown).when(ddl).createPartition(any(), any());
        DataAccessResourceFailureException auditDown = new DataAccessResourceFailureException("audit down");
        doNothing().doThrow(auditDown).when(audit).record(any());

        Result result = service(props(false, true, false)).run(TriggerType.SCHEDULED);

        assertThat(result.status()).as("l'esito e' quello della DDL, non dell'audit").isEqualTo(RunStatus.FAILED);
        assertThat(result.summary().failed()).isEqualTo(2);
    }

    // ------------------------------------------------------------------ utilita'

    private FdrPartitionMaintenanceService service(FdrProperties properties) {
        return new FdrPartitionMaintenanceService(properties, catalog, ddl, gate, audit, tm,
                Clock.fixed(NOW, ZoneOffset.UTC));
    }

    private static FdrProperties props(boolean dryRun, boolean create, boolean drop) {
        FdrProperties properties = new FdrProperties();
        FdrProperties.Partition cfg = properties.getPartition();
        cfg.setEnabled(true);
        cfg.setDryRun(dryRun);
        cfg.setCreateEnabled(create);
        cfg.setDropEnabled(drop);
        return properties;
    }

    /** Un catalogo con una partizione per giorno nell'intervallo (estremi inclusi) per entrambe le tabelle, piu' la DEFAULT. */
    private void givenCatalog(LocalDate first, LocalDate last) {
        for (FdrDataset dataset : FdrDataset.values()) {
            List<FdrPartitionInfo> partitions = new ArrayList<>();
            for (LocalDate d = first; !d.isAfter(last); d = d.plusDays(1)) {
                partitions.add(daily(dataset, d));
            }
            partitions.add(FdrPartitionInfo.defaultPartition(
                    FdrPartitionGuard.tableName(dataset).toLowerCase(Locale.ROOT) + "_default", true));
            when(catalog.partitionsOf(dataset)).thenReturn(partitions);
        }
    }

    private static FdrPartitionInfo daily(FdrDataset dataset, LocalDate day) {
        return FdrPartitionInfo.fromCatalog(FdrPartitionGuard.partitionName(dataset, day),
                "FOR VALUES FROM ('" + day + "') TO ('" + day.plusDays(1) + "')", true);
    }

    private List<OperationRecord> records() {
        ArgumentCaptor<OperationRecord> captor = ArgumentCaptor.forClass(OperationRecord.class);
        verify(audit, atLeast(0)).record(captor.capture());
        return captor.getAllValues();
    }
}

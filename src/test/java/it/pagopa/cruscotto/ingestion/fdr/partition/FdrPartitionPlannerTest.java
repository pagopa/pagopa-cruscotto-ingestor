package it.pagopa.cruscotto.ingestion.fdr.partition;

import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionPlanner.Plan;
import it.pagopa.cruscotto.ingestion.fdr.partition.FdrPartitionPlanner.Window;
import it.pagopa.cruscotto.ingestion.fdr.persistence.FdrPartitionGuard;
import it.pagopa.cruscotto.ingestion.fdr.storage.FdrDataset;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Ancora il calendario e il diff col catalogo, cioe' le sole cose in cui questo job puo' sbagliare di
 * un giorno e cancellare (o non cancellare) la partizione sbagliata.
 *
 * <p>Le date sono fisse di proposito: provare il fine mese o l'anno bisestile aspettando il giorno
 * giusto non si fa, e un test che dipende da {@code LocalDate.now()} non dice niente su quelli.
 */
class FdrPartitionPlannerTest {

    private static final FdrDataset FLUSSI = FdrDataset.FLUSSI_RENDICONTAZIONE;
    private static final FdrDataset IUV = FdrDataset.IUV_RENDICONTATI;

    // ─── La finestra ─────────────────────────────────────────────────────────────

    /** Sette mesi indietro, uno avanti, mesi di calendario. */
    @Test
    void laFinestraEDiSetteMesiIndietroEUnoAvanti() {
        Window w = FdrPartitionPlanner.windowFor(LocalDate.of(2026, 12, 16), 7, 1);

        assertThat(w.cutoff()).isEqualTo(LocalDate.of(2026, 5, 16));
        assertThat(w.lastKeptDay()).isEqualTo(LocalDate.of(2027, 1, 16));
        assertThat(w.today()).isEqualTo(LocalDate.of(2026, 12, 16));
    }

    /**
     * Il troncamento di fine mese sbaglia nel verso sicuro: la soglia di retention va INDIETRO (si
     * conserva un giorno in piu'), mai avanti. 31 gennaio meno sette mesi non esiste in giugno.
     */
    @Test
    void ilFineMeseRiduceLaSogliaAlMassimoDelMeseEMaiOltre() {
        assertThat(FdrPartitionPlanner.windowFor(LocalDate.of(2027, 1, 31), 7, 1).cutoff())
                .isEqualTo(LocalDate.of(2026, 6, 30));
        assertThat(FdrPartitionPlanner.windowFor(LocalDate.of(2026, 10, 31), 7, 1).cutoff())
                .isEqualTo(LocalDate.of(2026, 3, 31));
        assertThat(FdrPartitionPlanner.windowFor(LocalDate.of(2026, 9, 30), 7, 1).cutoff())
                .as("febbraio non ha il 30: si ferma al 28")
                .isEqualTo(LocalDate.of(2026, 2, 28));
    }

    /** Lo stesso troncamento sul lato futuro: l'orizzonte si accorcia di qualche giorno e il job dopo lo recupera. */
    @Test
    void ilFineMeseAccorciaLOrizzonteSulLatoFuturo() {
        assertThat(FdrPartitionPlanner.windowFor(LocalDate.of(2027, 1, 31), 7, 1).lastKeptDay())
                .isEqualTo(LocalDate.of(2027, 2, 28));
    }

    @Test
    void ilGiornoBisestileEGestito() {
        assertThat(FdrPartitionPlanner.windowFor(LocalDate.of(2028, 1, 31), 7, 1).lastKeptDay())
                .as("2028 e' bisestile: febbraio ha il 29")
                .isEqualTo(LocalDate.of(2028, 2, 29));
        assertThat(FdrPartitionPlanner.windowFor(LocalDate.of(2028, 2, 29), 7, 1).cutoff())
                .isEqualTo(LocalDate.of(2027, 7, 29));
        assertThat(FdrPartitionPlanner.windowFor(LocalDate.of(2029, 1, 31), 7, 1).lastKeptDay())
                .as("2029 non lo e'")
                .isEqualTo(LocalDate.of(2029, 2, 28));
    }

    @Test
    void ilCambioAnnoNonSpostaNulla() {
        Window w = FdrPartitionPlanner.windowFor(LocalDate.of(2027, 1, 1), 7, 1);

        assertThat(w.cutoff()).isEqualTo(LocalDate.of(2026, 6, 1));
        assertThat(w.lastKeptDay()).isEqualTo(LocalDate.of(2027, 2, 1));
    }

    /** Il 1 giugno meno sette mesi e' il 1 novembre dell'anno prima: attraversa il capodanno. */
    @Test
    void laRetentionAttraversaIlCapodanno() {
        assertThat(FdrPartitionPlanner.windowFor(LocalDate.of(2027, 5, 15), 7, 1).cutoff())
                .isEqualTo(LocalDate.of(2026, 10, 15));
    }

    @Test
    void gliEstremiDellaFinestraSonoInclusi() {
        Window w = FdrPartitionPlanner.windowFor(LocalDate.of(2026, 12, 16), 7, 1);

        assertThat(w.keeps(w.cutoff().minusDays(1))).isFalse();
        assertThat(w.keeps(w.cutoff())).as("il cutoff e' il primo giorno CONSERVATO").isTrue();
        assertThat(w.keeps(w.lastKeptDay())).as("l'ultimo giorno e' incluso").isTrue();
        assertThat(w.keeps(w.lastKeptDay().plusDays(1))).isFalse();
    }

    @Test
    void retentionELookaheadDevonoEssereAlmenoUnMese() {
        assertThatThrownBy(() -> FdrPartitionPlanner.windowFor(LocalDate.of(2026, 12, 16), 0, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> FdrPartitionPlanner.windowFor(LocalDate.of(2026, 12, 16), 7, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    // ─── Creazione ───────────────────────────────────────────────────────────────

    /** Un catalogo che copre l'intera finestra produce un piano vuoto: e' l'idempotenza. */
    @Test
    void unCatalogoCompletoNonHaNienteDaCreare() {
        Window w = FdrPartitionPlanner.windowFor(LocalDate.of(2026, 12, 16), 7, 1);

        Plan plan = FdrPartitionPlanner.plan(w, catalog(w.cutoff(), w.lastKeptDay()));

        assertThat(plan.creates()).isEmpty();
        assertThat(plan.drops()).isEmpty();
        assertThat(plan.anomalies()).isEmpty();
    }

    /** Il piano che il job calcola dopo aver creato tutto e' vuoto: rieseguire non fa niente. */
    @Test
    void ripianificareDopoAverCreatoNonProduceNulla() {
        Window w = FdrPartitionPlanner.windowFor(LocalDate.of(2026, 12, 16), 7, 1);
        Map<FdrDataset, List<FdrPartitionInfo>> cat = catalog(w.cutoff().plusDays(10), w.lastKeptDay());

        Plan first = FdrPartitionPlanner.plan(w, cat);
        assertThat(first.creates()).hasSize(10);

        for (FdrPartitionPlanner.CreateItem item : first.creates()) {
            for (FdrDataset ds : item.missing()) {
                cat.get(ds).add(daily(ds, item.day()));
            }
        }

        assertThat(FdrPartitionPlanner.plan(w, cat).creates()).isEmpty();
    }

    @Test
    void creaSoloLeTabelleChePerdonoLaPartizione() {
        Window w = FdrPartitionPlanner.windowFor(LocalDate.of(2026, 12, 16), 7, 1);
        Map<FdrDataset, List<FdrPartitionInfo>> cat = catalog(w.cutoff(), w.lastKeptDay());
        LocalDate day = LocalDate.of(2026, 12, 20);
        cat.get(IUV).removeIf(p -> p.covers(day));

        Plan plan = FdrPartitionPlanner.plan(w, cat);

        assertThat(plan.creates()).hasSize(1);
        assertThat(plan.creates().get(0).day()).isEqualTo(day);
        assertThat(plan.creates().get(0).missing()).containsExactly(IUV);
    }

    /** Un job fermo per giorni non ha un percorso di recupero: il diff successivo e' solo piu' grande. */
    @Test
    void unJobFermoPerGiorniRecuperaTuttoInUnaVolta() {
        Window w = FdrPartitionPlanner.windowFor(LocalDate.of(2026, 12, 16), 7, 1);
        Map<FdrDataset, List<FdrPartitionInfo>> cat = catalog(w.cutoff(), w.lastKeptDay().minusDays(9));

        Plan plan = FdrPartitionPlanner.plan(w, cat);

        assertThat(plan.creates()).hasSize(9);
        assertThat(plan.creates().get(0).day()).isEqualTo(w.lastKeptDay().minusDays(8));
        assertThat(plan.creates().get(8).day()).isEqualTo(w.lastKeptDay());
    }

    /** Anche il passato dentro la retention va coperto: un BOOTSTRAP su quella giornata trova la partizione. */
    @Test
    void creaAncheIGiorniPassatiDentroLaRetention() {
        Window w = FdrPartitionPlanner.windowFor(LocalDate.of(2026, 12, 16), 7, 1);
        Map<FdrDataset, List<FdrPartitionInfo>> cat = catalog(w.cutoff().plusDays(3), w.lastKeptDay());

        Plan plan = FdrPartitionPlanner.plan(w, cat);

        assertThat(plan.creates()).extracting(FdrPartitionPlanner.CreateItem::day)
                .containsExactly(w.cutoff(), w.cutoff().plusDays(1), w.cutoff().plusDays(2));
    }

    /** Una partizione larga scritta a mano copre i suoi giorni: riprovare il CREATE si sovrapporrebbe e fallirebbe. */
    @Test
    void unaPartizioneMensileImpedisceDiRiprovareICreateSuiSuoiGiorni() {
        Window w = FdrPartitionPlanner.windowFor(LocalDate.of(2026, 12, 16), 7, 1);
        Map<FdrDataset, List<FdrPartitionInfo>> cat = catalog(w.cutoff(), w.lastKeptDay());
        cat.get(FLUSSI).removeIf(p -> p.from().getYear() == 2026 && p.from().getMonthValue() == 12);
        cat.get(FLUSSI).add(new FdrPartitionInfo("MANUALE_202612", LocalDate.of(2026, 12, 1),
                LocalDate.of(2027, 1, 1), false, true));

        Plan plan = FdrPartitionPlanner.plan(w, cat);

        assertThat(plan.creates()).as("nessun CREATE sul dicembre coperto dalla partizione mensile").isEmpty();
        assertThat(plan.anomalies()).extracting(FdrPartitionPlanner.Anomaly::code)
                .containsExactly(FdrPartitionPlanner.NON_DAILY_PARTITION);
    }

    // ─── Eliminazione ────────────────────────────────────────────────────────────

    /**
     * Il giorno del cutoff NON e' candidato: e' il primo conservato. Una partizione e' eliminabile
     * solo se il suo estremo superiore (escluso) e' {@code <= cutoff}, cioe' se e' interamente oltre.
     */
    @Test
    void ilGiornoDelCutoffEIlPrimoConservatoENonUnCandidato() {
        Window w = FdrPartitionPlanner.windowFor(LocalDate.of(2026, 12, 16), 7, 1);
        Map<FdrDataset, List<FdrPartitionInfo>> cat = catalog(w.cutoff().minusDays(3), w.lastKeptDay());

        Plan plan = FdrPartitionPlanner.plan(w, cat);

        assertThat(plan.drops()).extracting(FdrPartitionPlanner.DropItem::day)
                .containsExactly(w.cutoff().minusDays(3), w.cutoff().minusDays(2), w.cutoff().minusDays(1));
        assertThat(plan.drops()).extracting(FdrPartitionPlanner.DropItem::day).doesNotContain(w.cutoff());
    }

    @Test
    void ilDropNonTocchaMaiIlFuturo() {
        Window w = FdrPartitionPlanner.windowFor(LocalDate.of(2026, 12, 16), 7, 1);
        Map<FdrDataset, List<FdrPartitionInfo>> cat = catalog(w.cutoff(), w.lastKeptDay().plusDays(200));

        assertThat(FdrPartitionPlanner.plan(w, cat).drops()).isEmpty();
    }

    @Test
    void unaCoppiaEliminabileContieneEntrambeLePartizioniReali() {
        Window w = FdrPartitionPlanner.windowFor(LocalDate.of(2026, 12, 16), 7, 1);
        Map<FdrDataset, List<FdrPartitionInfo>> cat = catalog(w.cutoff().minusDays(1), w.lastKeptDay());

        FdrPartitionPlanner.DropItem drop = FdrPartitionPlanner.plan(w, cat).drops().get(0);

        assertThat(drop.partitions().get(FLUSSI).name()).isEqualTo("FDR_FLUSSI_RENDICONTAZIONE_20260515");
        assertThat(drop.partitions().get(IUV).name()).isEqualTo("FDR_IUV_RENDICONTATI_20260515");
    }

    /**
     * Una coppia incompleta non si elimina a meta': si riporta. Dice che qualcuno ha toccato lo
     * schema, e quel qualcuno va cercato prima di cancellare il resto.
     */
    @Test
    void unaCoppiaIncompletaNonSiEliminaESiRiporta() {
        Window w = FdrPartitionPlanner.windowFor(LocalDate.of(2026, 12, 16), 7, 1);
        Map<FdrDataset, List<FdrPartitionInfo>> cat = catalog(w.cutoff().minusDays(2), w.lastKeptDay());
        LocalDate orphanDay = w.cutoff().minusDays(1);
        cat.get(IUV).removeIf(p -> p.covers(orphanDay));

        Plan plan = FdrPartitionPlanner.plan(w, cat);

        assertThat(plan.drops()).extracting(FdrPartitionPlanner.DropItem::day).doesNotContain(orphanDay);
        assertThat(plan.anomalies()).singleElement().satisfies(a -> {
            assertThat(a.code()).isEqualTo(FdrPartitionPlanner.PAIR_INCOMPLETE);
            assertThat(a.dataset()).isEqualTo(FLUSSI);
            assertThat(a.day()).isEqualTo(orphanDay);
        });
    }

    @Test
    void unProprietarioDiversoNonSiElimina() {
        Window w = FdrPartitionPlanner.windowFor(LocalDate.of(2026, 12, 16), 7, 1);
        Map<FdrDataset, List<FdrPartitionInfo>> cat = catalog(w.cutoff().minusDays(1), w.lastKeptDay());
        LocalDate day = w.cutoff().minusDays(1);
        cat.get(IUV).replaceAll(p -> p.covers(day)
                ? new FdrPartitionInfo(p.name(), p.from(), p.to(), false, false) : p);

        Plan plan = FdrPartitionPlanner.plan(w, cat);

        assertThat(plan.drops()).isEmpty();
        assertThat(plan.anomalies()).singleElement()
                .satisfies(a -> assertThat(a.code()).isEqualTo(FdrPartitionPlanner.OWNER_MISMATCH));
    }

    /** Bound giusto e nome sbagliato: una partizione ricreata a mano non e' piu' una di cui il job conosca la storia. */
    @Test
    void ilBoundGiornalieroConNomeDiversoNonSiElimina() {
        Window w = FdrPartitionPlanner.windowFor(LocalDate.of(2026, 12, 16), 7, 1);
        Map<FdrDataset, List<FdrPartitionInfo>> cat = catalog(w.cutoff().minusDays(1), w.lastKeptDay());
        LocalDate day = w.cutoff().minusDays(1);
        cat.get(FLUSSI).replaceAll(p -> p.covers(day)
                ? new FdrPartitionInfo("RICREATA_A_MANO", p.from(), p.to(), false, true) : p);

        Plan plan = FdrPartitionPlanner.plan(w, cat);

        assertThat(plan.drops()).isEmpty();
        assertThat(plan.anomalies()).extracting(FdrPartitionPlanner.Anomaly::code)
                .contains(FdrPartitionPlanner.NAMING_MISMATCH);
    }

    /** La DEFAULT non ha bound e non e' mai candidata, qualunque sia la retention. */
    @Test
    void laDefaultNonEMaiCandidata() {
        Window w = FdrPartitionPlanner.windowFor(LocalDate.of(2026, 12, 16), 7, 1);
        Map<FdrDataset, List<FdrPartitionInfo>> cat = catalog(w.cutoff(), w.lastKeptDay());
        for (FdrDataset ds : FdrDataset.values()) {
            cat.get(ds).add(FdrPartitionInfo.defaultPartition(FdrPartitionGuard.tableName(ds).toLowerCase() + "_default", true));
        }

        Plan plan = FdrPartitionPlanner.plan(w, cat);

        assertThat(plan.drops()).isEmpty();
        assertThat(plan.creates()).isEmpty();
        assertThat(plan.anomalies()).isEmpty();
    }

    @Test
    void unBoundIllegibileSiRiportaENonSiTocca() {
        Window w = FdrPartitionPlanner.windowFor(LocalDate.of(2026, 12, 16), 7, 1);
        Map<FdrDataset, List<FdrPartitionInfo>> cat = catalog(w.cutoff(), w.lastKeptDay());
        cat.get(FLUSSI).add(FdrPartitionInfo.fromCatalog("STRANA", "FOR VALUES IN ('x')", true));

        Plan plan = FdrPartitionPlanner.plan(w, cat);

        assertThat(plan.drops()).isEmpty();
        assertThat(plan.anomalies()).singleElement().satisfies(a -> {
            assertThat(a.code()).isEqualTo(FdrPartitionPlanner.UNREADABLE_BOUNDS);
            assertThat(a.day()).isNull();
        });
    }

    @Test
    void ilConteggioDelleTrovateEscludeLaDefault() {
        Window w = FdrPartitionPlanner.windowFor(LocalDate.of(2026, 12, 16), 7, 1);
        Map<FdrDataset, List<FdrPartitionInfo>> cat = catalog(w.cutoff(), w.cutoff().plusDays(4));
        cat.get(IUV).add(FdrPartitionInfo.defaultPartition("fdr_iuv_rendicontati_default", true));

        assertThat(FdrPartitionPlanner.plan(w, cat).partitionsFound()).isEqualTo(10);
    }

    /** Il piano e' ordinato per giorno crescente: e' cosi' che il job crea prima il passato e poi il futuro. */
    @Test
    void ilPianoEOrdinatoPerGiorno() {
        Window w = FdrPartitionPlanner.windowFor(LocalDate.of(2026, 12, 16), 7, 1);
        Plan plan = FdrPartitionPlanner.plan(w, catalog(w.cutoff().plusDays(5), w.cutoff().plusDays(6)));

        List<LocalDate> days = plan.creates().stream().map(FdrPartitionPlanner.CreateItem::day).toList();
        assertThat(days).isSorted();
    }

    // ─── Fixture ─────────────────────────────────────────────────────────────────

    /** Un catalogo con le partizioni giornaliere conformi per tutti i giorni in {@code [from, to]}. */
    private static Map<FdrDataset, List<FdrPartitionInfo>> catalog(LocalDate from, LocalDate to) {
        Map<FdrDataset, List<FdrPartitionInfo>> cat = new EnumMap<>(FdrDataset.class);
        for (FdrDataset ds : FdrDataset.values()) {
            List<FdrPartitionInfo> list = new ArrayList<>();
            for (LocalDate d = from; !d.isAfter(to); d = d.plusDays(1)) {
                list.add(daily(ds, d));
            }
            cat.put(ds, list);
        }
        return cat;
    }

    private static FdrPartitionInfo daily(FdrDataset ds, LocalDate day) {
        return new FdrPartitionInfo(FdrPartitionGuard.partitionName(ds, day), day, day.plusDays(1), false, true);
    }
}

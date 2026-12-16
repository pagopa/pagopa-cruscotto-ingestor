package it.pagopa.cruscotto.ingestion.fdr.partition;

import it.pagopa.cruscotto.ingestion.fdr.storage.FdrDataset;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Decide cosa fare delle partizioni, senza toccare nulla.
 *
 * <p>E' una funzione pura di {@code (oggi, catalogo)}: nessun I/O, nessun orologio, nessuno stato.
 * La scelta e' di proposito e regge tutto il resto del disegno:
 * <ul>
 *   <li><strong>idempotenza gratis</strong> — il piano nasce dal <em>diff</em> fra la finestra attesa
 *       e cio' che il catalogo contiene, non da uno stato memorizzato. Rieseguirlo subito dopo
 *       produce un piano vuoto, e un job fermo per dieci giorni non ha bisogno di un percorso di
 *       recupero: il diff successivo e' semplicemente piu' grande;</li>
 *   <li><strong>testabile senza database</strong> — il calendario (fine mese, anni bisestili, cambio
 *       d'anno) e' la parte in cui e' piu' facile sbagliare di un giorno, e si prova qui con date
 *       fisse invece che aspettando il mese giusto.</li>
 * </ul>
 *
 * <h2>La finestra</h2>
 * Dato {@code oggi}, i giorni da <em>tenere</em> sono {@code [cutoff, lastKeptDay]}, estremi
 * <strong>inclusi</strong>:
 * <pre>
 *   cutoff      = oggi - retentionMonths    primo giorno conservato
 *   lastKeptDay = oggi + lookaheadMonths    ultimo giorno con la partizione gia' pronta
 * </pre>
 * Mesi di calendario, non giorni: {@link LocalDate#minusMonths} e {@link LocalDate#plusMonths}
 * <em>riducono</em> il giorno al massimo del mese di arrivo ({@code 2027-01-31 - 7 mesi} e'
 * {@code 2026-06-30}). Il troncamento sbaglia sempre nel verso sicuro: la soglia di retention si
 * sposta <em>indietro</em>, cioe' si conserva un giorno in piu', mai uno in meno. Sul lato futuro
 * ({@code 2027-01-31 + 1 mese = 2027-02-28}) l'orizzonte si accorcia di qualche giorno una volta
 * l'anno, e il job della notte dopo lo recupera. Va tenuto presente prima di "correggerlo".
 *
 * <h2>Cosa e' eliminabile</h2>
 * Una partizione giornaliera e' candidata al DROP se il suo estremo superiore (<strong>escluso</strong>)
 * e' {@code <= cutoff}, cioe' se e' <em>interamente</em> oltre la retention. Il giorno del cutoff
 * non e' mai candidato: e' il primo conservato. Si guarda sempre la <strong>coppia</strong>: una
 * giornata ha due partizioni (FLUSSI e IUV) e si elimina solo se sono entrambe presenti, entrambe
 * conformi e dello stesso proprietario del padre. Una coppia incompleta non si elimina a meta': si
 * riporta, perche' dice che qualcuno ha toccato lo schema e quel qualcuno va cercato prima di
 * cancellare il resto.
 */
public final class FdrPartitionPlanner {

    /** Codice anomalia: i bound non si leggono come intervallo di date. */
    public static final String UNREADABLE_BOUNDS = "UNREADABLE_BOUNDS";
    /** Codice anomalia: la partizione copre un intervallo diverso da un giorno. */
    public static final String NON_DAILY_PARTITION = "NON_DAILY_PARTITION";
    /** Codice anomalia: bound giornaliero ma nome diverso dalla convenzione del changeSet. */
    public static final String NAMING_MISMATCH = "NAMING_MISMATCH";
    /** Codice anomalia: oltre retention, esiste la partizione di una sola delle due tabelle. */
    public static final String PAIR_INCOMPLETE = "PAIR_INCOMPLETE";
    /** Codice anomalia: il proprietario non e' quello della tabella padre. */
    public static final String OWNER_MISMATCH = "OWNER_MISMATCH";

    private FdrPartitionPlanner() {
    }

    /** Le due date che definiscono cosa tenere, estremi inclusi. */
    public record Window(LocalDate today, LocalDate cutoff, LocalDate lastKeptDay) {

        /** Se il giorno sta dentro la finestra, estremi compresi. */
        public boolean keeps(LocalDate day) {
            return !day.isBefore(cutoff) && !day.isAfter(lastKeptDay);
        }
    }

    /** Una giornata da creare, con le sole tabelle a cui manca la partizione. */
    public record CreateItem(LocalDate day, Set<FdrDataset> missing) {
    }

    /** Una giornata eliminabile: entrambe le partizioni, quelle vere del catalogo. */
    public record DropItem(LocalDate day, Map<FdrDataset, FdrPartitionInfo> partitions) {
    }

    /** Qualcosa che il job non tocca ma che chi legge il riepilogo deve sapere. */
    public record Anomaly(FdrDataset dataset, String partition, LocalDate day, String code) {
    }

    /** Il risultato: cosa creare, cosa eliminare, cosa segnalare. Ordinato per giorno crescente. */
    public record Plan(Window window, List<CreateItem> creates, List<DropItem> drops,
                       List<Anomaly> anomalies, int partitionsFound) {
    }

    /**
     * La finestra per una data.
     *
     * @param today la data di calendario <em>nel fuso configurato</em>. Chi chiama la ricava da
     *              {@code Clock} + {@code ZoneId}, mai da {@code LocalDate.now()}: a cavallo della
     *              mezzanotte UTC e Roma dicono giorni diversi
     */
    public static Window windowFor(LocalDate today, int retentionMonths, int lookaheadMonths) {
        if (retentionMonths < 1 || lookaheadMonths < 1) {
            throw new IllegalArgumentException(
                    "retention and lookahead must be at least one month, was " + retentionMonths
                            + "/" + lookaheadMonths);
        }
        return new Window(today, today.minusMonths(retentionMonths), today.plusMonths(lookaheadMonths));
    }

    /**
     * Calcola il piano.
     *
     * @param catalog per ciascuna tabella, <em>tutte</em> le sue partizioni, DEFAULT compresa
     */
    public static Plan plan(Window window, Map<FdrDataset, List<FdrPartitionInfo>> catalog) {
        List<Anomaly> anomalies = new ArrayList<>();
        int found = 0;

        Map<FdrDataset, List<FdrPartitionInfo>> explicit = new EnumMap<>(FdrDataset.class);
        for (FdrDataset dataset : FdrDataset.values()) {
            List<FdrPartitionInfo> all = catalog.getOrDefault(dataset, List.of());
            List<FdrPartitionInfo> nonDefault = all.stream().filter(p -> !p.isDefault()).toList();
            explicit.put(dataset, nonDefault);
            found += nonDefault.size();
            classify(dataset, nonDefault, anomalies);
        }

        List<CreateItem> creates = planCreates(window, explicit);
        List<DropItem> drops = planDrops(window, explicit, anomalies);

        anomalies.sort(Comparator
                .comparing(Anomaly::day, Comparator.nullsFirst(Comparator.naturalOrder()))
                .thenComparing(Anomaly::dataset)
                .thenComparing(Anomaly::partition));
        return new Plan(window, Collections.unmodifiableList(creates), Collections.unmodifiableList(drops),
                Collections.unmodifiableList(anomalies), found);
    }

    /** Segnala cio' che non ha la forma attesa. Non decide nulla: il piano le ignora comunque. */
    private static void classify(FdrDataset dataset, List<FdrPartitionInfo> partitions, List<Anomaly> out) {
        for (FdrPartitionInfo p : partitions) {
            if (!p.hasBounds()) {
                out.add(new Anomaly(dataset, p.name(), null, UNREADABLE_BOUNDS));
            } else if (!p.isDaily()) {
                out.add(new Anomaly(dataset, p.name(), p.from(), NON_DAILY_PARTITION));
            } else if (!p.followsNamingConvention(dataset)) {
                out.add(new Anomaly(dataset, p.name(), p.from(), NAMING_MISMATCH));
            }
        }
    }

    /**
     * Giorni della finestra a cui manca la partizione, per ciascuna tabella.
     *
     * <p>"Presente" vuol dire <em>coperto da una partizione qualunque</em>, non "ha il nome giusto":
     * una partizione mensile scritta a mano che copre quel giorno farebbe fallire un CREATE per
     * sovrapposizione, quindi quel giorno non va riprovato. La stessa anomalia viene segnalata a
     * parte da {@link #classify}.
     */
    private static List<CreateItem> planCreates(Window window, Map<FdrDataset, List<FdrPartitionInfo>> explicit) {
        List<CreateItem> creates = new ArrayList<>();
        for (LocalDate day = window.cutoff(); !day.isAfter(window.lastKeptDay()); day = day.plusDays(1)) {
            Set<FdrDataset> missing = EnumSet.noneOf(FdrDataset.class);
            for (FdrDataset dataset : FdrDataset.values()) {
                final LocalDate d = day;
                if (explicit.get(dataset).stream().noneMatch(p -> p.covers(d))) {
                    missing.add(dataset);
                }
            }
            if (!missing.isEmpty()) {
                creates.add(new CreateItem(day, missing));
            }
        }
        return creates;
    }

    /**
     * Giornate interamente oltre la retention con entrambe le partizioni eliminabili.
     *
     * <p>Una partizione entra nel conteggio solo se e' <strong>giornaliera, con il nome del
     * changeSet e dello stesso proprietario del padre</strong>: tre condizioni che vanno tutte
     * verificate, perche' ognuna da sola lascia passare un caso reale (una partizione ricreata a
     * mano ha il bound giusto e il nome sbagliato; una creata da un altro utente ha entrambi giusti).
     */
    private static List<DropItem> planDrops(Window window, Map<FdrDataset, List<FdrPartitionInfo>> explicit,
                                            List<Anomaly> anomalies) {
        Map<FdrDataset, Map<LocalDate, FdrPartitionInfo>> byDay = new EnumMap<>(FdrDataset.class);
        TreeSet<LocalDate> pastDays = new TreeSet<>();
        for (FdrDataset dataset : FdrDataset.values()) {
            Map<LocalDate, FdrPartitionInfo> days = new HashMap<>();
            for (FdrPartitionInfo p : explicit.get(dataset)) {
                if (p.followsNamingConvention(dataset) && !p.to().isAfter(window.cutoff())) {
                    days.put(p.from(), p);
                    pastDays.add(p.from());
                }
            }
            byDay.put(dataset, days);
        }

        List<DropItem> drops = new ArrayList<>();
        for (LocalDate day : pastDays) {
            Map<FdrDataset, FdrPartitionInfo> pair = new EnumMap<>(FdrDataset.class);
            boolean complete = true;
            for (FdrDataset dataset : FdrDataset.values()) {
                FdrPartitionInfo p = byDay.get(dataset).get(day);
                if (p == null) {
                    complete = false;
                } else {
                    pair.put(dataset, p);
                }
            }
            if (!complete) {
                for (Map.Entry<FdrDataset, FdrPartitionInfo> e : pair.entrySet()) {
                    anomalies.add(new Anomaly(e.getKey(), e.getValue().name(), day, PAIR_INCOMPLETE));
                }
                continue;
            }
            boolean ownersOk = true;
            for (Map.Entry<FdrDataset, FdrPartitionInfo> e : pair.entrySet()) {
                if (!e.getValue().ownedByParentOwner()) {
                    ownersOk = false;
                    anomalies.add(new Anomaly(e.getKey(), e.getValue().name(), day, OWNER_MISMATCH));
                }
            }
            if (ownersOk) {
                drops.add(new DropItem(day, pair));
            }
        }
        return drops;
    }
}

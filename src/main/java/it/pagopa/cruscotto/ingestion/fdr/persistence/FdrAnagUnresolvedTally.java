package it.pagopa.cruscotto.ingestion.fdr.persistence;

import it.pagopa.cruscotto.ingestion.fdr.anagrafica.FdrAnagType;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Accumula, per un file, i codici anagrafici rimasti senza id.
 *
 * <p>Gemella di {@link FdrTruncationTally}, e per la stessa ragione: un contatore che vive quanto
 * il file e produce alla fine un riepilogo, invece di una riga di log per occorrenza. Qui serve
 * ancora di piu' — con il registro irraggiungibile ogni riga fallirebbe, e una diagnostica per
 * riga produrrebbe centinaia di migliaia di righe identiche.
 *
 * <p><strong>Due limiti diversi, scelti per due ragioni diverse.</strong> Le righe sono contatori e
 * non hanno tetto: sono il numero che dice la gravita' e devono restare esatti. I codici distinti
 * stanno in un insieme, quindi un tetto serve — nel caso peggiore (registro giu' per tutta la
 * giornata) i codici distinti di una PA reale sono oltre tredicimila, e tenerli tutti in memoria
 * per un dato diagnostico non vale il rischio. Raggiunto il tetto il conteggio diventa una soglia
 * minima, e il riepilogo lo dichiara invece di far credere che sia un totale.
 */
final class FdrAnagUnresolvedTally {

    /** Oltre questo numero di codici distinti per tipo il conteggio diventa una soglia minima. */
    static final int MAX_TRACKED_CODES = 1_000;

    /** Campioni nel {@code DETAIL} dell'evento. Dieci: servono a riconoscere, non a ricostruire. */
    static final int MAX_SAMPLES = 10;

    private final Map<FdrAnagType, Set<String>> codes = new EnumMap<>(FdrAnagType.class);
    private final Map<FdrAnagType, Long> rows = new EnumMap<>(FdrAnagType.class);
    private final List<String> sample = new ArrayList<>();
    private long impactedRows;
    private boolean codesTruncated;

    /**
     * Registra un codice presente nel file che non e' diventato un id.
     *
     * <p>Il chiamante deve aver gia' escluso i campi vuoti: qui non si distingue, e contare un
     * campo assente come una risoluzione fallita renderebbe il numero illeggibile.
     */
    void record(FdrAnagType type, String codice) {
        rows.merge(type, 1L, Long::sum);
        Set<String> perType = codes.computeIfAbsent(type, k -> new LinkedHashSet<>());
        if (perType.size() >= MAX_TRACKED_CODES) {
            codesTruncated = true;
            return;
        }
        if (perType.add(codice) && sample.size() < MAX_SAMPLES) {
            sample.add(type.name() + ":" + codice);
        }
    }

    /**
     * Chiude una riga: la conta una volta sola, qualunque sia il numero di id che le mancano.
     *
     * <p>Separata da {@link #record} perche' una riga a cui mancano due id e' <em>una</em> riga
     * impattata, non due — e sommare i contatori per tipo darebbe il secondo numero.
     */
    void endRow(boolean anyUnresolved) {
        if (anyUnresolved) {
            impactedRows++;
        }
    }

    boolean isEmpty() {
        return impactedRows == 0;
    }

    FdrAnagUnresolvedSummary toSummary() {
        Map<FdrAnagType, Long> distinti = new EnumMap<>(FdrAnagType.class);
        codes.forEach((type, set) -> distinti.put(type, (long) set.size()));
        return new FdrAnagUnresolvedSummary(distinti, Map.copyOf(rows), impactedRows,
                List.copyOf(sample), codesTruncated);
    }
}

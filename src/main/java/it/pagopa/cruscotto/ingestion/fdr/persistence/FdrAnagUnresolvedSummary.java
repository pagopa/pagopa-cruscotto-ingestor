package it.pagopa.cruscotto.ingestion.fdr.persistence;

import it.pagopa.cruscotto.ingestion.fdr.anagrafica.FdrAnagType;

import java.util.List;
import java.util.Map;

/**
 * Quanto di un file non e' stato tradotto in identificativi anagrafici.
 *
 * <p><strong>Due numeri per tipo, e non sono intercambiabili.</strong> I codici distinti dicono
 * quanto e' largo il problema, le righe dicono quanto e' profondo: tre codici irrisolti possono
 * toccare una riga o un milione, e solo il secondo numero distingue un'anomalia marginale da una
 * giornata inservibile. Riportarne uno solo e' il modo piu' facile di rendere l'evento inutile.
 *
 * <p>Questo riepilogo conta <strong>soltanto</strong> i codici che erano presenti nel file e non
 * sono diventati un id. Un campo vuoto nel CSV non entra: non c'e' niente da risolvere, e
 * confonderlo con un guasto renderebbe il contatore illeggibile proprio nel giorno in cui serve.
 *
 * @param codes          codici distinti non risolti per tipo, <strong>limitati</strong>: vedi
 *                       {@code codesTruncated}
 * @param rows           righe impattate per tipo, sempre esatte — e' un contatore, non un insieme,
 *                       quindi non ha tetto
 * @param impactedRows   righe impattate su <strong>almeno un</strong> tipo, contate una volta sola.
 *                       Non e' la somma di {@code rows}, che conterebbe due volte una riga a cui
 *                       mancano due id, ne' il massimo, che ignorerebbe le righe che falliscono su
 *                       un tipo diverso
 * @param sample         fino a dieci codici, per il troubleshooting. <strong>Non e' un backup</strong>:
 *                       con il modello finale a soli id il codice sorgente di una riga non risolta
 *                       non esiste piu' in banca dati, e dieci campioni su migliaia non lo
 *                       ricostruiscono
 * @param codesTruncated vero se l'insieme dei codici distinti ha raggiunto il tetto: il conteggio
 *                       e' allora una soglia minima, non un totale
 */
public record FdrAnagUnresolvedSummary(
        Map<FdrAnagType, Long> codes,
        Map<FdrAnagType, Long> rows,
        long impactedRows,
        List<String> sample,
        boolean codesTruncated) {

    public FdrAnagUnresolvedSummary {
        codes = Map.copyOf(codes);
        rows = Map.copyOf(rows);
        sample = List.copyOf(sample);
    }

    /** Nessuna risoluzione fallita: il caso normale, anche su file pieni di codici mai visti. */
    public static FdrAnagUnresolvedSummary none() {
        return new FdrAnagUnresolvedSummary(Map.of(), Map.of(), 0L, List.of(), false);
    }

    public boolean isEmpty() {
        return impactedRows == 0;
    }

    public long codesOf(FdrAnagType type) {
        return codes.getOrDefault(type, 0L);
    }

    public long rowsOf(FdrAnagType type) {
        return rows.getOrDefault(type, 0L);
    }

    /** Codici distinti non risolti su tutti i tipi: la somma qui e' corretta, i tipi sono disgiunti. */
    public long totalCodes() {
        return codes.values().stream().mapToLong(Long::longValue).sum();
    }
}

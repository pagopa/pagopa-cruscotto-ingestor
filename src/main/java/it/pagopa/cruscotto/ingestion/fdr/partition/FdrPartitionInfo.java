package it.pagopa.cruscotto.ingestion.fdr.partition;

import it.pagopa.cruscotto.ingestion.fdr.persistence.FdrPartitionGuard;
import it.pagopa.cruscotto.ingestion.fdr.storage.FdrDataset;

import java.time.LocalDate;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Una partizione cosi' come la descrive il catalogo di PostgreSQL.
 *
 * <p>E' un <strong>fatto</strong> letto da {@code pg_inherits}/{@code pg_class}, non una deduzione
 * dal nome. La distinzione e' il motivo per cui questa classe esiste: il nome di una partizione e'
 * una convenzione nostra (e le due famiglie ne hanno due diverse, vedi sotto), mentre i bound dicono
 * quali giorni la partizione contiene davvero. Decidere cosa eliminare dal nome significherebbe
 * eliminare cio' che si chiama come ci aspettiamo, non cio' che contiene cio' che crediamo.
 *
 * <p><strong>Maiuscole e minuscole.</strong> Le partizioni giornaliere sono create dalla migration
 * con {@code format('%I', ...)}, quindi il nome e' quotato e resta maiuscolo
 * ({@code FDR_IUV_RENDICONTATI_20260915}); la DEFAULT e' scritta senza virgolette, quindi e'
 * minuscola ({@code fdr_iuv_rendicontati_default}). Il nome che arriva da qui e' quello <em>vero</em>
 * e va sempre citato prima di finire in una DDL: lo stesso difetto, con il nome interpolato senza
 * virgolette, ha tenuto mesi la retention dello staging morta in produzione senza che nessuno se ne
 * accorgesse.
 *
 * @param name              nome reale della relazione, come in {@code pg_class.relname}
 * @param from              estremo inferiore, incluso; nullo solo per la DEFAULT
 * @param to                estremo superiore, escluso; nullo solo per la DEFAULT
 * @param isDefault         se e' la partizione DEFAULT
 * @param ownedByParentOwner se il proprietario coincide con quello della tabella padre: una
 *                          partizione di un altro utente non e' una cosa che il job debba toccare
 */
public record FdrPartitionInfo(String name, LocalDate from, LocalDate to, boolean isDefault,
                               boolean ownedByParentOwner) {

    /**
     * Il formato che {@code pg_get_expr} restituisce per una partizione a intervallo su una data:
     * {@code FOR VALUES FROM ('2026-09-15') TO ('2026-09-16')}. Funziona perche' la sessione JDBC
     * di PostgreSQL forza {@code DateStyle=ISO}; con un altro stile la stringa sarebbe diversa e il
     * parser <strong>rifiuterebbe</strong> la partizione invece di interpretarla male.
     */
    private static final Pattern BOUNDS =
            Pattern.compile("FOR VALUES FROM \\('(\\d{4}-\\d{2}-\\d{2})'\\) TO \\('(\\d{4}-\\d{2}-\\d{2})'\\)");

    /** La partizione DEFAULT, che non ha bound. */
    public static FdrPartitionInfo defaultPartition(String name, boolean ownedByParentOwner) {
        return new FdrPartitionInfo(name, null, null, true, ownedByParentOwner);
    }

    /**
     * Costruisce la descrizione a partire dall'espressione di bound del catalogo.
     *
     * <p>Un'espressione che non e' ne' {@code DEFAULT} ne' un intervallo di date ISO produce una
     * partizione <strong>senza bound</strong> (e non {@code isDefault}): il planner la riporta come
     * anomalia e non la tocca mai. Rifiutare in silenzio sarebbe peggio — una partizione che il job
     * non vede e' una partizione che nessuno sa di avere — ma indovinarne i bound sarebbe peggio
     * ancora.
     */
    public static FdrPartitionInfo fromCatalog(String name, String boundExpression, boolean ownedByParentOwner) {
        if (boundExpression != null && boundExpression.trim().equalsIgnoreCase("DEFAULT")) {
            return defaultPartition(name, ownedByParentOwner);
        }
        Optional<LocalDate[]> bounds = parseBounds(boundExpression);
        return bounds
                .map(b -> new FdrPartitionInfo(name, b[0], b[1], false, ownedByParentOwner))
                .orElseGet(() -> new FdrPartitionInfo(name, null, null, false, ownedByParentOwner));
    }

    /** {@code [from, to]} oppure vuoto se l'espressione non e' un intervallo di date ISO. */
    static Optional<LocalDate[]> parseBounds(String boundExpression) {
        if (boundExpression == null) {
            return Optional.empty();
        }
        Matcher m = BOUNDS.matcher(boundExpression);
        if (!m.find()) {
            return Optional.empty();
        }
        try {
            return Optional.of(new LocalDate[] {LocalDate.parse(m.group(1)), LocalDate.parse(m.group(2))});
        } catch (java.time.DateTimeException e) {
            // Data impossibile (30 febbraio): il catalogo non la produrrebbe, ma il parser non deve
            // lanciare su un'anomalia che esiste proprio per essere riportata.
            return Optional.empty();
        }
    }

    /** Ha bound leggibili. Una partizione senza non e' ne' DEFAULT ne' gestibile. */
    public boolean hasBounds() {
        return from != null && to != null;
    }

    /** Copre esattamente un giorno: {@code to = from + 1}. */
    public boolean isDaily() {
        return hasBounds() && to.equals(from.plusDays(1));
    }

    /** Se contiene il giorno, qualunque sia la sua ampiezza. Una DEFAULT non contiene nessun giorno "per bound". */
    public boolean covers(LocalDate day) {
        return hasBounds() && !day.isBefore(from) && day.isBefore(to);
    }

    /**
     * Il nome coincide con la convenzione del changeSet per quel giorno. E' un controllo
     * <strong>aggiuntivo</strong>, mai sostitutivo: una partizione e' eliminabile solo se bound e
     * nome concordano, perche' un disaccordo vuol dire che qualcuno l'ha creata o rinominata a mano
     * e non e' piu' una partizione di cui il job conosca la storia.
     */
    public boolean followsNamingConvention(FdrDataset dataset) {
        return isDaily() && name.equals(FdrPartitionGuard.partitionName(dataset, from));
    }
}

package it.pagopa.cruscotto.ingestion.fdr.partition;

/**
 * Citazione degli identificatori che finiscono in una DDL.
 *
 * <p><strong>Perche' un punto solo.</strong> Il nome di una partizione arriva dal catalogo, cioe' e'
 * il nome <em>vero</em> della relazione, e le partizioni giornaliere di FDR sono maiuscole (create
 * con {@code format('%I', ...)}, che cita) mentre la DEFAULT e' minuscola (scritta senza
 * virgolette). Un nome interpolato senza virgolette viene abbassato a minuscolo da PostgreSQL e la
 * relazione "non esiste": e' il difetto che ha tenuto la retention dello staging morta in produzione
 * per mesi, a ogni esecuzione, senza altro segnale che un errore in un log che nessuno leggeva.
 * Tenere la regola qui, e farla usare a tutti, e' piu' economico che ricordarsela a ogni DDL.
 *
 * <p>Il raddoppio delle virgolette interne e' la stessa regola di {@code quote_ident}.
 */
final class FdrPartitionNames {

    private FdrPartitionNames() {
    }

    /** {@code "NOME"}, con le virgolette interne raddoppiate. */
    static String quote(String identifier) {
        return "\"" + identifier.replace("\"", "\"\"") + "\"";
    }

    /** {@code schema."NOME"}: lo schema e' configurazione nostra, il nome arriva dal catalogo. */
    static String qualified(String schema, String partitionName) {
        return schema + "." + quote(partitionName);
    }
}

package it.pagopa.cruscotto.ingestion.fdr.workflow;

/**
 * I tipi di evento operativo che il core di giornata scrive in {@code FDR_INGESTION_EVENT}.
 *
 * <p>Costanti e non un enum perché la colonna è {@code VARCHAR(64)} e il registro è destinato a
 * crescere con i workflow che verranno; un enum obbligherebbe a toccare questo file per ogni
 * evento nuovo di un altro strato. Qui stanno quelli che il core produce davvero.
 *
 * <p><strong>Tutti aggregati.</strong> Nessuno di questi viene scritto per riga: l'evento più
 * sensibile, {@link #ROWS_DISCARDED}, riassume in una riga tutte le righe scartate di un file
 * riga sola. La tabella eventi serve a leggere una giornata, non a copiarla.
 */
public final class FdrEventType {

    /** Entry del blob non elaborabili, riassunte per ragione. Una per giornata. */
    public static final String DISCOVERY_ANOMALIES = "DISCOVERY_ANOMALIES";

    /** File valido con header e zero righe. Non è un fallimento: vedi la regola X/N. */
    public static final String EMPTY_SOURCE_FILE = "EMPTY_SOURCE_FILE";

    /** File presenti ma zero record in tutto il dataset. Terminale e non ritentabile. */
    public static final String EMPTY_DATASET = "EMPTY_DATASET";

    /** Nessun file del dataset dopo una discovery riuscita. */
    public static final String DATASET_MISSING = "DATASET_MISSING";

    /** Un file illeggibile: archivio corrotto, codifica non valida, header incoerente. */
    public static final String FILE_STRUCTURAL_ERROR = "FILE_STRUCTURAL_ERROR";

    /**
     * Il dataset ha gia' righe in banca dati per questa giornata, e la ripresa si e' fermata.
     *
     * <p>Non e' un guasto della sorgente ne' un guasto nostro: e' il rifiuto deliberato di
     * riscrivere un dataset che un tentativo precedente aveva lasciato a meta'. La scrittura e' un
     * INSERT fedele, quindi rileggerlo dal primo file ne <strong>duplicherebbe</strong> le righe
     * gia' committate, e nessun contatore lo segnalerebbe.
     *
     * <p>Terminale e <strong>senza</strong> nuovo tentativo: ritentare ritroverebbe le stesse
     * righe. Si esce con una REINGESTION, che svuota le due partizioni prima di riscrivere — cioe'
     * con una decisione presa da qualcuno, che e' il punto.
     */
    public static final String PARTIAL_DATA_PRESENT = "PARTIAL_DATA_PRESENT";

    /** Righe scartate in lettura o rifiutate dal database, riassunte per file. */
    public static final String ROWS_DISCARDED = "ROWS_DISCARDED";

    /**
     * Codici presenti nel file che non sono diventati identificativi anagrafici.
     *
     * <p>Aggregato per file e tentativo, emesso <strong>solo</strong> quando ce n'e' almeno uno.
     * Non copre il codice sconosciuto al registro, che non e' un errore: quello viene registrato e
     * risolto. Copre il registro che non risponde e l'id fuori dal range della colonna.
     *
     * <p>Con il modello business a soli identificativi questo evento e' l'<em>unica</em> traccia a
     * database del codice che non si e' potuto tradurre — la colonna sorgente non esiste piu'. Non
     * e' pero' un backup: porta un campione limitato, non l'elenco.
     */
    public static final String ANAGRAFICA_RESOLUTION_FAILED = "ANAGRAFICA_RESOLUTION_FAILED";

    /** Guasto tecnico che ha impedito l'elaborazione: Azure, database, trasporto. */
    public static final String TECHNICAL_ERROR = "TECHNICAL_ERROR";

    /** Un altro tentativo è stato programmato. Uno per tentativo, non uno per file. */
    public static final String RETRY_SCHEDULED = "RETRY_SCHEDULED";

    /** I tentativi sono finiti: l'esito diventa terminale. */
    public static final String RETRY_EXHAUSTED = "RETRY_EXHAUSTED";

    /** Severità ammesse dalla colonna, nei soli tre valori che il core usa. */
    public static final String INFO = "INFO";
    public static final String WARNING = "WARNING";
    public static final String ERROR = "ERROR";

    private FdrEventType() {
    }
}

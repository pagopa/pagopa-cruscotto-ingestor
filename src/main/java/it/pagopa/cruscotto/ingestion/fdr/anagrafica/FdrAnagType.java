package it.pagopa.cruscotto.ingestion.fdr.anagrafica;

/**
 * I tre registri anagrafici che una riga FDR referenzia.
 *
 * <p>Serve a contare e a diagnosticare per tipo senza ripetere tre volte lo stesso codice. Il nome
 * della costante e' quello che compare nel {@code DETAIL} dell'evento e nei log: va letto da una
 * persona, quindi segue il registro e non la colonna del CSV — {@code PA_EMITTENTE} e non
 * {@code ID_DOMINIO}, perche' a quel punto il codice sorgente non esiste piu' in banca dati e
 * l'unica cosa che resta da nominare e' dove sarebbe dovuto finire.
 */
public enum FdrAnagType {

    /** {@code ID_DOMINIO} del file, verso {@code ANAG_PA_EMITTENTE}. */
    PA_EMITTENTE,

    /** {@code PSP} del file, verso {@code ANAG_PSP}. */
    PSP,

    /** {@code INT_PSP} del file, verso {@code ANAG_INTERMEDIARIO_PSP}. */
    INTERMEDIARIO_PSP
}

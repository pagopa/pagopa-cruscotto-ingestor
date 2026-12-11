package it.pagopa.cruscotto.ingestion.fdr.anagrafica;

import java.util.Map;

/**
 * The anagrafica ids resolved for one batch, keyed by the source code.
 *
 * <p>One instance per batch, not per row: a batch of a thousand FDR rows carries a handful of
 * distinct codes — a flow has a single {@code ID_DOMINIO} and a single PSP — so resolving the
 * distinct set and then reading it back per row is the difference between tens of lookups and
 * millions. On the measured day (810.492 rows) the per-row shape would have meant roughly 2,4
 * million {@code SELECT}s.
 *
 * <p><strong>A missing key and a null value are the same thing here, on purpose.</strong> Both mean
 * "no id", and the two states the caller must keep apart live elsewhere: whether the row had a code
 * at all is answered by the row itself, and whether a present code failed to resolve is counted in
 * {@link #unresolved()}. Making the map distinguish them would push that decision into every call
 * site.
 *
 * @param paEmittente        {@code ID_DOMINIO} to {@code ANAG_PA_EMITTENTE.ID}
 * @param psp                {@code PSP} to {@code ANAG_PSP.ID}
 * @param intermediarioPsp   {@code INT_PSP} to {@code ANAG_INTERMEDIARIO_PSP.ID}
 * @param unresolved         how many distinct codes were present and could <em>not</em> be
 *                           resolved. Zero on the happy path, including when a code was unknown to
 *                           the registry: an unknown code is registered and resolved, not skipped
 */
public record FdrAnagLookup(
        Map<String, Integer> paEmittente,
        Map<String, Short> psp,
        Map<String, Short> intermediarioPsp,
        long unresolved) {

    /** Nothing resolved: every id stays null. The shape a write-level test sees. */
    public static final FdrAnagLookup EMPTY = new FdrAnagLookup(Map.of(), Map.of(), Map.of(), 0L);

    public FdrAnagLookup {
        paEmittente = Map.copyOf(paEmittente);
        psp = Map.copyOf(psp);
        intermediarioPsp = Map.copyOf(intermediarioPsp);
    }

    /** @return the {@code ANAG_PA_EMITTENTE} id for this code, or {@code null} */
    public Integer paEmittenteId(String codice) {
        return codice == null ? null : paEmittente.get(codice);
    }

    /** @return the {@code ANAG_PSP} id for this code, or {@code null} */
    public Short pspId(String codice) {
        return codice == null ? null : psp.get(codice);
    }

    /** @return the {@code ANAG_INTERMEDIARIO_PSP} id for this code, or {@code null} */
    public Short intermediarioPspId(String codice) {
        return codice == null ? null : intermediarioPsp.get(codice);
    }

    /** True when at least one present code could not be turned into an id. */
    public boolean hasUnresolved() {
        return unresolved > 0;
    }
}

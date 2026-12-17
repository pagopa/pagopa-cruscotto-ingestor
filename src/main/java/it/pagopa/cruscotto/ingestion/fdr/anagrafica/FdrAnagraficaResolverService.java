package it.pagopa.cruscotto.ingestion.fdr.anagrafica;

import it.pagopa.cruscotto.ingestion.fdr.file.FdrBusinessRow;
import it.pagopa.cruscotto.ingestion.service.AnagraficaService;
import it.pagopa.cruscotto.ingestion.util.LogDetails;
import it.pagopa.cruscotto.ingestion.util.MdcScope;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.ToLongBiFunction;

/**
 * Resolves FDR codes through the SERT registries, reusing {@link AnagraficaService} unchanged.
 *
 * <p>Nothing of the registry mechanism is reimplemented here: the cache, the
 * {@code INSERT ... ON CONFLICT DO NOTHING}, the re-read that hands the winner's id to the loser
 * and the clamp to the column width all stay where they are. This class contributes two things the
 * SERT path does not need — deduplication per batch, and the guarantee that a failure cannot reach
 * the caller.
 */
@Slf4j
@Service
@ConditionalOnProperty(prefix = "fdr", name = "enabled", havingValue = "true")
public class FdrAnagraficaResolverService implements FdrAnagraficaResolver {

    private static final String PHASE = "FDR_ANAG_RESOLVE";

    private final AnagraficaService anagraficaService;

    @Autowired
    public FdrAnagraficaResolverService(AnagraficaService anagraficaService) {
        this.anagraficaService = Objects.requireNonNull(anagraficaService, "anagraficaService");
    }

    @Override
    public FdrAnagLookup resolve(List<? extends FdrBusinessRow> batch, String runId) {
        if (batch == null || batch.isEmpty()) {
            return FdrAnagLookup.EMPTY;
        }

        Set<String> paCodes = new LinkedHashSet<>();
        Set<String> pspCodes = new LinkedHashSet<>();
        Set<String> intCodes = new LinkedHashSet<>();
        for (FdrBusinessRow row : batch) {
            addIfPresent(paCodes, row.idDominio());
            addIfPresent(pspCodes, row.psp());
            addIfPresent(intCodes, row.intPsp());
        }

        Failures failures = new Failures();
        Map<String, Integer> pa = resolveInteger(paCodes, "PA_EMITTENTE", runId, failures,
                anagraficaService::resolvePaEmittenteId);
        Map<String, Short> psp = resolveShort(pspCodes, "PSP", runId, failures,
                anagraficaService::resolvePspId);
        Map<String, Short> intermediario = resolveShort(intCodes, "INTERMEDIARIO_PSP", runId,
                failures, anagraficaService::resolveIntermediarioPspId);

        FdrAnagLookup lookup = new FdrAnagLookup(pa, psp, intermediario, failures.count);
        if (lookup.hasUnresolved()) {
            // Una riga per batch, non per codice: una giornata con il registro irraggiungibile
            // produrrebbe altrimenti centinaia di migliaia di righe identiche.
            try (MdcScope ignored = MdcScope.phase(PHASE);
                 LogDetails details = LogDetails.open()
                         .with("codes_unresolved", failures.count)
                         .with("codes_requested",
                                 (long) (paCodes.size() + pspCodes.size() + intCodes.size()))
                         .with("first_failure", failures.firstDetail)) {
                log.warn("Left FDR anagrafica ids unresolved for part of a batch");
            }
        }
        return lookup;
    }

    private static void addIfPresent(Set<String> codes, String codice) {
        if (codice != null && !codice.isBlank()) {
            codes.add(codice);
        }
    }

    /**
     * {@code ANAG_PA_EMITTENTE.ID} is {@code INTEGER} — widened from {@code SMALLINT} by migration
     * 36 precisely because it had overflowed.
     */
    private Map<String, Integer> resolveInteger(Set<String> codes, String anagType, String runId,
                                                Failures failures,
                                                ToLongBiFunction<String, String> resolver) {
        Map<String, Integer> resolved = new LinkedHashMap<>();
        for (String codice : codes) {
            Long id = resolveOne(codice, anagType, runId, failures, resolver);
            if (id == null) {
                continue;
            }
            if (id > Integer.MAX_VALUE || id < Integer.MIN_VALUE) {
                failures.record(anagType, codice, "id " + id + " outside INTEGER");
                continue;
            }
            resolved.put(codice, id.intValue());
        }
        return resolved;
    }

    /**
     * {@code ANAG_PSP.ID} and {@code ANAG_INTERMEDIARIO_PSP.ID} are {@code SMALLINT}.
     *
     * <p>The range is checked and never cast. {@code AnagraficaService} does carry a
     * {@code toShort} helper that is a bare {@code (short) id}, and the two delegates that use it
     * would turn an id past 32.767 into a small negative number that points at nothing — or, worse,
     * at a different row. Today the two sequences are at 309 and 37, so the check costs nothing and
     * is there for the day they are not.
     */
    private Map<String, Short> resolveShort(Set<String> codes, String anagType, String runId,
                                            Failures failures,
                                            ToLongBiFunction<String, String> resolver) {
        Map<String, Short> resolved = new LinkedHashMap<>();
        for (String codice : codes) {
            Long id = resolveOne(codice, anagType, runId, failures, resolver);
            if (id == null) {
                continue;
            }
            if (id > Short.MAX_VALUE || id < Short.MIN_VALUE) {
                failures.record(anagType, codice, "id " + id + " outside SMALLINT");
                continue;
            }
            resolved.put(codice, id.shortValue());
        }
        return resolved;
    }

    private Long resolveOne(String codice, String anagType, String runId, Failures failures,
                            ToLongBiFunction<String, String> resolver) {
        try {
            return resolver.applyAsLong(runId, codice);
        } catch (RuntimeException e) {
            failures.record(anagType, codice, e.getClass().getSimpleName());
            return null;
        }
    }

    /**
     * Counts what could not be resolved, and keeps the first reason.
     *
     * <p>The first and not the last: a registry that has stopped answering fails every code the
     * same way, and the first one is the one closest to the cause.
     */
    private static final class Failures {
        private long count;
        private String firstDetail;

        void record(String anagType, String codice, String reason) {
            count++;
            if (firstDetail == null) {
                firstDetail = anagType + "/" + codice + ": " + reason;
            }
        }
    }
}

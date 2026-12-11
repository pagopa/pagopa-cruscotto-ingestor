package it.pagopa.cruscotto.ingestion.fdr.anagrafica;

import it.pagopa.cruscotto.ingestion.fdr.file.FdrBusinessRow;

import java.util.List;

/**
 * Turns the three source codes of a batch into the technical ids of the SERT registries.
 *
 * <p>The contract has one rule that is easy to get backwards, so it is stated first: <strong>a
 * valid code that the registry does not know yet is not an error.</strong> It is registered — id
 * and code only, description left null — and the fresh id comes back. An id stays null only when
 * the file carried no code at all, or when the lookup itself broke.
 *
 * <p><strong>Never throws.</strong> That is the whole reason this sits behind an interface instead
 * of being a call into {@code AnagraficaService} from the write session. In the SERT ingestion path
 * an anagrafica failure is fail-fast and costs nothing: the checkpoint does not advance and the
 * window is read again. <em>In FDR reading again means writing again</em> — the insert is faithful
 * and does not deduplicate — so a failure that made the day retryable would duplicate every row
 * already committed, and no counter would notice because X and N would still agree. A missing
 * description in the GUI is an annoyance; a duplicated day is not.
 */
public interface FdrAnagraficaResolver {

    /**
     * Resolves the distinct codes of one batch.
     *
     * @param batch the rows about to be written; neither null nor containing nulls
     * @param runId diagnostic context, carried into the registry's own logs
     * @return the ids found or registered, never {@code null}
     */
    FdrAnagLookup resolve(List<? extends FdrBusinessRow> batch, String runId);

    /**
     * Resolves nothing: every id stays null.
     *
     * <p>For the write-level tests, which exercise batching, splitting and fencing and have no
     * business with the registry. Handing this to the production path would silently leave every
     * {@code PA_EMITTENTE_ID} null, which is why the orchestration never gets to choose it — the
     * resolver reaches {@code FdrWriteSession} through {@code FdrRowWriter}, from the Spring bean.
     */
    FdrAnagraficaResolver NONE = (batch, runId) -> FdrAnagLookup.EMPTY;
}

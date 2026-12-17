/**
 * Turning the three FDR source codes into the technical ids of the SERT registries.
 *
 * <p>The whole package is a thin layer over {@code AnagraficaService}, which is reused as it is:
 * the cache, the insert-if-absent, the concurrency handling and the clamp all stay in SERT. What
 * lives here is only what FDR needs on top, and each of the three has a reason that is not
 * aesthetic.
 *
 * <ol>
 *   <li><strong>Deduplication per batch.</strong> A flow has one {@code ID_DOMINIO} and one PSP, so
 *       a thousand-row batch carries a handful of distinct codes. Resolving per row on the measured
 *       day would have meant roughly 2,4 million lookups for 810.492 rows.</li>
 *   <li><strong>Explicit narrowing.</strong> The resolvers return {@code long};
 *       {@code ANAG_PSP.ID} and {@code ANAG_INTERMEDIARIO_PSP.ID} are {@code SMALLINT}. The range
 *       is checked, never cast — {@code AnagraficaService.toShort} is a bare {@code (short) id} and
 *       would turn an overflow into a reference to nothing, silently.</li>
 *   <li><strong>Failures are absorbed.</strong> In the SERT path an anagrafica failure is
 *       fail-fast, and it is free: the checkpoint does not advance and the window is read again.
 *       In FDR reading again means <em>writing</em> again, because the insert is faithful and does
 *       not deduplicate. A failure that made the day retryable would double every row already
 *       committed, and X = N would still hold, so nothing would report it.</li>
 * </ol>
 *
 * <p><strong>What an unknown code is not.</strong> It is not an error and it does not produce a
 * null id: {@code AnagraficaService} registers it — id and code, description left null — and
 * returns the fresh id. The description arrives later, from {@code ANAG_DESCRIPTION_REFRESH}, which
 * this package does not touch. FDR is in fact the only producer of some of those codes: eleven PSPs
 * and one intermediary measured in the FDR data are absent from the registry and were never
 * registered by SERT.
 *
 * <p><strong>The risk that comes with the ids, stated once.</strong> The registry is shared, and
 * the PA half of it is pruned by a job FDR does not control: codes absent from the ADX master are
 * hard-deleted. An id written here can therefore become dangling. It cannot become
 * <em>wrong</em> — the sequence never reuses a value, which is the difference between a reference
 * that resolves to nothing and one that resolves to the wrong entity — but the code behind a
 * dangling id is no longer recoverable from the database alone. This is why the source codes stay
 * in the business tables alongside the ids.
 */
package it.pagopa.cruscotto.ingestion.fdr.anagrafica;

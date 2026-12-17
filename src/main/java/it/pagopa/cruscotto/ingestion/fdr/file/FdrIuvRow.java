package it.pagopa.cruscotto.ingestion.fdr.file;

import it.pagopa.cruscotto.ingestion.fdr.storage.FdrDataset;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;

/**
 * One row of {@code IUV_RENDICONTATI}: one transfer reported inside a revision.
 *
 * <p>Mirrors the thirteen source columns plus {@code dateInserted}. Six of them — {@code idFlusso},
 * {@code dataOraFlusso}, {@code idDominio}, {@code psp}, {@code intPsp}, {@code uniqueId} — repeat
 * what the flow row already says. That denormalisation is a confirmed decision, not an oversight:
 * the searches the backend must serve start from {@code IUV}, {@code IUR} or {@code ID_DOMINIO},
 * and the revision they belong to may not have been ingested yet.
 *
 * @param dateInserted the FDR day, from the blob folder
 * @param iuv          with {@code iur} and {@code idsp}, functionally identifies the transfer
 *                     inside a revision. No unique constraint enforces it: an anomalous source must
 *                     be ingested and seen, not rejected
 * @param importo      a {@link BigDecimal}, for the same reason as the flow total
 * @param codEsito     numeric in the source, and the one column that arrives bare in some files and
 *                     quoted in others
 * @param uniqueId     the revision this transfer belongs to; a logical link, not a foreign key
 * @param insertedTimestamp the source timestamp, preserved verbatim across reingestions
 * @param paEmittenteId the resolved {@code ANAG_PA_EMITTENTE} id, {@code null} until the write
 *                      session resolves it — and still {@code null} afterwards if it could not be
 *                      resolved, which is a state the reader must be able to tell apart from "the
 *                      file had no code"
 * @param pspId         the resolved {@code ANAG_PSP} id, same contract
 * @param intermediarioPspId the resolved {@code ANAG_INTERMEDIARIO_PSP} id, same contract
 */
public record FdrIuvRow(
        LocalDate dateInserted,
        String iuv,
        String iur,
        BigDecimal importo,
        Integer codEsito,
        LocalDateTime dataEsitoSingoloPagamento,
        Integer idsp,
        String idFlusso,
        LocalDateTime dataOraFlusso,
        String idDominio,
        String psp,
        String intPsp,
        String uniqueId,
        LocalDateTime insertedTimestamp,
        Integer paEmittenteId,
        Short pspId,
        Short intermediarioPspId) implements FdrBusinessRow {

    /**
     * The row as the reader produces it, with the anagrafica ids still unresolved.
     *
     * <p>Resolution needs a database round trip, so it cannot happen while the CSV is being
     * parsed: it belongs to the write session, which already works a batch at a time and can
     * therefore look up each distinct code once instead of once per row.
     */
    public FdrIuvRow(LocalDate dateInserted, String iuv, String iur, BigDecimal importo,
                     Integer codEsito, LocalDateTime dataEsitoSingoloPagamento, Integer idsp,
                     String idFlusso, LocalDateTime dataOraFlusso, String idDominio, String psp,
                     String intPsp, String uniqueId, LocalDateTime insertedTimestamp) {
        this(dateInserted, iuv, iur, importo, codEsito, dataEsitoSingoloPagamento, idsp, idFlusso,
                dataOraFlusso, idDominio, psp, intPsp, uniqueId, insertedTimestamp,
                null, null, null);
    }

    @Override
    public FdrDataset dataset() {
        return FdrDataset.IUV_RENDICONTATI;
    }

    @Override
    public FdrIuvRow withAnagraficaIds(Integer paEmittenteId, Short pspId,
                                       Short intermediarioPspId) {
        return new FdrIuvRow(dateInserted, iuv, iur, importo, codEsito, dataEsitoSingoloPagamento,
                idsp, idFlusso, dataOraFlusso, idDominio, psp, intPsp, uniqueId, insertedTimestamp,
                paEmittenteId, pspId, intermediarioPspId);
    }
}

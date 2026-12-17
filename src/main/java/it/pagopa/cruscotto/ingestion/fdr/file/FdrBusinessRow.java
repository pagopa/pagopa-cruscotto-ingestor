package it.pagopa.cruscotto.ingestion.fdr.file;

import it.pagopa.cruscotto.ingestion.fdr.storage.FdrDataset;

import java.time.LocalDate;

/**
 * What the two mapped rows have in common: the dataset they belong to, the day they are filed
 * under, and the three anagrafica codes.
 *
 * <p>{@code dateInserted} is on the interface and not only on the records because it is the
 * partition key, and the one value in an FDR row that does <em>not</em> come from the file: it is
 * the day of the blob folder. Stating it here makes it hard to build a row without deciding where
 * it goes — which is the mistake that would spread a reingestion across today's partitions instead
 * of rewriting the original day.
 *
 * <p><strong>The three codes are declared here for the same kind of reason.</strong> Both datasets
 * carry {@code ID_DOMINIO}, {@code PSP} and {@code INT_PSP} — the denormalisation is deliberate
 * (see §23 of the handover) — and the anagrafica resolution has to read them off any row without
 * caring which dataset produced it. Declaring them on the interface is what lets that step be
 * written once instead of twice behind an {@code instanceof}, and it is also what makes a third
 * dataset, if one ever arrives, fail to compile until it has decided what its codes are.
 *
 * <p>{@link #withAnagraficaIds} is the write-back half of the same idea. The records are immutable,
 * so resolution cannot fill the ids in place: it produces a new row, exactly as the {@code CAUSALE}
 * shortening already does. Keeping the copy on the record itself means the write session never has
 * to know the field order of either dataset.
 */
public interface FdrBusinessRow {

    /** The dataset, hence the table. */
    FdrDataset dataset();

    /** The FDR business day: the {@code yyyyMMdd} folder the file was found in, never {@code now()}. */
    LocalDate dateInserted();

    /**
     * The EC fiscal code as the file wrote it, leading zeros included.
     *
     * <p>In FDR this is the PA the transfer is <em>addressed to</em> (§22), not the issuer of the
     * debt position. The code space is the same one {@code ANAG_PA_EMITTENTE} is keyed on — that
     * registry is fed from the ADX {@code PA} master through its {@code ID_DOMINIO} column — so the
     * lookup is sound; the roles differ, and that is a property of the data, not of the join.
     */
    String idDominio();

    /** The PSP code as the file wrote it. */
    String psp();

    /** The PSP intermediary code as the file wrote it. */
    String intPsp();

    /** The resolved {@code ANAG_PA_EMITTENTE} id, or {@code null} while unresolved. */
    Integer paEmittenteId();

    /** The resolved {@code ANAG_PSP} id, or {@code null} while unresolved. */
    Short pspId();

    /** The resolved {@code ANAG_INTERMEDIARIO_PSP} id, or {@code null} while unresolved. */
    Short intermediarioPspId();

    /**
     * The same row with the anagrafica ids filled in.
     *
     * <p>Returns a new instance: the row the reader produced keeps the source codes untouched, so
     * what the file said and what the database holds stay comparable.
     */
    FdrBusinessRow withAnagraficaIds(Integer paEmittenteId, Short pspId, Short intermediarioPspId);
}

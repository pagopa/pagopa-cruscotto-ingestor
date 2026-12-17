package it.pagopa.cruscotto.ingestion.fdr.partition;

import it.pagopa.cruscotto.ingestion.config.DbSchemaConfig;
import it.pagopa.cruscotto.ingestion.fdr.workflow.FdrProcessingStatus;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.util.List;
import java.util.Optional;

/**
 * Risponde a una sola domanda prima di un DROP: <em>qualcuno sta lavorando su questa giornata?</em>
 *
 * <p><strong>Perche' un controllo sui dati e non sullo scheduler.</strong> Che il job di
 * manutenzione e il DAILY non partano insieme lo garantirebbe Quartz, ma Quartz non vede una
 * REINGESTION lanciata dal poller dei comandi, ne' un retry, ne' un worker che ha preso il possesso
 * di una giornata e ci sta ancora scrivendo. L'unico punto in cui tutti si incontrano e' lo stato
 * della giornata in {@code FDR_INGESTION_STATUS}: e' li' che il claim prende il possesso e che ogni
 * transazione di scrittura rinnova il lease.
 *
 * <p><strong>Il {@code FOR UPDATE} e' il meccanismo, non un dettaglio.</strong> Leggere gli stati e
 * poi eliminare sarebbe una corsa: fra la lettura e il DROP un claim potrebbe prendere la giornata.
 * Con {@code SELECT ... FOR UPDATE} le righe vengono <em>bloccate</em> per tutta la durata della
 * transazione di chi chiama, e l'{@code UPDATE} del claim (e quello di ogni chiusura fencing) deve
 * ottenere lo stesso lock sulle stesse righe: aspetta. Quando il DROP e' fatto e committato il claim
 * procede, trova che la partizione non c'e' piu' e la guardia di scrittura rifiuta la giornata con
 * {@code MISSING_PARTITION} — un errore chiaro, che e' esattamente il comportamento di una
 * reingestione oltre retention. Va chiamato <strong>dentro</strong> la transazione del DROP: fuori,
 * il lock sparirebbe subito.
 *
 * <p>Il caso non coperto, e accettato: una richiesta per quella giornata creata <em>dopo</em> questo
 * controllo non ha ancora righe da bloccare. Non e' una corsa pericolosa, e' lo stesso esito di
 * sopra — la guardia di scrittura la rifiuta con un errore chiaro — ma e' per questo che il DROP
 * ordinario resta spento finche' la policy sulle giornate oltre retention non e' approvata.
 */
@Component
@ConditionalOnProperty(prefix = "fdr", name = "enabled", havingValue = "true")
public class FdrPartitionDayGate {

    /** Una riga di stato e' non conclusa. */
    public static final String DAY_NOT_SETTLED = "DAY_NOT_SETTLED";
    /** Una riga ha un lease ancora valido: un worker ne e' proprietario adesso. */
    public static final String LEASE_ALIVE = "LEASE_ALIVE";

    private final JdbcTemplate jdbcTemplate;
    private final String schema;

    public FdrPartitionDayGate(JdbcTemplate jdbcTemplate, DbSchemaConfig dbSchemaConfig) {
        this.jdbcTemplate = jdbcTemplate;
        this.schema = dbSchemaConfig.getSchemaName();
    }

    private record Row(String status, boolean leaseAlive) {
    }

    /**
     * Blocca le righe di stato del giorno e dice se c'e' un motivo per non eliminarlo.
     *
     * <p>Uno stato che l'enum non conosce conta come <em>non concluso</em>: la colonna non ha un
     * {@code CHECK}, quindi un valore ignoto e' possibile, e nel dubbio non si cancella.
     * Zero righe e' il caso normale di una giornata mai richiesta (o richiesta e poi ripulita), e
     * non e' un impedimento.
     *
     * @return il codice del motivo, oppure vuoto se il giorno si puo' eliminare
     */
    public Optional<String> blockerFor(LocalDate day) {
        List<Row> rows = jdbcTemplate.query(
                "SELECT STATUS, (PROCESSING_TOKEN IS NOT NULL AND LEASE_EXPIRES_AT > now()) AS lease_alive "
                        + "FROM " + schema + ".FDR_INGESTION_STATUS WHERE BUSINESS_DAY = ? FOR UPDATE",
                (rs, i) -> new Row(rs.getString("STATUS"), rs.getBoolean("lease_alive")),
                java.sql.Date.valueOf(day));
        for (Row row : rows) {
            if (row.leaseAlive()) {
                return Optional.of(LEASE_ALIVE);
            }
            if (!isSettled(row.status())) {
                return Optional.of(DAY_NOT_SETTLED);
            }
        }
        return Optional.empty();
    }

    private static boolean isSettled(String status) {
        try {
            return FdrProcessingStatus.valueOf(status).isSettled();
        } catch (IllegalArgumentException | NullPointerException e) {
            return false;
        }
    }
}

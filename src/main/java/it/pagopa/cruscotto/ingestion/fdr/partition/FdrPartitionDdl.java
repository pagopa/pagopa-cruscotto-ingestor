package it.pagopa.cruscotto.ingestion.fdr.partition;

import it.pagopa.cruscotto.ingestion.config.DbSchemaConfig;
import it.pagopa.cruscotto.ingestion.fdr.persistence.FdrPartitionGuard;
import it.pagopa.cruscotto.ingestion.fdr.storage.FdrDataset;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDate;

/**
 * Le tre DDL che il job esegue, e nient'altro.
 *
 * <p>Non apre transazioni e non registra niente: ogni metodo va chiamato <strong>dentro la
 * transazione dell'orchestratore</strong>, che e' cio' che rende atomica la coppia e fa stare la
 * DDL e il suo record di audit nella stessa unita'. PostgreSQL e' transazionale anche per le DDL
 * (verificato sul database del progetto, non assunto): un {@code CREATE}/{@code DROP} dentro un
 * {@code BEGIN} si annulla con il {@code ROLLBACK}. L'unica DDL di partizione che non lo e' e'
 * {@code DETACH PARTITION CONCURRENTLY}, ed e' il motivo per cui non la si usa: toglierebbe l'unica
 * proprieta' che conta qui, cioe' che di una coppia o si fanno entrambe o nessuna.
 *
 * <p>Nessun {@code CASCADE}, mai: una DDL che si propagasse oltre la partizione nominata
 * cancellerebbe cio' che nessuno ha chiesto.
 */
@Component
@ConditionalOnProperty(prefix = "fdr", name = "enabled", havingValue = "true")
public class FdrPartitionDdl {

    private final JdbcTemplate jdbcTemplate;
    private final String schema;

    public FdrPartitionDdl(JdbcTemplate jdbcTemplate, DbSchemaConfig dbSchemaConfig) {
        this.jdbcTemplate = jdbcTemplate;
        this.schema = dbSchemaConfig.getSchemaName();
    }

    /**
     * Tetto di attesa per ogni lock preso da qui in poi <em>in questa transazione</em>
     * ({@code SET LOCAL}). Il valore e' un numero di millisecondi costruito da un {@link Duration},
     * quindi non puo' contenere altro: una DDL non accetta parametri legati.
     */
    public void setLockTimeout(Duration timeout) {
        jdbcTemplate.execute("SET LOCAL lock_timeout = '" + timeout.toMillis() + "ms'");
    }

    /**
     * Crea la partizione di un giorno e ne restituisce il nome.
     *
     * <p>I bound sono letterali ISO ricavati da un {@link LocalDate}, quindi non iniettabili. Il nome
     * segue la convenzione del changeSet 01 ({@code <TABELLA>_yyyyMMdd}, maiuscolo, quotato) ed e'
     * la <strong>stessa</strong> funzione che usa la guardia di scrittura: se i due divergessero, la
     * guardia non troverebbe cio' che il job ha creato.
     *
     * <p>Gli indici si ereditano dal padre: non vanno creati qui, e aggiungerne uno al padre in
     * futuro lo propaga da solo.
     */
    public String createPartition(FdrDataset dataset, LocalDate day) {
        String name = FdrPartitionGuard.partitionName(dataset, day);
        jdbcTemplate.execute("CREATE TABLE " + FdrPartitionNames.qualified(schema, name)
                + " PARTITION OF " + schema + "." + FdrPartitionGuard.tableName(dataset)
                + " FOR VALUES FROM ('" + day + "') TO ('"
                + day.plusDays(1) + "')");
        return name;
    }

    /**
     * Lock esclusivo sulla partizione, preso <strong>prima</strong> di contarne le righe e di
     * eliminarla. Senza, fra il conteggio e il DROP una scrittura potrebbe inserire una riga che il
     * DROP cancellerebbe senza che il conteggio registrato ne parli.
     */
    public void lockExclusive(String partitionName) {
        jdbcTemplate.execute("LOCK TABLE " + FdrPartitionNames.qualified(schema, partitionName)
                + " IN ACCESS EXCLUSIVE MODE");
    }

    /**
     * Lock esclusivo sulla tabella <strong>padre</strong>, da prendere PRIMA di quello sulle partizioni.
     *
     * <p>Non e' una cautela in piu': il {@code DROP} di una partizione prende comunque un lock esclusivo
     * sul padre, e se lo si lascia prendere per ultimo l'ordine delle acquisizioni e' opposto a quello di
     * una lettura non potata (che blocca il padre e poi tutte le partizioni). Con le due sequenze che si
     * incrociano PostgreSQL rileva un deadlock e ne annulla una.
     *
     * <p>Provato su PostgreSQL 16.15 con due sessioni, non dedotto: con l'ordine "partizione, poi DROP" il
     * deadlock si e' verificato 3 volte su 3, e con cinque letture concorrenti sul blocco vero del
     * changeSet 13 una lettura e' stata annullata e un giorno di manutenzione e' andato perso. Con
     * "padre, partizione, DROP" nessuna delle due. Se la lettura e' gia' in corso, invece, il lock sul
     * padre scade con il normale {@code lock_timeout}: il giorno risulta fallito e si riprova la notte
     * dopo, come con l'ordine precedente.
     *
     * <p>Va preso solo per un giorno che si sta davvero per eliminare, mai prima del controllo di
     * "giornata in uso": tenerlo esclusivo ferma ogni query sulla tabella per tutta la transazione.
     */
    public void lockParentExclusive(FdrDataset dataset) {
        jdbcTemplate.execute("LOCK TABLE " + schema + "." + FdrPartitionGuard.tableName(dataset)
                + " IN ACCESS EXCLUSIVE MODE");
    }

    /** {@code DROP TABLE} semplice, senza {@code CASCADE}: l'azione e' sul solo nome indicato. */
    public void dropPartition(String partitionName) {
        jdbcTemplate.execute("DROP TABLE " + FdrPartitionNames.qualified(schema, partitionName));
    }
}

package it.pagopa.cruscotto.ingestion.configuration;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

/**
 * Interruttori di esecuzione, letti dalla sezione {@code app:}.
 *
 * <p>Due soli valori, e sono <strong>indipendenti</strong>:</p>
 * <ul>
 *   <li>{@code app.scheduler-enabled} e' la pausa generale: a {@code false} lo scheduler Quartz
 *       non parte e non gira nulla, qualunque altra cosa sia configurata;</li>
 *   <li>{@code app.ingestion-enabled} accende o spegne i soli job che <strong>ingeriscono da
 *       ADX</strong> e scrivono righe business.</li>
 * </ul>
 *
 * <p>Gli altri due sottosistemi hanno il proprio interruttore a casa loro — {@code fdr.enabled} e
 * {@code massive-search.scheduler.enabled} — e nessuno dei tre dipende dagli altri. E' questa
 * l'indipendenza che il modello precedente non aveva.</p>
 *
 * <h2>Cosa e' cambiato, e perche' {@code app.mode} non esiste piu'</h2>
 *
 * <p>Fino alla 2.3.0 un unico {@code APP_MODE} con tre valori — {@code INGESTOR},
 * {@code MASSIVE_SEARCH}, {@code BOTH} — decideva insieme ingestione e ricerca massiva, e FDR
 * seguiva l'ingestione. Da li' nascevano due difetti che la configurazione non poteva esprimere:</p>
 * <ul>
 *   <li><strong>«FDR acceso, ingestione ADX spenta» era impossibile.</strong> I job FDR venivano
 *       potati insieme a quelli dell'ingestione, perche' la condizione era
 *       {@code !ingestionActive() || !fdr.enabled};</li>
 *   <li><strong>spegnere l'ingestione per fare spazio spegneva anche chi lo spazio lo libera.</strong>
 *       I cinque job di manutenzione stavano nello stesso gruppo, compreso quello che pota
 *       {@code STG_INGEST_ERROR} — cioe' la tabella che ha gia' mandato un ambiente in sola
 *       lettura. Nessun errore lo segnalava: i job sparivano e basta.</li>
 * </ul>
 *
 * <p>I job di manutenzione e l'arricchimento delle anagrafiche non hanno piu' alcun interruttore e
 * girano sempre, con lo scheduler acceso: non scrivono dato business, non fanno crescere il
 * database — {@code ANALYZE} e {@code TRUNCATE} di partizioni scadute lo fanno semmai calare — e
 * servono a tutti e tre i sottosistemi, non alla sola ingestione.</p>
 */
@Configuration
@ConfigurationProperties(prefix = "app")
@Getter
@Setter
public class AppModeProperties {

    /** Pausa generale: a {@code false} lo scheduler Quartz non parte e il job store resta intatto. */
    private boolean schedulerEnabled = true;

    /** Accende i job che ingeriscono da ADX e scrivono righe business. */
    private boolean ingestionEnabled = true;

    /**
     * @return {@code true} quando i job di ingestione ADX devono essere pianificati.
     *
     * <p>La pausa generale vince sempre: non esiste una combinazione in cui l'ingestione gira a
     * scheduler spento.</p>
     */
    public boolean ingestionActive() {
        return schedulerEnabled && ingestionEnabled;
    }
}

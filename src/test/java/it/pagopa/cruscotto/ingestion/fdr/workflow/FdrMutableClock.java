package it.pagopa.cruscotto.ingestion.fdr.workflow;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;

/**
 * Orologio che il test fa avanzare a mano.
 *
 * <p><strong>Perché non basta {@link Clock#fixed}.</strong> Con un orologio fermo l'istante letto
 * all'inizio di un'operazione e quello letto alla fine <em>coincidono</em>: qualunque confusione
 * fra i due diventa invisibile, e il test passa anche con il difetto dentro. È esattamente così
 * che la scrittura dei timestamp di chiusura FDR è arrivata intatta fino al primo giro reale
 * contro dev, dove {@code COMPLETED_AT} è risultato uguale a {@code STARTED_AT} su tutti e quattro
 * i dataset mentre il lavoro era durato 4h16m.
 *
 * <p>Un test che non fa passare il tempo non può dire niente su <em>quando</em> una cosa è
 * successa. Dove il codice registra il momento in cui qualcosa è finito, serve questo.
 *
 * <p>L'uso tipico è far avanzare il tempo <em>dentro</em> un finto che simula il lavoro lento,
 * così il valore di partenza e quello di arrivo sono necessariamente diversi:
 *
 * <pre>{@code
 * FdrMutableClock clock = new FdrMutableClock(NOW);
 * when(dayProcessor.process(any(), any())).thenAnswer(i -> {
 *     clock.advance(Duration.ofHours(4));
 *     return esito;
 * });
 * }</pre>
 *
 * <p>Non è thread-safe, e non deve esserlo: i test che lo usano sono a thread singolo, e renderlo
 * sincronizzato darebbe l'impressione che si possa condividere fra thread — cosa che renderebbe
 * l'ordine degli avanzamenti non deterministico, cioè il contrario di ciò che serve a un test.
 */
final class FdrMutableClock extends Clock {

    private Instant instant;

    FdrMutableClock(Instant start) {
        this.instant = start;
    }

    void advance(Duration amount) {
        instant = instant.plus(amount);
    }

    @Override
    public Instant instant() {
        return instant;
    }

    @Override
    public ZoneId getZone() {
        return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
        return this;
    }
}

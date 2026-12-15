package it.pagopa.cruscotto.ingestion.configuration;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * I due interruttori di {@code app:} e come si combinano.
 *
 * <p>Sostituisce la versione che provava le tre modalita' di {@code app.mode}: quel valore unico
 * accoppiava ingestione e ricerca massiva e trascinava FDR con la prima, ed e' stato sostituito da
 * interruttori indipendenti.</p>
 */
class AppModePropertiesTest {

    private AppModeProperties props(boolean schedulerEnabled, boolean ingestionEnabled) {
        AppModeProperties p = new AppModeProperties();
        p.setSchedulerEnabled(schedulerEnabled);
        p.setIngestionEnabled(ingestionEnabled);
        return p;
    }

    /**
     * I default devono lasciare acceso tutto, e non e' una preferenza estetica: un ambiente che
     * non conosce {@code INGESTION_ENABLED} — una vecchia configurazione helm, un deploy di
     * emergenza — deve comportarsi come prima della modifica, cioe' come il vecchio {@code BOTH}.
     * Un default spento spegnerebbe l'ingestione in silenzio al primo rilascio.
     */
    @Test
    void iDefaultLascianoAccesoTutto() {
        AppModeProperties p = new AppModeProperties();

        assertTrue(p.isSchedulerEnabled());
        assertTrue(p.isIngestionEnabled());
        assertTrue(p.ingestionActive());
    }

    @Test
    void conEntrambiAccesiLIngestioneEAttiva() {
        assertTrue(props(true, true).ingestionActive());
    }

    @Test
    void spegnereLaSolaIngestioneNonFermaLoScheduler() {
        AppModeProperties p = props(true, false);

        assertFalse(p.ingestionActive());
        // Lo scheduler resta acceso: devono continuare a girare manutenzione, anagrafiche, FDR e
        // ricerca massiva. E' la differenza con il vecchio modello, dove togliere l'ingestione
        // poteva lasciare lo scheduler senza nulla da fare e quindi fermo.
        assertTrue(p.isSchedulerEnabled());
    }

    /** La pausa generale vince su tutto: non esiste ingestione attiva a scheduler spento. */
    @Test
    void laPausaGeneraleVinceSullInterruttoreDiGruppo() {
        assertFalse(props(false, true).ingestionActive());
        assertFalse(props(false, false).ingestionActive());
    }
}

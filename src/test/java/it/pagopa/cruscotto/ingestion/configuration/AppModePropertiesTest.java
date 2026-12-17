package it.pagopa.cruscotto.ingestion.configuration;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * I tre interruttori di {@code app:} e come si combinano.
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

    /**
     * La manutenzione ha un interruttore proprio e <strong>non segue l'ingestione</strong>.
     *
     * <p>E' l'invariante che corregge il difetto originale: i job di pulizia stavano nel gruppo
     * dell'ingestione, quindi spegnerla per fare spazio sul database portava via anche chi lo
     * spazio lo libera. Entrambi i versi sono legittimi, compreso quello pericoloso — si ingerisce
     * e non si pota — che viene segnalato a {@code WARN} e non vietato.</p>
     */
    @Test
    void laManutenzioneEIndipendenteDallIngestione() {
        AppModeProperties soloManutenzione = new AppModeProperties();
        soloManutenzione.setIngestionEnabled(false);
        assertFalse(soloManutenzione.ingestionActive());
        assertTrue(soloManutenzione.maintenanceActive());

        AppModeProperties soloIngestione = new AppModeProperties();
        soloIngestione.setMaintenanceEnabled(false);
        assertTrue(soloIngestione.ingestionActive());
        assertFalse(soloIngestione.maintenanceActive());
    }

    /**
     * Il default della manutenzione e' acceso, e dev'essere questo: un ambiente che non conosce
     * {@code MAINTENANCE_ENABLED} deve continuare a potare. Un default spento smetterebbe di
     * liberare spazio in silenzio al primo rilascio, che e' il guasto peggiore dei due.
     */
    @Test
    void ancheLaManutenzioneEAccesaPerDefault() {
        AppModeProperties p = new AppModeProperties();

        assertTrue(p.isMaintenanceEnabled());
        assertTrue(p.maintenanceActive());
    }

    /** Come per l'ingestione, la pausa generale vince anche sulla manutenzione. */
    @Test
    void laPausaGeneraleVinceAncheSullaManutenzione() {
        AppModeProperties p = new AppModeProperties();
        p.setSchedulerEnabled(false);

        assertTrue(p.isMaintenanceEnabled());
        assertFalse(p.maintenanceActive());
    }
}

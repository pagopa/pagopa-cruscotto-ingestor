package it.pagopa.cruscotto.ingestion.fdr.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.bind.PropertySourcesPlaceholdersResolver;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.EnumerablePropertySource;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.ClassPathResource;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Ancora la baseline di configurazione FDR.
 *
 * <p>Le due proprieta' che contano qui non sono i valori, sono le <strong>conseguenze</strong>:</p>
 * <ul>
 *   <li>un deployment che non conosce {@code fdr.*} deve continuare a partire. E' l'unica garanzia
 *       che rende questa aggiunta additiva invece che breaking, e si rompe in silenzio il giorno in
 *       cui qualcuno toglie la guardia sul flag dalla validazione;</li>
 *   <li>la classe deve restare un <strong>modello di configurazione</strong>. E' annotata
 *       {@code @Configuration}, quindi un {@code @Bean} aggiunto qui dentro verrebbe registrato
 *       davvero: basta un metodo per far comparire un job, un client o una connessione in uno
 *       stadio in cui nulla di tutto cio' deve esistere.</li>
 * </ul>
 */
class FdrPropertiesTest {

    private final ApplicationContextRunner runner =
            new ApplicationContextRunner().withUserConfiguration(TestConfig.class);

    @Configuration
    @EnableConfigurationProperties(FdrProperties.class)
    static class TestConfig {
    }

    // ─── Feature spenta ──────────────────────────────────────────────────────────

    /**
     * Il caso degli ambienti esistenti: nessuna chiave {@code fdr.*} fornita. Deve partire, e la
     * feature deve risultare spenta senza che nessuno l'abbia scritto da nessuna parte.
     */
    @Test
    void senzaAlcunaConfigurazioneIlContestoParteELaFeatureEspenta() {
        runner.run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context.getBean(FdrProperties.class).isEnabled()).isFalse();
        });
    }

    /**
     * A feature spenta la validazione non deve entrare nel merito: qui mancano container, batch size
     * e intervallo, e l'applicazione deve partire lo stesso. E' la regola che permette di rilasciare
     * questa baseline in produzione senza toccare la configurazione degli ambienti.
     */
    @Test
    void aFeatureSpentaLeProprietaOperativeMancantiNonBloccanoLAvvio() {
        runner.withPropertyValues(
                        "fdr.enabled=false",
                        "fdr.processing.batch-size=0",
                        "fdr.retry.max-attempts=0")
                .run(context -> assertThat(context).hasNotFailed());
    }

    // ─── Default ─────────────────────────────────────────────────────────────────

    /**
     * I default dichiarati. {@code enabled=false} e' il piu' importante: e' l'opposto di
     * {@code massive-search.enabled}, e invertirlo accenderebbe la feature ovunque al primo deploy.
     * I due valori del retry sono quelli confermati dal cliente — 5 tentativi a mezz'ora di
     * distanza. L'intervallo e' stato un'ora fino al 2026-12-11: il valore vive qui e in
     * {@code application.yml}, e Helm non lo sovrascrive, quindi dev, uat e prod leggono questo.
     * Il container ha un default da quando il nome e' un fatto confermato, come per
     * {@code massive-search.storage.container}.
     */
    @Test
    void iDefaultSonoQuelliDichiarati() {
        runner.run(context -> {
            FdrProperties properties = context.getBean(FdrProperties.class);

            assertThat(properties.isEnabled()).isFalse();
            assertThat(properties.getStorage().getContainer()).isEqualTo("fdr");
            assertThat(properties.getProcessing().getBatchSize()).isEqualTo(1000);
            assertThat(properties.getRetry().getMaxAttempts()).isEqualTo(5);
            assertThat(properties.getRetry().getInterval()).isEqualTo(Duration.ofMinutes(30));
        });
    }

    /**
     * Non esiste un {@code base-path}. Il layout e' confermato — le cartelle giornaliere stanno
     * alla radice del container — quindi non c'e' alcun prefisso statico da configurare, e la
     * giornata e' dinamica. La property era nata come knob in attesa della convenzione; quella
     * ragione e' scaduta.
     */
    @Test
    void nonEsisteUnBasePathStatico() {
        assertThat(Arrays.stream(FdrProperties.Storage.class.getDeclaredFields())
                .filter(field -> !field.isSynthetic())
                .map(Field::getName)
                .toList())
                .as("la configurazione dello storage FDR deve contenere solo il container")
                .containsExactly("container");
    }

    // ─── Binding ─────────────────────────────────────────────────────────────────

    @Test
    void aFeatureAccesaLeProprietaVengonoLegateTutte() {
        runner.withPropertyValues(
                        "fdr.enabled=true",
                        "fdr.storage.container=fdr-collaudo",
                        "fdr.processing.batch-size=250",
                        "fdr.retry.max-attempts=3",
                        "fdr.retry.interval=30m")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    FdrProperties properties = context.getBean(FdrProperties.class);

                    assertThat(properties.isEnabled()).isTrue();
                    assertThat(properties.getStorage().getContainer()).isEqualTo("fdr-collaudo");
                    assertThat(properties.getProcessing().getBatchSize()).isEqualTo(250);
                    assertThat(properties.getRetry().getMaxAttempts()).isEqualTo(3);
                    assertThat(properties.getRetry().getInterval()).isEqualTo(Duration.ofMinutes(30));
                });
    }

    /**
     * Il container resta sovrascrivibile per ambiente: il default non deve averlo inchiodato. Senza
     * questa garanzia il nome finirebbe di fatto nel codice, che e' il motivo per cui non va
     * scritto dentro il client.
     *
     * <p>Verifica il <strong>binding</strong> del valore custom, non l'avvio: e' il test gemello di
     * {@link #unaConfigurazioneCompletaSuperaLaValidazione()}, che verifica invece che una
     * configurazione completa non venga rifiutata. Due garanzie diverse sullo stesso scenario: una
     * puo' rompersi senza l'altra — un binding sbagliato lascia partire il contesto con il
     * container di default, e una validazione troppo severa lo blocca pur avendolo legato bene.</p>
     */
    @Test
    void ilContainerRestaSovrascrivibilePerAmbiente() {
        runner.withPropertyValues("fdr.enabled=true", "fdr.storage.container=fdr-uat")
                .run(context -> assertThat(context.getBean(FdrProperties.class)
                        .getStorage().getContainer()).isEqualTo("fdr-uat"));
    }

    /**
     * Una configurazione FDR completa e valida, con la feature accesa, deve superare la validazione
     * e lasciar partire il contesto.
     *
     * <p>E' la garanzia complementare a quella sopra, e guarda dal lato opposto: li' si verifica
     * che il valore arrivi, qui che l'insieme non venga <em>rifiutato</em>. Un irrigidimento della
     * validazione — un controllo nuovo scritto senza pensare al caso buono — romperebbe questo e
     * non quello.</p>
     */
    @Test
    void unaConfigurazioneCompletaSuperaLaValidazione() {
        runner.withPropertyValues(
                        "fdr.enabled=true",
                        "fdr.storage.container=fdr-collaudo",
                        "fdr.processing.batch-size=500",
                        "fdr.retry.max-attempts=3",
                        "fdr.retry.interval=15m")
                .run(context -> assertThat(context).hasNotFailed());
    }

    /**
     * {@code application.yml} valorizza container e base path con un segnaposto che, senza variabile
     * d'ambiente, si risolve nella <strong>stringa vuota</strong> e non in {@code null}. Il controllo
     * deve trattarla come assente, altrimenti a feature accesa un container non configurato passerebbe
     * la validazione e fallirebbe molto piu' tardi, alla prima lettura.
     */
    @Test
    void ilContainerVuotoEtrattatoComeAssente() {
        runner.withPropertyValues("fdr.enabled=true", "fdr.storage.container=")
                .run(context -> assertThat(context).hasFailed());
    }

    /**
     * Il binding sul file VERO, non su property sintetiche.
     *
     * <p>Tutti gli altri test di questa classe usano {@code withPropertyValues}, quindi verificano
     * la classe ma non il YAML: un refuso nella sezione {@code fdr:} di {@code application.yml} —
     * {@code container-name} invece di {@code container}, un livello di indentazione sbagliato —
     * non farebbe fallire nulla. La property resterebbe semplicemente al suo default e l'errore
     * comparirebbe in esercizio, come una configurazione che "non viene letta".</p>
     *
     * <p>Le property source di sistema vengono rimosse di proposito: senza, un
     * {@code FDR_ENABLED} impostato sulla macchina di chi esegue i test cambierebbe il risultato,
     * e un test che dipende dall'ambiente e' peggio di nessun test.</p>
     */
    @Test
    void laSezioneFdrDiApplicationYmlSiLegaDavvero() throws IOException {
        StandardEnvironment environment = new StandardEnvironment();
        environment.getPropertySources()
                .remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
        environment.getPropertySources()
                .remove(StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME);
        new YamlPropertySourceLoader()
                .load("application.yml", new ClassPathResource("application.yml"))
                .forEach(source -> environment.getPropertySources().addFirst(source));

        // PRIMA le chiavi, POI i valori, e l'ordine non e' estetico. Se una chiave venisse
        // rinominata, il binder ripiegherebbe in silenzio sul default dichiarato nel campo - che
        // per il container vale "fdr", cioe' ESATTAMENTE il valore atteso. Il solo confronto sui
        // valori sarebbe quindi cieco proprio sul difetto che questo test esiste per trovare.
        List.of("fdr.enabled",
                        "fdr.storage.container",
                        "fdr.processing.batch-size",
                        "fdr.retry.max-attempts",
                        "fdr.retry.interval")
                .forEach(key -> assertThat(environment.containsProperty(key))
                        .as("chiave assente o rinominata in application.yml: %s", key)
                        .isTrue());

        FdrProperties bound = Binder.get(environment)
                .bind("fdr", FdrProperties.class)
                .orElseThrow(() -> new AssertionError(
                        "la sezione fdr: di application.yml non si lega a FdrProperties"));

        assertThat(bound.isEnabled())
                .as("FDR deve restare spento negli ambienti esistenti")
                .isFalse();
        assertThat(bound.getStorage().getContainer()).isEqualTo("fdr");
        assertThat(bound.getProcessing().getBatchSize()).isEqualTo(1000);
        assertThat(bound.getRetry().getMaxAttempts()).isEqualTo(5);
        assertThat(bound.getRetry().getInterval()).isEqualTo(Duration.ofMinutes(30));
        // I due default devono dire la stessa cosa. Vivono in posti diversi — il Java e il YAML —
        // e Helm non sovrascrive l'intervallo: se divergessero, quale dei due vince dipenderebbe
        // da come l'applicazione e' avviata, che e' il modo peggiore di decidere una regola di
        // business.
        assertThat(bound.getRetry().getInterval())
                .isEqualTo(new FdrProperties().getRetry().getInterval());
        assertThat(bound.getRetry().getMaxAttempts())
                .isEqualTo(new FdrProperties().getRetry().getMaxAttempts());
    }

    /**
     * Nessuna property {@code fdr.*} deve esistere in {@code application.yml} senza una controparte
     * nel modello: una chiave di troppo e' configurazione che qualcuno crede attiva e che invece
     * non viene letta da nessuno. E' il difetto gemello del refuso, e si vede solo da questo lato.
     */
    @Test
    void applicationYmlNonDichiaraPropertyFdrSconosciute() throws IOException {
        StandardEnvironment environment = new StandardEnvironment();
        environment.getPropertySources()
                .remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
        environment.getPropertySources()
                .remove(StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME);
        new YamlPropertySourceLoader()
                .load("application.yml", new ClassPathResource("application.yml"))
                .forEach(source -> environment.getPropertySources().addFirst(source));

        Set<String> declared = Set.of("fdr.enabled",
                "fdr.storage.container",
                "fdr.processing.batch-size",
                "fdr.retry.max-attempts",
                "fdr.retry.interval",
                "fdr.retry.poll-enabled",
                "fdr.retry.poll-cron",
                "fdr.daily.enabled",
                "fdr.daily.cron",
                "fdr.daily.timezone",
                "fdr.daily.override-business-day",
                "fdr.command.enabled",
                "fdr.command.cron",
                "fdr.recovery.stale-after",
                "fdr.recovery.lease-duration",
                "fdr.recovery.heartbeat-interval",
                "fdr.partition.enabled",
                "fdr.partition.cron",
                "fdr.partition.timezone",
                "fdr.partition.retention-months",
                "fdr.partition.lookahead-months",
                "fdr.partition.create-enabled",
                "fdr.partition.drop-enabled",
                "fdr.partition.dry-run",
                "fdr.partition.lock-timeout",
                "fdr.partition.stale-run-after");

        assertThat(declared)
                .as("la lista va tenuta allineata al modello, o smette di misurare qualcosa")
                .containsExactlyInAnyOrderElementsOf(leafPropertyKeys());

        List<String> unknown = environment.getPropertySources().stream()
                .filter(EnumerablePropertySource.class::isInstance)
                .map(EnumerablePropertySource.class::cast)
                .flatMap(source -> Arrays.stream(source.getPropertyNames()))
                .filter(name -> name.startsWith("fdr."))
                .distinct()
                .filter(name -> !declared.contains(name))
                .toList();

        assertThat(unknown)
                .as("property fdr.* in application.yml che nessuno legge: %s", unknown)
                .isEmpty();

        List<String> notOverridable = leafPropertyKeys().stream()
                .filter(key -> !environment.containsProperty(key))
                .toList();

        assertThat(notOverridable)
                .as("property del modello senza una chiave in application.yml, quindi non "
                        + "sovrascrivibili da ambiente: %s", notOverridable)
                .isEmpty();
    }

    /**
     * Le chiavi {@code fdr.*} che il modello sa leggere, ricavate dal modello e non da una lista.
     *
     * <p>Serve a coprire il verso che la lista scritta a mano non copre: una property dichiarata in
     * {@link FdrProperties} e assente da {@code application.yml} non fa fallire nulla — resta al
     * default del campo e funziona — ma <strong>non e' sovrascrivibile da variabile d'ambiente</strong>,
     * quindi per cambiarla in produzione servirebbe un rilascio. E' cosi' che
     * {@code fdr.recovery.lease-duration} e {@code heartbeat-interval} sono rimaste fuori: il
     * difetto non si vede da nessuna delle due parti guardate singolarmente.
     *
     * <p>Un solo livello di annidamento, che e' la forma del modello: le sezioni sono classi
     * statiche con campi scalari, non alberi.
     */
    private static List<String> leafPropertyKeys() {
        return Arrays.stream(FdrProperties.class.getDeclaredFields())
                .filter(field -> !field.isSynthetic() && !Modifier.isStatic(field.getModifiers()))
                .flatMap(field -> isSection(field.getType())
                        ? Arrays.stream(field.getType().getDeclaredFields())
                        .filter(nested -> !nested.isSynthetic()
                                && !Modifier.isStatic(nested.getModifiers()))
                        .map(nested -> "fdr." + kebab(field.getName()) + "."
                                + kebab(nested.getName()))
                        : Stream.of("fdr." + kebab(field.getName())))
                .toList();
    }

    /** Una sezione e' una classe annidata del modello; tutto il resto e' un valore. */
    private static boolean isSection(Class<?> type) {
        return type.getEnclosingClass() == FdrProperties.class;
    }

    private static String kebab(String camel) {
        return camel.replaceAll("([a-z0-9])([A-Z])", "$1-$2").toLowerCase(Locale.ROOT);
    }

    // ─── Validazione a feature accesa ────────────────────────────────────────────

    /**
     * Il container ha un default, quindi accendere la feature senza configurare lo storage basta.
     * Prima della conferma del nome questo stesso scenario doveva <em>fallire</em>: la validazione
     * non e' sparita, e' il valore mancante che ora non e' piu' un errore. Lo scenario che deve
     * ancora fallire — il container esplicitamente svuotato — e' coperto sopra.
     */
    @Test
    void aFeatureAccesaIlDefaultDelContainerBastaPerPartire() {
        runner.withPropertyValues("fdr.enabled=true")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(FdrProperties.class).getStorage().getContainer())
                            .isEqualTo("fdr");
                });
    }

    /**
     * Uno spazio nel nome del container e' il difetto di configurazione peggiore della famiglia:
     * invisibile in ogni listato e in ogni log. Supera il controllo di stringa vuota, arriva ad
     * Azure e torna indietro come "container inesistente" alla prima lettura, lontanissimo dalla
     * causa. Qui deve fermare l'avvio, e il messaggio deve mostrare il valore fra virgolette
     * perche' il carattere si veda.
     *
     * <p>La property viene iniettata direttamente nell'{@code Environment} e non con
     * {@code withPropertyValues}, che <strong>fa trim</strong> dei valori inline: passando di li'
     * lo scenario non sarebbe riproducibile. Non e' un trucco per far passare il test, e'
     * fedelta' al percorso reale — anche il parser YAML scarta gli spazi finali di uno scalare,
     * quindi il valore sporco che sopravvive davvero e' quello che arriva da una variabile
     * d'ambiente o da un ConfigMap, dove nessuno lo normalizza.</p>
     */
    @Test
    void unContainerConSpaziNonPassaLaValidazione() {
        new ApplicationContextRunner()
                .withUserConfiguration(TestConfig.class)
                .withInitializer(context -> context.getEnvironment().getPropertySources()
                        .addFirst(new MapPropertySource("ambiente-sporco", Map.of(
                                "fdr.enabled", "true",
                                "fdr.storage.container", "fdr "))))
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context).getFailure()
                            .hasStackTraceContaining("must not contain whitespace")
                            .hasStackTraceContaining("\"fdr \"");
                });
    }

    /**
     * Da quando il container cambia per ambiente — {@code fdr-export} in produzione, {@code fdr}
     * altrove — il nome arriva da un valore Helm scritto a mano, e i refusi plausibili sono
     * questi: trattino basso al posto del trattino, maiuscole, trattino doppio o in coda, nome
     * troppo corto. Nessuno e' vuoto o contiene spazi, quindi i due controlli precedenti li
     * lascerebbero passare e Azure risponderebbe con un errore a ogni lettura: un DAILY che fallisce
     * ogni notte invece di un pod che non parte con il valore sbagliato nel messaggio.
     */
    @ParameterizedTest
    @ValueSource(strings = {"fdr_export", "FDR-EXPORT", "Fdr", "fdr--export", "fdr-", "-fdr", "fd",
            "fdr.export"})
    void unNomeCheAzureRifiuterebbeFermaLAvvio(String container) {
        runner.withPropertyValues("fdr.enabled=true", "fdr.storage.container=" + container)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context).getFailure()
                            .hasStackTraceContaining("must be a valid Azure container name")
                            .hasStackTraceContaining("\"" + container + "\"");
                });
    }

    /**
     * Il verso opposto, che conta quanto il primo: la regola non deve respingere i nomi in uso.
     * {@code fdr-export} e' quello di produzione, {@code fdr} il default; gli altri coprono gli
     * estremi della regola — lunghezza minima e massima, cifre in testa e in coda.
     */
    @ParameterizedTest
    @ValueSource(strings = {"fdr", "fdr-export", "fdr-uat", "a1b", "0fdr9",
            "a23456789012345678901234567890123456789012345678901234567890123"})
    void iNomiValidiPassanoLaValidazione(String container) {
        runner.withPropertyValues("fdr.enabled=true", "fdr.storage.container=" + container)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(FdrProperties.class).getStorage().getContainer())
                            .isEqualTo(container);
                });
    }

    /**
     * Sessantaquattro caratteri sono uno di troppo: il limite di Azure e' sessantatre.
     */
    @Test
    void unNomeOltreSessantatreCaratteriFermaLAvvio() {
        String troppoLungo = "a".repeat(64);
        runner.withPropertyValues("fdr.enabled=true", "fdr.storage.container=" + troppoLungo)
                .run(context -> assertThat(context).hasFailed());
    }

    @Test
    void aFeatureAccesaIlBatchSizeDeveEssereMaggioreDiZero() {
        runner.withPropertyValues(
                        "fdr.enabled=true",
                        "fdr.storage.container=fdr-drops",
                        "fdr.processing.batch-size=0")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context).getFailure()
                            .hasStackTraceContaining("fdr.processing.batch-size");
                });
    }

    @Test
    void aFeatureAccesaITentativiDevonoEssereMaggioriDiZero() {
        runner.withPropertyValues(
                        "fdr.enabled=true",
                        "fdr.storage.container=fdr-drops",
                        "fdr.retry.max-attempts=0")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context).getFailure()
                            .hasStackTraceContaining("fdr.retry.max-attempts");
                });
    }

    @Test
    void aFeatureAccesaLIntervalloDeveEsserePositivo() {
        runner.withPropertyValues(
                        "fdr.enabled=true",
                        "fdr.storage.container=fdr-drops",
                        "fdr.retry.interval=0s")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context).getFailure()
                            .hasStackTraceContaining("fdr.retry.interval");
                });
    }


    // ─── Isolamento ──────────────────────────────────────────────────────────────

    /**
     * La baseline non deve portare in vita nient'altro che se stessa: nessun job, nessun trigger,
     * nessun client, nessuna connessione. {@code FdrProperties} e' {@code @Configuration}, quindi un
     * {@code @Bean} scritto al suo interno verrebbe registrato per davvero — questo test e' cio' che
     * se ne accorge.
     */
    @Test
    void laBaselineNonRegistraNessunAltroBean() {
        runner.withPropertyValues("fdr.enabled=true", "fdr.storage.container=fdr-drops")
                .run(context -> {
                    List<String> applicationBeans = Arrays.stream(context.getBeanDefinitionNames())
                            .filter(name -> !name.startsWith("org.springframework"))
                            .filter(name -> !(context.getBean(name) instanceof TestConfig))
                            .toList();

                    assertThat(applicationBeans)
                            .as("la baseline deve registrare solo il modello di configurazione: %s",
                                    applicationBeans)
                            .hasSize(1);
                    assertThat(context.getBean(applicationBeans.get(0)))
                            .isInstanceOf(FdrProperties.class);
                });
    }

    /**
     * Nessun metodo {@code @Bean} dichiarato. E' la stessa garanzia del test sopra vista dal lato
     * della classe, e regge anche se un domani il contesto di test cambiasse forma.
     */
    @Test
    void ilModelloDiConfigurazioneNonDichiaraMetodiBean() {
        List<String> beanMethods = Arrays.stream(FdrProperties.class.getDeclaredMethods())
                .filter(method -> method.isAnnotationPresent(
                        org.springframework.context.annotation.Bean.class))
                .map(Method::getName)
                .toList();

        assertThat(beanMethods).isEmpty();
    }

    /**
     * Il segreto dello storage account NON deve poter atterrare qui.
     *
     * <p>La connection string vive una volta sola, sotto {@code azure.blob}, ed e' condivisa con la
     * ricerca massiva: duplicarla sotto {@code fdr.*} significherebbe due segreti da ruotare, due
     * punti da sbagliare e un valore riservato in piu' nei ConfigMap. E' un errore che si commette
     * con le migliori intenzioni, scrivendo "tanto serve anche a FDR".</p>
     *
     * <p>Il controllo e' generico sulle classi annidate dichiarate, quindi copre anche una nuova
     * sezione aggiunta domani.</p>
     */
    @Test
    void laConfigurazioneFdrNonPuoOspitareUnSegreto() {
        List<String> suspicious = Stream.concat(
                        Stream.of(FdrProperties.class),
                        Arrays.stream(FdrProperties.class.getDeclaredClasses()))
                .flatMap(type -> Arrays.stream(type.getDeclaredFields()))
                .filter(field -> !field.isSynthetic())
                .map(Field::getName)
                .filter(name -> name.toLowerCase(Locale.ROOT)
                        .matches(".*(secret|password|credential|connectionstring|accountkey|sastoken).*"))
                .toList();

        assertThat(suspicious)
                .as("il segreto dello storage sta sotto azure.blob e non va duplicato: %s", suspicious)
                .isEmpty();
    }

    /**
     * Nessun collaboratore fra i campi: solo valori e le classi annidate. Un client Azure, un
     * repository o uno scheduler iniettati qui dentro aprirebbero una connessione all'avvio, cioe'
     * esattamente cio' che questa baseline dichiara di non fare.
     */
    @Test
    void ilModelloDiConfigurazioneNonHaCollaboratori() {
        Set<Class<?>> allowed = Set.of(
                boolean.class, int.class, long.class, String.class, Duration.class,
                FdrProperties.Storage.class, FdrProperties.Processing.class,
                FdrProperties.Retry.class, FdrProperties.Daily.class, FdrProperties.Command.class,
                FdrProperties.Recovery.class, FdrProperties.Partition.class);

        List<Class<?>> fieldTypes = Arrays.stream(FdrProperties.class.getDeclaredFields())
                .filter(field -> !field.isSynthetic())
                // il logger di @Slf4j e' statico: e' parte dell'idioma, non un collaboratore
                .filter(field -> !Modifier.isStatic(field.getModifiers()))
                .map(Field::getType)
                .filter(type -> !allowed.contains(type))
                .toList();

        assertThat(fieldTypes)
                .as("campo non previsto nel modello di configurazione: %s", fieldTypes)
                .isEmpty();
    }

    // ─── Scheduler ───────────────────────────────────────────────────────────────

    /**
     * I tre scheduler nascono spenti, e quelli degli ambienti esistenti devono restare tali.
     *
     * <p>Accendere {@code fdr.enabled} per provare la discovery non deve far partire da solo un
     * DAILY che scrive su database.
     */
    @Test
    void iTreSchedulerNasconoSpenti() {
        runner.run(context -> {
            FdrProperties properties = context.getBean(FdrProperties.class);
            assertThat(properties.getDaily().isEnabled()).isFalse();
            assertThat(properties.getCommand().isEnabled()).isFalse();
            assertThat(properties.getRetry().isPollEnabled()).isFalse();
        });
    }

    /** Il default di produzione: le 05:00, nel fuso italiano, e nessun override. */
    @Test
    void ilDefaultDelDailyEleCinqueDelMattinoOraItaliana() {
        runner.run(context -> {
            FdrProperties.Daily daily = context.getBean(FdrProperties.class).getDaily();
            assertThat(daily.getCron()).isEqualTo("0 0 5 * * ?");
            assertThat(daily.getTimezone()).isEqualTo("Europe/Rome");
            assertThat(daily.getOverrideBusinessDay())
                    .as("un override lasciato in produzione rielaborerebbe per sempre la stessa"
                            + " cartella, senza mai ingerire le giornate correnti")
                    .isNullOrEmpty();
        });
    }

    /**
     * La modalita' DEV e' solo configurazione: stesso codice, altri valori.
     *
     * <p>Un ramo {@code if (dev)} nel Java farebbe percorrere a DEV righe che la produzione non
     * esegue mai, cioe' renderebbe la verifica in DEV una verifica di qualcos'altro.
     */
    @Test
    void laModalitaDevEsoloConfigurazione() {
        runner.withPropertyValues("fdr.enabled=true",
                        "fdr.daily.enabled=true",
                        "fdr.daily.cron=0 */2 * * * ?",
                        "fdr.daily.override-business-day=2026-09-15",
                        "fdr.command.enabled=true",
                        "fdr.command.cron=0/30 * * * * ?",
                        "fdr.retry.poll-enabled=true",
                        "fdr.retry.poll-cron=0/30 * * * * ?",
                        "fdr.retry.interval=1m")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    FdrProperties properties = context.getBean(FdrProperties.class);
                    assertThat(properties.getDaily().getCron()).isEqualTo("0 */2 * * * ?");
                    assertThat(properties.getDaily().getOverrideBusinessDay())
                            .isEqualTo("2026-09-15");
                    assertThat(properties.getCommand().getCron()).isEqualTo("0/30 * * * * ?");
                    assertThat(properties.getRetry().getPollCron()).isEqualTo("0/30 * * * * ?");
                    assertThat(properties.getRetry().getInterval())
                            .isEqualTo(Duration.ofMinutes(1));
                });
    }

    /**
     * Un cron malformato deve fermare l'avvio.
     *
     * <p>Senza il controllo, Quartz fallirebbe la costruzione del trigger in una riga di log allo
     * startup e il pod resterebbe su, apparentemente sano, con uno scheduler in meno.
     */
    @Test
    void unCronMalformatoImpediscelAvvio() {
        runner.withPropertyValues("fdr.enabled=true", "fdr.daily.enabled=true",
                        "fdr.daily.cron=ogni mattina")
                .run(context -> assertThat(context).hasFailed());
    }

    /**
     * Un fuso sconosciuto deve fermare l'avvio, ed e' il controllo meno ovvio dei tre.
     *
     * <p>{@code TimeZone.getTimeZone} non fallisce mai: a un identificativo che non riconosce
     * risponde GMT. Il DAILY si sposterebbe quindi di un'ora o due e nulla lo segnalerebbe.
     */
    @Test
    void unFusoSconosciutoImpediscelAvvio() {
        runner.withPropertyValues("fdr.enabled=true", "fdr.daily.enabled=true",
                        "fdr.daily.timezone=Europe/Roma")
                .run(context -> assertThat(context).hasFailed());
    }

    /** Un override che non e' una data si scoprirebbe solo al primo scatto del cron. */
    @Test
    void unOverrideNonInterpretabileImpediscelAvvio() {
        runner.withPropertyValues("fdr.enabled=true", "fdr.daily.override-business-day=ieri")
                .run(context -> assertThat(context).hasFailed());
    }

    /** I controlli sugli scheduler valgono solo a feature accesa, come tutti gli altri. */
    @Test
    void aFeatureSpentaNessunControlloSugliScheduler() {
        runner.withPropertyValues("fdr.daily.cron=non un cron",
                        "fdr.daily.timezone=Europe/Roma",
                        "fdr.daily.override-business-day=ieri")
                .run(context -> assertThat(context).hasNotFailed());
    }

    // ─── Manutenzione delle partizioni ───────────────────────────────────────────

    /**
     * I default sono quelli di un primo avvio che non puo' fare danni: spento, e anche da acceso in
     * dry-run con l'eliminazione disabilitata. Sono i tre interruttori che separano "decide" da
     * "crea" da "elimina", e un default sbagliato qui vorrebbe dire cancellare dato business senza
     * che nessuno l'abbia chiesto: per questo sono ancorati uno per uno, e il valore atteso e' scritto
     * nel test invece di essere derivato dal modello.
     */
    @Test
    void ilPrimoAvvioDellaManutenzioneNonPuoFareDanni() {
        runner.run(context -> {
            FdrProperties.Partition partition = context.getBean(FdrProperties.class).getPartition();
            assertThat(partition.isEnabled()).as("nasce spento").isFalse();
            assertThat(partition.isDryRun()).as("da acceso, decide e non esegue").isTrue();
            assertThat(partition.isDropEnabled())
                    .as("l'eliminazione cancella dato business senza annulla: e' un gesto a parte")
                    .isFalse();
            assertThat(partition.isCreateEnabled()).isTrue();
        });
    }

    /**
     * Sette mesi di retention, uno di lookahead, ogni notte alle 03:00 ora italiana.
     *
     * <p>Sono DUE durate di calendario in mesi, non in giorni: la regola del requisito e' "sette
     * mesi", e un numero di giorni sarebbe un'approssimazione che deriva. Le 03:00 stanno prima del
     * DAILY delle 05:00, cosi' la giornata da scrivere trova la partizione pronta.
     */
    @Test
    void iDefaultDellaManutenzioneSonoQuelliDelRequisito() {
        runner.run(context -> {
            FdrProperties.Partition partition = context.getBean(FdrProperties.class).getPartition();
            assertThat(partition.getRetentionMonths()).isEqualTo(7);
            assertThat(partition.getLookaheadMonths()).isEqualTo(1);
            assertThat(partition.getCron()).isEqualTo("0 0 3 * * ?");
            assertThat(partition.getTimezone()).isEqualTo("Europe/Rome");
            assertThat(partition.getLockTimeout()).isEqualTo(Duration.ofSeconds(10));
            assertThat(partition.getStaleRunAfter()).isEqualTo(Duration.ofMinutes(30));
        });
    }

    /**
     * Il valore di {@code application.yml} deve coincidere con il default del Java.
     *
     * <p>I due vivono in posti diversi e nessuno obbliga a tenerli allineati: se divergessero, il
     * comportamento in produzione sarebbe quello del YAML e quello descritto dai test e dalla
     * Javadoc sarebbe un altro. Qui il pericolo e' concreto, perche' un default del YAML diverso
     * per {@code dry-run} o {@code drop-enabled} sarebbe il modo piu' silenzioso di accendere
     * l'eliminazione.
     */
    @Test
    void ilYamlEIlJavaDicononoLaStessaCosaSullaManutenzione() throws IOException {
        StandardEnvironment environment = new StandardEnvironment();
        environment.getPropertySources()
                .remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
        environment.getPropertySources()
                .remove(StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME);
        new YamlPropertySourceLoader()
                .load("application.yml", new ClassPathResource("application.yml"))
                .forEach(source -> environment.getPropertySources().addFirst(source));
        FdrProperties fromYaml = new FdrProperties();
        // Il YAML usa segnaposto con default (${FDR_ENABLED:false}): senza il resolver il binder tenterebbe
        // di leggere la stringa letterale come boolean e fallirebbe, invece di prendere il default.
        new Binder(ConfigurationPropertySources.get(environment),
                new PropertySourcesPlaceholdersResolver(environment))
                .bind("fdr", Bindable.ofInstance(fromYaml));
        FdrProperties.Partition yaml = fromYaml.getPartition();
        FdrProperties.Partition java = new FdrProperties.Partition();

        assertThat(yaml.isEnabled()).isEqualTo(java.isEnabled());
        assertThat(yaml.isDryRun()).isEqualTo(java.isDryRun());
        assertThat(yaml.isDropEnabled()).isEqualTo(java.isDropEnabled());
        assertThat(yaml.isCreateEnabled()).isEqualTo(java.isCreateEnabled());
        assertThat(yaml.getRetentionMonths()).isEqualTo(java.getRetentionMonths());
        assertThat(yaml.getLookaheadMonths()).isEqualTo(java.getLookaheadMonths());
        assertThat(yaml.getCron()).isEqualTo(java.getCron());
        assertThat(yaml.getTimezone()).isEqualTo(java.getTimezone());
        assertThat(yaml.getLockTimeout()).isEqualTo(java.getLockTimeout());
        assertThat(yaml.getStaleRunAfter()).isEqualTo(java.getStaleRunAfter());
    }

    /** Le leve si legano tutte da variabile d'ambiente: e' cosi' che si passa da "decide" a "crea". */
    @Test
    void leLeveDellaManutenzioneSiLeganoDaConfigurazione() {
        runner.withPropertyValues("fdr.enabled=true",
                        "fdr.partition.enabled=true",
                        "fdr.partition.dry-run=false",
                        "fdr.partition.drop-enabled=true",
                        "fdr.partition.create-enabled=false",
                        "fdr.partition.retention-months=12",
                        "fdr.partition.lookahead-months=2",
                        "fdr.partition.lock-timeout=30s")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    FdrProperties.Partition partition = context.getBean(FdrProperties.class).getPartition();
                    assertThat(partition.isEnabled()).isTrue();
                    assertThat(partition.isDryRun()).isFalse();
                    assertThat(partition.isDropEnabled()).isTrue();
                    assertThat(partition.isCreateEnabled()).isFalse();
                    assertThat(partition.getRetentionMonths()).isEqualTo(12);
                    assertThat(partition.getLookaheadMonths()).isEqualTo(2);
                    assertThat(partition.getLockTimeout()).isEqualTo(Duration.ofSeconds(30));
                });
    }

    /** Zero mesi di retention cancellerebbe tutto cio' che non e' di oggi: non deve partire. */
    @Test
    void laRetentionDeveEssereAlmenoUnMese() {
        runner.withPropertyValues("fdr.enabled=true", "fdr.partition.enabled=true",
                        "fdr.partition.retention-months=0")
                .run(context -> assertThat(context).hasFailed());
    }

    /** Zero mesi di lookahead lascerebbe il DAILY (che scrive "ieri") a un solo ritardo dal fermarsi. */
    @Test
    void ilLookaheadDeveEssereAlmenoUnMese() {
        runner.withPropertyValues("fdr.enabled=true", "fdr.partition.enabled=true",
                        "fdr.partition.lookahead-months=0")
                .run(context -> assertThat(context).hasFailed());
    }

    /** Un lock senza tetto accoderebbe dietro di se' le scritture FDR: il tetto deve essere positivo. */
    @Test
    void ilTettoDiAttesaSuiLockDeveEssereIlPositivo() {
        runner.withPropertyValues("fdr.enabled=true", "fdr.partition.enabled=true",
                        "fdr.partition.lock-timeout=0s")
                .run(context -> assertThat(context).hasFailed());
    }

    /** Stesso controllo del DAILY: un cron malformato si scoprirebbe in una riga di log allo startup. */
    @Test
    void unCronMalformatoDellaManutenzioneImpediscelAvvio() {
        runner.withPropertyValues("fdr.enabled=true", "fdr.partition.enabled=true",
                        "fdr.partition.cron=ogni notte")
                .run(context -> assertThat(context).hasFailed());
    }

    /**
     * Un fuso sconosciuto qui e' piu' grave che nel DAILY: sposta il cron, ma sposta anche il giorno
     * su cui il job ragiona. {@code TimeZone.getTimeZone} non fallisce mai (risponde GMT), quindi
     * senza il controllo a cavallo della mezzanotte la retention sbaglierebbe di un giorno.
     */
    @Test
    void unFusoSconosciutoDellaManutenzioneImpediscelAvvio() {
        runner.withPropertyValues("fdr.enabled=true", "fdr.partition.enabled=true",
                        "fdr.partition.timezone=Europe/Roma")
                .run(context -> assertThat(context).hasFailed());
    }

    /** Come tutti gli scheduler FDR, i controlli valgono solo con il job acceso. */
    @Test
    void conLaManutenzioneSpentaNessunControlloSuiSuoiParametri() {
        runner.withPropertyValues("fdr.enabled=true",
                        "fdr.partition.cron=non un cron",
                        "fdr.partition.timezone=Europe/Roma",
                        "fdr.partition.retention-months=0")
                .run(context -> assertThat(context).hasNotFailed());
    }
}

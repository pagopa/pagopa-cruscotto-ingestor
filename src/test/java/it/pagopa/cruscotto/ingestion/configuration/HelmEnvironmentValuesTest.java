package it.pagopa.cruscotto.ingestion.configuration;

import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.Yaml;

import java.io.IOException;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Coerenza fra le variabili d'ambiente dei values Helm e cio' che l'applicazione legge davvero.
 *
 * <p>Il difetto da cui protegge e' silenzioso per costruzione. Ogni proprieta' configurabile
 * dell'applicazione ha la forma {@code ${NOME:default}}: se nei values la variabile ha un nome
 * sbagliato — {@code FDR_BLOB_CONTAINERS}, {@code MAINTENANCE_ENABLE} — Kubernetes la inietta, Spring
 * non la cerca, e vince il default. Il pod parte, nessun errore, e l'ambiente si comporta in un modo
 * diverso da quello scritto nei values. I due casi concreti che lo rendono pericoloso:</p>
 * <ul>
 *   <li>il container FDR di produzione, {@code fdr-export}: con un refuso nel nome della variabile
 *       prod leggerebbe dal default {@code fdr}, non troverebbe nessun file e ogni giornata
 *       risulterebbe {@code MISSING};</li>
 *   <li>gli interruttori {@code INGESTION_ENABLED} e {@code MAINTENANCE_ENABLED}, il cui default e'
 *       {@code true}: in dev e uat un refuso riaccenderebbe proprio l'ingestione che ha gia' riempito
 *       il database due volte.</li>
 * </ul>
 *
 * <p>Legge i file dal disco e non dal classpath, come {@code FdrOperationalDecouplingTest}: i values
 * Helm non sono risorse dell'applicazione e Maven esegue i test dalla radice del progetto.</p>
 */
class HelmEnvironmentValuesTest {

    private static final List<String> ENVIRONMENTS = List.of("dev", "uat", "prod");

    private static final Path HELM = Path.of("helm");

    private static final Path RESOURCES = Path.of("src/main/resources");

    /**
     * Variabili che non passano da un segnaposto perche' le consuma la piattaforma, non il codice:
     * la prima la legge Spring Boot per scegliere i profili, la seconda la JVM all'avvio.
     */
    private static final Set<String> PLATFORM_VARIABLES =
            Set.of("SPRING_PROFILES_ACTIVE", "JAVA_TOOL_OPTIONS");

    /**
     * Le uniche divergenze volute fra ambienti, con gli ambienti in cui la variabile compare.
     *
     * <p>Tutto il resto deve essere dichiarato ovunque, anche con lo stesso valore: una variabile
     * dimenticata in un ambiente non da' errore, lascia passare il default. Per
     * {@code INGESTION_ENABLED} il default e' {@code true}, quindi dimenticarla nei values di uat
     * accenderebbe l'ingestione proprio dove e' stata spenta.</p>
     *
     * <p>{@code FDR_BLOB_CONTAINER} sta solo in produzione perche' li' i file vengono pubblicati in
     * {@code fdr-export}, mentre dev e uat usano il default {@code fdr}. Se il container di
     * produzione venisse rinominato in {@code fdr}, la riga nei values va tolta e questa voce con
     * lei.</p>
     */
    private static final Map<String, Set<String>> ENVIRONMENT_SPECIFIC =
            Map.of("FDR_BLOB_CONTAINER", Set.of("prod"));

    private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{([A-Z][A-Z0-9_]*)");

    @Test
    void ogniVariabileDeiValuesVieneLettaDallApplicazione() {
        Set<String> letteDallApplicazione = placeholders();

        for (String environment : ENVIRONMENTS) {
            Set<String> ignorate = new TreeSet<>(variables(environment));
            ignorate.removeAll(letteDallApplicazione);
            ignorate.removeAll(PLATFORM_VARIABLES);

            assertThat(ignorate)
                    .as("values-%s.yaml dichiara variabili che nessun application*.yml legge: "
                            + "un nome sbagliato viene ignorato in silenzio e vince il default",
                            environment)
                    .isEmpty();
        }
    }

    @Test
    void gliAmbientiDichiaranoLeStesseVariabiliSalvoLeDivergenzeVolute() {
        Map<String, Set<String>> perAmbiente = new LinkedHashMap<>();
        Set<String> tutte = new TreeSet<>();
        for (String environment : ENVIRONMENTS) {
            Set<String> variables = variables(environment);
            perAmbiente.put(environment, variables);
            tutte.addAll(variables);
        }

        for (String variable : tutte) {
            Set<String> presenti = new TreeSet<>();
            perAmbiente.forEach((environment, variables) -> {
                if (variables.contains(variable)) {
                    presenti.add(environment);
                }
            });
            Set<String> attesi = ENVIRONMENT_SPECIFIC.getOrDefault(variable, Set.copyOf(ENVIRONMENTS));

            assertThat(presenti)
                    .as("%s compare in %s: una variabile assente da un ambiente lascia passare il "
                            + "default; se la divergenza e' voluta va dichiarata in "
                            + "ENVIRONMENT_SPECIFIC", variable, presenti)
                    .containsExactlyInAnyOrderElementsOf(attesi);
        }
    }

    /**
     * Il controllo precedente e' tanto utile quanto la lista delle eccezioni e' corta. Questa
     * asserzione impedisce che diventi un cassetto: ogni eccezione deve riferirsi a una variabile
     * che esiste davvero in almeno un ambiente.
     */
    @Test
    void ogniDivergenzaDichiarataEsisteDavvero() {
        Set<String> tutte = new HashSet<>();
        ENVIRONMENTS.forEach(environment -> tutte.addAll(variables(environment)));

        assertThat(tutte)
                .as("ENVIRONMENT_SPECIFIC dichiara variabili che nessun values contiene piu'")
                .containsAll(ENVIRONMENT_SPECIFIC.keySet());
    }

    /** Le variabili di un ambiente: sia la parte in chiaro sia quella risolta dal Key Vault. */
    private static Set<String> variables(String environment) {
        Map<String, Object> chart = chart(environment);
        Set<String> variables = new TreeSet<>();
        variables.addAll(keysOf(chart.get("envConfig")));
        variables.addAll(keysOf(chart.get("envSecret")));
        assertThat(variables)
                .as("values-%s.yaml senza variabili: il percorso dei values e' cambiato?", environment)
                .isNotEmpty();
        return variables;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> chart(String environment) {
        Path file = HELM.resolve("values-" + environment + ".yaml");
        try (Reader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            Map<String, Object> root = new Yaml().load(reader);
            return (Map<String, Object>) root.get("microservice-chart");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @SuppressWarnings("unchecked")
    private static Set<String> keysOf(Object section) {
        return section == null ? Set.of() : ((Map<String, Object>) section).keySet();
    }

    /** I nomi di variabile che compaiono in un segnaposto in uno qualunque degli application*.yml. */
    private static Set<String> placeholders() {
        Set<String> names = new HashSet<>();
        try (Stream<Path> files = Files.list(RESOURCES)) {
            for (Path file : files.filter(HelmEnvironmentValuesTest::isApplicationYaml).toList()) {
                Matcher matcher = PLACEHOLDER.matcher(Files.readString(file, StandardCharsets.UTF_8));
                while (matcher.find()) {
                    names.add(matcher.group(1));
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        assertThat(names).as("nessun segnaposto trovato negli application*.yml").isNotEmpty();
        return names;
    }

    private static boolean isApplicationYaml(Path file) {
        String name = file.getFileName().toString();
        return name.startsWith("application") && name.endsWith(".yml");
    }
}

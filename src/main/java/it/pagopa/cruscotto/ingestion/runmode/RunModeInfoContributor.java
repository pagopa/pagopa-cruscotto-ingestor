package it.pagopa.cruscotto.ingestion.runmode;

import it.pagopa.cruscotto.ingestion.configuration.AppModeProperties;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.springframework.boot.actuate.info.Info;
import org.springframework.boot.actuate.info.InfoContributor;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Adds the active run mode and the scheduler running-state to {@code /management/info}, so the mode is
 * visible at a glance alongside the build/git info. No sensitive data is exposed.
 */
@Component
public class RunModeInfoContributor implements InfoContributor {

    private final AppModeProperties appModeProperties;
    private final it.pagopa.cruscotto.ingestion.fdr.config.FdrProperties fdrProperties;
    private final it.pagopa.cruscotto.ingestion.massivesearch.config.MassiveSearchProperties massiveSearchProperties;
    private final Scheduler scheduler;

    public RunModeInfoContributor(AppModeProperties appModeProperties,
                                  it.pagopa.cruscotto.ingestion.fdr.config.FdrProperties fdrProperties,
                                  it.pagopa.cruscotto.ingestion.massivesearch.config.MassiveSearchProperties massiveSearchProperties,
                                  Scheduler scheduler) {
        this.appModeProperties = appModeProperties;
        this.fdrProperties = fdrProperties;
        this.massiveSearchProperties = massiveSearchProperties;
        this.scheduler = scheduler;
    }

    @Override
    public void contribute(Info.Builder builder) {
        Map<String, Object> runMode = new LinkedHashMap<>();
        boolean schedulerEnabled = appModeProperties.isSchedulerEnabled();
        runMode.put("schedulerEnabled", schedulerEnabled);
        runMode.put("ingestionActive", appModeProperties.ingestionActive());
        runMode.put("maintenanceActive", appModeProperties.maintenanceActive());
        runMode.put("fdrActive", schedulerEnabled && fdrProperties.isEnabled());
        runMode.put("massiveSearchActive", schedulerEnabled && massiveSearchProperties.getScheduler().isEnabled());
        runMode.put("schedulerRunning", schedulerRunning());
        builder.withDetail("runMode", runMode);
    }

    private boolean schedulerRunning() {
        try {
            return scheduler.isStarted() && !scheduler.isInStandbyMode() && !scheduler.isShutdown();
        } catch (SchedulerException e) {
            return false;
        }
    }
}
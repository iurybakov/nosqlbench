package io.nosqlbench.nb.api.engine.metrics.reporters;

import io.nosqlbench.nb.api.components.core.NBComponent;
import io.nosqlbench.nb.api.engine.metrics.view.MetricsView;
import io.nosqlbench.nb.api.labels.NBLabels;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.isNull;

public class HttpMetricsServerReporter extends MetricsSnapshotReporterBase {

    private static volatile HttpMetricsServerReporter INSTANCE;

    private final AtomicReference<byte[]> snapshotRef = new AtomicReference<>();
    private final HttpMetricsServer httpMetricsServer;

    public static HttpMetricsServerReporter getInstance(
        NBComponent parent,
        NBLabels extraLabels,
        long intervalMillis,
        String bindAddress,
        String urlPath,
        int port,
        int backlog,
        int maxConcurrentRequests
    ) {
        if (INSTANCE == null) {
            synchronized (HttpMetricsServerReporter.class) {
                if (INSTANCE == null) {
                    INSTANCE = new HttpMetricsServerReporter(
                        parent,
                        extraLabels,
                        intervalMillis,
                        bindAddress,
                        urlPath,
                        port,
                        backlog,
                        maxConcurrentRequests
                    );
                }
            }
        }
        return INSTANCE;
    }

    private HttpMetricsServerReporter(
        NBComponent parent,
        NBLabels extraLabels,
        long intervalMillis,
        String bindAddress,
        String urlPath,
        int port,
        int backlog,
        int maxConcurrentRequests
    ) {
        super(parent, extraLabels, intervalMillis);
        this.httpMetricsServer = new HttpMetricsServer(
            bindAddress,
            urlPath,
            port,
            backlog,
            maxConcurrentRequests,
            snapshotRef::get
        );
        this.httpMetricsServer.start();
    }

    @Override
    public void onMetricsSnapshot(MetricsView view) {
        if (isNull(view)) {
            snapshotRef.set(null);
        } else {
            StringBuilder sb = new StringBuilder(1024 * 1024);
            PromExpositionFormat.format(sb, view);
            snapshotRef.set(sb.toString().getBytes(StandardCharsets.UTF_8));
        }
    }

    @Override
    protected void teardown() {
        super.teardown();
        httpMetricsServer.stop(Duration.of(2, ChronoUnit.SECONDS));
        snapshotRef.set(null);
        INSTANCE = null;
    }
}

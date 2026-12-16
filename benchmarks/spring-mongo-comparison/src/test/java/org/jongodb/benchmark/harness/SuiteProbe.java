package org.jongodb.benchmark.harness;

import static org.junit.platform.engine.discovery.DiscoverySelectors.selectPackage;

import java.io.PrintWriter;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.platform.launcher.Launcher;
import org.junit.platform.launcher.LauncherDiscoveryRequest;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;
import org.junit.platform.launcher.listeners.TestExecutionSummary;

/**
 * Runs the whole {@code suite} package through the JUnit Platform in this JVM, the same way a build
 * tool's test worker would, and reports timing and memory.
 */
public final class SuiteProbe {
    private SuiteProbe() {}

    public static void main(final String[] args) throws Exception {
        final LauncherDiscoveryRequest request = LauncherDiscoveryRequestBuilder.request()
                .selectors(selectPackage("org.jongodb.benchmark.suite"))
                .build();
        final Launcher launcher = LauncherFactory.create();
        final SummaryGeneratingListener listener = new SummaryGeneratingListener();

        final long startNanos = System.nanoTime();
        launcher.execute(request, listener);
        final long endNanos = System.nanoTime();
        final long jvmToSuiteEndMillis = Probe.millisSinceJvmStart();

        final TestExecutionSummary summary = listener.getSummary();
        if (summary.getTotalFailureCount() > 0) {
            summary.printFailuresTo(new PrintWriter(System.err, true), 10);
            Throwable root = summary.getFailures().get(0).getException();
            while (root.getCause() != null && root.getCause() != root) {
                root = root.getCause();
            }
            System.err.println("root cause of first failure: " + root);
        }

        final Map<String, Object> result = new LinkedHashMap<>();
        result.put("backend", MongoBackend.current().name());
        result.put("containers", summary.getContainersSucceededCount());
        result.put("testsFound", summary.getTestsFoundCount());
        result.put("testsSucceeded", summary.getTestsSucceededCount());
        result.put("testsFailed", summary.getTestsFailedCount());
        result.put("testsSkipped", summary.getTestsSkippedCount());
        result.put("containersFailed", summary.getContainersFailedCount());
        result.put("suiteExecutionMillis", (endNanos - startNanos) / 1_000_000.0);
        result.put("jvmStartToSuiteEndMillis", jvmToSuiteEndMillis);
        result.put("heapPeakBytes", Probe.heapPeakBytes());
        if (Probe.sampleResources()) {
            // Sampling costs time, so resource runs are kept separate from timing runs.
            result.put("heapUsedAfterGcBytes", Probe.heapUsedAfterGcBytes());
            result.put("loadedClasses", Probe.loadedClassCount());
            result.putAll(MongoBackend.current().externalResources());
        }
        Probe.emit(result);

        final boolean ok = summary.getTotalFailureCount() == 0 && summary.getTestsSucceededCount() > 0;
        System.exit(ok ? 0 : 1);
    }
}

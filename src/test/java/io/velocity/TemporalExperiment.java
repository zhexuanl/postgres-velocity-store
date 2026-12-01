package io.velocity;

import com.sun.management.ThreadMXBean;
import io.velocity.TemporalIndex.Fold;
import io.velocity.TemporalIndex.Layout;
import io.velocity.Velocity.Entity;
import io.velocity.Velocity.Event;
import io.velocity.Velocity.Feature;
import io.velocity.Velocity.Filter;
import io.velocity.Velocity.Op;
import io.velocity.Velocity.Window;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/** Measures exact temporal execution on reproducible sparse and gateway fixtures. */
public final class TemporalExperiment {
    private static final long DAY = 86_400_000_000L;
    private static final long CENTER = 512 * DAY;
    private static final Entity KEY = new Entity("experiment", "account", "1");
    private static final int SAMPLES = 30;

    private TemporalExperiment() {}

    /** Runs the layout and planner comparison and writes one CSV row for each combination. */
    public static void main(String[] args) {
        Locale.setDefault(Locale.ROOT);
        if (!(ManagementFactory.getThreadMXBean() instanceof ThreadMXBean allocation)
                || !allocation.isThreadAllocatedMemorySupported()) {
            throw new IllegalStateException("thread allocation measurement unavailable");
        }
        allocation.setThreadAllocatedMemoryEnabled(true);
        System.out.println("shape,layout,fold,rows,outputs,tiles,atoms,encoded_bytes,build_allocated_bytes,"
                + "seeks,candidates,summaries,boundary_atoms,represented_boundary_events,merges,"
                + "median_query_allocated_bytes,median_query_us");
        long thread = Thread.currentThread().threadId();
        run(allocation, thread, "sparse_common", 730, DAY, stressWindows(DAY, true));
        run(allocation, thread, "gateway_reference_width", 12_000, 5_000_000L, referenceWidthWindows());
        run(allocation, thread, "gateway_common", 12_000, 5_000_000L, stressWindows(420_000_000L, true));
        run(allocation, thread, "gateway_arbitrary", 12_000, 5_000_000L, stressWindows(420_000_000L, false));
    }

    private static void run(ThreadMXBean allocation, long thread, String shape, int rows,
                            long stride, List<Window> windows) {
        List<Event> events = new ArrayList<>(rows);
        for (int i = 0; i < rows; i++) {
            long time = CENTER + (i - rows / 2L) * stride + 1;
            events.add(new Event(KEY, Integer.toString(i), time, "USD", i % 11 == 0 ? null : i - 7000L, i % 7 == 0));
        }
        List<Feature> features = new ArrayList<>();
        for (Window window : windows) {
            features.add(new Feature(KEY, "USD", Filter.ALL, window, Op.SUM));
            features.add(new Feature(KEY, "USD", Filter.ALL, window, Op.MIN));
        }
        var expected = Velocity.evaluate(events, features);
        for (Layout layout : Layout.values()) {
            TemporalIndex.build(events, DAY, layout, 32);
            long before = allocation.getThreadAllocatedBytes(thread);
            TemporalIndex index = TemporalIndex.build(events, DAY, layout, 32);
            long buildBytes = allocation.getThreadAllocatedBytes(thread) - before;
            var size = index.representation();

            for (Fold fold : Fold.values()) {
                var baseline = index.evaluate(features, fold);
                if (!expected.equals(baseline.values())) {
                    throw new AssertionError(shape + " " + layout + " " + fold);
                }
                for (int i = 0; i < 100; i++) {
                    index.evaluate(features, fold);
                }
                long[] allocated = new long[SAMPLES];
                long[] elapsed = new long[SAMPLES];
                for (int i = 0; i < SAMPLES; i++) {
                    long beforeQuery = allocation.getThreadAllocatedBytes(thread);
                    long start = System.nanoTime();
                    var result = index.evaluate(features, fold);
                    elapsed[i] = System.nanoTime() - start;
                    allocated[i] = allocation.getThreadAllocatedBytes(thread) - beforeQuery;
                    if (!expected.equals(result.values())) {
                        throw new AssertionError("outputs changed during measurement");
                    }
                }
                Arrays.sort(elapsed);
                Arrays.sort(allocated);
                var metrics = baseline.metrics();
                System.out.printf("%s,%s,%s,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%.1f%n",
                        shape, layout, fold, rows, features.size(), size.tiles(), size.atoms(), size.encodedBytes(),
                        buildBytes, metrics.directorySeeks(), metrics.candidateLookups(), metrics.selectedSummaries(),
                        metrics.boundaryAtomsDecoded(), metrics.boundaryEventsDecoded(), metrics.aggregateMerges(),
                        allocated[SAMPLES / 2], elapsed[SAMPLES / 2] / 1000.0);
            }
        }
    }

    private static List<Window> stressWindows(long stride, boolean common) {
        List<Window> windows = new ArrayList<>();
        for (int i = 1; i <= 128; i++) {
            long start = CENTER - i * stride + i;
            long end = common ? CENTER + 1 : CENTER + i * stride / 4;
            windows.add(new Window(start, end));
        }
        return windows;
    }

    private static List<Window> referenceWidthWindows() {
        long end = CENTER + 1;
        return List.of(5, 15, 30, 60, 120, 360, 1440, 7 * 1440, 14 * 1440, 30 * 1440, 365 * 1440).stream()
                .map(minutes -> new Window(end - minutes * 60_000_000L, end)).toList();
    }
}

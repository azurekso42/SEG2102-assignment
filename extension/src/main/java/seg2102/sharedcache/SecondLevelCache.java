package seg2102.sharedcache;

import gr.imsi.athenarc.visual.middleware.cache.TimeSeriesSpan;

import java.util.List;
import java.util.Set;

/**
 * Shared second-level (L2) store for MinMaxCache spans.
 *
 * Consistency model: every invalidation gets a global, monotonically increasing epoch.
 * A span fetched from the database while the client had seen invalidations up to epoch e may be stale if any
 * invalidation with epoch > e overlaps it: L2 refuses it atomically, and L1 drops it at the client's next sync.
 */
public interface SecondLevelCache {

    final class Invalidation {
        public final int measure;
        public final long from, to, epoch;

        public Invalidation(int measure, long from, long to, long epoch) {
            this.measure = measure; this.from = from; this.to = to; this.epoch = epoch;
        }
    }

    final class SyncResult {
        public final long epoch;
        public final List<Invalidation> newInvalidations;

        public SyncResult(long epoch, List<Invalidation> newInvalidations) {
            this.epoch = epoch; this.newInvalidations = newInvalidations;
        }
    }

    /** Invalidations not yet seen by this client, and the epoch it has now seen. */
    SyncResult sync();

    /** Spans of a measure overlapping [from, to) whose member id is not in alreadyLoaded. */
    List<TimeSeriesSpan> fetchOverlapping(int measure, long from, long to, Set<String> alreadyLoaded);

    /** Write-through of freshly fetched spans; spans made stale by a later invalidation are refused. */
    void put(List<TimeSeriesSpan> spans, long fetchEpoch);

    /** Drop every cached span of a measure overlapping [from, to); returns the new epoch. */
    long invalidate(int measure, long from, long to);

    /** Identity of a span inside one measure: aggregate interval (-1 for raw), from, to. */
    static String memberOf(TimeSeriesSpan s) {
        return s.getAggregateInterval() + ":" + s.getFrom() + ":" + s.getTo();
    }
}

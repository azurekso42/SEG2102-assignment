package seg2102.bench;

import com.influxdb.client.InfluxDBClient;
import com.influxdb.client.InfluxDBClientFactory;
import com.influxdb.client.WriteApiBlocking;
import com.influxdb.client.domain.WritePrecision;
import com.influxdb.client.write.Point;
import gr.imsi.athenarc.visual.middleware.cache.MinMaxCache;
import gr.imsi.athenarc.visual.middleware.cache.MinMaxCacheBuilder;
import gr.imsi.athenarc.visual.middleware.cache.query.Query;
import gr.imsi.athenarc.visual.middleware.cache.query.QueryMethod;
import gr.imsi.athenarc.visual.middleware.cache.query.QueryResults;
import gr.imsi.athenarc.visual.middleware.datasource.connector.InfluxDBConnection;
import gr.imsi.athenarc.visual.middleware.datasource.connector.InfluxDBConnector;
import gr.imsi.athenarc.visual.middleware.datasource.dataset.AbstractDataset;
import gr.imsi.athenarc.visual.middleware.domain.DataPoint;
import gr.imsi.athenarc.visual.middleware.domain.ViewPort;
import gr.imsi.athenarc.visual.middleware.experiments.util.QuerySequenceGenerator;
import redis.clients.jedis.Jedis;
import seg2102.sharedcache.RedisSpanStore;

import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;

/**
 * Multi-user benchmark for MinMaxCache with and without the shared Redis L2 tier.
 *
 * Each simulated user is an independent dashboard client: its own InfluxDB connection, its own
 * MinMaxCache (L1) and, in shared mode, its own Redis connection to the common L2.
 * All users start from the same initial view (most recent q fraction of the data) and then follow
 * different pan/zoom sequences (QuerySequenceGenerator seeded per user).
 *
 * Arguments (key=value): see DEFAULTS below.
 */
public class SharedCacheBench {

    private static final Map<String, String> DEFAULTS = new LinkedHashMap<>();
    static {
        DEFAULTS.put("table", "synthetic1m");
        DEFAULTS.put("schema", "more");
        DEFAULTS.put("mode", "shared");          // original | shared
        DEFAULTS.put("gapFix", "true");           // judge raw fetches by the view, not by the largest gap; false = upstream
        DEFAULTS.put("users", "1");
        DEFAULTS.put("queries", "50");
        DEFAULTS.put("seed", "1");               // user u uses seed + u
        DEFAULTS.put("measure", "2");
        DEFAULTS.put("a", "0.95");
        DEFAULTS.put("q", "0.1");
        DEFAULTS.put("p", "1");
        DEFAULTS.put("agg", "4");
        DEFAULTS.put("reduction", "4");
        DEFAULTS.put("width", "1000");
        DEFAULTS.put("height", "600");
        DEFAULTS.put("minShift", "0.1");
        DEFAULTS.put("maxShift", "0.5");
        DEFAULTS.put("zoom", "2");
        DEFAULTS.put("flushL2", "true");          // start from an empty L2
        DEFAULTS.put("prewarmUsers", "0");        // users run (untimed) before the measured users: a previous session
        DEFAULTS.put("updates", "0");             // number of spike updates written during the run
        DEFAULTS.put("updateEveryMs", "200");
        DEFAULTS.put("invalidation", "interval"); // none | interval | flush
        DEFAULTS.put("readOnlyUsers", "0");       // first k users connect with the read-only ACL user
        DEFAULTS.put("staggerMs", "0");           // user u starts u*staggerMs after the clock starts (session arrivals)
        DEFAULTS.put("privateL2", "false");       // ablation: each user gets its own L2 namespace (persistence without sharing)
        DEFAULTS.put("out", "results/bench");
        DEFAULTS.put("label", "run");
        DEFAULTS.put("env", "local.env");
    }

    static final double SPIKE = 1.0e6;

    final Map<String, String> cfg;
    final Map<String, String> env;

    SharedCacheBench(Map<String, String> cfg, Map<String, String> env) { this.cfg = cfg; this.env = env; }

    String s(String k) { return cfg.get(k); }
    int i(String k) { return Integer.parseInt(cfg.get(k)); }
    float f(String k) { return Float.parseFloat(cfg.get(k)); }
    boolean shared() { return s("mode").equals("shared"); }

    /** One finished update: spike window and the time it became visible in the database (and invalidated). */
    static final class Update { final long from, to, ts, doneNanos; Update(long f, long t, long ts, long d) { from = f; to = t; this.ts = ts; doneNanos = d; } }

    final List<Update> updates = new CopyOnWriteArrayList<>();

    // ------------------------------------------------------------------ setup helpers

    InfluxDBConnector connector() {
        return new InfluxDBConnector(new InfluxDBConnection(env.get("INFLUX_URL"), env.get("INFLUX_ORG"), env.get("INFLUX_TOKEN"), s("schema")));
    }

    RedisSpanStore store(boolean readOnly) { return store(readOnly, -1); }

    RedisSpanStore store(boolean readOnly, int userId) {
        String user = readOnly ? env.get("REDIS_RO_USER") : env.get("REDIS_RW_USER");
        String pass = readOnly ? env.get("REDIS_RO_PASSWORD") : env.get("REDIS_RW_PASSWORD");
        String ns = s("schema") + "." + s("table") + (Boolean.parseBoolean(s("privateL2")) && userId >= 0 ? ".u" + userId : "");
        return new RedisSpanStore("127.0.0.1", 6379, user, pass, ns, readOnly);
    }

    Jedis admin() {
        Jedis j = new Jedis("127.0.0.1", 6379);
        if (env.containsKey("REDIS_ADMIN_PASSWORD")) j.auth("default", env.get("REDIS_ADMIN_PASSWORD"));
        return j;
    }

    List<Query> sequence(AbstractDataset ds, int seed) {
        List<Integer> measures = Collections.singletonList(i("measure"));
        long to = ds.getTimeRange().getTo();
        long from = to - (long) (f("q") * (to - ds.getTimeRange().getFrom()));
        Query q0 = new Query(from, to, f("a"), null, QueryMethod.MIN_MAX, measures, new ViewPort(i("width"), i("height")), null);
        QuerySequenceGenerator g = new QuerySequenceGenerator(f("minShift"), f("maxShift"), f("zoom"), ds);
        g.setSeed(seed);
        return g.generateQuerySequence(q0, i("queries"), 0);
    }

    // ------------------------------------------------------------------ one simulated user

    final class User implements Callable<List<String>> {
        final int id; final boolean timed; final boolean readOnly; final CountDownLatch start;
        RedisSpanStore store;

        User(int id, boolean timed, boolean readOnly, CountDownLatch start) { this.id = id; this.timed = timed; this.readOnly = readOnly; this.start = start; }

        @Override
        public List<String> call() throws Exception {
            InfluxDBConnector conn = connector();
            AbstractDataset ds = conn.initializeDataset(s("schema"), s("table"));
            store = shared() ? store(readOnly, id) : null;
            MinMaxCache cache = new MinMaxCacheBuilder().setDatasourceConnector(conn).setSchema(s("schema")).setId(s("table"))
                    .setPrefetchingFactor(Double.parseDouble(s("p"))).setAggFactor(i("agg")).setDataReductionRatio(i("reduction"))
                    .setSecondLevelCache(store).build();
            List<Query> seq = sequence(ds, i("seed") + id);
            List<String> rows = new ArrayList<>();
            start.await();
            if (timed) Thread.sleep((long) id * i("staggerMs"));
            for (int k = 0; k < seq.size(); k++) {
                Query qy = seq.get(k);
                long loaded0 = store == null ? 0 : store.stats.spansLoaded;
                long redis0 = store == null ? 0 : store.stats.nanosInRedis;
                long prefetched0 = cache.getPrefetchedPoints();
                long t0 = System.nanoTime();
                QueryResults r = cache.executeQuery(qy);
                long t1 = System.nanoTime();
                int[] stale = staleness(qy, r, t0);
                if (timed) {
                    rows.add(String.join(",", s("label"), s("mode"), s("table"), s("users"), String.valueOf(id), String.valueOf(k),
                            String.valueOf(qy.getOpType()), String.valueOf(qy.getFrom()), String.valueOf(qy.getTo()),
                            String.format(Locale.ROOT, "%.3f", (t1 - t0) / 1e6), String.valueOf(r.getIoCount()),
                            String.valueOf(store == null ? 0 : store.stats.spansLoaded - loaded0),
                            String.format(Locale.ROOT, "%.3f", store == null ? 0 : (store.stats.nanosInRedis - redis0) / 1e6),
                            String.valueOf(cache.calculateDeepMemorySize()), String.valueOf(stale[0]), String.valueOf(stale[1]),
                            String.format(Locale.ROOT, "%.5f", maxError(r)), resultHash(r),
                            String.valueOf(cache.getPrefetchedPoints() - prefetched0), String.format(Locale.ROOT, "%.3f", r.getQueryTime() * 1e3)));
                }
            }
            return rows;
        }

        /** {checked, stale}: did the result miss a spike written (and invalidated) before this query started? */
        int[] staleness(Query qy, QueryResults r, long queryStart) {
            boolean relevant = false;
            for (Update u : updates) if (u.doneNanos < queryStart && u.ts >= qy.getFrom() && u.ts < qy.getTo()) { relevant = true; break; }
            if (!relevant) return new int[]{0, 0};
            List<DataPoint> pts = r.getData() == null ? null : r.getData().get(i("measure"));
            double max = Double.NEGATIVE_INFINITY;
            if (pts != null) for (DataPoint p : pts) max = Math.max(max, p.getValue());
            boolean isStale = max < SPIKE / 2;
            if (isStale && System.getenv("BENCH_DEBUG") != null) {
                StringBuilder sb = new StringBuilder();
                for (Update u : updates) if (u.doneNanos < queryStart && u.ts >= qy.getFrom() && u.ts < qy.getTo())
                    sb.append(String.format(Locale.ROOT, " upd[%d..%d] doneBefore=%.1fms", u.from, u.to, (queryStart - u.doneNanos) / 1e6));
                System.err.printf(Locale.ROOT, "STALE user=%d q=[%d..%d] max=%.1f err=%.4f pts=%d%s%n", id, qy.getFrom(), qy.getTo(), max, maxError(r), pts == null ? 0 : pts.size(), sb);
            }
            return new int[]{1, isStale ? 1 : 0};
        }
    }

    /** Visualization error reported by MinMaxCache's own bound computation (0 when fully exact). */
    static double maxError(QueryResults r) {
        double e = 0;
        if (r.getError() != null) for (var er : r.getError().values()) if (er != null) e = Math.max(e, er.getError());
        return e;
    }

    /** Order-sensitive hash of the returned points, to compare answers across modes. */
    static String resultHash(QueryResults r) {
        long h = 1125899906842597L;
        if (r.getData() != null) for (var en : new TreeMap<>(r.getData()).entrySet()) {
            h = 31 * h + en.getKey();
            if (en.getValue() != null) for (DataPoint p : en.getValue()) h = 31 * (31 * h + p.getTimestamp()) + Double.doubleToLongBits(p.getValue());
        }
        return Long.toHexString(h);
    }

    // ------------------------------------------------------------------ update writer

    Runnable writer(AbstractDataset ds, CountDownLatch start, Future<?>[] usersDone) {
        return () -> {
            String field = ds.getHeader()[i("measure")];
            long lo = ds.getTimeRange().getFrom(), hi = ds.getTimeRange().getTo();
            // updates land in the region users look at (the most recent q fraction), like late-arriving sensor readings
            long regionFrom = hi - (long) (f("q") * (hi - lo));
            long width = Math.max(1, (hi - lo) / 1000);
            Random rnd = new Random(i("seed") * 7919L);
            try (InfluxDBClient client = InfluxDBClientFactory.create(env.get("INFLUX_URL"), env.get("INFLUX_TOKEN").toCharArray(), env.get("INFLUX_ORG"), s("schema"));
                 RedisSpanStore st = shared() ? store(false) : null) {
                WriteApiBlocking w = client.getWriteApiBlocking();
                start.await();
                for (int n = 0; n < i("updates"); n++) {
                    Thread.sleep(i("updateEveryMs"));
                    if (Arrays.stream(usersDone).allMatch(Future::isDone)) break;
                    long wFrom = regionFrom + (long) (rnd.nextDouble() * (hi - regionFrom - width));
                    long ts = wFrom + width / 2;
                    w.writePoint(Point.measurement(s("table")).addField(field, SPIKE + n).time(Instant.ofEpochMilli(ts), WritePrecision.MS));
                    if (st != null) {
                        switch (s("invalidation")) {
                            case "interval": st.invalidate(i("measure"), wFrom, wFrom + width); break;
                            case "flush": st.invalidate(i("measure"), 0, Long.MAX_VALUE / 4); break;
                            default: break;
                        }
                    }
                    updates.add(new Update(wFrom, wFrom + width, ts, System.nanoTime()));
                }
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        };
    }

    // ------------------------------------------------------------------ run

    void run() throws Exception {
        if (shared() && Boolean.parseBoolean(s("flushL2"))) {
            try (Jedis a = admin()) {
                String ns = "mmc:" + s("schema") + "." + s("table");
                Set<String> keys = new HashSet<>(a.keys(ns + ":*"));
                keys.addAll(a.keys(ns + ".u*:*")); // private namespaces of the ablation
                if (!keys.isEmpty()) a.del(keys.toArray(new String[0]));
            }
        }
        long redisMem0 = shared() ? usedMemory() : 0;

        // previous session(s): populate L2, then disappear (their L1 is lost, as on a restart)
        if (i("prewarmUsers") > 0) {
            ExecutorService pre = Executors.newFixedThreadPool(i("prewarmUsers"));
            CountDownLatch go = new CountDownLatch(1);
            List<Future<List<String>>> fs = new ArrayList<>();
            for (int u = 0; u < i("prewarmUsers"); u++) fs.add(pre.submit(new User(1000 + u, false, false, go)));
            go.countDown();
            for (Future<List<String>> fu : fs) fu.get();
            pre.shutdown();
        }

        int n = i("users");
        ExecutorService pool = Executors.newFixedThreadPool(n + 1);
        CountDownLatch go = new CountDownLatch(1);
        List<User> users = new ArrayList<>();
        List<Future<List<String>>> futures = new ArrayList<>();
        for (int u = 0; u < n; u++) {
            User usr = new User(u, true, u < i("readOnlyUsers"), go);
            users.add(usr);
            futures.add(pool.submit(usr));
        }
        Future<?> writerF = null;
        if (i("updates") > 0) {
            AbstractDataset ds = connector().initializeDataset(s("schema"), s("table"));
            writerF = pool.submit(writer(ds, go, futures.toArray(new Future<?>[0])));
        }
        Thread.sleep(500); // let every client finish connecting before the clock starts
        long wall0 = System.nanoTime();
        go.countDown();
        List<String> rows = new ArrayList<>();
        for (Future<List<String>> fu : futures) rows.addAll(fu.get());
        long wallMs = (System.nanoTime() - wall0) / 1_000_000;
        if (writerF != null) writerF.get();
        pool.shutdown();

        Path out = Paths.get(s("out"));
        Files.createDirectories(out);
        Path perQuery = out.resolve("queries.csv");
        boolean newFile = !Files.exists(perQuery);
        try (PrintWriter pw = new PrintWriter(new FileWriter(perQuery.toFile(), true))) {
            if (newFile) pw.println("label,mode,table,users,user,query,op,from,to,latency_ms,io_points,l2_spans,redis_ms,l1_bytes,stale_checked,stale,error,result_hash,prefetch_points,response_ms");
            rows.forEach(pw::println);
        }
        long written = 0, refused = 0, corrupt = 0, loaded = 0, bytesW = 0, bytesR = 0, invalidated = 0;
        for (User u : users) if (u.store != null) {
            written += u.store.stats.spansWritten; refused += u.store.stats.spansRefused; corrupt += u.store.stats.corruptDetected;
            loaded += u.store.stats.spansLoaded; bytesW += u.store.stats.bytesWritten; bytesR += u.store.stats.bytesRead;
            u.store.close();
        }
        long redisMem = shared() ? usedMemory() - redisMem0 : 0;
        Path summary = out.resolve("summary.csv");
        newFile = !Files.exists(summary);
        try (PrintWriter pw = new PrintWriter(new FileWriter(summary.toFile(), true))) {
            if (newFile) pw.println("label,mode,table,users,queries_per_user,prewarm,updates,invalidation,read_only_users,wall_ms,spans_written,spans_refused,spans_loaded,bytes_written,bytes_read,corrupt,redis_mem_delta_bytes");
            pw.println(String.join(",", s("label"), s("mode"), s("table"), s("users"), s("queries"), s("prewarmUsers"), String.valueOf(updates.size()),
                    s("invalidation"), s("readOnlyUsers"), String.valueOf(wallMs), String.valueOf(written), String.valueOf(refused), String.valueOf(loaded),
                    String.valueOf(bytesW), String.valueOf(bytesR), String.valueOf(corrupt), String.valueOf(redisMem)));
        }
        System.out.printf("%s mode=%s users=%d wall=%dms L2 written=%d loaded=%d refused=%d updates=%d%n",
                s("label"), s("mode"), n, wallMs, written, loaded, refused, updates.size());
    }

    long usedMemory() {
        try (Jedis a = admin()) {
            for (String line : a.info("memory").split("\r?\n")) if (line.startsWith("used_memory:")) return Long.parseLong(line.substring(12).trim());
        }
        return 0;
    }

    static Map<String, String> readEnv(String path) throws IOException {
        Map<String, String> m = new HashMap<>();
        for (String line : Files.readAllLines(Paths.get(path))) {
            int eq = line.indexOf('=');
            if (eq > 0) m.put(line.substring(0, eq).trim(), line.substring(eq + 1).trim());
        }
        return m;
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> cfg = new LinkedHashMap<>(DEFAULTS);
        for (String a : args) {
            int eq = a.indexOf('=');
            if (eq < 0 || !DEFAULTS.containsKey(a.substring(0, eq))) throw new IllegalArgumentException("unknown argument " + a + "; known: " + DEFAULTS.keySet());
            cfg.put(a.substring(0, eq), a.substring(eq + 1));
        }
        if (!Set.of("original", "shared").contains(cfg.get("mode"))) throw new IllegalArgumentException("mode must be original or shared");
        if (!Set.of("none", "interval", "flush").contains(cfg.get("invalidation"))) throw new IllegalArgumentException("bad invalidation");
        System.setProperty("mmc.gapRawFix", cfg.get("gapFix")); // read once when DataProcessor loads
        int code = 0;
        try {
            new SharedCacheBench(cfg, readEnv(cfg.get("env"))).run();
        } catch (Throwable t) {
            t.printStackTrace();
            code = 1;
        }
        System.exit(code); // worker pools are non-daemon: exit explicitly so a failure cannot hang the run
    }
}

package seg2102.bench;

import gr.imsi.athenarc.visual.middleware.cache.AggregateTimeSeriesSpan;
import gr.imsi.athenarc.visual.middleware.cache.RawTimeSeriesSpan;
import gr.imsi.athenarc.visual.middleware.cache.TimeSeriesSpan;
import gr.imsi.athenarc.visual.middleware.util.DateTimeUtil;
import redis.clients.jedis.Jedis;
import seg2102.sharedcache.RedisSpanStore;
import seg2102.sharedcache.SecondLevelCache;
import seg2102.sharedcache.SpanCodec;

import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.concurrent.Callable;
import java.util.zip.CRC32;

/**
 * Integrity, consistency and access-control checks for the shared L2 tier.
 * Uses its own dataset prefix (mmc:security.test:) so it never touches benchmark data.
 * Exit code 1 if any check fails. Usage: SecurityChecks <env file> <out dir>
 */
public class SecurityChecks {

    static int failures = 0;
    static PrintWriter out;

    static void check(String group, String name, boolean ok, String detail) {
        if (!ok) failures++;
        out.printf("%s,%s,%s,\"%s\"%n", group, name, ok ? "PASS" : "FAIL", detail.replace("\"", "'"));
        System.out.printf("[%s] %-10s %-55s %s%n", ok ? "PASS" : "FAIL", group, name, detail);
    }

    static AggregateTimeSeriesSpan aggSpan(Random rnd, int measure, long from, long to, long agg) {
        long[] a = new long[DateTimeUtil.numberOfIntervals(from, to, agg) * 5];
        for (int i = 0; i < a.length; i++) a[i] = (i % 5 == 2 || i % 5 == 4) ? from + rnd.nextInt(1000) : Double.doubleToRawLongBits(rnd.nextGaussian());
        return AggregateTimeSeriesSpan.restore(from, to, measure, agg, rnd.nextInt(10_000), a);
    }

    static RawTimeSeriesSpan rawSpan(Random rnd, int measure, long from, int n) {
        long[] ts = new long[n];
        double[] vs = new double[n];
        for (int i = 0; i < n; i++) { ts[i] = from + i * 1000L; vs[i] = rnd.nextGaussian(); }
        return RawTimeSeriesSpan.restore(from, from + n * 1000L, measure, ts, vs);
    }

    // ------------------------------------------------------------------ 1. codec integrity (offline)

    static void codec() {
        Random rnd = new Random(7);
        AggregateTimeSeriesSpan a = aggSpan(rnd, 2, 1_700_000_000_000L, 1_700_000_000_000L + 3_600_000L, 1_000L);
        RawTimeSeriesSpan r = rawSpan(rnd, 2, 1_700_000_000_000L, 500);
        AggregateTimeSeriesSpan a2 = (AggregateTimeSeriesSpan) SpanCodec.decode(SpanCodec.encode(a));
        RawTimeSeriesSpan r2 = (RawTimeSeriesSpan) SpanCodec.decode(SpanCodec.encode(r));
        check("integrity", "aggregate span round-trip is lossless",
                a2 != null && Arrays.equals(a.getAggregatesArray(), a2.getAggregatesArray()) && a.getCount() == a2.getCount()
                        && a.getFrom() == a2.getFrom() && a.getTo() == a2.getTo() && a.getAggregateInterval() == a2.getAggregateInterval(),
                "windows=" + a.getAggregatesArray().length / 5);
        check("integrity", "raw span round-trip is lossless",
                r2 != null && Arrays.equals(r.getTimestampsArray(), r2.getTimestampsArray()) && Arrays.equals(r.getValuesArray(), r2.getValuesArray()),
                "points=" + r.getTimestampsArray().length);

        // random corruption: single byte flips, multi-byte bursts, truncation
        int trials = 100_000, detected1 = 0, detectedBurst = 0, detectedTrunc = 0;
        byte[] enc = SpanCodec.encode(a);
        for (int t = 0; t < trials; t++) {
            byte[] c = enc.clone();
            c[rnd.nextInt(c.length)] ^= (byte) (1 + rnd.nextInt(255));
            if (SpanCodec.decode(c) == null) detected1++;
            byte[] b = enc.clone();
            int pos = rnd.nextInt(b.length - 8);
            for (int k = 0; k < 8; k++) b[pos + k] = (byte) rnd.nextInt(256);
            if (Arrays.equals(b, enc) || SpanCodec.decode(b) == null) detectedBurst++; // identical bytes are not corruption
            if (SpanCodec.decode(Arrays.copyOf(enc, rnd.nextInt(enc.length))) == null) detectedTrunc++;
        }
        check("integrity", "single-byte corruption detected", detected1 == trials, detected1 + "/" + trials);
        check("integrity", "8-byte burst corruption detected", detectedBurst == trials, detectedBurst + "/" + trials);
        check("integrity", "truncated entries rejected", detectedTrunc == trials, detectedTrunc + "/" + trials);

        // CRC cost relative to full decode
        int reps = 20_000;
        long t0 = System.nanoTime();
        for (int i = 0; i < reps; i++) SpanCodec.decode(enc);
        long decode = System.nanoTime() - t0;
        CRC32 crc = new CRC32();
        t0 = System.nanoTime();
        for (int i = 0; i < reps; i++) { crc.reset(); crc.update(enc, 0, enc.length - 4); }
        long crcOnly = System.nanoTime() - t0;
        // a measurement, not a check: its own result label keeps it out of the pass count
        out.printf("integrity,CRC32 verification cost,INFO,\"%s\"%n",
                String.format(Locale.ROOT, "span=%dB decode=%.2fus crc=%.2fus (%.1f%% of decode)", enc.length, decode / 1e3 / reps, crcOnly / 1e3 / reps, 100.0 * crcOnly / decode));
    }

    // ------------------------------------------------------------------ 2. live checks against Redis

    static Jedis as(String user, String pass) {
        Jedis j = new Jedis("127.0.0.1", 6379);
        if (user != null) j.auth(user, pass);
        return j;
    }

    static String attempt(Callable<?> c) {
        try { c.call(); return "allowed"; }
        catch (Exception e) {
            String m = String.valueOf(e.getMessage());
            if (m.contains("NOPERM") || m.contains("NOAUTH") || m.contains("no permissions") || m.contains("Authentication required")) return "denied";
            return "error:" + m.split("\n")[0];
        }
    }

    static void live(Map<String, String> env) {
        String ds = "security.test";
        String p = "mmc:" + ds + ":";
        try (Jedis admin = as("default", env.get("REDIS_ADMIN_PASSWORD"))) {
            Set<String> old = admin.keys(p + "*");
            if (!old.isEmpty()) admin.del(old.toArray(new String[0]));
            admin.set("other:secret", "x");
        }
        Random rnd = new Random(11);
        long base = 1_700_000_000_000L, hour = 3_600_000L;

        try (RedisSpanStore rw = new RedisSpanStore("127.0.0.1", 6379, env.get("REDIS_RW_USER"), env.get("REDIS_RW_PASSWORD"), ds, false);
             RedisSpanStore rw2 = new RedisSpanStore("127.0.0.1", 6379, env.get("REDIS_RW_USER"), env.get("REDIS_RW_PASSWORD"), ds, false);
             RedisSpanStore ro = new RedisSpanStore("127.0.0.1", 6379, env.get("REDIS_RO_USER"), env.get("REDIS_RO_PASSWORD"), ds, true);
             Jedis admin = as("default", env.get("REDIS_ADMIN_PASSWORD"))) {

            // populate 20 spans of one hour each
            List<TimeSeriesSpan> spans = new ArrayList<>();
            for (int k = 0; k < 20; k++) spans.add(aggSpan(rnd, 2, base + k * hour, base + (k + 1) * hour, 60_000L));
            long e0 = rw.sync().epoch;
            rw.put(spans, e0);
            List<TimeSeriesSpan> got = ro.fetchOverlapping(2, base, base + 20 * hour, new HashSet<>());
            check("sharing", "read-only client sees spans written by another client", got.size() == 20, got.size() + "/20");
            got = ro.fetchOverlapping(2, base + 5 * hour + 1, base + 7 * hour, new HashSet<>());
            check("sharing", "range lookup returns only overlapping spans", got.size() == 2, got.size() + " spans for a 2-hour window");

            // consistency: stale write is refused atomically
            long eBefore = rw2.sync().epoch;                       // client 2 starts a DB fetch at epoch eBefore
            long eInv = rw.invalidate(2, base + 3 * hour, base + 4 * hour);  // client 1 updates hour 3
            TimeSeriesSpan stale = aggSpan(rnd, 2, base + 3 * hour, base + 4 * hour, 30_000L);
            TimeSeriesSpan unaffected = aggSpan(rnd, 2, base + 10 * hour, base + 11 * hour, 30_000L);
            rw2.put(List.of(stale, unaffected), eBefore);           // client 2 finishes its fetch afterwards
            check("consistency", "invalidation removes overlapping cached spans", rw.stats.spansInvalidated == 1,
                    "removed=" + rw.stats.spansInvalidated + " epoch " + eBefore + "->" + eInv);
            check("consistency", "late write of data fetched before the update is refused", rw2.stats.spansRefused == 1, "refused=" + rw2.stats.spansRefused);
            check("consistency", "late write of an unaffected range is kept", rw2.stats.spansWritten == 1, "written=" + rw2.stats.spansWritten);
            List<TimeSeriesSpan> h3 = ro.fetchOverlapping(2, base + 3 * hour, base + 4 * hour, new HashSet<>());
            check("consistency", "no stale span for the updated hour remains in L2", h3.isEmpty(), h3.size() + " spans");
            SecondLevelCache.SyncResult sr = ro.sync();
            check("consistency", "other clients learn the invalidation on next sync",
                    sr.newInvalidations.size() == 1 && sr.newInvalidations.get(0).from == base + 3 * hour, sr.newInvalidations.size() + " new invalidation(s)");

            // integrity: corrupt 5 stored entries, a reader must reject all of them, a writer must heal them
            List<String> payloadKeys = new ArrayList<>(admin.keys(p + "2:s:*"));
            Collections.sort(payloadKeys);
            for (int k = 0; k < 5; k++) {
                byte[] key = payloadKeys.get(k).getBytes();
                byte[] v = admin.get(key);
                v[v.length / 2] ^= 0x5A;
                admin.set(key, v);
            }
            got = ro.fetchOverlapping(2, base, base + 24 * hour, new HashSet<>());
            check("integrity", "tampered entries rejected by readers", ro.stats.corruptDetected == 5,
                    "detected=" + ro.stats.corruptDetected + " returned=" + got.size() + "/" + payloadKeys.size());
            rw.fetchOverlapping(2, base, base + 24 * hour, new HashSet<>());
            long left = admin.zcard(p + "2:idx");
            check("integrity", "tampered entries removed by the next writer read", rw.stats.corruptDetected == 5 && left == payloadKeys.size() - 5,
                    "index size " + payloadKeys.size() + "->" + left);

            // access control matrix
            String spanKey = admin.keys(p + "2:s:*").iterator().next();
            Map<String, Jedis> ids = new LinkedHashMap<>();
            ids.put("anonymous", as(null, null));
            ids.put("mmc_ro", as(env.get("REDIS_RO_USER"), env.get("REDIS_RO_PASSWORD")));
            ids.put("mmc_rw", as(env.get("REDIS_RW_USER"), env.get("REDIS_RW_PASSWORD")));
            Map<String, String[]> expected = new LinkedHashMap<>(); // anonymous, ro, rw
            expected.put("GET cached span", new String[]{"denied", "allowed", "allowed"});
            expected.put("ZRANGEBYSCORE span index", new String[]{"denied", "allowed", "allowed"});
            expected.put("SET cached span (forge entry)", new String[]{"denied", "denied", "allowed"});
            expected.put("DEL cached span", new String[]{"denied", "denied", "allowed"});
            expected.put("INCR epoch (fake invalidation)", new String[]{"denied", "denied", "allowed"});
            expected.put("GET key outside mmc:* namespace", new String[]{"denied", "denied", "denied"});
            expected.put("KEYS * (enumerate keyspace)", new String[]{"denied", "denied", "denied"});
            expected.put("FLUSHALL", new String[]{"denied", "denied", "denied"});
            expected.put("CONFIG GET *", new String[]{"denied", "denied", "denied"});
            int col = 0;
            for (Map.Entry<String, Jedis> id : ids.entrySet()) {
                Jedis j = id.getValue();
                Map<String, String> actual = new LinkedHashMap<>();
                actual.put("GET cached span", attempt(() -> j.get(spanKey)));
                actual.put("ZRANGEBYSCORE span index", attempt(() -> j.zrangeByScore(p + "2:idx", 0, Double.MAX_VALUE)));
                actual.put("SET cached span (forge entry)", attempt(() -> j.set(p + "2:s:forged", "x")));
                actual.put("DEL cached span", attempt(() -> j.del(p + "2:s:forged")));
                actual.put("INCR epoch (fake invalidation)", attempt(() -> j.incr(p + "epoch-acltest")));
                actual.put("GET key outside mmc:* namespace", attempt(() -> j.get("other:secret")));
                actual.put("KEYS * (enumerate keyspace)", attempt(() -> j.keys("*")));
                actual.put("FLUSHALL", attempt(() -> j.flushAll()));
                actual.put("CONFIG GET *", attempt(() -> j.configGet("*")));
                for (String op : expected.keySet()) {
                    String exp = expected.get(op)[col];
                    check("access", id.getKey() + ": " + op, exp.equals(actual.get(op)), "expected " + exp + ", got " + actual.get(op));
                }
                col++;
                j.close();
            }
            // scripts do not bypass ACLs: every command inside a script is checked against the caller
            try (Jedis roj = as(env.get("REDIS_RO_USER"), env.get("REDIS_RO_PASSWORD"))) {
                String sha = roj.scriptLoad("return redis.call('SET', KEYS[1], 'x')");
                String r = attempt(() -> roj.evalsha(sha, List.of(p + "2:s:viaScript"), List.of()));
                check("access", "mmc_ro: SET executed inside a Lua script", "denied".equals(r), "got " + r);
            }

            Set<String> cleanup = admin.keys(p + "*");
            if (!cleanup.isEmpty()) admin.del(cleanup.toArray(new String[0]));
            admin.del("other:secret");
        }
    }

    public static void main(String[] args) throws Exception {
        Path dir = Paths.get(args.length > 1 ? args[1] : "results/security");
        Files.createDirectories(dir);
        Map<String, String> env = SharedCacheBench.readEnv(args.length > 0 ? args[0] : "local.env");
        int code;
        try (PrintWriter pw = new PrintWriter(dir.resolve("checks.csv").toFile())) {
            out = pw;
            pw.println("group,check,result,detail");
            codec();
            live(env);
            code = failures == 0 ? 0 : 1;
        } catch (Throwable t) {
            t.printStackTrace();
            code = 2;
        }
        System.out.println(failures == 0 && code == 0 ? "ALL CHECKS PASSED" : failures + " CHECK(S) FAILED");
        System.exit(code);
    }
}

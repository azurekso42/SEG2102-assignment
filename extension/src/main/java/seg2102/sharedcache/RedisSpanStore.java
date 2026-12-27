package seg2102.sharedcache;

import gr.imsi.athenarc.visual.middleware.cache.TimeSeriesSpan;
import redis.clients.jedis.Jedis;

import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * Redis-backed L2 span store. One instance per client (Jedis connections are not thread-safe).
 *
 * Keys, with P = "mmc:{dataset}:":
 *   P epoch             global invalidation epoch (INCR)
 *   P inv               ZSET score=epoch member="measure:from:to:epoch" (invalidation log)
 *   P {m}:idx           ZSET score=span.from member="agg:from:to"
 *   P {m}:maxlen        longest span length, bounds the overlap range scan
 *   P {m}:s:{member}    encoded span (SpanCodec, CRC32-protected)
 * shortcut: inv grows by one entry per update and is never trimmed, trim entries older than the slowest client
 * when updates are frequent.
 * shortcut: epoch and inv must survive a Redis restart (AOF on, noeviction); add an instance id to sync() if they may not.
 * Writes and invalidations run as Lua scripts so the stale-write check and the write are atomic.
 */
public class RedisSpanStore implements SecondLevelCache, AutoCloseable {

    private static final String PUT_LUA =
        "local inv = redis.call('ZRANGEBYSCORE', KEYS[1], '(' .. ARGV[2], '+inf')\n" +
        "local written = 0\n" +
        "for i = 3, #ARGV, 5 do\n" +
        "  local m, member, fs, ts = ARGV[i], ARGV[i+1], ARGV[i+2], ARGV[i+3]\n" +
        "  local f, t = tonumber(fs), tonumber(ts)\n" +
        "  local stale = false\n" +
        "  for _, e in ipairs(inv) do\n" +
        "    local im, ifrom, ito = string.match(e, '^(%-?%d+):(%-?%d+):(%-?%d+):')\n" +
        "    if im == m and f < tonumber(ito) and t > tonumber(ifrom) then stale = true break end\n" +
        "  end\n" +
        "  if not stale then\n" +
        "    local base = ARGV[1] .. m\n" +
        "    redis.call('SET', base .. ':s:' .. member, ARGV[i+4])\n" +
        "    redis.call('ZADD', base .. ':idx', fs, member)\n" +
        "    local cur = tonumber(redis.call('GET', base .. ':maxlen') or '0')\n" +
        "    if t - f > cur then redis.call('SET', base .. ':maxlen', string.format('%.0f', t - f)) end\n" +
        "    written = written + 1\n" +
        "  end\n" +
        "end\n" +
        "return written\n";

    private static final String INVALIDATE_LUA =
        "local e = redis.call('INCR', KEYS[1])\n" +
        "redis.call('ZADD', KEYS[2], e, ARGV[2] .. ':' .. ARGV[3] .. ':' .. ARGV[4] .. ':' .. e)\n" +
        "local base = ARGV[1] .. ARGV[2]\n" +
        "local f, t = tonumber(ARGV[3]), tonumber(ARGV[4])\n" +
        "local maxlen = tonumber(redis.call('GET', base .. ':maxlen') or '0')\n" +
        "local cands = redis.call('ZRANGEBYSCORE', base .. ':idx', string.format('%.0f', f - maxlen), '(' .. ARGV[4])\n" +
        "local removed = 0\n" +
        "for _, member in ipairs(cands) do\n" +
        "  local sf, st = string.match(member, '^%-?%d+:(%-?%d+):(%-?%d+)$')\n" +
        "  if tonumber(sf) < t and tonumber(st) > f then\n" +
        "    redis.call('DEL', base .. ':s:' .. member)\n" +
        "    redis.call('ZREM', base .. ':idx', member)\n" +
        "    removed = removed + 1\n" +
        "  end\n" +
        "end\n" +
        "return {e, removed}\n";

    private static final String FETCH_LUA =
        "local base = ARGV[1] .. ARGV[2]\n" +
        "local f = tonumber(ARGV[3])\n" +
        "local maxlen = tonumber(redis.call('GET', base .. ':maxlen') or '0')\n" +
        "local cands = redis.call('ZRANGEBYSCORE', base .. ':idx', string.format('%.0f', f - maxlen), '(' .. ARGV[4])\n" +
        "local out = {}\n" +
        "for _, member in ipairs(cands) do\n" +
        "  local st = string.match(member, '^%-?%d+:%-?%d+:(%-?%d+)$')\n" +
        "  if tonumber(st) > f then out[#out + 1] = member end\n" +
        "end\n" +
        "return out\n";

    /** Counters for one client; read by the benchmark. */
    public static final class Stats {
        public long syncs, spansLoaded, bytesRead, spansWritten, spansRefused, bytesWritten, corruptDetected, invalidations, spansInvalidated, nanosInRedis;
    }

    private final Jedis jedis;
    private final String prefix;
    private final boolean readOnly;
    private final String putSha, invSha, fetchSha;
    private long lastSeenEpoch;
    public final Stats stats = new Stats();

    /**
     * @param user     Redis ACL user (null for the default user)
     * @param readOnly viewer clients: read from L2, never write (enforced again server-side by ACL)
     */
    public RedisSpanStore(String host, int port, String user, String password, String dataset, boolean readOnly) {
        this.jedis = new Jedis(host, port);
        if (user != null) jedis.auth(user, password);
        this.prefix = "mmc:" + dataset + ":";
        this.readOnly = readOnly;
        String e = jedis.get(prefix + "epoch"); // an empty L1 has nothing older to invalidate
        this.lastSeenEpoch = e == null ? 0 : Long.parseLong(e);
        this.fetchSha = jedis.scriptLoad(FETCH_LUA);
        this.putSha = readOnly ? null : jedis.scriptLoad(PUT_LUA);
        this.invSha = readOnly ? null : jedis.scriptLoad(INVALIDATE_LUA);
    }

    @Override
    public SyncResult sync() {
        long t0 = System.nanoTime();
        List<String> inv = jedis.zrangeByScore(prefix + "inv", "(" + lastSeenEpoch, "+inf");
        stats.nanosInRedis += System.nanoTime() - t0;
        stats.syncs++;
        List<Invalidation> fresh = new ArrayList<>();
        for (String e : inv) {
            String[] f = e.split(":");
            Invalidation i = new Invalidation(Integer.parseInt(f[0]), Long.parseLong(f[1]), Long.parseLong(f[2]), Long.parseLong(f[3]));
            fresh.add(i);
            lastSeenEpoch = Math.max(lastSeenEpoch, i.epoch);
        }
        return new SyncResult(lastSeenEpoch, fresh);
    }

    @Override
    @SuppressWarnings("unchecked")
    public List<TimeSeriesSpan> fetchOverlapping(int measure, long from, long to, Set<String> alreadyLoaded) {
        long t0 = System.nanoTime();
        List<String> members = (List<String>) jedis.evalsha(fetchSha, Collections.emptyList(),
                Arrays.asList(prefix, String.valueOf(measure), String.valueOf(from), String.valueOf(to)));
        List<String> wanted = new ArrayList<>();
        for (String m : members) if (!alreadyLoaded.contains(m)) wanted.add(m);
        List<TimeSeriesSpan> out = new ArrayList<>();
        if (!wanted.isEmpty()) {
            byte[][] keys = new byte[wanted.size()][];
            for (int i = 0; i < keys.length; i++) keys[i] = key(measure, wanted.get(i));
            List<byte[]> payloads = jedis.mget(keys);
            for (int i = 0; i < keys.length; i++) {
                byte[] bytes = payloads.get(i);
                if (bytes == null) continue; // invalidated between the index read and MGET
                TimeSeriesSpan s = SpanCodec.decode(bytes);
                if (s == null || s.getMeasure() != measure) {
                    stats.corruptDetected++;
                    if (!readOnly) { jedis.del(keys[i]); jedis.zrem(prefix + measure + ":idx", wanted.get(i)); }
                    continue;
                }
                stats.bytesRead += bytes.length;
                out.add(s);
            }
        }
        stats.spansLoaded += out.size();
        stats.nanosInRedis += System.nanoTime() - t0;
        return out;
    }

    @Override
    public void put(List<TimeSeriesSpan> spans, long fetchEpoch) {
        if (readOnly || spans.isEmpty()) return;
        long t0 = System.nanoTime();
        List<byte[]> args = new ArrayList<>(2 + 5 * spans.size());
        args.add(bytes(prefix));
        args.add(bytes(String.valueOf(fetchEpoch)));
        long payloadBytes = 0;
        for (TimeSeriesSpan s : spans) {
            byte[] enc = SpanCodec.encode(s);
            payloadBytes += enc.length;
            args.add(bytes(String.valueOf(s.getMeasure())));
            args.add(bytes(SecondLevelCache.memberOf(s)));
            args.add(bytes(String.valueOf(s.getFrom())));
            args.add(bytes(String.valueOf(s.getTo())));
            args.add(enc);
        }
        long written = (Long) jedis.evalsha(bytes(putSha), Collections.singletonList(bytes(prefix + "inv")), args);
        stats.spansWritten += written;
        stats.spansRefused += spans.size() - written;
        stats.bytesWritten += payloadBytes * written / spans.size(); // approximate when some spans are refused
        stats.nanosInRedis += System.nanoTime() - t0;
    }

    @Override
    @SuppressWarnings("unchecked")
    public long invalidate(int measure, long from, long to) {
        if (readOnly) throw new IllegalStateException("read-only client cannot invalidate");
        List<Long> r = (List<Long>) jedis.evalsha(invSha, Arrays.asList(prefix + "epoch", prefix + "inv"),
                Arrays.asList(prefix, String.valueOf(measure), String.valueOf(from), String.valueOf(to)));
        stats.invalidations++;
        stats.spansInvalidated += r.get(1);
        return r.get(0);
    }

    /** Raw access for the integrity and access-control experiments. */
    public Jedis connection() { return jedis; }

    public String keyPrefix() { return prefix; }

    private byte[] key(int measure, String member) { return bytes(prefix + measure + ":s:" + member); }

    private static byte[] bytes(String s) { return s.getBytes(StandardCharsets.UTF_8); }

    @Override
    public void close() { jedis.close(); }
}

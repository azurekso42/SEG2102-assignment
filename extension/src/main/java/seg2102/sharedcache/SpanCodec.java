package seg2102.sharedcache;

import gr.imsi.athenarc.visual.middleware.cache.AggregateTimeSeriesSpan;
import gr.imsi.athenarc.visual.middleware.cache.RawTimeSeriesSpan;
import gr.imsi.athenarc.visual.middleware.cache.TimeSeriesSpan;

import java.nio.ByteBuffer;
import java.util.zip.CRC32;

/**
 * Binary encoding of a span: header, payload arrays, CRC32 trailer over everything before it.
 * Layout: [ver u8][type u8][measure i32][from i64][to i64][aggInterval i64][count i32][n i32][payload][crc i32]
 * Aggregate payload: n longs (sum,min,minTs,max,maxTs per window). Raw payload: n timestamps then n doubles.
 */
public final class SpanCodec {
    private static final byte VERSION = 1, AGG = 1, RAW = 2;
    private static final int HEADER = 1 + 1 + 4 + 8 + 8 + 8 + 4 + 4;

    private SpanCodec() {}

    public static byte[] encode(TimeSeriesSpan s) {
        ByteBuffer b;
        if (s instanceof AggregateTimeSeriesSpan) {
            long[] a = ((AggregateTimeSeriesSpan) s).getAggregatesArray();
            b = ByteBuffer.allocate(HEADER + 8 * a.length + 4);
            header(b, AGG, s, a.length);
            for (long v : a) b.putLong(v);
        } else if (s instanceof RawTimeSeriesSpan) {
            long[] ts = ((RawTimeSeriesSpan) s).getTimestampsArray();
            double[] vs = ((RawTimeSeriesSpan) s).getValuesArray();
            b = ByteBuffer.allocate(HEADER + 16 * ts.length + 4);
            header(b, RAW, s, ts.length);
            for (long t : ts) b.putLong(t);
            for (double v : vs) b.putDouble(v);
        } else {
            throw new IllegalArgumentException("unknown span type " + s.getClass());
        }
        CRC32 crc = new CRC32();
        crc.update(b.array(), 0, b.position());
        b.putInt((int) crc.getValue());
        return b.array();
    }

    private static void header(ByteBuffer b, byte type, TimeSeriesSpan s, int n) {
        b.put(VERSION).put(type).putInt(s.getMeasure()).putLong(s.getFrom()).putLong(s.getTo())
                .putLong(s.getAggregateInterval()).putInt(s.getCount()).putInt(n);
    }

    /** Returns null when the checksum or structure is invalid (corrupted or tampered entry). */
    public static TimeSeriesSpan decode(byte[] bytes) {
        if (bytes == null || bytes.length < HEADER + 4) return null;
        CRC32 crc = new CRC32();
        crc.update(bytes, 0, bytes.length - 4);
        ByteBuffer b = ByteBuffer.wrap(bytes);
        if (b.getInt(bytes.length - 4) != (int) crc.getValue()) return null;
        if (b.get() != VERSION) return null;
        byte type = b.get();
        int measure = b.getInt();
        long from = b.getLong(), to = b.getLong(), agg = b.getLong();
        int count = b.getInt(), n = b.getInt();
        try {
            if (type == AGG && bytes.length == HEADER + 8 * n + 4) {
                long[] a = new long[n];
                for (int i = 0; i < n; i++) a[i] = b.getLong();
                return AggregateTimeSeriesSpan.restore(from, to, measure, agg, count, a);
            }
            if (type == RAW && bytes.length == HEADER + 16 * n + 4) {
                long[] ts = new long[n];
                double[] vs = new double[n];
                for (int i = 0; i < n; i++) ts[i] = b.getLong();
                for (int i = 0; i < n; i++) vs[i] = b.getDouble();
                return RawTimeSeriesSpan.restore(from, to, measure, ts, vs);
            }
        } catch (IllegalArgumentException e) {
            return null;
        }
        return null;
    }
}

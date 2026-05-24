/**
 * FrequencyCapJob.java
 *
 * Apache Flink stream-processing job that:
 *  1. Consumes raw impression events from Kafka
 *  2. Deduplicates using a per-epoch Bloom filter
 *  3. Emits late events (> 5 min) to a side output topic
 *  4. Increments Redis cap counters per (user, ad, window)
 *  5. Writes all (deduped) events to ClickHouse for long-term storage
 *
 * Guarantees: exactly-once to ClickHouse (Flink checkpointing + idempotent sink).
 *             at-least-once to Redis (correction job handles any double-increments).
 */

import org.apache.flink.api.common.eventtime.*;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import com.google.common.hash.BloomFilter;
import com.google.common.hash.Funnels;
import redis.clients.jedis.Jedis;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

public class FrequencyCapJob {

    // Side output for late impressions (> 5 min after event_time)
    static final OutputTag<ImpressionEvent> LATE_TAG =
        new OutputTag<>("late-impressions", TypeInformation.of(ImpressionEvent.class));

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Enable exactly-once checkpointing every 30 seconds
        env.enableCheckpointing(30_000);

        // ── Kafka source ─────────────────────────────────────────────────────
        KafkaSource<ImpressionEvent> kafkaSource = KafkaSource.<ImpressionEvent>builder()
            .setBootstrapServers(System.getenv().getOrDefault("KAFKA_BROKERS", "localhost:9092"))
            .setTopics("impressions")
            .setGroupId("freq-cap-counter")
            .setStartingOffsets(OffsetsInitializer.committedOffsets())
            .setValueOnlyDeserializer(new ImpressionEventDeserializer())
            .build();

        // ── Watermark strategy: event time with 5-minute late tolerance ──────
        WatermarkStrategy<ImpressionEvent> watermarkStrategy =
            WatermarkStrategy.<ImpressionEvent>forBoundedOutOfOrderness(Duration.ofMinutes(5))
                .withTimestampAssigner((event, _ts) -> event.eventTimeMs);

        DataStream<ImpressionEvent> impressions = env
            .fromSource(kafkaSource, watermarkStrategy, "Kafka Impressions");

        // ── Deduplication (per-hour Bloom filter, keyed by userId) ───────────
        SingleOutputStreamOperator<ImpressionEvent> deduped = impressions
            .keyBy(e -> e.userId)
            .flatMap(new BloomFilterDeduplicator())
            .name("bloom-dedup");

        // ── Route late events to side output ─────────────────────────────────
        SingleOutputStreamOperator<ImpressionEvent> onTime = deduped
            .process(new LateEventRouter())
            .name("late-event-router");

        DataStream<ImpressionEvent> lateStream = onTime.getSideOutput(LATE_TAG);

        // ── Redis sink: increment cap counters ───────────────────────────────
        onTime.addSink(new RedisSink()).name("redis-cap-increment");

        // ── ClickHouse sink (on-time events) ─────────────────────────────────
        onTime.addSink(new ClickHouseSink("impressions")).name("clickhouse-impressions");

        // ── Late events: write to Kafka and ClickHouse with is_late=true ─────
        lateStream.addSink(new ClickHouseSink("impressions", true)).name("clickhouse-late");
        lateStream
            .map(e -> { e.isLate = true; return e; })
            .sinkTo(/* KafkaSink to "impressions.late" topic */ new LateKafkaSink())
            .name("kafka-late-impressions");

        env.execute("Frequency Cap Impression Counter");
    }

    // ─── Bloom Filter Deduplicator ───────────────────────────────────────────

    /**
     * Per-user, per-hour Bloom filter for impression deduplication.
     * False positive rate: ~0.1% — remainder handled by ClickHouse DISTINCT.
     */
    static class BloomFilterDeduplicator
            extends RichFlatMapFunction<ImpressionEvent, ImpressionEvent> {

        // Keyed state: one Bloom filter per user per hour
        // In practice: use a MapState<hour_epoch, BloomFilter> with TTL
        private transient MapState<Long, byte[]> bloomState;

        @Override
        public void open(Configuration cfg) {
            MapStateDescriptor<Long, byte[]> desc = new MapStateDescriptor<>(
                "bloom-filters", Long.class, byte[].class
            );
            bloomState = getRuntimeContext().getMapState(desc);
        }

        @Override
        public void flatMap(ImpressionEvent event, Collector<ImpressionEvent> out) throws Exception {
            long hourEpoch = event.eventTimeMs / 3_600_000L;

            // In a real implementation, serialize/deserialize the Bloom filter
            // Here we approximate with a stateful set-membership check
            BloomFilter<String> filter = getOrCreateFilter(hourEpoch);

            String id = event.impressionId;
            if (filter.mightContain(id)) {
                event.isDuplicate = true;
                // Still emit so ClickHouse can count and audit duplicates
            }
            filter.put(id);
            // TODO: persist updated filter back to state

            out.collect(event);
        }

        private BloomFilter<String> getOrCreateFilter(long hourEpoch) {
            // Simplified: create a new filter (production: deserialize from state)
            return BloomFilter.create(
                Funnels.stringFunnel(StandardCharsets.UTF_8),
                1_000_000,   // expected insertions per user per hour
                0.001        // false positive probability
            );
        }
    }

    // ─── Late Event Router ───────────────────────────────────────────────────

    static class LateEventRouter extends ProcessFunction<ImpressionEvent, ImpressionEvent> {
        private static final long LATE_THRESHOLD_MS = 5 * 60 * 1_000L; // 5 minutes

        @Override
        public void processElement(
                ImpressionEvent event,
                Context ctx,
                Collector<ImpressionEvent> out) {

            long lag = ctx.timerService().currentProcessingTime() - event.eventTimeMs;
            if (lag > LATE_THRESHOLD_MS) {
                ctx.output(LATE_TAG, event);
            } else {
                out.collect(event);
            }
        }
    }

    // ─── Redis Sink ──────────────────────────────────────────────────────────

    /**
     * Increments the appropriate Redis cap counters for each on-time impression.
     * Uses a simple INCR + EXPIRE (fixed window) per counter.
     * The sliding window sorted set is maintained by the cap-check service itself
     * (ZADD NX at serve time) — this sink only updates the fixed-window counters
     * used for billing reconciliation and approximate sliding windows.
     */
    static class RedisSink extends org.apache.flink.streaming.api.functions.sink.RichSinkFunction<ImpressionEvent> {
        private transient Jedis jedis;

        @Override
        public void open(Configuration cfg) {
            jedis = new Jedis(
                System.getenv().getOrDefault("REDIS_HOST", "localhost"),
                Integer.parseInt(System.getenv().getOrDefault("REDIS_PORT", "6379"))
            );
        }

        @Override
        public void invoke(ImpressionEvent event, Context ctx) {
            if (event.isDuplicate) return;  // skip duplicates

            String dayBucket = dayBucket(event.eventTimeMs);
            String weekBucket = weekBucket(event.eventTimeMs);

            // user-ad daily counter
            incrWithTtl("fc:ua:{" + event.userId + "}:" + event.adId + ":" + dayBucket, 172_800);

            // user-campaign weekly counter
            incrWithTtl("fc:uc:{" + event.userId + "}:" + event.campaignId + ":" + weekBucket, 1_209_600);

            // household-ad daily counter
            if (event.householdId != null) {
                incrWithTtl("fc:hh:{" + event.householdId + "}:" + event.adId + ":" + dayBucket, 172_800);
            }
        }

        private void incrWithTtl(String key, int ttlSeconds) {
            long newVal = jedis.incr(key);
            if (newVal == 1) {
                jedis.expire(key, ttlSeconds);  // set TTL only on first creation
            }
        }

        @Override
        public void close() {
            if (jedis != null) jedis.close();
        }

        private static String dayBucket(long ms) {
            java.time.LocalDate d = java.time.Instant.ofEpochMilli(ms)
                .atZone(java.time.ZoneOffset.UTC).toLocalDate();
            return d.toString();  // "2026-05-24"
        }

        private static String weekBucket(long ms) {
            java.time.LocalDate d = java.time.Instant.ofEpochMilli(ms)
                .atZone(java.time.ZoneOffset.UTC).toLocalDate();
            java.time.temporal.WeekFields wf = java.time.temporal.WeekFields.ISO;
            return d.getYear() + "-W" + String.format("%02d", d.get(wf.weekOfWeekBasedYear()));
        }
    }

    // ─── Placeholder stubs ───────────────────────────────────────────────────
    // (implement with real connectors in production)

    static class ClickHouseSink extends org.apache.flink.streaming.api.functions.sink.RichSinkFunction<ImpressionEvent> {
        private final String table;
        private final boolean markLate;
        ClickHouseSink(String table) { this(table, false); }
        ClickHouseSink(String table, boolean markLate) { this.table = table; this.markLate = markLate; }

        @Override
        public void invoke(ImpressionEvent event, Context ctx) {
            // TODO: batch insert into ClickHouse via HTTP or JDBC connector
        }
    }

    static class LateKafkaSink extends org.apache.flink.streaming.api.functions.sink.RichSinkFunction<ImpressionEvent> {
        @Override
        public void invoke(ImpressionEvent event, Context ctx) {
            // TODO: produce to "impressions.late" Kafka topic
        }
    }
}

package com.example.flink;

import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessAllWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

public class RevenueJob {

    public static class Change {      // latest version of one order
        public long orderId;
        public long paise;
        public long paidAt;           // 0 means not paid
    }

    public static class Delta {       // +money or -money for one moment
        public long time;
        public long paise;
    }

    public static class ToChange implements KafkaRecordDeserializationSchema<Change> {
        private transient KafkaAvroDeserializer avro;

        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> r, Collector<Change> out) throws IOException {
            if (r.value() == null) return;
            if (avro == null) {
                avro = new KafkaAvroDeserializer();
                avro.configure(Map.of("schema.registry.url", "http://localhost:8081"), false);
            }
            GenericRecord event = (GenericRecord) avro.deserialize(r.topic(), r.value());
            GenericRecord after = (GenericRecord) event.get("after");
            if (after == null) return;

            Change c = new Change();
            c.orderId = (Long) after.get("id");
            c.paise = new BigDecimal(after.get("amount").toString()).movePointRight(2).longValueExact();
            Object paidAt = after.hasField("paid_at") ? after.get("paid_at") : null;
            if (paidAt != null && after.get("status").toString().equals("PAID") && c.paise > 0) {
                c.paidAt = OffsetDateTime.parse(paidAt.toString()).toInstant().toEpochMilli();
            }
            out.collect(c);
        }

        @Override
        public TypeInformation<Change> getProducedType() {
            return TypeInformation.of(Change.class);
        }
    }

    // Remembers what each order already added, so nothing is counted twice
    public static class Correct extends KeyedProcessFunction<Long, Change, Delta> {
        private transient ValueState<Long> countedPaise;
        private transient ValueState<Long> countedTime;

        @Override
        public void open(OpenContext context) {
            countedPaise = getRuntimeContext().getState(new ValueStateDescriptor<>("paise", Types.LONG));
            countedTime = getRuntimeContext().getState(new ValueStateDescriptor<>("time", Types.LONG));
        }

        @Override
        public void processElement(Change c, Context ctx, Collector<Delta> out) throws Exception {
            long oldPaise = countedPaise.value() == null ? 0 : countedPaise.value();
            long oldTime = countedTime.value() == null ? 0 : countedTime.value();
            long newPaise = c.paidAt > 0 ? c.paise : 0;
            if (oldPaise == newPaise && oldTime == c.paidAt) return;   // nothing changed

            if (oldPaise != 0) out.collect(delta(oldTime, -oldPaise));   // take back the old value
            if (newPaise != 0) out.collect(delta(c.paidAt, newPaise));   // add the new value
            countedPaise.update(newPaise);
            countedTime.update(c.paidAt);
        }

        private Delta delta(long time, long paise) {
            Delta d = new Delta();
            d.time = time;
            d.paise = paise;
            return d;
        }
    }

    public static class Total extends ProcessAllWindowFunction<Delta, String, TimeWindow> {
        @Override
        public void process(Context ctx, Iterable<Delta> deltas, Collector<String> out) {
            long paise = 0;
            for (Delta d : deltas) paise += d.paise;
            String minute = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm")
                    .withZone(ZoneId.of("Asia/Kolkata"))
                    .format(Instant.ofEpochMilli(ctx.window().getStart()));
            out.collect("REVENUE " + minute + " = " + BigDecimal.valueOf(paise, 2));
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration config = new Configuration();
        config.set(RestOptions.PORT, 8082);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironmentWithWebUI(config);
        env.setParallelism(1);
        env.enableCheckpointing(10_000);

        KafkaSource<Change> source = KafkaSource.<Change>builder()
                .setBootstrapServers("localhost:9092")
                .setTopics("shopv2.public.orders")
                .setGroupId("revenue")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setDeserializer(new ToChange())
                .build();

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka")
                .keyBy(c -> c.orderId)
                .process(new Correct())
                .assignTimestampsAndWatermarks(WatermarkStrategy
                        .<Delta>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                        .withTimestampAssigner((d, previous) -> d.time))
                .windowAll(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
                .allowedLateness(Duration.ofDays(7))
                .process(new Total())
                .print();

        env.execute("revenue-per-minute");
    }
}

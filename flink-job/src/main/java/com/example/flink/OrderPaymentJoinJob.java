package com.example.flink;

import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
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
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

public class OrderPaymentJoinJob {
    static final long WAIT_MS = 30_000;

    public static class Event {
        public String type;    // ORDER or PAYMENT
        public long orderId;
        public String detail;

        public Event() {}

        public Event(String type, long orderId, String detail) {
            this.type = type;
            this.orderId = orderId;
            this.detail = detail;
        }
    }

    // Turns messages from all three topics into one simple Event
    public static class ToEvent implements KafkaRecordDeserializationSchema<Event> {
        private transient KafkaAvroDeserializer avro;

        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> r, Collector<Event> out) throws IOException {
            if (r.value() == null) return;
            try {
                if (r.topic().equals("join-test-input")) {
                    // typed by hand, for example: PAYMENT,100
                    String[] parts = new String(r.value(), StandardCharsets.UTF_8).trim().split(",");
                    String type = parts[0].trim().toUpperCase();
                    if (type.equals("ORDER") || type.equals("PAYMENT")) {
                        out.collect(new Event(type, Long.parseLong(parts[1].trim()), "test"));
                    }
                    return;
                }
                if (avro == null) {
                    avro = new KafkaAvroDeserializer();
                    avro.configure(Map.of("schema.registry.url", "http://localhost:8081"), false);
                }
                GenericRecord event = (GenericRecord) avro.deserialize(r.topic(), r.value());
                GenericRecord after = (GenericRecord) event.get("after");
                if (after == null) return;   // delete

                if (r.topic().endsWith("payments")) {
                    out.collect(new Event("PAYMENT", (Long) after.get("order_id"), "payment " + after.get("id")));
                } else {
                    out.collect(new Event("ORDER", (Long) after.get("id"), "amount " + after.get("amount")));
                }
            } catch (Exception e) {
                System.out.println("Skipped a bad message from " + r.topic());
            }
        }

        @Override
        public TypeInformation<Event> getProducedType() {
            return TypeInformation.of(Event.class);
        }
    }

    // Flink keeps separate memory (state) for every order ID
    public static class Join extends KeyedProcessFunction<Long, Event, String> {
        private transient ValueState<String> order;
        private transient ValueState<String> payment;
        private transient ValueState<Boolean> matched;
        private transient ValueState<Long> timer;

        @Override
        public void open(OpenContext context) {
            order = getRuntimeContext().getState(new ValueStateDescriptor<>("order", Types.STRING));
            payment = getRuntimeContext().getState(new ValueStateDescriptor<>("payment", Types.STRING));
            matched = getRuntimeContext().getState(new ValueStateDescriptor<>("matched", Types.BOOLEAN));
            timer = getRuntimeContext().getState(new ValueStateDescriptor<>("timer", Types.LONG));
        }

        @Override
        public void processElement(Event e, Context ctx, Collector<String> out) throws Exception {
            if (matched.value() != null) return;   // report each match only once

            if (e.type.equals("ORDER")) order.update(e.detail);
            else payment.update(e.detail);

            if (order.value() != null && payment.value() != null) {
                out.collect("MATCHED order " + e.orderId + ": " + order.value() + ", " + payment.value());
                matched.update(true);
                if (timer.value() != null) ctx.timerService().deleteProcessingTimeTimer(timer.value());
                timer.clear();
            } else if (payment.value() != null && timer.value() == null) {
                // Payment without an order: start the alarm clock
                long alarm = ctx.timerService().currentProcessingTime() + WAIT_MS;
                ctx.timerService().registerProcessingTimeTimer(alarm);
                timer.update(alarm);
            }
        }

        @Override
        public void onTimer(long time, OnTimerContext ctx, Collector<String> out) throws Exception {
            out.collect("UNMATCHED PAYMENT for order " + ctx.getCurrentKey() + ": " + payment.value());
            timer.clear();
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration config = new Configuration();
        config.set(RestOptions.PORT, 8082);   // dashboard: http://localhost:8082
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironmentWithWebUI(config);
        env.setParallelism(1);
        env.enableCheckpointing(10_000);

        KafkaSource<Event> source = KafkaSource.<Event>builder()
                .setBootstrapServers("localhost:9092")
                .setTopics("shopv2.public.orders", "shopv2.public.payments", "join-test-input")
                .setGroupId("order-payment-join")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setDeserializer(new ToEvent())
                .build();

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka")
                .keyBy(e -> e.orderId)
                .process(new Join())
                .print();

        env.execute("order-payment-join");
    }
}

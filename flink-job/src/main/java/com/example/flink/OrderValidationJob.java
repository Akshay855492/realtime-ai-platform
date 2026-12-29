package com.example.flink;

import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.kafka.clients.consumer.ConsumerRecord;

public class OrderValidationJob {
    static final String KAFKA = "localhost:9092";
    static final OutputTag<String> BAD = new OutputTag<String>("bad") {};

    public static class Order {
        public long eventTime;
        public String json;
    }

    // Read raw bytes so a broken message cannot crash the job
    public static class RawValue implements KafkaRecordDeserializationSchema<byte[]> {
        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> r, Collector<byte[]> out) throws IOException {
            if (r.value() != null) out.collect(r.value());
        }

        @Override
        public TypeInformation<byte[]> getProducedType() {
            return PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO;
        }
    }

    // Parse and validate
    public static class Validate extends ProcessFunction<byte[], Order> {
        private transient KafkaAvroDeserializer avro;

        @Override
        public void open(OpenContext context) {
            avro = new KafkaAvroDeserializer();
            avro.configure(Map.of("schema.registry.url", "http://localhost:8081"), false);
        }

        @Override
        public void processElement(byte[] bytes, Context ctx, Collector<Order> out) {
            try {
                GenericRecord event = (GenericRecord) avro.deserialize("shopv2.public.orders", bytes);
                if (event.get("op").toString().equals("d")) return;   // deletes are not errors

                GenericRecord after = (GenericRecord) event.get("after");
                double amount = Double.parseDouble(after.get("amount").toString());
                String status = after.get("status").toString();
                if (amount <= 0 || !Set.of("CREATED", "PAID", "CANCELLED").contains(status)) {
                    ctx.output(BAD, "INVALID: " + after);
                    return;
                }
                Order order = new Order();
                order.eventTime = (Long) ((GenericRecord) event.get("source")).get("ts_ms");
                order.json = after.toString();
                out.collect(order);
            } catch (Exception e) {
                ctx.output(BAD, "UNREADABLE: " + new String(bytes, StandardCharsets.UTF_8));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(10_000);

        KafkaSource<byte[]> source = KafkaSource.<byte[]>builder()
                .setBootstrapServers(KAFKA)
                .setTopics("shopv2.public.orders", "orders-bad-input")
                .setGroupId("order-validation")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setDeserializer(new RawValue())
                .build();

        SingleOutputStreamOperator<Order> good = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "kafka")
                .process(new Validate());

        good.assignTimestampsAndWatermarks(WatermarkStrategy
                        .<Order>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                        .withTimestampAssigner((order, previous) -> order.eventTime))
                .process(new ProcessFunction<Order, String>() {
                    @Override
                    public void processElement(Order o, Context ctx, Collector<String> out) {
                        System.out.println("GOOD eventTime=" + o.eventTime
                                + " watermark=" + ctx.timerService().currentWatermark() + " " + o.json);
                        out.collect(o.json);
                    }
                })
                .sinkTo(sink("orders-valid"));

        good.getSideOutput(BAD).print("BAD");
        good.getSideOutput(BAD).sinkTo(sink("orders-dlq"));

        env.execute("order-validation");
    }

    static KafkaSink<String> sink(String topic) {
        return KafkaSink.<String>builder()
                .setBootstrapServers(KAFKA)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(topic)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
    }
}

package com.springer.task5;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.util.Collector;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;

public class CoinbaseFlinkJob {

    public static void main(String[] args) throws Exception {
        String user = System.getenv("CLICKHOUSE_USER");
        String password = System.getenv("CLICKHOUSE_PASSWORD");

        if (user == null || password == null) {
            throw new IllegalStateException("Set CLICKHOUSE_USER and CLICKHOUSE_PASSWORD before submitting the job");
        }

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(10000);

        KafkaSource<String> source = KafkaSource.<String>builder()
            .setBootstrapServers("kafka:9092")
            .setTopics("coinbase-ticker")
            .setGroupId("task5-flink-coinbase")
            .setStartingOffsets(OffsetsInitializer.earliest())
            .setValueOnlyDeserializer(new SimpleStringSchema())
            .build();

        WatermarkStrategy<String> watermarks =
            WatermarkStrategy.<String>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                .withTimestampAssigner((event, previousTimestamp) -> {
                    JsonObject json = JsonParser.parseString(event).getAsJsonObject();
                    return Instant.parse(json.get("event_timestamp").getAsString()).toEpochMilli();
                });

        DataStream<String> events = env.fromSource(source, watermarks, "coinbase-kafka-source");

        DataStream<String> uniqueEvents = events
            .keyBy(event -> {
                JsonObject json = JsonParser.parseString(event).getAsJsonObject();
                return json.get("product_id").getAsString() + ":" +
                       json.get("sequence_num").getAsString() + ":" +
                       json.get("event_timestamp").getAsString();
            })
            .process(new KeyedProcessFunction<String, String, String>() {
                private transient ValueState<Boolean> seen;

                @Override
                public void open(org.apache.flink.configuration.Configuration parameters) {
                    StateTtlConfig ttl = StateTtlConfig.newBuilder(Time.days(1))
                        .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                        .build();
                    ValueStateDescriptor<Boolean> descriptor =
                        new ValueStateDescriptor<>("seen-event", Boolean.class);
                    descriptor.enableTimeToLive(ttl);
                    seen = getRuntimeContext().getState(descriptor);
                }

                @Override
                public void processElement(
                    String event,
                    Context context,
                    Collector<String> output
                ) throws Exception {
                    if (seen.value() == null) {
                        seen.update(true);
                        output.collect(event);
                    }
                }
            });

        DataStream<String> windowedEvents = uniqueEvents
            .keyBy(event -> JsonParser.parseString(event).getAsJsonObject()
                .get("product_id").getAsString())
            .window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)))
            .allowedLateness(Duration.ofSeconds(30))
            .process(new ProcessWindowFunction<String, String, String, TimeWindow>() {
                @Override
                public void process(
                    String key,
                    Context context,
                    Iterable<String> input,
                    Collector<String> output
                ) {
                    for (String event : input) {
                        output.collect(event);
                    }
                }
            });

        windowedEvents.addSink(new ClickHouseHttpSink(user, password))
            .name("clickhouse-http-sink");

        env.execute("Task5 Coinbase Kafka Flink Pipeline");
    }

    public static class ClickHouseHttpSink extends RichSinkFunction<String> {
        private final String user;
        private final String password;
        private transient HttpClient client;
        private transient StringBuilder batch;
        private transient int batchCount;

        public ClickHouseHttpSink(String user, String password) {
            this.user = user;
            this.password = password;
        }

        @Override
        public void open(org.apache.flink.configuration.Configuration parameters) {
            client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
            batch = new StringBuilder();
            batchCount = 0;
        }

        @Override
        public void invoke(String event, Context context) throws Exception {
            batch.append(event).append('\n');
            batchCount++;

            if (batchCount >= 50) {
                flushBatch();
            }
        }

        private void flushBatch() throws Exception {
            if (batchCount == 0) return;

            String credentials = Base64.getEncoder().encodeToString(
                (user + ":" + password).getBytes(StandardCharsets.UTF_8)
            );

            HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(
                    "http://medallion-clickhouse:8123/?query=" +
                    "INSERT%20INTO%20task5.coinbase_ticker_v2%20FORMAT%20JSONEachRow"
                ))
                .timeout(Duration.ofSeconds(30))
                .header("Authorization", "Basic " + credentials)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(batch.toString()))
                .build();

            HttpResponse<String> response =
                client.send(request, HttpResponse.BodyHandlers.ofString());

            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new RuntimeException(
                    "ClickHouse insert failed: HTTP " + response.statusCode() +
                    " - " + response.body()
                );
            }

            System.out.println("ClickHouse sink inserted batch: " + batchCount);
            batch.setLength(0);
            batchCount = 0;
        }

        @Override
        public void close() throws Exception {
            flushBatch();
        }
    }
}

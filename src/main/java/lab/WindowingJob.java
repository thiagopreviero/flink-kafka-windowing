package lab;

import java.time.Duration;
import java.time.Instant;
import java.util.Locale;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.EventTimeSessionWindows;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

public final class WindowingJob {
    public static void main(String[] args) throws Exception {
        String brokers = args.length == 0 ? "kafka:29092" : args[0];
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        var source = KafkaSource.<String>builder()
                .setBootstrapServers(brokers)
                .setTopics("window-events")
                .setGroupId("flink-windowing")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
        var events = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka window-events")
                .map(Event::parse);

        // Cada fluxo usa a tolerância a eventos fora de ordem do exemplo correspondente.
        var tumbling = eventTime(events, "sensor", 10)
                .keyBy(event -> event.key)
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(5)))
                .aggregate(new Stats(), new Result("tumbling"));
        var sliding = eventTime(events, "transaction", 30)
                .keyBy(event -> event.key)
                .window(SlidingEventTimeWindows.of(Duration.ofMinutes(10), Duration.ofMinutes(1)))
                .aggregate(new Stats(), new Result("sliding"));
        var session = eventTime(events, "activity", 10)
                .keyBy(event -> event.key)
                .window(EventTimeSessionWindows.withGap(Duration.ofMinutes(15)))
                .aggregate(new Stats(), new Result("session"));

        var sink = KafkaSink.<String>builder()
                .setBootstrapServers(brokers)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic("window-results")
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .build();
        tumbling.union(sliding, session).sinkTo(sink).name("Kafka window-results");
        env.execute("Kafka | Tumbling, Sliding e Session");
    }

    private static DataStream<Event> eventTime(DataStream<Event> events, String type, long seconds) {
        return events.filter(event -> type.equals(event.type))
                .assignTimestampsAndWatermarks(WatermarkStrategy
                        .<Event>forBoundedOutOfOrderness(Duration.ofSeconds(seconds))
                        .withTimestampAssigner((event, timestamp) -> event.timestamp))
                // O marcador avança o watermark sem participar das agregações.
                .filter(event -> !"_watermark".equals(event.key));
    }

    public static class Event {
        public String type;
        public String key;
        public long timestamp;
        public double value;

        static Event parse(String message) {
            String[] fields = message.split(",", -1);
            if (fields.length != 4 || !fields[1].matches("[a-zA-Z0-9_-]+")) {
                throw new IllegalArgumentException("Esperado tipo,chave,timestamp_ms,valor: " + message);
            }
            Event event = new Event();
            event.type = fields[0];
            event.key = fields[1];
            event.timestamp = Long.parseLong(fields[2]);
            event.value = Double.parseDouble(fields[3]);
            if (!Double.isFinite(event.value)) {
                throw new IllegalArgumentException("O valor deve ser finito: " + message);
            }
            return event;
        }
    }

    private static class Stats implements AggregateFunction<Event, Tuple2<Double, Long>, Tuple2<Double, Long>> {
        public Tuple2<Double, Long> createAccumulator() {
            return Tuple2.of(0.0, 0L);
        }

        public Tuple2<Double, Long> add(Event event, Tuple2<Double, Long> acc) {
            return Tuple2.of(acc.f0 + event.value, acc.f1 + 1);
        }

        public Tuple2<Double, Long> getResult(Tuple2<Double, Long> acc) {
            return acc;
        }

        public Tuple2<Double, Long> merge(Tuple2<Double, Long> a, Tuple2<Double, Long> b) {
            return Tuple2.of(a.f0 + b.f0, a.f1 + b.f1);
        }
    }

    private static class Result extends ProcessWindowFunction<Tuple2<Double, Long>, String, String, TimeWindow> {
        private final String type;

        Result(String type) {
            this.type = type;
        }

        @Override
        public void process(String key, Context context, Iterable<Tuple2<Double, Long>> values,
                            Collector<String> out) {
            var stats = values.iterator().next();
            String extra = type.equals("session") ? "" : String.format(
                    Locale.ROOT, ",\"average\":%.2f", stats.f0 / stats.f1);
            out.collect(String.format(Locale.ROOT,
                    "{\"window\":\"%s\",\"key\":\"%s\",\"start\":\"%s\",\"end\":\"%s\",\"count\":%d%s}",
                    type, key, Instant.ofEpochMilli(context.window().getStart()),
                    Instant.ofEpochMilli(context.window().getEnd()), stats.f1, extra));
        }
    }
}

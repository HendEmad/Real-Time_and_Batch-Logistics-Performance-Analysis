package com.bigdata;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

public class Task3HighTrafficAlert {
    public static class Event {
        public String timestamp;
        public String assetId;
        public Double waitingTime;
        public String trafficStatus;
        public String shipmentStatus;
        public Event() {}
    }

    public static class JsonToEventMap extends RichMapFunction<String, Event> {
        private transient ObjectMapper mapper;
        @Override
        public void open(org.apache.flink.configuration.Configuration parameters) {
            mapper = new ObjectMapper();
        }

        @Override
        public Event map(String value) throws Exception {
            Event e = new Event();
            JsonNode n = mapper.readTree(value);
            e.timestamp = textOrNull(n, "Timestamp");
            e.assetId = textOrNull(n, "Asset_ID");
            e.trafficStatus = textOrNull(n, "Traffic_Status");
            e.shipmentStatus = textOrNull(n, "Shipment_Status");
            JsonNode wt = n.get("Waiting_Time");
            if (wt != null && !wt.isNull()) {
                if (wt.isNumber()) e.waitingTime = wt.asDouble();
                else {
                    try { e.waitingTime = Double.valueOf(wt.asText()); }
                    catch (Exception ex) { e.waitingTime = null; }
                }
            } else 
                e.waitingTime = null;
            return e;
        }

        private String textOrNull(JsonNode n, String k) {
            JsonNode v = n.get(k);
            if (v == null || v.isNull()) return null;
            String s = v.asText();
            if (s == null) return null;
            s = s.trim();
            if (s.length() == 0) return null;
            return s;
        }
    }

    public static class HighTrafficAlertFn extends KeyedProcessFunction<String, Event, String> {
        private final long cooldownMs;
        private transient ValueState<Long> lastAlertTimeMs;
        public HighTrafficAlertFn(long cooldownMs) {this.cooldownMs = cooldownMs;}

        @Override
        public void open(org.apache.flink.configuration.Configuration parameters) {
            ValueStateDescriptor<Long> desc = new ValueStateDescriptor<Long>("last_alert_time_ms", Long.class);
            lastAlertTimeMs = getRuntimeContext().getState(desc);
        }

        @Override
        public void processElement(Event e, Context ctx, Collector<String> out) 
                                    throws Exception {
            if (e == null || e.assetId == null) return;
            boolean heavy = "Heavy".equalsIgnoreCase(safe(e.trafficStatus));
            boolean inTransit = "In Transit".equalsIgnoreCase(safe(e.shipmentStatus));
            if (heavy && inTransit) {
                long now = ctx.timerService().currentProcessingTime();
                Long last = lastAlertTimeMs.value();
                if (last == null || (now - last.longValue()) >= cooldownMs) {
                    String msg = "ALERT: Asset_ID=" + e.assetId
                            + " Traffic_Status=" + e.trafficStatus
                            + " Shipment_Status=" + e.shipmentStatus
                            + " Waiting_Time=" + (e.waitingTime == null ? 
                                                        "null" : 
                                                        e.waitingTime.toString())
                            + " Timestamp=" + (e.timestamp == null ? "null" : e.timestamp);
                    out.collect(msg);
                    lastAlertTimeMs.update(Long.valueOf(now));
                }
            }
        }

        private String safe(String s) {
            if (s == null) return "";
            return s.trim();
        }
    }

    public static void main(String[] args) throws Exception {
        ParameterTool p = ParameterTool.fromArgs(args);
        String bootstrap = p.get("bootstrap", "kafka:9092");
        String topic = p.get("topic", "logistics_stream");
        String groupId = p.get("groupId", "flink-alert-task3");
        long cooldownMs = p.getLong("cooldownMs", 30000L); // default 30 sec per Asset_ID
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(bootstrap)
                .setTopics(topic)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
        DataStream<String> raw = env.fromSource(source, WatermarkStrategy.noWatermarks(), 
        "kafka-logistics-source");
        DataStream<Event> events = raw
                .map(new JsonToEventMap())
                .name("json-to-event");
        DataStream<String> alerts = events
                .filter(e -> e != null && e.assetId != null)
                .keyBy(e -> e.assetId)
                .process(new HighTrafficAlertFn(cooldownMs))
                .name("high-traffic-alert-process");

        alerts.print("TASK3_ALERT");
        env.execute("Task3 High-Traffic Alerting");
    }
}


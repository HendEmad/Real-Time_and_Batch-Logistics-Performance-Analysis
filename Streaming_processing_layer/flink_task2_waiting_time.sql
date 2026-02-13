-- Source: Kafka topic with JSON messages
CREATE TABLE logistics_stream_src (
  `Timestamp` STRING,
  `Asset_ID` STRING,
  `Waiting_Time` DOUBLE,
  `Traffic_Status` STRING,
  `Shipment_Status` STRING,

  -- Processing time attribute (required for Processing-Time windows)
  pt AS PROCTIME()
) WITH (
  'connector' = 'kafka',
  'topic' = 'logistics_stream',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-waitingtime-task2',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);

-- Sink: Print output (goes to TaskManager logs)
CREATE TABLE waiting_time_avg_print (
  Asset_ID STRING,
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  avg_waiting_time DOUBLE
) WITH (
  'connector' = 'print'
);

-- 5-minute tumbling window average per Asset_ID (Processing Time)
INSERT INTO waiting_time_avg_print
SELECT
  Asset_ID,
  TUMBLE_START(pt, INTERVAL '5' MINUTE) AS window_start,
  TUMBLE_END(pt, INTERVAL '5' MINUTE)   AS window_end,
  AVG(Waiting_Time) AS avg_waiting_time
FROM logistics_stream_src
WHERE Asset_ID IS NOT NULL AND Waiting_Time IS NOT NULL
GROUP BY
  Asset_ID,
  TUMBLE(pt, INTERVAL '5' MINUTE);
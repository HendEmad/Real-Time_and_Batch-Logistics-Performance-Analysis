-- Task 4: Store 5-minute tumbling avg Waiting_Time per Asset_ID to filesystem (CSV)

-- Enable checkpointing so filesystem sink commits
SET 'execution.checkpointing.interval' = '5 s';
SET 'parallelism.default' = '1';

-- Kafka source (JSON)
CREATE TABLE logistics_stream_src (
  `Timestamp` STRING,
  `Asset_ID` STRING,
  `Waiting_Time` DOUBLE,
  `Traffic_Status` STRING,
  `Shipment_Status` STRING,
  pt AS PROCTIME()
) WITH (
  'connector' = 'kafka',
  'topic' = 'logistics_stream',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-waitingtime-task4-5m',
  'scan.startup.mode' = 'latest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);

-- Filesystem sink (CSV) -> host mounted folder
CREATE TABLE waiting_time_avg_fs_5m (
  Asset_ID STRING,
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  avg_waiting_time DOUBLE
) WITH (
  'connector' = 'filesystem',
  'path' = 'file:///stream_out/waiting_time_avg_5m',
  'format' = 'csv'
);

-- 5-minute tumbling window average (Processing Time)
INSERT INTO waiting_time_avg_fs_5m
SELECT
  Asset_ID,
  TUMBLE_START(pt, INTERVAL '5' MINUTE) AS window_start,
  TUMBLE_END(pt, INTERVAL '5' MINUTE)   AS window_end,
  AVG(Waiting_Time) AS avg_waiting_time
FROM logistics_stream_src
WHERE Asset_ID IS NOT NULL AND Waiting_Time IS NOT NULL
GROUP BY Asset_ID, TUMBLE(pt, INTERVAL '5' MINUTE);

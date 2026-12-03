-- One row per truck per 10-second window: averages, ML anomaly detection on cargo
-- temperature, and four plain-language risk flags.
CREATE TABLE `truck_state` DISTRIBUTED INTO 1 BUCKETS WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
WITH windowed AS (
  SELECT
    window_start, window_end, window_time, truck_id,
    MAX(origin) AS origin, MAX(destination) AS destination, MAX(cargo_type) AS cargo_type, MAX(customer) AS customer,
    MAX(cargo_value_inr) AS cargo_value_inr, MAX(temp_min_c) AS temp_min_c, MAX(temp_max_c) AS temp_max_c,
    MAX(max_excursion_min) AS max_excursion_min,
    AVG(cargo_temp_c) AS cargo_temp_c, AVG(ambient_temp_c) AS ambient_temp_c,
    MAX(CASE WHEN door_open THEN 1 ELSE 0 END) AS door_open_n,
    AVG(compressor_amps) AS compressor_amps, AVG(speed_kph) AS speed_kph,
    AVG(lat) AS lat, AVG(lon) AS lon,
    MIN(km_to_destination) AS km_to_destination, MIN(eta_destination_min) AS eta_destination_min,
    MAX(nearest_hub) AS nearest_hub, MIN(km_to_hub) AS km_to_hub, MIN(eta_hub_min) AS eta_hub_min
  FROM TABLE(TUMBLE(TABLE `truck_readings`, DESCRIPTOR(event_time), INTERVAL '10' SECOND))
  GROUP BY window_start, window_end, window_time, truck_id
),
anomaly AS (
  SELECT *,
    ML_DETECT_ANOMALIES(cargo_temp_c, window_time,
      JSON_OBJECT('minTrainingSize' VALUE 12, 'maxTrainingSize' VALUE 50, 'confidencePercentage' VALUE 99.99, 'enableStl' VALUE FALSE))
      OVER (PARTITION BY truck_id ORDER BY window_time RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS temp_result
  FROM windowed
),
flagged AS (
  SELECT *,
    CASE WHEN temp_result.is_anomaly AND temp_result.actual_value > temp_result.upper_bound THEN true ELSE false END AS temp_anomaly,
    (cargo_temp_c > temp_max_c OR cargo_temp_c < temp_min_c) AS out_of_range,
    (door_open_n = 1) AS door_open,
    (compressor_amps < 3.0) AS cooling_fault
  FROM anomaly
)
SELECT
  truck_id, window_end AS window_end_time,
  origin, destination, cargo_type, customer, cargo_value_inr, temp_min_c, temp_max_c, max_excursion_min,
  ROUND(cargo_temp_c, 2) AS cargo_temp_c, ROUND(ambient_temp_c, 1) AS ambient_temp_c,
  door_open, ROUND(compressor_amps, 2) AS compressor_amps, ROUND(speed_kph, 1) AS speed_kph,
  lat, lon, km_to_destination, eta_destination_min, nearest_hub, km_to_hub, eta_hub_min,
  temp_anomaly, out_of_range, cooling_fault,
  (temp_anomaly OR out_of_range OR door_open OR cooling_fault) AS needs_attention
FROM flagged;

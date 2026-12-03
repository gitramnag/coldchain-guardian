-- Run the agent on every truck_state row that needs attention, and split its answer into columns.
CREATE TABLE `shipment_decisions` DISTRIBUTED INTO 1 BUCKETS WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
SELECT
  ts.truck_id, ts.window_end_time, ts.cargo_type, ts.customer, ts.cargo_value_inr,
  ts.cargo_temp_c, ts.temp_min_c, ts.temp_max_c, ts.compressor_amps, ts.door_open,
  ts.temp_anomaly, ts.out_of_range, ts.cooling_fault,
  ts.eta_destination_min, ts.nearest_hub, ts.eta_hub_min,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Decision:\*{0,2}\s*([^\n]+)', 1)) AS decision,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Risk Level:\*{0,2}\s*([^\n]+)', 1)) AS risk_level,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Situation:\*{0,2}\s*([^\n]+)', 1)) AS situation,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Driver Instruction:\*{0,2}\s*([^\n]+)', 1)) AS driver_instruction,
  NULLIF(TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Customer Message:\*{0,2}\s*([^\n]+)', 1)), 'N/A') AS customer_message,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Reasoning:\*{0,2}\s*([\s\S]+?)$', 1)) AS reasoning,
  CAST(response AS STRING) AS raw_response
FROM (
  -- Filter before the agent call, so the agent runs only on trucks that need attention.
  SELECT * FROM `truck_state` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ WHERE needs_attention
) ts,
LATERAL TABLE(AI_RUN_AGENT(
  `coldchain_guardian_agent`,
  CONCAT(
    'TRUCK ', ts.truck_id, ': ', ts.origin, ' to ', ts.destination, '\n',
    'Cargo: ', ts.cargo_type, ' for ', ts.customer, ', value INR ', CAST(CAST(ts.cargo_value_inr AS BIGINT) AS STRING), '\n',
    'Cargo Temperature: ', CAST(ROUND(ts.cargo_temp_c, 1) AS STRING), 'C (allowed ',
      CAST(ts.temp_min_c AS STRING), ' to ', CAST(ts.temp_max_c AS STRING), 'C)\n',
    'Max Excursion Minutes: ', CAST(ts.max_excursion_min AS STRING), '\n',
    'Outside Temperature: ', CAST(ts.ambient_temp_c AS STRING), 'C\n',
    'Compressor Current: ', CAST(ts.compressor_amps AS STRING), ' A\n',
    'Door Open: ', CAST(ts.door_open AS STRING), '\n',
    'ML Temperature Anomaly: ', CAST(ts.temp_anomaly AS STRING), '\n',
    'Out Of Range: ', CAST(ts.out_of_range AS STRING), '\n',
    'Cooling Fault: ', CAST(ts.cooling_fault AS STRING), '\n',
    'Minutes To Destination: ', CAST(ts.eta_destination_min AS STRING), ' (', CAST(ts.km_to_destination AS STRING), ' km)\n',
    'Nearest Hub: ', ts.nearest_hub, ', Minutes To Hub: ', CAST(ts.eta_hub_min AS STRING),
      ', km_to_hub: ', CAST(ts.km_to_hub AS STRING)
  ),
  MAP['debug', 'true']
));

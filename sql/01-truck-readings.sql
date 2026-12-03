-- Raw sensor feed: `uv run cc-trucks` sends one reading per truck every 2 seconds.
CREATE TABLE IF NOT EXISTS `truck_readings` (
  `truck_id` STRING NOT NULL COMMENT 'Truck identifier, e.g. TRK-01',
  `origin` STRING NOT NULL COMMENT 'Trip start city',
  `destination` STRING NOT NULL COMMENT 'Trip end city',
  `cargo_type` STRING NOT NULL COMMENT 'What the truck carries',
  `customer` STRING NOT NULL COMMENT 'Who receives the cargo',
  `cargo_value_inr` DOUBLE NOT NULL COMMENT 'Value of the load in INR',
  `temp_min_c` DOUBLE NOT NULL COMMENT 'Lowest allowed cargo temperature',
  `temp_max_c` DOUBLE NOT NULL COMMENT 'Highest allowed cargo temperature',
  `max_excursion_min` INT NOT NULL COMMENT 'Minutes the cargo can stay out of range before it is spoiled',
  `cargo_temp_c` DOUBLE NOT NULL COMMENT 'Cargo temperature in Celsius',
  `ambient_temp_c` DOUBLE NOT NULL COMMENT 'Outside temperature in Celsius',
  `door_open` BOOLEAN NOT NULL COMMENT 'Cargo door sensor',
  `compressor_amps` DOUBLE NOT NULL COMMENT 'Refrigeration compressor current; near 0 means the unit is off',
  `speed_kph` DOUBLE NOT NULL COMMENT 'Truck speed',
  `lat` DOUBLE NOT NULL COMMENT 'Latitude',
  `lon` DOUBLE NOT NULL COMMENT 'Longitude',
  `km_to_destination` DOUBLE NOT NULL COMMENT 'Road distance left to the destination',
  `eta_destination_min` INT NOT NULL COMMENT 'Minutes to the destination',
  `nearest_hub` STRING NOT NULL COMMENT 'Nearest cold-storage hub',
  `km_to_hub` DOUBLE NOT NULL COMMENT 'Road distance to the nearest hub; 0 means the truck is at the hub',
  `eta_hub_min` INT NOT NULL COMMENT 'Minutes to the nearest hub',
  `event_time` TIMESTAMP(3) NOT NULL COMMENT 'Reading time',
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND
)
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'connector' = 'confluent',
  'kafka.cleanup-policy' = 'delete',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'kafka.retention.time' = '1 d',
  'scan.bounded.mode' = 'unbounded',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'avro-registry'
);

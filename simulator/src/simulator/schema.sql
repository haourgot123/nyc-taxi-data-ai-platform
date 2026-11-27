-- Source OLTP schema for the simulated taxi app. Idempotent.

CREATE TABLE IF NOT EXISTS public.taxi_zones (
    location_id   integer PRIMARY KEY,
    borough       text,
    zone          text,
    service_zone  text
);

CREATE TABLE IF NOT EXISTS public.trips (
    -- The TLC dataset has no trip id; this PK becomes the Debezium event key
    trip_id                bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    vendor_id              smallint,
    pickup_datetime        timestamp NOT NULL,
    dropoff_datetime       timestamp,
    passenger_count        smallint,
    trip_distance          double precision,
    ratecode_id            smallint,
    store_and_fwd_flag     char(1),
    -- No FK to taxi_zones on purpose: raw data may hold unknown zones, Silver cleans them
    pu_location_id         integer,
    do_location_id         integer,
    payment_type           smallint,
    fare_amount            numeric(12, 2),
    extra                  numeric(12, 2),
    mta_tax                numeric(12, 2),
    tip_amount             numeric(12, 2),
    tolls_amount           numeric(12, 2),
    improvement_surcharge  numeric(12, 2),
    total_amount           numeric(12, 2),
    congestion_surcharge   numeric(12, 2),
    airport_fee            numeric(12, 2),
    -- When the simulated app recorded the trip (append-only: rows are never updated)
    created_at             timestamptz NOT NULL DEFAULT now()
);

-- Used to resume replay from the latest inserted pickup time
CREATE INDEX IF NOT EXISTS trips_pickup_datetime_idx ON public.trips (pickup_datetime);

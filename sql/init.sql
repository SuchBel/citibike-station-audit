create schema if not exists raw;
create schema if not exists ops;

create table if not exists raw.station_status (
    station_id           text        not null,
    polled_at            timestamptz not null,
    last_reported        timestamptz not null,
    feed_updated_at      timestamptz not null,
    num_bikes_available  integer     not null,
    num_ebikes_available integer,
    num_bikes_disabled   integer     not null,
    num_docks_available  integer     not null,
    num_docks_disabled   integer     not null,
    is_installed         boolean     not null,
    is_renting           boolean     not null,
    is_returning         boolean     not null,
    ingested_at          timestamptz not null default now(),
    primary key (station_id, polled_at, last_reported)
);
create index if not exists station_status_station_time on raw.station_status (station_id, feed_updated_at);
create index if not exists station_status_time on raw.station_status (feed_updated_at);

create table if not exists raw.station_information (
    station_id text primary key,
    name       text,
    lat        double precision,
    lon        double precision,
    capacity   integer,
    region_id  text,
    updated_at timestamptz not null default now()
);

create table if not exists raw.dead_letters (
    topic           text        not null,
    kafka_partition integer     not null,
    kafka_offset    bigint      not null,
    reason          text        not null,
    payload         text,
    received_at     timestamptz not null default now(),
    primary key (topic, kafka_partition, kafka_offset)
);

create table if not exists ops.mart_builds (
    built_at      timestamptz not null default now(),
    max_polled_at timestamptz not null
);

create table if not exists ops.alerts (
    raised_at timestamptz not null default now(),
    source    text        not null,
    message   text        not null
);

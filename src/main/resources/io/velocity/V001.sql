CREATE SCHEMA IF NOT EXISTS velocity;

CREATE TABLE IF NOT EXISTS velocity.entity_head (
    tenant text COLLATE "C" NOT NULL CHECK (octet_length(tenant) BETWEEN 1 AND 256),
    entity_type text COLLATE "C" NOT NULL CHECK (octet_length(entity_type) BETWEEN 1 AND 256),
    entity_id text COLLATE "C" NOT NULL CHECK (octet_length(entity_id) BETWEEN 1 AND 256),
    last_seq bigint NOT NULL DEFAULT 0,
    covered_seq bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant, entity_type, entity_id),
    CHECK (0 <= covered_seq AND covered_seq <= last_seq)
);

CREATE TABLE IF NOT EXISTS velocity.contribution (
    tenant text COLLATE "C" NOT NULL,
    entity_type text COLLATE "C" NOT NULL,
    entity_id text COLLATE "C" NOT NULL,
    event_id text COLLATE "C" NOT NULL CHECK (octet_length(event_id) BETWEEN 1 AND 256),
    seq bigint NOT NULL CHECK (seq > 0),
    micros bigint NOT NULL CHECK (micros >= -62135596800000000 AND micros < 253402300800000000),
    currency text COLLATE "C" NOT NULL CHECK (octet_length(currency) BETWEEN 1 AND 256),
    amount bigint,
    failed boolean NOT NULL,
    PRIMARY KEY (tenant, entity_type, entity_id, event_id),
    UNIQUE (tenant, entity_type, entity_id, seq),
    FOREIGN KEY (tenant, entity_type, entity_id) REFERENCES velocity.entity_head
);

CREATE INDEX IF NOT EXISTS contribution_scope_time_seq ON velocity.contribution
    (tenant, entity_type, entity_id, currency, micros, seq);

CREATE TABLE IF NOT EXISTS velocity.tile (
    tenant text COLLATE "C" NOT NULL,
    entity_type text COLLATE "C" NOT NULL,
    entity_id text COLLATE "C" NOT NULL,
    currency text COLLATE "C" NOT NULL CHECK (octet_length(currency) BETWEEN 1 AND 256),
    tile_start bigint NOT NULL CHECK (tile_start % 60000000 = 0),
    failed_only boolean NOT NULL,
    rows bigint NOT NULL CHECK (rows > 0),
    amounts bigint NOT NULL CHECK (amounts BETWEEN 0 AND rows),
    total numeric NOT NULL,
    lo bigint,
    hi bigint,
    PRIMARY KEY (tenant, entity_type, entity_id, currency, tile_start, failed_only),
    FOREIGN KEY (tenant, entity_type, entity_id) REFERENCES velocity.entity_head,
    CHECK ((amounts = 0 AND total = 0 AND lo IS NULL AND hi IS NULL)
        OR (amounts > 0 AND lo IS NOT NULL AND hi IS NOT NULL AND lo <= hi))
);

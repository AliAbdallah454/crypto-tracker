-- Every trade from the Kafka "trades" topic, written by crypto_tracker.processing.trade_archiver.
--
--   psql "postgresql://<user>@localhost:5432/<database>" -f sql/trades.sql
--
-- The table is partitioned by day (UTC): each day's trades live in their own table, e.g.
-- trades_20261205. The archiver creates the partition for a day the first time it sees a trade
-- from it. Removing old data is then instant and frees the disk right away:
--
--   DROP TABLE trades_20261101;

CREATE TABLE IF NOT EXISTS trades (
    symbol       text         NOT NULL,
    event_time   timestamptz  NOT NULL,                       -- when the trade happened
    trade_id     bigint       NOT NULL,                       -- the exchange's id, unique per symbol
    exchange     text         NOT NULL,
    price        numeric      NOT NULL,                       -- exact, no float rounding
    qty          numeric      NOT NULL,
    side         text         NOT NULL CHECK (side IN ('buy', 'sell')),  -- the taker's side
    ingest_time  timestamptz  NOT NULL,                       -- when the producer received it
    written_at   timestamptz  NOT NULL DEFAULT now(),         -- when the archiver inserted it

    -- One row per trade: a trade delivered twice (Kafka is at-least-once) is skipped on insert.
    -- event_time has to be in the key because the table is partitioned by it; that costs
    -- nothing, since a trade id always comes with the same time. Ordered this way, the same
    -- index also serves the usual query: one symbol over a time range.
    PRIMARY KEY (symbol, event_time, trade_id, exchange)
) PARTITION BY RANGE (event_time);

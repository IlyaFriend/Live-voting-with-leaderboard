-- Source of truth. The primary key is what guarantees one vote per user, not Redis.
CREATE TABLE votes (
    user_id       text        PRIMARY KEY,
    contestant_id int         NOT NULL,
    vote_id       uuid        NOT NULL,
    voted_at      timestamptz NOT NULL
);

-- Sharded counters: a vote increments one random shard of its contestant.
-- COUNTER_SHARDS = 1 turns this into one hot row per contestant (scenario #3).
CREATE TABLE counters (
    contestant_id int    NOT NULL,
    shard         int    NOT NULL,
    n             bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (contestant_id, shard)
);

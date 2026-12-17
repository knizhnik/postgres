--
-- Tests for backend-local L1 cache limits (catalog_cache_max_size,
-- relation_cache_max_size) and the shared L2 metadata cache
-- (shared_cache_max_size).
--

-- Verify pg_cache_stats() returns non-negative counters
SELECT catcache_bytes >= 0 AS ok_cbytes,
       relcache_bytes >= 0 AS ok_rbytes,
       shcache_bytes >= 0 AS ok_sbytes
FROM pg_cache_stats();

-- Enable shared L2 cache and tight per-backend L1 limits
ALTER SYSTEM SET shared_cache_max_size = '64MB';
ALTER SYSTEM SET catalog_cache_max_size = '128kB';
ALTER SYSTEM SET relation_cache_max_size = '128kB';
SELECT pg_reload_conf();

-- Reconnect so the new GUC settings are active from session start
\c -

SHOW shared_cache_max_size;
SHOW catalog_cache_max_size;
SHOW relation_cache_max_size;

-- Create a partitioned table with constraints, defaults, and secondary indexes
CREATE TABLE shcache_part (
    id int PRIMARY KEY,
    grp text NOT NULL DEFAULT 'g0' CHECK (length(grp) > 0),
    payload text DEFAULT 'hello'
) PARTITION BY RANGE (id);

DO $$
BEGIN
    FOR i IN 0..19 LOOP
        EXECUTE format(
            'CREATE TABLE shcache_part_%s PARTITION OF shcache_part FOR VALUES FROM (%s) TO (%s)',
            i, i * 10, (i + 1) * 10);
        EXECUTE format(
            'CREATE INDEX shcache_part_%s_grp_idx ON shcache_part_%s (grp)',
            i, i);
    END LOOP;
END $$;

INSERT INTO shcache_part (id, grp)
SELECT g, 'g' || (g % 5) FROM generate_series(0, 199, 5) g;
ANALYZE shcache_part;

-- Warm L2 across all partitions and indexes
SELECT count(*) FROM shcache_part;

-- Temp tables are kept out of L2; exercise that bypass path
CREATE TEMP TABLE shcache_temp_only (x int PRIMARY KEY, y text DEFAULT 'tmp');
INSERT INTO shcache_temp_only VALUES (1, 'local');
SELECT count(*) FROM shcache_temp_only;

-- Fresh connection: cold L1, warm L2 -> partitions and indexes come from L2.
-- The counters are cluster-wide, so only check that they grew.
\c -

SELECT shcache_rel_hits AS b_rh,
       shcache_cat_hits AS b_ch
FROM pg_cache_stats() \gset

SELECT count(*), min(grp), max(payload) FROM shcache_part WHERE id = 75;
SELECT count(*) FROM shcache_part;

SELECT (shcache_rel_hits - :b_rh) >= 60 AS hit_all_partitions_and_indexes,
       (shcache_cat_hits > :b_ch) AS had_l2_cat_hits
FROM pg_cache_stats();

-- Rolled-back DDL must not poison L2
BEGIN;
ALTER TABLE shcache_part ADD COLUMN aborted_col int DEFAULT 99;
SELECT count(aborted_col) FROM shcache_part WHERE id = 15;
ROLLBACK;

\c -
SELECT attname FROM pg_attribute
WHERE attrelid = 'shcache_part'::regclass AND attname = 'aborted_col';
SELECT count(*) FROM shcache_part WHERE id = 15;

-- Committed DDL (ADD COLUMN, DETACH/ATTACH PARTITION) must invalidate L2 immediately
ALTER TABLE shcache_part ADD COLUMN added_col int DEFAULT 7;
ALTER TABLE shcache_part DETACH PARTITION shcache_part_19;

\c -
SELECT count(*), min(added_col), max(added_col) FROM shcache_part;

ALTER TABLE shcache_part ATTACH PARTITION shcache_part_19 FOR VALUES FROM (190) TO (200);

\c -
SELECT count(*) FROM shcache_part;

-- Shrinking shared_cache_max_size triggers CLOCK eviction below the new cap
ALTER SYSTEM SET shared_cache_max_size = '256kB';
SELECT pg_reload_conf();

DO $$
BEGIN
    FOR i IN 20..49 LOOP
        EXECUTE format(
            'CREATE TABLE shcache_part_%s PARTITION OF shcache_part FOR VALUES FROM (%s) TO (%s)',
            i, i * 10, (i + 1) * 10);
    END LOOP;
END $$;

SELECT count(*) FROM shcache_part;
SELECT shcache_bytes <= 262144 AS within_256kb_cap,
       shcache_evictions > 0 AS evicted_some
FROM pg_cache_stats();

-- Setting shared_cache_max_size to 0 frees all entries
ALTER SYSTEM SET shared_cache_max_size = 0;
SELECT pg_reload_conf();

\c -
SELECT count(*) FROM shcache_part;
SELECT shcache_bytes = 0 AS freed_bytes,
       shcache_entries = 0 AS freed_entries
FROM pg_cache_stats();

-- Cleanup and restore GUC defaults
DROP TABLE shcache_part;
ALTER SYSTEM RESET shared_cache_max_size;
ALTER SYSTEM RESET catalog_cache_max_size;
ALTER SYSTEM RESET relation_cache_max_size;
SELECT pg_reload_conf();

--
-- Tests for the backend-local cache limits (catalog_cache_max_size,
-- relation_cache_max_size).  The shared L2 cache (shared_cache_max_size) is
-- cluster-wide, so it is tested in src/test/modules/test_misc instead.
--

-- Verify pg_cache_stats() returns non-negative counters and enforces ACL
SELECT catcache_bytes >= 0 AS ok_cbytes,
       relcache_bytes >= 0 AS ok_rbytes,
       shcache_bytes >= 0 AS ok_sbytes
FROM pg_cache_stats();

CREATE ROLE regress_cachelim_nonsuper;
SET SESSION AUTHORIZATION regress_cachelim_nonsuper;
SELECT count(*) FROM pg_cache_stats();
RESET SESSION AUTHORIZATION;
GRANT pg_read_all_stats TO regress_cachelim_nonsuper;
SET SESSION AUTHORIZATION regress_cachelim_nonsuper;
SELECT count(*) FROM pg_cache_stats();
RESET SESSION AUTHORIZATION;

-- Only superusers may configure L1 eviction limits (PGC_SUSET)
SET SESSION AUTHORIZATION regress_cachelim_nonsuper;
SET catalog_cache_max_size = '64kB';
SET relation_cache_max_size = '64kB';
RESET SESSION AUTHORIZATION;

-- Pass-by-reference keys of negative CatCTup entries must be counted toward
-- catalog_cache_max_size so oversized negative lookups trigger eviction.
SET catalog_cache_max_size = '64kB';
SELECT count(has_parameter_privilege('regress_cachelim_nonsuper',
                                     'cachelim_neg_' || g || repeat('x', 8192),
                                     'SET'))
FROM generate_series(1, 200) g;
SELECT catcache_bytes <= 262144 AS bounded_neg_bytes,
       catcache_evictions > 0 AS evicted_neg_keys
FROM pg_cache_stats();
RESET catalog_cache_max_size;

DROP ROLE regress_cachelim_nonsuper;

-- Tight limits, so that the entries below are evicted and rebuilt
SET catalog_cache_max_size = '128kB';
SET relation_cache_max_size = '128kB';

-- Create a partitioned table with constraints, defaults, and secondary indexes
CREATE TABLE cachelim_part (
    id int PRIMARY KEY,
    grp text NOT NULL DEFAULT 'g0' CHECK (length(grp) > 0),
    payload text DEFAULT 'hello'
) PARTITION BY RANGE (id);

DO $$
BEGIN
    FOR i IN 0..19 LOOP
        EXECUTE format(
            'CREATE TABLE cachelim_part_%s PARTITION OF cachelim_part FOR VALUES FROM (%s) TO (%s)',
            i, i * 10, (i + 1) * 10);
        EXECUTE format(
            'CREATE INDEX cachelim_part_%s_grp_idx ON cachelim_part_%s (grp)',
            i, i);
    END LOOP;
END $$;

INSERT INTO cachelim_part (id, grp)
SELECT g, 'g' || (g % 5) FROM generate_series(0, 199, 5) g;
ANALYZE cachelim_part;

SELECT count(*) FROM cachelim_part;
SELECT count(*), min(grp), max(payload) FROM cachelim_part WHERE id = 75;

CREATE TEMP TABLE cachelim_temp (x int PRIMARY KEY, y text DEFAULT 'tmp');
INSERT INTO cachelim_temp VALUES (1, 'local');
SELECT count(*) FROM cachelim_temp;

-- Rolled-back DDL is not visible after evicted entries are rebuilt
BEGIN;
ALTER TABLE cachelim_part ADD COLUMN aborted_col int DEFAULT 99;
SELECT count(aborted_col) FROM cachelim_part WHERE id = 15;
ROLLBACK;

SELECT * FROM cachelim_part WHERE id = 15;

-- Committed DDL is visible
ALTER TABLE cachelim_part ADD COLUMN added_col int DEFAULT 7;
ALTER TABLE cachelim_part DETACH PARTITION cachelim_part_19;
SELECT count(*), min(added_col), max(added_col) FROM cachelim_part;

ALTER TABLE cachelim_part ATTACH PARTITION cachelim_part_19 FOR VALUES FROM (190) TO (200);
SELECT count(*) FROM cachelim_part;

-- Confirm both L1 limits actually evicted entries during the workload
SELECT catcache_evictions > 0 AS ok_cevict,
       relcache_evictions > 0 AS ok_revict
FROM pg_cache_stats();

DROP TABLE cachelim_part;
DROP TABLE cachelim_temp;
RESET catalog_cache_max_size;
RESET relation_cache_max_size;

-- An optional GiST support procedure that is dropped must not be used by an
-- index built later in the same session, even though the operator class
-- entry was loaded before the drop.
CREATE FUNCTION cachelim_point_fetch(internal) RETURNS internal
    LANGUAGE internal IMMUTABLE STRICT AS 'gist_point_fetch';
CREATE OPERATOR FAMILY cachelim_gist_opf USING gist;
CREATE OPERATOR CLASS cachelim_gist_ops FOR TYPE point USING gist FAMILY cachelim_gist_opf AS
    FUNCTION 1 gist_point_consistent(internal, point, smallint, oid, internal),
    FUNCTION 2 gist_box_union(internal, internal),
    FUNCTION 3 gist_point_compress(internal),
    FUNCTION 5 gist_box_penalty(internal, internal, internal),
    FUNCTION 6 gist_box_picksplit(internal, internal),
    FUNCTION 7 gist_box_same(box, box, internal);
CREATE TABLE cachelim_gist_t (p point);
INSERT INTO cachelim_gist_t SELECT point(g, g) FROM generate_series(1, 50) g;
ALTER OPERATOR FAMILY cachelim_gist_opf USING gist
    ADD FUNCTION 9 (point, point) cachelim_point_fetch(internal);
CREATE INDEX cachelim_gist_idx1 ON cachelim_gist_t USING gist (p cachelim_gist_ops);
ALTER OPERATOR FAMILY cachelim_gist_opf USING gist
    DROP FUNCTION 9 (point, point);
DROP FUNCTION cachelim_point_fetch(internal);
CREATE INDEX cachelim_gist_idx2 ON cachelim_gist_t USING gist (p cachelim_gist_ops);
SELECT count(*) FROM cachelim_gist_t;
DROP TABLE cachelim_gist_t;
DROP OPERATOR CLASS cachelim_gist_ops USING gist;
DROP OPERATOR FAMILY cachelim_gist_opf USING gist;

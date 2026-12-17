# Copyright (c) 2026, PostgreSQL Global Development Group

# Tests for the shared L2 metadata cache (shared_cache_max_size): entries
# published by one session are used by others, rolled-back and committed DDL
# is handled, and changing the limit at reload evicts or frees entries.
# Each safe_psql() call is a new session, so it starts with a cold L1.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('main');
$node->init;
$node->append_conf(
	'postgresql.conf', q{
autovacuum = off
shared_cache_max_size = 64MB
catalog_cache_max_size = 128kB
relation_cache_max_size = 128kB
});
$node->start;

# Set shared_cache_max_size and wait until new sessions see it
sub set_shared_cache_max_size
{
	my ($value) = @_;

	$node->adjust_conf('postgresql.conf', 'shared_cache_max_size', $value);
	$node->reload;
	$node->poll_query_until('postgres',
		"SELECT current_setting('shared_cache_max_size') = '$value'")
	  or die "timed out waiting for shared_cache_max_size = $value";
}

$node->safe_psql(
	'postgres', q{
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
});

# Publish the partitions and their indexes
$node->safe_psql('postgres', 'SELECT count(*) FROM shcache_part');

my $hits_query = q{
SELECT shcache_rel_hits AS b_rh, shcache_cat_hits AS b_ch
FROM pg_cache_stats() \gset
SELECT count(*) FROM shcache_part;
SELECT (shcache_rel_hits - :b_rh) >= 60, shcache_cat_hits > :b_ch
FROM pg_cache_stats();
};

is($node->safe_psql('postgres', $hits_query),
	"40\nt|t", 'new session builds partitions and indexes from L2');

# Temporary tables work with L2 enabled
is( $node->safe_psql(
		'postgres', q{
CREATE TEMP TABLE shcache_temp (x int PRIMARY KEY, y text DEFAULT 'tmp');
INSERT INTO shcache_temp VALUES (1, 'local');
SELECT * FROM shcache_temp;
}),
	'1|local',
	'temporary table');

# Rolled-back DDL must not reach L2
$node->safe_psql(
	'postgres', q{
BEGIN;
ALTER TABLE shcache_part ADD COLUMN aborted_col int DEFAULT 99;
SELECT count(aborted_col) FROM shcache_part WHERE id = 15;
ROLLBACK;
});
is($node->safe_psql('postgres', 'SELECT * FROM shcache_part WHERE id = 15'),
	'15|g0|hello', 'rolled-back ADD COLUMN is not visible');

# Committed DDL must invalidate L2
$node->safe_psql(
	'postgres', q{
ALTER TABLE shcache_part ADD COLUMN added_col int DEFAULT 7;
ALTER TABLE shcache_part DETACH PARTITION shcache_part_19;
});
is( $node->safe_psql(
		'postgres',
		'SELECT count(*), min(added_col), max(added_col) FROM shcache_part'),
	'38|7|7',
	'ADD COLUMN and DETACH PARTITION are visible');

$node->safe_psql('postgres',
	'ALTER TABLE shcache_part ATTACH PARTITION shcache_part_19 FOR VALUES FROM (190) TO (200)'
);
is($node->safe_psql('postgres', 'SELECT count(*) FROM shcache_part'),
	'40', 'ATTACH PARTITION is visible');

# Lowering the limit evicts entries down to it
set_shared_cache_max_size('256kB');
$node->safe_psql(
	'postgres', q{
DO $$
BEGIN
    FOR i IN 20..49 LOOP
        EXECUTE format(
            'CREATE TABLE shcache_part_%s PARTITION OF shcache_part FOR VALUES FROM (%s) TO (%s)',
            i, i * 10, (i + 1) * 10);
    END LOOP;
END $$;
});
is( $node->safe_psql(
		'postgres', q{
SELECT count(*) FROM shcache_part;
SELECT shcache_bytes <= 262144, shcache_evictions > 0 FROM pg_cache_stats();
}),
	"40\nt|t",
	'entries are evicted down to a lowered limit');

# Setting the limit to 0 frees everything
set_shared_cache_max_size('0');
ok( $node->poll_query_until(
		'postgres',
		'SELECT shcache_bytes = 0 AND shcache_entries = 0 FROM pg_cache_stats()'
	),
	'all entries are freed when the limit is set to 0');
is($node->safe_psql('postgres', 'SELECT count(*) FROM shcache_part'),
	'40', 'queries work with L2 disabled');

# And raising it again makes L2 usable again
set_shared_cache_max_size('64MB');
$node->safe_psql('postgres', 'SELECT count(*) FROM shcache_part');
is($node->safe_psql('postgres', $hits_query),
	"40\nt|t", 'L2 is used again after the limit is raised');

$node->stop;

done_testing();

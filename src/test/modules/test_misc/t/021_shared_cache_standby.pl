# Copyright (c) 2026, PostgreSQL Global Development Group

# The shared L2 metadata cache on a hot standby: catalog changes made on the
# primary reach the standby as WAL, which sends the same invalidation
# messages as local DDL, so sessions on the standby must see the new
# definitions even though their entries come from L2.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

# SHCACHE_TEST_LIMIT overrides the L2 size, e.g. to run under a tiny evicting L2.
my $l2_limit = $ENV{SHCACHE_TEST_LIMIT} || '64MB';
my $conf = qq{
autovacuum = off
shared_cache_max_size = $l2_limit
catalog_cache_max_size = 128kB
relation_cache_max_size = 128kB
};

my $primary = PostgreSQL::Test::Cluster->new('primary');
$primary->init(allows_streaming => 1);
$primary->append_conf('postgresql.conf', $conf);
$primary->start;

my $backup = 'backup';
$primary->backup($backup);

my $standby = PostgreSQL::Test::Cluster->new('standby');
$standby->init_from_backup($primary, $backup, has_streaming => 1);
$standby->append_conf('postgresql.conf', $conf);
$standby->start;

sub sync_standby
{
	$primary->wait_for_catchup($standby);
}

sub on_primary_and_wait
{
	my ($sql) = @_;
	$primary->safe_psql('postgres', $sql);
	sync_standby();
}

# Each standby safe_psql() is a fresh session with cold L1, so it fills or
# uses L2.  Run the query twice, so that the second run is served from L2, and
# return the second result; both must agree.
sub standby_query
{
	my ($sql) = @_;
	my $first = $standby->safe_psql('postgres', $sql);
	my $second = $standby->safe_psql('postgres', $sql);
	is($second, $first, "standby: repeated query is consistent: $sql")
	  or diag("first: $first\nsecond: $second");
	return $second;
}

# Verify the standby populates and serves from L2, and stays coherent across DDL.
on_primary_and_wait(
	q{
CREATE TABLE st (id int PRIMARY KEY, v text DEFAULT 'a');
INSERT INTO st SELECT g FROM generate_series(1, 10) g;
CREATE FUNCTION st_f(int) RETURNS text LANGUAGE sql AS $$ SELECT 'int' $$;
CREATE TABLE stp (id int, v text) PARTITION BY RANGE (id);
CREATE TABLE stp_0 PARTITION OF stp FOR VALUES FROM (0) TO (10);
CREATE TABLE stp_1 (id int, v text);
INSERT INTO stp_0 SELECT g, 'p0' FROM generate_series(0, 9) g;
INSERT INTO stp_1 SELECT g, 'p1' FROM generate_series(10, 14) g;
});

is(standby_query('SELECT count(*), min(v) FROM st'), '10|a', 'standby sees table');
is(standby_query('SELECT st_f(1)'), 'int', 'standby sees function');
is(standby_query('SELECT count(*) FROM stp'), '10', 'standby sees partitioned table');

my $stats = $standby->safe_psql('postgres',
	'SELECT shcache_entries, shcache_cat_hits + shcache_rel_hits FROM pg_cache_stats()');
note("standby L2 entries|hits after warm-up: $stats");
my ($sb_entries, $sb_hits) = split(/\|/, $stats);
cmp_ok($sb_entries, '>', 0, 'standby populated shared L2 cache entries');
cmp_ok($sb_hits, '>', 0, 'standby served shared L2 cache hits');

# DDL on the primary must be visible after replay
on_primary_and_wait('ALTER TABLE st ADD COLUMN w int DEFAULT 7');
is(standby_query('SELECT * FROM st WHERE id = 1'), '1|a|7', 'ADD COLUMN reaches the standby');

on_primary_and_wait('CREATE INDEX st_v ON st (v)');
like(
	$standby->safe_psql(
		'postgres',
		q{SET enable_seqscan = off; SET enable_bitmapscan = off;
		  EXPLAIN (COSTS OFF) SELECT * FROM st WHERE v = 'a'}),
	qr/Index Scan using st_v/,
	'CREATE INDEX reaches the standby');

on_primary_and_wait(
	q{CREATE FUNCTION st_f(text) RETURNS text LANGUAGE sql AS $$ SELECT 'text' $$});
is(standby_query(q{SELECT st_f('x')}), 'text', 'function overload reaches the standby');

on_primary_and_wait(
	q{ALTER TABLE stp ATTACH PARTITION stp_1 FOR VALUES FROM (10) TO (20)});
is(standby_query('SELECT count(*) FROM stp'), '15', 'ATTACH PARTITION reaches the standby');

on_primary_and_wait(q{ALTER TABLE stp DETACH PARTITION stp_0});
is(standby_query('SELECT count(*) FROM stp'), '5', 'DETACH PARTITION reaches the standby');

# Rolled-back DDL on the primary leaves the standby unchanged
$primary->safe_psql('postgres',
	q{BEGIN; ALTER TABLE st ADD COLUMN gone int DEFAULT 1; ROLLBACK});
sync_standby();
is(standby_query('SELECT * FROM st WHERE id = 1'), '1|a|7', 'rolled-back DDL is not on the standby');

# Drop and re-create a table with the same name
on_primary_and_wait(
	q{DROP TABLE st; CREATE TABLE st (x text, y text); INSERT INTO st VALUES ('p', 'q')});
is(standby_query('SELECT * FROM st'), 'p|q', 'DROP + CREATE with the same name reaches the standby');

# Many alternating changes, checking the standby after each one from a session
# that stays connected across the change (L1 may hold the old entry) and from
# a fresh session (served from L2)
my $long = $standby->background_psql('postgres');
for my $i (1 .. 15)
{
	on_primary_and_wait("ALTER TABLE st ADD COLUMN c$i int DEFAULT $i");
	my $want = join('|', 'p', 'q', 1 .. $i);
	is($standby->safe_psql('postgres', 'SELECT * FROM st'), $want,
		"column $i: fresh standby session");
	is($long->query_safe('SELECT * FROM st'), $want,
		"column $i: long-lived standby session");
}
ok($long->quit);

# Churn on the primary while standby sessions keep reading
my $reader = $standby->background_psql('postgres');
for my $i (1 .. 10)
{
	$primary->safe_psql('postgres',
		"CREATE TABLE churn_$i (a int); INSERT INTO churn_$i VALUES ($i);
		 ALTER TABLE churn_$i ADD COLUMN b int DEFAULT $i; DROP TABLE IF EXISTS churn_" . ($i - 1));
}
sync_standby();
is($standby->safe_psql('postgres', 'SELECT * FROM churn_10'), '10|10', 'last churn table on the standby');
is($reader->query_safe('SELECT count(*) FROM pg_class WHERE relname ~ $$^churn_$$'), '1',
	'standby sees only the surviving churn table');
ok($reader->quit);

# Routine VACUUM ANALYZE on pg_index must not wipe unrelated standby L2 entries,
# whereas VACUUM FULL pg_index (SHAREDINVALCATALOG_ID) must invalidate standby L2,
# and VACUUM FREEZE pg_index preserves valid cached indcheckxmin / relation state.
on_primary_and_wait(q{
	CREATE TABLE st_idx_freeze (id int PRIMARY KEY, v text);
	CREATE INDEX st_idx_freeze_v_idx ON st_idx_freeze (v);
	INSERT INTO st_idx_freeze VALUES (1, 'z');
});
is(standby_query('SELECT v FROM st_idx_freeze WHERE id = 1'),
	'z', 'standby warms L2 for new table and index');
my $entries_before = $standby->safe_psql('postgres', 'SELECT shcache_entries FROM pg_cache_stats()');
cmp_ok($entries_before, '>', 0, 'standby L2 is populated before VACUUM ANALYZE pg_index');
on_primary_and_wait('VACUUM ANALYZE pg_index');
is($standby->safe_psql('postgres',
	'SELECT shcache_entries >= ' . int($entries_before) . ' FROM pg_cache_stats()'), 't',
	'VACUUM ANALYZE pg_index does not wipe standby L2');
on_primary_and_wait('VACUUM FREEZE pg_index');
is(standby_query('SELECT v FROM st_idx_freeze WHERE id = 1'),
	'z', 'standby query stays valid after VACUUM FREEZE pg_index');
my $invals_before = $standby->safe_psql('postgres', 'SELECT shcache_invals FROM pg_cache_stats()');
on_primary_and_wait('VACUUM FULL pg_index');
cmp_ok($primary->safe_psql('postgres', "SELECT pg_relation_filenode('pg_index')"),
	'!=', 2610, 'VACUUM FULL pg_index changed its relfilenode');
is(standby_query('SELECT v FROM st_idx_freeze WHERE id = 1'),
	'z', 'standby reads after VACUUM FULL pg_index');
my $invals_after = $standby->safe_psql('postgres', 'SELECT shcache_invals FROM pg_cache_stats()');
cmp_ok($invals_after, '>', $invals_before,
	'VACUUM FULL pg_index invalidates standby L2');

# Promote the standby: L2 contents from the recovery period must stay valid
$standby->promote;
is($standby->safe_psql('postgres', 'SELECT * FROM churn_10'), '10|10', 'promoted standby: reads');
$standby->safe_psql('postgres', 'ALTER TABLE churn_10 ADD COLUMN after_promote int DEFAULT 1');
is($standby->safe_psql('postgres', 'SELECT * FROM churn_10'), '10|10|1', 'promoted standby: DDL');

$standby->stop;
$primary->stop;

# Primary with L2 disabled (shared_cache_max_size = 0) must still emit the
# extended relcache invalidations needed by a standby with L2 enabled.
my $primary_off = PostgreSQL::Test::Cluster->new('primary_off');
$primary_off->init(allows_streaming => 1);
$primary_off->append_conf('postgresql.conf', qq{
autovacuum = off
shared_cache_max_size = 0
});
$primary_off->start;
$primary_off->safe_psql('postgres', q{
CREATE TABLE mix_chk (id int, v text);
INSERT INTO mix_chk VALUES (1, 'ok');
ALTER TABLE mix_chk ADD CONSTRAINT mix_chk_pos CHECK (id > 0) NOT VALID;

CREATE TABLE mix_part (id int NOT NULL, v text) PARTITION BY RANGE (id);
CREATE TABLE mix_part_0 PARTITION OF mix_part FOR VALUES FROM (0) TO (100);
CREATE UNIQUE INDEX mix_part_id_idx ON ONLY mix_part (id);
CREATE UNIQUE INDEX mix_part_0_id_idx ON mix_part_0 (id);
ALTER TABLE ONLY mix_part REPLICA IDENTITY USING INDEX mix_part_id_idx;
INSERT INTO mix_part SELECT g, 'v' FROM generate_series(0, 49) g;
});

my $backup_off = 'backup_off';
$primary_off->backup($backup_off);

my $standby_on = PostgreSQL::Test::Cluster->new('standby_on');
$standby_on->init_from_backup($primary_off, $backup_off, has_streaming => 1);
$standby_on->append_conf('postgresql.conf', qq{
autovacuum = off
shared_cache_max_size = $l2_limit
});
$standby_on->start;
$primary_off->wait_for_catchup($standby_on);

# Warm standby L2 across two sessions so both mix_chk and mix_part sit in L2
$standby_on->safe_psql('postgres', q{
SET constraint_exclusion = on;
SELECT count(*) FROM mix_chk WHERE id < 0;
SELECT coalesce(pg_get_replica_identity_index('mix_part')::text, 'none');
});
my $mix_hits_before = $standby_on->safe_psql('postgres',
	'SELECT shcache_rel_hits FROM pg_cache_stats()');
is( $standby_on->safe_psql('postgres', q{
SET constraint_exclusion = on;
EXPLAIN (COSTS OFF) SELECT * FROM mix_chk WHERE id < 0;
}),
	"Seq Scan on mix_chk\n  Filter: (id < 0)",
	'standby sees NOT VALID check constraint before validation');
is( $standby_on->safe_psql('postgres',
		"SELECT coalesce(pg_get_replica_identity_index('mix_part')::text, 'none')"),
	'none',
	'standby sees invalid partitioned REPLICA IDENTITY index before attach');
cmp_ok($standby_on->safe_psql('postgres', 'SELECT shcache_rel_hits FROM pg_cache_stats()'),
	'>', $mix_hits_before,
	'standby hit L2 relcache while primary has L2 disabled');

# Run DDL on the L2-disabled primary: ALTER INDEX ATTACH PARTITION exercises
# the unconditional pg_index->indrelid relcache invalidation path, while
# VALIDATE CONSTRAINT checks end-to-end standby constraint_exclusion coherence
# alongside it (QueueCheckConstraintValidation() invalidates relcache upstream).
$primary_off->safe_psql('postgres', q{
ALTER TABLE mix_chk VALIDATE CONSTRAINT mix_chk_pos;
ALTER INDEX mix_part_id_idx ATTACH PARTITION mix_part_0_id_idx;
});
$primary_off->wait_for_catchup($standby_on);

my $mix_plan_after = $standby_on->safe_psql('postgres', q{
SET constraint_exclusion = on;
EXPLAIN (COSTS OFF) SELECT * FROM mix_chk WHERE id < 0;
});
like($mix_plan_after, qr/One-Time Filter: false/,
	'standby L2 invalidates CHECK constraint metadata on VALIDATE CONSTRAINT from L2-off primary');
is( $standby_on->safe_psql('postgres',
		"SELECT coalesce(pg_get_replica_identity_index('mix_part')::text, 'none')"),
	'mix_part_id_idx',
	'standby L2 invalidates partitioned table rd_replidindex after ATTACH PARTITION from L2-off primary');

$standby_on->stop;
$primary_off->stop;

done_testing();

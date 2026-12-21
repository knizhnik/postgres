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

# Does the standby use L2 at all?  (It is allowed not to, but the result must
# be right either way; report it.)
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

# Promote the standby: L2 contents from the recovery period must stay valid
$standby->promote;
is($standby->safe_psql('postgres', 'SELECT * FROM churn_10'), '10|10', 'promoted standby: reads');
$standby->safe_psql('postgres', 'ALTER TABLE churn_10 ADD COLUMN after_promote int DEFAULT 1');
is($standby->safe_psql('postgres', 'SELECT * FROM churn_10'), '10|10|1', 'promoted standby: DDL');

$standby->stop;
$primary->stop;

done_testing();

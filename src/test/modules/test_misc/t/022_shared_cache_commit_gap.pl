# Copyright (c) 2026, PostgreSQL Global Development Group

# A transaction's commit becomes visible to other backends (in
# ProcArrayEndTransaction, or ProcArrayRemove for 2PC) before its invalidation
# messages are queued (in AtEOXact_Inval / SendSharedInvalidMessages).  A
# backend that starts a catalog lookup in between must still see the committed
# state, as it does without the shared L2 cache, where a backend with a cold
# local cache reads the catalog and finds the commit.  The L2 cache must
# neither serve the entry that the commit is about to invalidate, nor allow a
# concurrent session holding an older CatalogSnapshot to publish its pre-commit
# view into L2 during that window, nor wipe unrelated L2 entries on ordinary
# commits.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

if ($ENV{enable_injection_points} ne 'yes')
{
	plan skip_all => 'Injection points not supported by this build';
}

my $l2_limit = $ENV{SHCACHE_TEST_LIMIT} || '64MB';
my $point = 'commit-before-invalidation';
my $point_2pc = 'twophase-commit-before-invalidation';

my $node = PostgreSQL::Test::Cluster->new('main');
$node->init;
$node->append_conf(
	'postgresql.conf', qq{
autovacuum = off
max_prepared_transactions = 5
shared_cache_max_size = $l2_limit
});
$node->start;

if (!$node->check_extension('injection_points'))
{
	plan skip_all => 'Extension injection_points not installed';
}

$node->safe_psql('postgres', 'CREATE EXTENSION injection_points');

sub set_shared_cache_max_size
{
	my ($value) = @_;

	$node->adjust_conf('postgresql.conf', 'shared_cache_max_size', $value);
	$node->reload;
	$node->poll_query_until('postgres',
		"SELECT current_setting('shared_cache_max_size') = '$value'")
	  or die "timed out waiting for shared_cache_max_size = $value";
}

sub wait_paused
{
	my ($pt) = @_;
	$node->poll_query_until('postgres',
		"SELECT entered > \"left\" FROM injection_points_wait_stats('$pt')")
	  or die "timed out waiting for injection point $pt";
}

sub detach_and_wake
{
	my ($pt) = @_;
	$node->safe_psql('postgres',
		"SELECT injection_points_detach('$pt');
		 SELECT injection_points_wakeup('$pt')");
}

# Result of a query run by a new backend, or the error message if it fails
sub fresh_backend
{
	my ($sql) = @_;
	my ($ret, $stdout, $stderr) = $node->psql('postgres', $sql);
	return $ret == 0 ? $stdout : "ERROR: $stderr" =~ s/\s+$//r;
}

sub run_scenario
{
	my ($tag, $limit) = @_;
	my $old = "gap_${tag}_old";
	my $new = "gap_${tag}_new";
	my $keep = "gap_${tag}_keep";

	set_shared_cache_max_size($limit);

	$node->safe_psql(
		'postgres', qq{
CREATE FUNCTION $old() RETURNS int LANGUAGE sql AS 'SELECT 1';
CREATE FUNCTION $keep() RETURNS int LANGUAGE sql AS 'SELECT 42';
});

	# Fill L2 with what the committing transaction is going to change, plus an
	# unrelated function that must remain cached across the commit.
	$node->safe_psql('postgres', "SELECT $old(), $keep()");
	$node->psql('postgres', "SELECT $new()");

	# Session B establishes a transaction and CatalogSnapshot *before* A
	# commits, while keeping its own local catcache for $old cold by opening a
	# fresh session that touches pg_class only.
	my $older = $node->background_psql('postgres');
	$older->query_safe(q{
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT count(*) FROM pg_class WHERE relname = 'pg_proc';
});

	# A commits DDL and pauses after the commit is visible, before it
	# queues the invalidations
	my $s = $node->background_psql('postgres');
	my $pid = $s->query_safe('SELECT pg_backend_pid()');
	$s->query_until(
		qr/started/, qq{\\echo started
BEGIN;
SELECT injection_points_set_local();
SELECT injection_points_attach('$point', 'wait');
CREATE OR REPLACE FUNCTION $old() RETURNS int LANGUAGE sql AS 'SELECT 2';
CREATE FUNCTION $new() RETURNS int LANGUAGE sql AS 'SELECT 3';
COMMIT;
});
	wait_paused($point);

	# The commit is visible in the catalog
	is( $node->safe_psql(
			'postgres', "SELECT count(*) FROM pg_proc WHERE proname = '$new'"),
		'1',
		"limit $limit: the paused commit is visible in the catalog");

	# Have the pre-commit snapshot session miss on $old during the gap; it must
	# not be able to publish its pre-commit view into L2.
	$older->query_safe(
		"SELECT proname FROM pg_proc WHERE proname = '$old'");
	$older->query_safe("SELECT '$old'::regproc::oid");

	is(fresh_backend("SELECT $old()"), '2',
		"limit $limit: new backend sees the function replaced by the visible commit"
	);
	is(fresh_backend("SELECT $new()"), '3',
		"limit $limit: new backend sees the function created by the visible commit"
	);

	$older->query_safe('COMMIT');
	ok($older->quit, "limit $limit: older session quit cleanly");

	# Let the commit finish; detach first, so that A's later commits do not
	# pause as well
	detach_and_wake($point);
	$s->query_safe('SELECT 1');
	eval { $s->quit };
	$node->poll_query_until('postgres',
		"SELECT count(*) = 0 FROM pg_stat_activity WHERE pid = $pid")
	  or die "backend $pid did not exit";

	is(fresh_backend("SELECT $old()"), '2',
		"limit $limit: replaced function after the commit finished");
	is(fresh_backend("SELECT $new()"), '3',
		"limit $limit: created function after the commit finished");

	if ($limit ne '0')
	{
		my $hits_before = $node->safe_psql('postgres',
			'SELECT shcache_cat_hits FROM pg_cache_stats()');
		is(fresh_backend("SELECT $keep()"), '42',
			"limit $limit: unrelated function still returns 42");
		my $hits_after = $node->safe_psql('postgres',
			'SELECT shcache_cat_hits FROM pg_cache_stats()');
		cmp_ok($hits_after, '>', $hits_before,
			"limit $limit: ordinary DDL commit did not wipe unrelated L2 entries"
		);
	}
}

sub run_2pc_scenario
{
	my ($tag, $limit) = @_;
	my $fn = "gap2pc_${tag}_fn";

	set_shared_cache_max_size($limit);

	$node->safe_psql('postgres',
		"CREATE FUNCTION $fn() RETURNS int LANGUAGE sql AS 'SELECT 10'");
	$node->safe_psql('postgres', "SELECT $fn()");

	$node->safe_psql(
		'postgres', qq{
BEGIN;
CREATE OR REPLACE FUNCTION $fn() RETURNS int LANGUAGE sql AS 'SELECT 20';
PREPARE TRANSACTION 'gxid_$tag';
});

	# Before COMMIT PREPARED, fresh backend still sees 10
	is(fresh_backend("SELECT $fn()"), '10',
		"2pc limit $limit: prepared-only change not yet visible");

	my $s = $node->background_psql('postgres');
	my $pid = $s->query_safe('SELECT pg_backend_pid()');
	$s->query_until(
		qr/started/, qq{\\echo started
SELECT injection_points_set_local();
SELECT injection_points_attach('$point_2pc', 'wait');
COMMIT PREPARED 'gxid_$tag';
});
	wait_paused($point_2pc);

	is(fresh_backend("SELECT $fn()"), '20',
		"2pc limit $limit: new backend sees function replaced during COMMIT PREPARED gap"
	);

	detach_and_wake($point_2pc);
	$s->query_safe('SELECT 1');
	eval { $s->quit };
	$node->poll_query_until('postgres',
		"SELECT count(*) = 0 FROM pg_stat_activity WHERE pid = $pid")
	  or die "backend $pid did not exit";

	is(fresh_backend("SELECT $fn()"), '20',
		"2pc limit $limit: replaced function after COMMIT PREPARED finished");
}

# Control: without L2 the lookups find the commit
run_scenario('ctl', '0');
run_2pc_scenario('ctl', '0');

# With L2
run_scenario('l2', $l2_limit);
run_2pc_scenario('l2', $l2_limit);

done_testing();

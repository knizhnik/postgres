# Copyright (c) 2026, PostgreSQL Global Development Group

# Crash-recovery tests for the shared L2 metadata cache, using injection
# points and SIGKILL (kill -9):
#
# - killing a backend while it owns a LOADING stub leaves recovery to
#   re-initialize shared memory cleanly so L2 repopulates and serves hits;
# - killing a committer inside commit-before-invalidation leaves recovery to
#   re-initialize L2 with inval_gap_count == 0, with the committed DDL visible
#   and L2 serving hits normally.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

if ($ENV{enable_injection_points} ne 'yes')
{
	plan skip_all => 'Injection points not supported by this build';
}

# SHCACHE_TEST_LIMIT overrides the L2 size, e.g. to run under a tiny evicting L2.
my $l2_limit = $ENV{SHCACHE_TEST_LIMIT} || '64MB';

my $node = PostgreSQL::Test::Cluster->new('main');
$node->init;
$node->append_conf(
	'postgresql.conf', qq{
autovacuum = off
shared_cache_max_size = $l2_limit
catalog_cache_max_size = 128kB
relation_cache_max_size = 128kB
restart_after_crash = on
});
$node->start;

if (!$node->check_extension('injection_points'))
{
	plan skip_all => 'Extension injection_points not installed';
}

$node->safe_psql('postgres', 'CREATE EXTENSION injection_points');

sub cache_misses
{
	return $node->safe_psql('postgres',
		'SELECT shcache_cat_misses + shcache_rel_misses FROM pg_cache_stats()'
	);
}

sub session_misses
{
	my ($sql) = @_;
	my $before = cache_misses();
	$node->safe_psql('postgres', $sql);
	return cache_misses() - $before;
}

sub set_shared_cache_max_size
{
	my ($value) = @_;

	$node->adjust_conf('postgresql.conf', 'shared_cache_max_size', $value);
	$node->reload;
	$node->poll_query_until('postgres',
		"SELECT current_setting('shared_cache_max_size') = '$value'")
	  or die "timed out waiting for shared_cache_max_size = $value";
}

sub flush_l2
{
	set_shared_cache_max_size('0');
	$node->poll_query_until('postgres',
		'SELECT shcache_entries = 0 FROM pg_cache_stats()')
	  or die 'L2 was not emptied';
	set_shared_cache_max_size($l2_limit);
}

sub wait_paused
{
	my ($pt) = @_;
	$node->poll_query_until('postgres',
		"SELECT entered > \"left\" FROM injection_points_wait_stats('$pt')")
	  or die "timed out waiting for injection point $pt";
}

# Control: a warm session's baseline miss count
$node->safe_psql('postgres', q{CREATE TABLE ctl_t (a int PRIMARY KEY, b text DEFAULT 'c')});
$node->safe_psql('postgres', q{INSERT INTO ctl_t VALUES (0)});
$node->safe_psql('postgres', 'SELECT * FROM ctl_t');
my $control = session_misses('SELECT * FROM ctl_t');
note("a warm session has $control misses");

# ---------------------------------------------------------------------------
# 1. kill -9 of a backend that owns a LOADING stub: crash recovery
#    re-initializes L2 cleanly.

$node->safe_psql('postgres',
	q{CREATE TABLE crash_t (a int PRIMARY KEY, b text DEFAULT 'y')});
$node->safe_psql('postgres', q{INSERT INTO crash_t VALUES (2)});
flush_l2();

my $crasher = $node->background_psql('postgres');
my $crash_pid = $crasher->query_safe('SELECT pg_backend_pid()');
$crasher->query_safe("SELECT injection_points_set_local()");
$crasher->query_safe("SELECT injection_points_attach('shcache-load-started', 'wait')");
$crasher->query_until(qr/started/, "\\echo started\nSELECT * FROM crash_t;\n");
wait_paused('shcache-load-started');

my $log_offset = -s $node->logfile;
PostgreSQL::Test::Utils::system_log('pg_ctl', 'kill', 'KILL', $crash_pid);
$node->wait_for_log(qr/all server processes terminated; reinitializing/,
	$log_offset);
$node->poll_query_until('postgres', 'SELECT true')
  or die 'server did not restart';
eval { $crasher->quit };

is($node->safe_psql('postgres', 'SELECT * FROM crash_t'),
	'2|y', 'server works after a backend crash with a stub in L2');
is( $node->safe_psql(
		'postgres', 'SELECT shcache_entries > 0 FROM pg_cache_stats()'),
	't', 'L2 is repopulated after crash recovery');
$node->safe_psql('postgres', 'SELECT * FROM crash_t');
is(session_misses('SELECT * FROM crash_t'), $control,
	'L2 serves entries after crash recovery');

# ---------------------------------------------------------------------------
# 2. SIGKILL (kill -9) of a committer paused inside commit-before-invalidation:
#    crash recovery re-initializes L2 cleanly with inval_gap_count == 0.

$node->safe_psql(
	'postgres', q{
CREATE TABLE gap_sigkill_tbl (a int);
INSERT INTO gap_sigkill_tbl VALUES (1);
});
my $sigkill_writer = $node->background_psql('postgres');
my $sigkill_pid = $sigkill_writer->query_safe('SELECT pg_backend_pid()');
$sigkill_writer->query_until(
	qr/sigkill_ready/, qq{\\echo sigkill_ready
BEGIN;
SELECT injection_points_set_local();
SELECT injection_points_attach('commit-before-invalidation', 'wait');
ALTER TABLE gap_sigkill_tbl ADD COLUMN after_sigkill int DEFAULT 88;
COMMIT;
});
wait_paused('commit-before-invalidation');

$log_offset = -s $node->logfile;
PostgreSQL::Test::Utils::system_log('pg_ctl', 'kill', 'KILL', $sigkill_pid);
$node->wait_for_log(qr/all server processes terminated; reinitializing/,
	$log_offset);
$node->poll_query_until('postgres', 'SELECT true')
  or die 'server did not restart after SIGKILL inside inval gap';
eval { $sigkill_writer->quit };

is($node->safe_psql('postgres', 'SELECT a, after_sigkill FROM gap_sigkill_tbl'),
	'1|88', 'committed DDL visible after SIGKILL inside inval gap');
my $hits_post_kill_b4 = $node->safe_psql('postgres',
	'SELECT shcache_rel_hits FROM pg_cache_stats()');
is($node->safe_psql('postgres', 'SELECT a, after_sigkill FROM gap_sigkill_tbl'),
	'1|88', 'second lookup after SIGKILL recovery');
my $hits_post_kill_af = $node->safe_psql('postgres',
	'SELECT shcache_rel_hits FROM pg_cache_stats()');
cmp_ok($hits_post_kill_af, '>', $hits_post_kill_b4,
	'L2 serves hits normally after SIGKILL inside inval gap');

$node->stop;

done_testing();

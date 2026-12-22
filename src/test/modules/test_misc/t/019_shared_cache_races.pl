# Copyright (c) 2026, PostgreSQL Global Development Group

# Race tests for the shared L2 metadata cache, using injection points:
#
# - a backend that is terminated or crashes while it owns a LOADING stub
#   must not leave the stub behind;
# - an entry built from data that was invalidated while the load was in
#   flight must not be published, whatever the position of the DDL relative
#   to the individual loads of a query, including when the invalidation queue
#   overflows meanwhile.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(usleep);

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

# Run DDL from another session, failing instead of hanging on a lock held by
# a paused backend.  With $wrap_xact, the statements run in one transaction:
# entries a session builds inside the transaction that created the objects are
# not published, so the objects stay cold in L2.
my $wrap_xact = 0;

sub ddl
{
	my ($sql) = @_;
	$sql = "BEGIN; $sql; COMMIT" if $wrap_xact;
	return $node->safe_psql('postgres',
		"SET lock_timeout = '20s'; SET statement_timeout = '60s'; $sql");
}

sub cache_misses
{
	return $node->safe_psql('postgres',
		'SELECT shcache_cat_misses + shcache_rel_misses FROM pg_cache_stats()'
	);
}

# Number of L2 misses of one fresh session running the query.  A session has a
# few misses of entries that are never published (e.g. negative ones), so
# compare with a control rather than with zero.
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

# Empty L2, so that the next session misses on everything
sub flush_l2
{
	set_shared_cache_max_size('0');
	$node->poll_query_until('postgres',
		'SELECT shcache_entries = 0 FROM pg_cache_stats()')
	  or die 'L2 was not emptied';
	set_shared_cache_max_size($l2_limit);
}

# Start a session that pauses at the given injection point.
sub paused_session
{
	my ($point) = @_;
	my $s = $node->background_psql('postgres');
	my $pid = $s->query_safe('SELECT pg_backend_pid()');
	$s->query_safe(
		"SELECT injection_points_set_local();
		 SELECT injection_points_attach('$point', 'wait');");
	return ($s, $pid);
}

# Number of waits on the injection point that have started and finished.
# They are updated exactly when a wait begins and ends, unlike the wait event
# in pg_stat_activity, which a woken backend keeps showing until it notices the
# wakeup (up to the back-off limit of the injection point wait loop).
sub wait_stats
{
	my ($point) = @_;
	my $r = $node->safe_psql('postgres',
		"SELECT entered, \"left\" FROM injection_points_wait_stats('$point')");
	return split(/\|/, $r);
}

# Wait until the backend is paused at the point (return 1) or has finished
# the given query (return 0).  An idle backend only counts as finished if its
# last query is the awaited one, since the query may not have started yet.
#
# A pause is a wait that has started and not finished, so a backend that was
# woken but has not yet left the wait does not count.  Callers that wake a
# backend must use wake(), which returns only after the wait has finished.
sub wait_paused
{
	my ($pid, $point, $query) = @_;
	my $qlit = $query =~ s/'/''/gr;
	my $q = "SELECT CASE WHEN wait_event = '$point' THEN 't'
	                     WHEN state = 'idle' AND query = '$qlit' THEN 'f' END
	         FROM pg_stat_activity WHERE pid = $pid";
	for (1 .. 600)
	{
		my ($entered, $left) = wait_stats($point);
		my $r = $node->safe_psql('postgres', $q);
		return 1 if $r eq 't' && $entered > $left;
		return 0 if $r eq 'f';
		usleep(50_000);
	}
	die "timed out waiting for backend $pid at $point";
}

# Close a session and wait until its backend is gone: a backend that exits
# detaches the injection points it attached locally, by name, which would race
# with the next session attaching the same point.
sub end_session
{
	my ($s, $pid) = @_;
	eval { $s->quit };
	$node->poll_query_until('postgres',
		"SELECT count(*) = 0 FROM pg_stat_activity WHERE pid = $pid")
	  or die "backend $pid did not exit";
}

sub detach_point
{
	my ($point) = @_;
	# may already be detached by the exit of the attaching backend
	$node->psql('postgres', "SELECT injection_points_detach('$point')");
}

# Wake the backend waiting at the point, and return once it has left the wait.
# Only one backend may be waiting at the point.
sub wake
{
	my ($point) = @_;
	my (undef, $left_before) = wait_stats($point);

	$node->safe_psql('postgres',
		"SELECT injection_points_wakeup('$point')");

	for (1 .. 600)
	{
		my (undef, $left) = wait_stats($point);
		return if $left > $left_before;
		usleep(50_000);
	}
	die "backend did not leave the wait at $point after wakeup";
}

# ---------------------------------------------------------------------------
# A backend terminated while it owns a LOADING stub must not block publication
# of the entry afterwards.

# Control: an identical table loaded twice without any kill
sub make_table
{
	my ($t) = @_;
	$node->safe_psql('postgres',
		"CREATE TABLE $t (a int PRIMARY KEY, b text DEFAULT 'x'); INSERT INTO $t VALUES (1)");
}
make_table('ctl_t');
make_table('kill_t');
make_table('cancel_t');
flush_l2();
$node->safe_psql('postgres', 'SELECT * FROM ctl_t');
my $control = session_misses('SELECT * FROM ctl_t');
note("a warm session has $control misses");

my ($victim, $victim_pid) = paused_session('shcache-load-started');
$victim->query_until(qr/started/, "\\echo started\nSELECT * FROM kill_t;\n");
ok(wait_paused($victim_pid, 'shcache-load-started', 'SELECT * FROM kill_t;'),
	'loader is paused with its stub visible');

# Others are not blocked by the stub (they wait a bounded time, then load
# for themselves)
is($node->safe_psql('postgres', 'SELECT * FROM kill_t'),
	'1|x', 'other session is not blocked by the paused loader');

$node->safe_psql('postgres', "SELECT pg_terminate_backend($victim_pid)");
$node->poll_query_until('postgres',
	"SELECT count(*) = 0 FROM pg_stat_activity WHERE pid = $victim_pid")
  or die 'victim did not exit';
eval { $victim->quit };

# The first session after the loader's death publishes the entry (a leftover
# stub would make it bypass), and the next one finds everything in L2.
$node->safe_psql('postgres', 'SELECT * FROM kill_t');
is(session_misses('SELECT * FROM kill_t'), $control,
	'entries owned by a terminated loader are published by the next loader');

# A paused loader that is canceled by pg_cancel_backend()
flush_l2();
$node->safe_psql('postgres', 'SELECT * FROM ctl_t');
$control = session_misses('SELECT * FROM ctl_t');
my ($canceler, $cancel_pid) = paused_session('shcache-load-started');
# Survive the error, so that the transaction-abort path releases the stub
$canceler->query_safe('\set ON_ERROR_STOP off');
$canceler->query_until(qr/started/,
	"\\echo started\nSELECT * FROM cancel_t;\n");
ok(wait_paused($cancel_pid, 'shcache-load-started', 'SELECT * FROM cancel_t;'),
	'second loader is paused');
$node->safe_psql('postgres', "SELECT pg_cancel_backend($cancel_pid)");
$node->poll_query_until('postgres',
	"SELECT state = 'idle' FROM pg_stat_activity WHERE pid = $cancel_pid")
  or die 'canceled backend did not become idle';
# The session is still alive and can use L2 itself
$node->safe_psql('postgres',
	"SELECT injection_points_detach('shcache-load-started')");
$canceler->query('SELECT 1');    # collects the cancellation error
$canceler->{stderr} = '';
is($canceler->query_safe('SELECT count(*) FROM cancel_t'),
	'1', 'canceled session still works');
$node->safe_psql('postgres', 'SELECT * FROM cancel_t');
is(session_misses('SELECT * FROM cancel_t'), $control,
	'entries owned by a canceled loader are published');
eval { $canceler->quit };

# ---------------------------------------------------------------------------
# kill -9 of a backend that owns a stub: crash recovery re-initializes the
# cache.

$node->safe_psql('postgres',
	q{CREATE TABLE crash_t (a int PRIMARY KEY, b text DEFAULT 'y')});
$node->safe_psql('postgres', q{INSERT INTO crash_t VALUES (2)});
flush_l2();
my ($crasher, $crash_pid) = paused_session('shcache-load-started');
$crasher->query_until(qr/started/, "\\echo started\nSELECT * FROM crash_t;\n");
ok(wait_paused($crash_pid, 'shcache-load-started', 'SELECT * FROM crash_t;'),
	'second loader is paused with its stub visible');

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

# The restart reset the extension's state, so create it again if needed
$node->safe_psql('postgres',
	'CREATE EXTENSION IF NOT EXISTS injection_points');

# ---------------------------------------------------------------------------
# A load that is in flight while a conflicting DDL commits must not publish
# its stale data.  For each DDL type, pause a loader before it publishes
# its n-th entry, run the DDL, and let it continue.  A fresh session must see
# the DDL's effect.
#
# The DDLs are limited to those that do not conflict with the AccessShareLock
# held by the paused query.

my $point = 'shcache-before-publish';

my @cases = (
	{
		name => 'CREATE INDEX',
		setup => sub {
			my $t = shift;
			ddl("CREATE TABLE $t (id int PRIMARY KEY, k int, v text);
			     INSERT INTO $t SELECT g, g % 50, 'v' FROM generate_series(1, 500) g;
			     ANALYZE $t");
		},
		query => sub { my $t = shift; "SELECT count(*) FROM $t WHERE k = 5" },
		do_ddl => sub { my $t = shift; ddl("CREATE INDEX ${t}_k ON $t (k)") },
		check => sub {
			my $t = shift;
			return $node->safe_psql(
				'postgres',
				"SET enable_seqscan = off; SET enable_bitmapscan = off;
				 EXPLAIN (COSTS OFF) SELECT * FROM $t WHERE k = 5") =~
			  /Index Scan using ${t}_k/ ? 'ok' : 'stale';
		},
	},
	{
		name => 'CREATE TRIGGER',
		setup => sub {
			my $t = shift;
			ddl("CREATE TABLE $t (id int PRIMARY KEY, k int);
			     CREATE TABLE ${t}_log (n int);
			     CREATE FUNCTION ${t}_fn() RETURNS trigger LANGUAGE plpgsql AS
			       \$\$ BEGIN INSERT INTO ${t}_log VALUES (NEW.id); RETURN NEW; END \$\$");
		},
		query => sub { my $t = shift; "SELECT count(*) FROM $t" },
		do_ddl => sub {
			my $t = shift;
			ddl("CREATE TRIGGER ${t}_trg AFTER INSERT ON $t
			     FOR EACH ROW EXECUTE FUNCTION ${t}_fn()");
		},
		check => sub {
			my $t = shift;
			$node->safe_psql('postgres', "INSERT INTO $t VALUES (1, 1)");
			return $node->safe_psql('postgres',
				"SELECT count(*) FROM ${t}_log") eq '1' ? 'ok' : 'stale';
		},
	},
	{
		name => 'CREATE FUNCTION overload',
		setup => sub {
			my $t = shift;
			ddl("CREATE FUNCTION ${t}_f(int) RETURNS text LANGUAGE sql AS 'SELECT ''int''';");
		},
		query => sub { my $t = shift; "SELECT ${t}_f(1)" },
		do_ddl => sub {
			my $t = shift;
			ddl("CREATE FUNCTION ${t}_f(text) RETURNS text LANGUAGE sql AS 'SELECT ''text''';");
		},
		check => sub {
			my $t = shift;
			my ($ret, $out, $err) =
			  $node->psql('postgres', "SELECT ${t}_f('x')");
			return $ret == 0 && $out eq 'text' ? 'ok' : 'stale';
		},
	},
	{
		name => 'ATTACH PARTITION',
		setup => sub {
			my $t = shift;
			ddl("CREATE TABLE $t (id int, v text) PARTITION BY RANGE (id);
			     CREATE TABLE ${t}_p0 PARTITION OF $t FOR VALUES FROM (0) TO (100);
			     CREATE TABLE ${t}_p1 (id int, v text);
			     INSERT INTO ${t}_p0 SELECT g, 'a' FROM generate_series(0, 99) g;
			     INSERT INTO ${t}_p1 SELECT g, 'b' FROM generate_series(100, 149) g");
		},
		query => sub { my $t = shift; "SELECT count(*) FROM $t" },
		do_ddl => sub {
			my $t = shift;
			ddl("ALTER TABLE $t ATTACH PARTITION ${t}_p1 FOR VALUES FROM (100) TO (200)");
		},
		check => sub {
			my $t = shift;
			return $node->safe_psql('postgres', "SELECT count(*) FROM $t") eq
			  '150' ? 'ok' : 'stale';
		},
	},
);

# $extra, if set, is run after the DDL and before the loader continues.  With
# $drain, a new session does L2 lookups in between, which makes L2 process the
# DDL's invalidation messages before the paused loader publishes: only then
# do the load-time stamp and epoch checks matter, rather than the messages
# still being in the queue when the next reader drains it.
sub run_race
{
	my ($case, $n, $extra, $drain) = @_;
	my $t = sprintf('race_%s_%d', ($case->{name} =~ s/\W+/_/gr), $n);
	$t = lc($t) . ($extra ? '_x' : '') . ($drain ? '_d' : '');

	$wrap_xact = 1;
	$case->{setup}->($t);
	$wrap_xact = 0;
	my ($s, $pid) = paused_session($point);

	my $qtext = $case->{query}->($t) . ';';
	$s->query_until(qr/started/, "\\echo started\n$qtext\n");

	# Skip the first $n - 1 stops: this positions the DDL at the n-th load
	my $reached = 1;
	for my $i (1 .. $n)
	{
		if (!wait_paused($pid, $point, $qtext))
		{
			$reached = 0;
			last;
		}
		last if $i == $n;
		wake($point);
		usleep(50_000);
	}

	if (!$reached)
	{
		$s->query_safe('SELECT 1');
		detach_point($point);
		end_session($s, $pid);
		return 0;
	}

	$case->{do_ddl}->($t);
	$extra->($t) if $extra;
	$node->safe_psql('postgres', 'SELECT count(*) FROM pg_class WHERE relname = $$x$$')
	  if $drain;

	# Let the loader finish, now and for all further loads
	detach_point($point);
	wake($point);
	$s->query_safe('SELECT 1');

	is($case->{check}->($t), 'ok',
		"$case->{name}: DDL during load $n is visible to a new session"
		  . ($extra ? ' (after queue overflow)' : ''));
	end_session($s, $pid);
	return 1;
}

foreach my $case (@cases)
{
	foreach my $drain (0, 1)
	{
		my $n = 1;
		while (run_race($case, $n, undef, $drain))
		{
			$n++;
			last if $n > 40;
		}
		cmp_ok($n, '>', 1, "$case->{name}: loads were paused at least once");
		note("$case->{name} (drain=$drain): $n stops");
	}
}

# Same, but overflow the shared invalidation queue while the loader is
# paused, so that the L2 consumer and the loader both get reset
my $overflow = sub {
	my $sql = join("\n", map { "CREATE TABLE ov_junk (i int); DROP TABLE ov_junk;" } 1 .. 600);
	ddl($sql);
};
foreach my $case (@cases)
{
	foreach my $n (1, 2, 3)
	{
		last unless run_race($case, $n, $overflow);
	}
}

# ---------------------------------------------------------------------------
# When DSM segment growth fails (e.g. /dev/shm ENOSPC or max DSM segments),
# L2 load/publish degrades cleanly to L1 without failing the query.

$node->safe_psql('postgres', q{
CREATE TABLE dsm_fail_tbl (id int PRIMARY KEY, v text DEFAULT 'ok') PARTITION BY RANGE (id);
DO $$
BEGIN
    FOR i IN 0..39 LOOP
        EXECUTE format('CREATE TABLE dsm_fail_p_%s PARTITION OF dsm_fail_tbl FOR VALUES FROM (%s) TO (%s)', i, i * 10, (i + 1) * 10);
        EXECUTE format('CREATE INDEX dsm_fail_p_%s_v_idx ON dsm_fail_p_%s (v)', i, i);
    END LOOP;
END $$;
INSERT INTO dsm_fail_tbl SELECT g * 10, 'ok' FROM generate_series(0, 39) g;
});
# Keep $stats_sess attached to shcache_dsa across disable checks so
# pg_cache_stats() reports dsa_get_total_size(shcache_dsa) (262144 once
# trimmed) instead of 0 from an unattached fresh session.
my $stats_sess = $node->background_psql('postgres');
cmp_ok(
	$stats_sess->query_safe('SELECT shcache_dsa_bytes FROM pg_cache_stats()'),
	'>=', 262144,
	'persistent stats session attached to shcache_dsa before dsm-create-fail test');
set_shared_cache_max_size('0');
is( $stats_sess->query_safe(
		'SELECT shcache_bytes, shcache_entries, shcache_dsa_bytes FROM pg_cache_stats()'
	),
	'0|0|262144',
	'L2 drains to in-place DSA segment before dsm-create-fail test');
$node->safe_psql('postgres', "SELECT injection_points_attach('dsm-create-fail', 'notice')");
set_shared_cache_max_size($l2_limit);
is($node->safe_psql('postgres', 'SELECT count(*) FROM dsm_fail_tbl'),
	'40', 'query succeeds when DSM segment creation fails during L2 publish');
is($node->safe_psql('postgres', 'SELECT shcache_dsa_bytes FROM pg_cache_stats()'),
	'262144', 'no external DSM segments allocated while dsm-create-fail is attached');
$node->safe_psql('postgres', "SELECT injection_points_detach('dsm-create-fail')");
is($node->safe_psql('postgres', 'SELECT count(*) FROM dsm_fail_tbl'),
	'40', 'query succeeds after dsm-create-fail is detached');
cmp_ok($node->safe_psql('postgres', 'SELECT shcache_dsa_bytes FROM pg_cache_stats()'),
	'>', 262144,
	'external DSM segments grow again after dsm-create-fail is detached');

# ---------------------------------------------------------------------------
# Disabling L2 (shared_cache_max_size > 0 -> 0) while a backend holds an
# in-flight LOADING stub must still release external DSM segments both when
# the loader is canceled (dead stub left after ShCacheEnforceLimit ran) and
# when it finishes cleanly; and SharedCacheAbortLoadOnError() must not wait
# at shcache-before-publish inside PG_CATCH.

$node->safe_psql('postgres', q{
BEGIN;
DO $$
BEGIN
    FOR i IN 0..149 LOOP
        EXECUTE format('CREATE TABLE disable_fill_%s (id int PRIMARY KEY, v text DEFAULT ''ok'')', i);
    END LOOP;
END $$;
CREATE TABLE disable_stub_tbl (id int PRIMARY KEY, v text DEFAULT 'ok');
CREATE TABLE disable_finish_tbl (id int PRIMARY KEY, v text DEFAULT 'ok');
CREATE TABLE disable_abort_tbl (id int PRIMARY KEY, v text DEFAULT 'ok');
COMMIT;
});

sub warm_external_dsa
{
	$node->safe_psql('postgres', q{
DO $$
DECLARE
    c int;
BEGIN
    SELECT count(*) INTO c FROM dsm_fail_tbl;
    FOR i IN 0..149 LOOP
        EXECUTE format('SELECT count(*) FROM disable_fill_%s', i) INTO c;
    END LOOP;
END $$;
});
	cmp_ok(
		$node->safe_psql(
			'postgres', 'SELECT shcache_dsa_bytes FROM pg_cache_stats()'),
		'>', 262144,
		'external DSM segment allocated before mid-load disable test');
}

# Case 1: in-flight loader canceled after shared_cache_max_size -> 0 swept L2.
# Reuse $stats_sess (still attached to shcache_dsa) so pg_cache_stats()
# reports dsa_get_total_size(shcache_dsa) (262144 once trimmed).
warm_external_dsa();
cmp_ok(
	$stats_sess->query_safe('SELECT shcache_dsa_bytes FROM pg_cache_stats()'),
	'>', 262144,
	'persistent stats session attached to external DSM');
my ($dis_cancel, $dis_cancel_pid) = paused_session('shcache-load-started');
$dis_cancel->query_safe('\set ON_ERROR_STOP off');
$dis_cancel->query_until(qr/started/,
	"\\echo started\nSELECT * FROM disable_stub_tbl;\n");
ok( wait_paused(
		$dis_cancel_pid, 'shcache-load-started',
		'SELECT * FROM disable_stub_tbl;'),
	'loader paused with LOADING stub before disable-and-cancel');
set_shared_cache_max_size('0');
$stats_sess->query_safe('SELECT shcache_bytes, shcache_entries FROM pg_cache_stats()');
$node->safe_psql('postgres', "SELECT pg_cancel_backend($dis_cancel_pid)");
$node->poll_query_until('postgres',
	"SELECT state = 'idle' FROM pg_stat_activity WHERE pid = $dis_cancel_pid")
  or die 'canceled loader did not become idle during disable';
detach_point('shcache-load-started');
$dis_cancel->query('SELECT 1');
$dis_cancel->{stderr} = '';
end_session($dis_cancel, $dis_cancel_pid);
is( $stats_sess->query_safe(
		'SELECT shcache_bytes, shcache_entries, shcache_dsa_bytes FROM pg_cache_stats()'
	),
	'0|0|262144',
	'external DSM segments are reclaimed after disable + mid-load cancel');

# Case 2: in-flight loader finishes normally after shared_cache_max_size -> 0
set_shared_cache_max_size($l2_limit);
warm_external_dsa();
my ($dis_fin, $dis_fin_pid) = paused_session('shcache-load-started');
$dis_fin->query_until(qr/started/,
	"\\echo started\nSELECT * FROM disable_finish_tbl;\n");
ok( wait_paused(
		$dis_fin_pid, 'shcache-load-started',
		'SELECT * FROM disable_finish_tbl;'),
	'loader paused with LOADING stub before disable-and-finish');
set_shared_cache_max_size('0');
$stats_sess->query_safe('SELECT shcache_bytes, shcache_entries FROM pg_cache_stats()');
wake('shcache-load-started');
detach_point('shcache-load-started');
$dis_fin->query_safe('SELECT 1');
end_session($dis_fin, $dis_fin_pid);
is( $stats_sess->query_safe(
		'SELECT shcache_bytes, shcache_entries, shcache_dsa_bytes FROM pg_cache_stats()'
	),
	'0|0|262144',
	'external DSM segments are reclaimed after disable + mid-load completion');

# Case 3: canceling a backend paused at shcache-before-publish must not re-wait in SharedCacheAbortLoadOnError()
set_shared_cache_max_size($l2_limit);
my ($dis_pub, $dis_pub_pid) = paused_session('shcache-before-publish');
$dis_pub->query_safe('\set ON_ERROR_STOP off');
$dis_pub->query_until(qr/started/,
	"\\echo started\nSELECT * FROM disable_abort_tbl;\n");
ok( wait_paused(
		$dis_pub_pid, 'shcache-before-publish',
		'SELECT * FROM disable_abort_tbl;'),
	'loader paused at shcache-before-publish');
set_shared_cache_max_size('0');
$node->safe_psql('postgres', "SELECT pg_cancel_backend($dis_pub_pid)");
ok( $node->poll_query_until(
		'postgres',
		"SELECT state = 'idle' FROM pg_stat_activity WHERE pid = $dis_pub_pid"),
	'SharedCacheAbortLoadOnError skips shcache-before-publish on error cleanup');
detach_point('shcache-before-publish');
$dis_pub->query('SELECT 1');
$dis_pub->{stderr} = '';
end_session($dis_pub, $dis_pub_pid);
is( $stats_sess->query_safe(
		'SELECT shcache_bytes, shcache_entries, shcache_dsa_bytes FROM pg_cache_stats()'
	),
	'0|0|262144',
	'external DSM segments are reclaimed after cancel at shcache-before-publish');
$stats_sess->quit;

$node->stop;

done_testing();

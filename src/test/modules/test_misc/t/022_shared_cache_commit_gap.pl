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
restart_after_crash = on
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

# ---------------------------------------------------------------------------
# 3. CLOG truncation overlapping an L2 hit copy (shcache-after-hit-copy):
#    TruncateCLOG() bumps global_epoch without setting hasMessages.  A reader
#    that already memcpy'd the L2 entry must discard the buffer when the epoch
#    changed before ShCacheHitIsStillValid(), and the global_epoch bump must
#    also expire unrelated L2 entries such as clog_race_tbl's index.
set_shared_cache_max_size($l2_limit);
$node->safe_psql(
	'postgres', q{
CREATE TABLE clog_race_tbl (a int PRIMARY KEY, b text DEFAULT 'ok');
INSERT INTO clog_race_tbl VALUES (1, 'v1');
CREATE EXTENSION xid_wraparound;
SELECT consume_xids(1500000);
SELECT txid_current();
UPDATE pg_database SET datallowconn = true WHERE datname = 'template0';
});

# Advance postgres and template1 first so template0's VACUUM FREEZE crosses
# the 1,048,576-XID CLOG segment boundary and triggers TruncateCLOG().
$node->safe_psql('postgres', 'VACUUM FREEZE');
$node->safe_psql('template1', 'VACUUM FREEZE');
ok(-e $node->data_dir . '/pg_xact/0000',
	'CLOG segment 0000 still exists before template0 VACUUM FREEZE');

# Warm clog_race_tbl and its index in L2 after postgres VACUUM FREEZE
$node->safe_psql('postgres', 'SELECT a, b FROM clog_race_tbl');

my $hit_pt = 'shcache-after-hit-copy';

my $clog_reader = $node->background_psql('postgres');
# Pre-warm catalog caches in clog_reader so SELECT a, b FROM clog_race_tbl
# pauses specifically on clog_race_tbl's RELCACHE L2 hit.
$clog_reader->query_safe("SELECT 'public.clog_race_tbl'::regclass");
$clog_reader->query_until(
	qr/reader_ready/, qq{\\echo reader_ready
SELECT injection_points_set_local();
SELECT injection_points_attach('$hit_pt', 'wait');
SELECT a, b FROM clog_race_tbl;
});
wait_paused($hit_pt);

my $invals_pre_clog = $node->safe_psql('postgres',
	'SELECT shcache_invals FROM pg_cache_stats()');

# Freeze template0 across the CLOG segment boundary so vac_truncate_clog() ->
# TruncateCLOG() bumps global_epoch while clog_reader holds the copied hit.
$node->safe_psql('template0', 'VACUUM FREEZE');

ok(!-e $node->data_dir . '/pg_xact/0000',
	'CLOG segment 0000 was truncated by TruncateCLOG()');
my $invals_post_clog = $node->safe_psql('postgres',
	'SELECT shcache_invals FROM pg_cache_stats()');
cmp_ok($invals_post_clog, '>', $invals_pre_clog,
	'CLOG truncation bumped L2 invalidations');

my $rel_hits_pre_wake = $node->safe_psql('postgres',
	'SELECT shcache_rel_hits FROM pg_cache_stats()');
detach_and_wake($hit_pt);
$clog_reader->query_safe('SELECT 1');
my $rel_hits_post_clog = $node->safe_psql('postgres',
	'SELECT shcache_rel_hits FROM pg_cache_stats()');
is($rel_hits_post_clog, $rel_hits_pre_wake,
	'reader discarded already-copied L2 hit when CLOG truncation bumped global_epoch');
is($clog_reader->query_safe('SELECT a, b FROM clog_race_tbl'),
	'1|v1', 'reader returns valid tuple after CLOG truncation overlapped hit copy');
ok($clog_reader->quit, 'clog_reader quit cleanly');
$node->safe_psql('postgres',
	"UPDATE pg_database SET datallowconn = false WHERE datname = 'template0'");
$node->safe_psql('postgres', 'DROP EXTENSION xid_wraparound');

# ---------------------------------------------------------------------------
# 4. Committer errors inside twophase-commit-before-invalidation while a reader
#    has already memcpy'd an L2 hit (no per-object sinval is ever sent),
#    followed by SIGKILL inside commit-before-invalidation.
# Prepare all three 2PC transactions up front so each occupies its own dummy
# PGPROC slot (aborting COMMIT PREPARED after gxact->valid = false leaves its
# dummy PGPROC's PROCLOCKs until the crash-recovery subtest below).
$node->safe_psql(
	'postgres', q{
CREATE FUNCTION gap_kill_fn() RETURNS int LANGUAGE sql AS 'SELECT 11';
CREATE FUNCTION gap_install_fn() RETURNS int LANGUAGE sql AS 'SELECT 11';
CREATE TABLE gap_install_parent (id int PRIMARY KEY);
INSERT INTO gap_install_parent VALUES (1);
CREATE TABLE gap_install_child (
    id int REFERENCES gap_install_parent(id)
) WITH (fillfactor = 90);
INSERT INTO gap_install_child VALUES (1);

BEGIN;
CREATE OR REPLACE FUNCTION gap_kill_fn() RETURNS int LANGUAGE sql AS 'SELECT 77';
PREPARE TRANSACTION 'gxid_gap_die';

BEGIN;
CREATE OR REPLACE FUNCTION gap_install_fn() RETURNS int LANGUAGE sql AS 'SELECT 99';
PREPARE TRANSACTION 'gxid_gap_install_cat';

BEGIN;
ALTER TABLE gap_install_child SET (fillfactor = 70);
PREPARE TRANSACTION 'gxid_gap_install_rel';
});
# Warm L2 with the pre-2PC-commit version (11) while gxid_gap_die is prepared.
is($node->safe_psql('postgres', 'SELECT gap_kill_fn()'), '11',
	'pre-commit function version cached in L2 while 2PC is prepared');

my $stale_reader = $node->background_psql('postgres');
# Pre-warm pg_namespace/search_path in stale_reader so SELECT gap_kill_fn()
# pauses specifically on gap_kill_fn()'s L2 hit.
$stale_reader->query_safe("SELECT 'pg_catalog.int4'::regtype");
$stale_reader->query_until(
	qr/stale_reader_ready/, qq{\\echo stale_reader_ready
SELECT injection_points_set_local();
SELECT injection_points_attach('$hit_pt', 'wait');
SELECT gap_kill_fn();
});
wait_paused($hit_pt);

# Another concurrent session holds a pre-commit CatalogSnapshot (with
# gap_kill_fn NOT yet in its local L1) across the failed COMMIT PREPARED.
# SIForceAllBackendsReset() during ShCacheUnwindInvalGap() must invalidate
# its CatalogSnapshot so it cannot read and publish 11 into L2 after the gap.
my $pre_snap_reader = $node->background_psql('postgres');
$pre_snap_reader->query_safe(q{
BEGIN;
SELECT 'pg_catalog.int4'::regtype;
});

# Raise an error at twophase-commit-before-invalidation after ProcArrayRemove
# made the replacement (77) visible, so SendSharedInvalidMessages is skipped and
# ShCacheUnwindInvalGap must bump global_epoch, force backend resets, and clear
# MyProc's gap depth.
my ($err_rc) = $node->psql(
	'postgres', qq{
SELECT injection_points_set_local();
SELECT injection_points_attach('$point_2pc', 'error');
COMMIT PREPARED 'gxid_gap_die';
});
isnt($err_rc, 0, 'COMMIT PREPARED failed inside twophase-commit-before-invalidation');

# Query from pre_snap_reader FIRST (while L2 is expired) so if its pre-commit
# CatalogSnapshot had survived, it would see 11 and publish 11 into L2.
is($pre_snap_reader->query_safe('SELECT gap_kill_fn()'), '77',
	'open-transaction reader refreshed pre-commit CatalogSnapshot after gap error'
);
$pre_snap_reader->query_safe('COMMIT');
ok($pre_snap_reader->quit, 'pre_snap_reader quit cleanly');

# Wake stale_reader: it must discard the copied L2 hit (11), refresh its
# CatalogSnapshot, and observe 77 even though no sinval was ever sent.
detach_and_wake($hit_pt);
like($stale_reader->query_safe('SELECT 1'), qr/77/,
	'paused lookup discarded stale copied L2 hit when committer died inside gap'
);
is($stale_reader->query_safe('SELECT gap_kill_fn()'), '77',
	'subsequent lookup in same session also sees 77 (no stale L1 entry installed)'
);
ok($stale_reader->quit, 'stale_reader quit cleanly');

# Verify gap unwind restored inval_gap_count == 0 so L2 continues serving hits.
is($node->safe_psql('postgres', 'SELECT gap_kill_fn()'), '77',
	're-warm gap_kill_fn after gap error');
my $hits_b4 = $node->safe_psql('postgres',
	'SELECT shcache_cat_hits FROM pg_cache_stats()');
is(fresh_backend('SELECT gap_kill_fn()'), '77',
	'gap_kill_fn returns 77 in fresh backend after gap error');
my $hits_af = $node->safe_psql('postgres',
	'SELECT shcache_cat_hits FROM pg_cache_stats()');
cmp_ok($hits_af, '>', $hits_b4,
	'L2 remains active (inval_gap_count == 0) after committer failed inside gap');

# Repeat with a reader that has ALREADY passed SharedCacheLookupOrBeginLoad's
# post-memcpy recheck and materialized the local entry, paused at
# shcache-before-hit-install right before linking into L1 (both catcache and
# relcache with foreign keys).
my $install_pt = 'shcache-before-hit-install';

is($node->safe_psql('postgres', 'SELECT gap_install_fn()'), '11',
	'pre-commit gap_install_fn cached in L2 while 2PC is prepared');

my $ctrl = $node->background_psql('postgres');
# Keep $ctrl inside a transaction with pending local invalidations so $ctrl
# never probes or populates L2 while measuring shcache_cat_hits.
$ctrl->query_safe(q{
BEGIN;
CREATE TEMP TABLE ctrl_no_l2 (x int);
});

my $cat_install_reader = $node->background_psql('postgres');
$cat_install_reader->query_safe("SELECT 'pg_catalog.int4'::regtype");
$cat_install_reader->query_until(
	qr/cat_install_ready/, qq{\\echo cat_install_ready
SELECT injection_points_set_local();
SELECT injection_points_attach('$install_pt', 'wait');
SELECT gap_install_fn();
});
wait_paused($install_pt);

my ($err_cat_rc) = $node->psql(
	'postgres', qq{
SELECT injection_points_set_local();
SELECT injection_points_attach('$point_2pc', 'error');
COMMIT PREPARED 'gxid_gap_install_cat';
});
isnt($err_cat_rc, 0,
	'COMMIT PREPARED failed inside gap while reader paused at shcache-before-hit-install');

my $cat_hits_pre_install = $ctrl->query_safe(
	'SELECT shcache_cat_hits FROM pg_cache_stats()');
$ctrl->query_safe(qq{
SELECT injection_points_detach('$install_pt');
SELECT injection_points_wakeup('$install_pt');
});
like($cat_install_reader->query_safe('SELECT 1'), qr/99/,
	'reader paused before L1 install discarded materialized catcache hit and saw 99'
);
my $cat_hits_post_install = $ctrl->query_safe(
	'SELECT shcache_cat_hits FROM pg_cache_stats()');
is($cat_hits_post_install, $cat_hits_pre_install,
	'discarded pre-install catcache hit did not increment shcache_cat_hits');
is($cat_install_reader->query_safe('SELECT gap_install_fn()'), '99',
	'subsequent lookup in same session sees 99 (materialized hit was not linked into L1)'
);
ok($cat_install_reader->quit, 'cat_install_reader quit cleanly');
$ctrl->query_safe('ROLLBACK');
ok($ctrl->quit, 'ctrl helper session quit cleanly');

# Same pre-install race for RelCacheMaterializeImage (on a table with an FK so
# RelationGetFKeyList and rd_fkeylist teardown are exercised too).
# ShareUpdateExclusiveLock held by gxid_gap_install_rel allows AccessShareLock
# readers to warm L2 with the pre-commit (fillfactor = 90) Relation image.
is($node->safe_psql('postgres', 'SELECT id FROM gap_install_child'), '1',
	'pre-commit Relation image with FK cached in L2 while 2PC is prepared');

my $rel_install_reader = $node->background_psql('postgres');
$rel_install_reader->query_safe("SELECT 'public.gap_install_child'::regclass");
$rel_install_reader->query_until(
	qr/rel_install_ready/, qq{\\echo rel_install_ready
SELECT injection_points_set_local();
SELECT injection_points_attach('$install_pt', 'wait');
SELECT id FROM gap_install_child;
});
wait_paused($install_pt);

my ($err_rel_rc) = $node->psql(
	'postgres', qq{
SELECT injection_points_set_local();
SELECT injection_points_attach('$point_2pc', 'error');
COMMIT PREPARED 'gxid_gap_install_rel';
});
isnt($err_rel_rc, 0,
	'COMMIT PREPARED failed inside gap while relcache reader paused before L1 install');

my $rel_hits_pre_install = $node->safe_psql('postgres',
	'SELECT shcache_rel_hits FROM pg_cache_stats()');
detach_and_wake($install_pt);
like($rel_install_reader->query_safe('SELECT 1'), qr/1/,
	'relcache reader paused before L1 install destroyed stale Relation and completed query'
);
my $rel_hits_post_install = $node->safe_psql('postgres',
	'SELECT shcache_rel_hits FROM pg_cache_stats()');
is($rel_hits_post_install, $rel_hits_pre_install,
	'discarded pre-install relcache hit did not increment shcache_rel_hits');
ok($rel_install_reader->quit, 'rel_install_reader quit cleanly');

# Now SIGKILL (kill -9) a committer paused inside commit-before-invalidation and
# verify crash recovery reinitializes L2 cleanly with inval_gap_count == 0.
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
SELECT injection_points_attach('$point', 'wait');
ALTER TABLE gap_sigkill_tbl ADD COLUMN after_sigkill int DEFAULT 88;
COMMIT;
});
wait_paused($point);

my $log_offset = -s $node->logfile;
PostgreSQL::Test::Utils::system_log('pg_ctl', 'kill', 'KILL', $sigkill_pid);
$node->wait_for_log(qr/all server processes terminated; reinitializing/,
	$log_offset);
$node->poll_query_until('postgres', 'SELECT true')
  or die 'server did not restart after SIGKILL inside inval gap';
eval { $sigkill_writer->quit };

is(fresh_backend('SELECT a, after_sigkill FROM gap_sigkill_tbl'),
	'1|88', 'committed DDL visible after SIGKILL inside inval gap');
my $hits_post_kill_b4 = $node->safe_psql('postgres',
	'SELECT shcache_rel_hits FROM pg_cache_stats()');
is(fresh_backend('SELECT a, after_sigkill FROM gap_sigkill_tbl'),
	'1|88', 'second lookup after SIGKILL recovery');
my $hits_post_kill_af = $node->safe_psql('postgres',
	'SELECT shcache_rel_hits FROM pg_cache_stats()');
cmp_ok($hits_post_kill_af, '>', $hits_post_kill_b4,
	'L2 serves hits normally after SIGKILL inside inval gap');

done_testing();

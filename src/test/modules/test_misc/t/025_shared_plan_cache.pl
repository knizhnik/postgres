# Copyright (c) 2026, PostgreSQL Global Development Group

# Correctness tests for cross-backend shared generic plan caching
# (shared_plan_cache + shared_cache_max_size): cross-session hits,
# GUC isolation and order-independence, DDL/function/role invalidation,
# uncommitted DDL isolation, temp-table bypass, search_path isolation,
# and L1 eviction -> L2 hit behavior.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('main');
$node->init;
$node->append_conf(
	'postgresql.conf', qq(
shared_cache_max_size = '64MB'
shared_plan_cache = on
));
$node->start;

$node->safe_psql(
	'postgres', q(
CREATE TABLE t1 (id int PRIMARY KEY, val text, k int);
INSERT INTO t1 SELECT g, 'row_' || g, g % 1000 FROM generate_series(1, 10000) g;
ANALYZE t1;

CREATE TABLE t2 (id int PRIMARY KEY, val text);
INSERT INTO t2 SELECT g, 'other_' || g FROM generate_series(1, 50) g;
ANALYZE t2;

CREATE FUNCTION f_mul(int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT $1 * 2';

CREATE SCHEMA s1;
CREATE SCHEMA s2;
CREATE TABLE s1.shadow (id int, tag text);
INSERT INTO s1.shadow VALUES (1, 'from_s1');
CREATE TABLE s2.shadow (id int, tag text);
INSERT INTO s2.shadow VALUES (1, 'from_s2');

CREATE ROLE spc_role1 LOGIN;
CREATE ROLE spc_role2 LOGIN;
GRANT SELECT ON t1 TO spc_role1, spc_role2;
));

sub plan_stats
{
	my ($hits, $misses) = split /\|/,
	  $node->safe_psql('postgres',
		'SELECT shcache_plan_hits, shcache_plan_misses FROM pg_cache_stats()');
	return ($hits, $misses);
}

# 1. Cross-backend sharing: session 1 misses & publishes, session 2 hits.
my ($h0, $m0) = plan_stats();
my $r1 = $node->safe_psql(
	'postgres', q(
SET plan_cache_mode = force_generic_plan;
PREPARE p_lookup(int) AS SELECT val FROM t1 WHERE id = $1;
EXECUTE p_lookup(42);
));
is($r1, 'row_42', 'session 1 returns expected row');
my ($h1, $m1) = plan_stats();
cmp_ok($m1, '>', $m0, 'session 1 recorded a shared plan miss and published');

my $r2 = $node->safe_psql(
	'postgres', q(
SET plan_cache_mode = force_generic_plan;
PREPARE p_lookup(int) AS SELECT val FROM t1 WHERE id = $1;
EXECUTE p_lookup(42);
));
is($r2, 'row_42', 'session 2 returns expected row from shared plan');
my ($h2, $m2) = plan_stats();
cmp_ok($h2, '>', $h1, 'session 2 got a shared plan L2 hit');

# 2. Ignored session GUCs (application_name, statement_timeout) still share.
my $r3 = $node->safe_psql(
	'postgres', q(
SET application_name = 'different_app_xyz';
SET statement_timeout = '12345ms';
SET plan_cache_mode = force_generic_plan;
PREPARE p_lookup(int) AS SELECT val FROM t1 WHERE id = $1;
EXECUTE p_lookup(99);
));
is($r3, 'row_99', 'session with different ignored GUCs returns right row');
my ($h3, $m3) = plan_stats();
cmp_ok($h3, '>', $h2, 'different application_name/statement_timeout still hit L2');

# 3. Planner-relevant GUCs isolate plans; SET-order and SET+RESET match!
my $exp_default = $node->safe_psql(
	'postgres', q(
SET plan_cache_mode = force_generic_plan;
PREPARE p_scan(int) AS SELECT val FROM t1 WHERE id = $1;
EXECUTE p_scan(10) \g /dev/null
EXPLAIN (COSTS OFF) EXECUTE p_scan(10);
));
like($exp_default, qr/Index Scan/, 'default GUC plan uses Index Scan');

my ($h_g0, $m_g0) = plan_stats();
my $exp_no_idx = $node->safe_psql(
	'postgres', q(
SET enable_indexscan = off;
SET enable_bitmapscan = off;
SET enable_indexonlyscan = off;
SET plan_cache_mode = force_generic_plan;
PREPARE p_scan(int) AS SELECT val FROM t1 WHERE id = $1;
EXECUTE p_scan(10) \g /dev/null
EXPLAIN (COSTS OFF) EXECUTE p_scan(10);
));
like($exp_no_idx, qr/Seq Scan/, 'enable_indexscan=off gets Seq Scan, not cached Index Scan');
my ($h_g1, $m_g1) = plan_stats();
cmp_ok($m_g1, '>', $m_g0, 'enable_indexscan=off missed default entry and cached its own');

# Opposite SET order must hit the exact same L2 entry!
my $exp_no_idx2 = $node->safe_psql(
	'postgres', q(
SET enable_indexonlyscan = off;
SET enable_bitmapscan = off;
SET enable_indexscan = off;
SET plan_cache_mode = force_generic_plan;
PREPARE p_scan(int) AS SELECT val FROM t1 WHERE id = $1;
EXECUTE p_scan(10) \g /dev/null
EXPLAIN (COSTS OFF) EXECUTE p_scan(10);
));
like($exp_no_idx2, qr/Seq Scan/, 'reversed SET order produces Seq Scan');
my ($h_g2, $m_g2) = plan_stats();
cmp_ok($h_g2, '>', $h_g1, 'reversed SET order hit same shared L2 plan');

# SET then RESET returns to default GUC hash and hits default entry.
my $exp_reset = $node->safe_psql(
	'postgres', q(
SET work_mem = '64MB';
RESET work_mem;
SET plan_cache_mode = force_generic_plan;
PREPARE p_scan(int) AS SELECT val FROM t1 WHERE id = $1;
EXECUTE p_scan(10) \g /dev/null
EXPLAIN (COSTS OFF) EXECUTE p_scan(10);
));
like($exp_reset, qr/Index Scan/, 'SET+RESET returns to Index Scan');
my ($h_g3, $m_g3) = plan_stats();
cmp_ok($h_g3, '>', $h_g2, 'SET+RESET matched default GUC hash and hit L2');

# Non-GUC_EXPLAIN setting (TimeZone) must isolate plans with folded constants.
my $tz_utc = $node->safe_psql(
	'postgres', q(
SET TimeZone = 'UTC';
SET plan_cache_mode = force_generic_plan;
PREPARE p_tz AS SELECT ('2026-06-01 12:00:00'::timestamptz)::text;
EXECUTE p_tz;
));
my $tz_ny = $node->safe_psql(
	'postgres', q(
SET TimeZone = 'America/New_York';
SET plan_cache_mode = force_generic_plan;
PREPARE p_tz AS SELECT ('2026-06-01 12:00:00'::timestamptz)::text;
EXECUTE p_tz;
));
isnt($tz_utc, $tz_ny, 'TimeZone change isolates shared plan cache keys');

# 4. DDL invalidation: CREATE INDEX / DROP INDEX / ALTER TABLE / CREATE OR REPLACE FUNCTION.
$node->safe_psql(
	'postgres', q(
SET plan_cache_mode = force_generic_plan;
PREPARE p_k(int) AS SELECT count(*) FROM t1 WHERE k = $1;
EXECUTE p_k(3);
));
$node->safe_psql('postgres', 'CREATE INDEX t1_k_idx ON t1 (k)');
my $exp_after_idx = $node->safe_psql(
	'postgres', q(
SET plan_cache_mode = force_generic_plan;
PREPARE p_k(int) AS SELECT count(*) FROM t1 WHERE k = $1;
EXPLAIN (COSTS OFF) EXECUTE p_k(3);
));
like($exp_after_idx, qr/t1_k_idx/, 'CREATE INDEX invalidated shared plan');

$node->safe_psql('postgres', 'DROP INDEX t1_k_idx');
my $res_after_drop = $node->safe_psql(
	'postgres', q(
SET plan_cache_mode = force_generic_plan;
PREPARE p_k(int) AS SELECT count(*) FROM t1 WHERE k = $1;
EXECUTE p_k(3);
));
is($res_after_drop, '10', 'DROP INDEX invalidated shared plan cleanly');

# Function replacement invalidation
my $fn1 = $node->safe_psql(
	'postgres', q(
SET plan_cache_mode = force_generic_plan;
PREPARE p_fn(int) AS SELECT f_mul($1);
EXECUTE p_fn(7);
));
is($fn1, '14', 'initial function result');
$node->safe_psql('postgres',
	q(CREATE OR REPLACE FUNCTION f_mul(int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT $1 * 3'));
my $fn2 = $node->safe_psql(
	'postgres', q(
SET plan_cache_mode = force_generic_plan;
PREPARE p_fn(int) AS SELECT f_mul($1);
EXECUTE p_fn(7);
));
is($fn2, '21', 'CREATE OR REPLACE FUNCTION invalidated shared plan');

# 5. Uncommitted DDL does not pollute L2.
my $uncomm = $node->safe_psql(
	'postgres', q(
BEGIN;
ALTER TABLE t2 ADD COLUMN extra int DEFAULT 99;
SET plan_cache_mode = force_generic_plan;
PREPARE p_t2(int) AS SELECT * FROM t2 WHERE id = $1;
EXECUTE p_t2(1);
ROLLBACK;
));
is($uncomm, '1|other_1|99', 'uncommitted ALTER TABLE saw extra column locally');
my $after_rb = $node->safe_psql(
	'postgres', q(
SET plan_cache_mode = force_generic_plan;
PREPARE p_t2(int) AS SELECT * FROM t2 WHERE id = $1;
EXECUTE p_t2(1);
));
is($after_rb, '1|other_1', 'ROLLBACK left L2 unpolluted for other sessions');

# 6. Temp table shadowing bypasses L2 and never leaks to other sessions.
my $tmp_res = $node->safe_psql(
	'postgres', q(
CREATE TEMP TABLE t1 (id int, val text);
INSERT INTO t1 VALUES (42, 'from_temp');
SET plan_cache_mode = force_generic_plan;
PREPARE p_lookup(int) AS SELECT val FROM t1 WHERE id = $1;
EXECUTE p_lookup(42);
));
is($tmp_res, 'from_temp', 'temp table session sees temp row');
my $perm_res = $node->safe_psql(
	'postgres', q(
SET plan_cache_mode = force_generic_plan;
PREPARE p_lookup(int) AS SELECT val FROM t1 WHERE id = $1;
EXECUTE p_lookup(42);
));
is($perm_res, 'row_42', 'permanent session still sees permanent table after temp session');

# 7. search_path isolation across identically named tables in different schemas.
my $sp1 = $node->safe_psql(
	'postgres', q(
SET search_path = s1;
SET plan_cache_mode = force_generic_plan;
PREPARE p_sh(int) AS SELECT tag FROM shadow WHERE id = $1;
EXECUTE p_sh(1);
));
my $sp2 = $node->safe_psql(
	'postgres', q(
SET search_path = s2;
SET plan_cache_mode = force_generic_plan;
PREPARE p_sh(int) AS SELECT tag FROM shadow WHERE id = $1;
EXECUTE p_sh(1);
));
is($sp1, 'from_s1', 'search_path=s1 sees s1.shadow');
is($sp2, 'from_s2', 'search_path=s2 sees s2.shadow (no L2 collision)');

# 8. L1 eviction (plan_cache_max_size=64kB) serves subsequent misses from L2.
my ($he0, $me0) = plan_stats();
my $ev_res = $node->safe_psql(
	'postgres', q(
SET plan_cache_max_size = '64kB';
SET plan_cache_mode = force_generic_plan;
DO $$
DECLARE
    i int;
    v text;
BEGIN
    FOR i IN 1..30 LOOP
        EXECUTE format('PREPARE pe_%s(int) AS SELECT val, %s FROM t1 WHERE id = $1', i, i);
    END LOOP;
    -- First pass populates L2; second pass re-hits L2 after L1 evictions.
    FOR pass IN 1..2 LOOP
        FOR i IN 1..30 LOOP
            EXECUTE format('EXECUTE pe_%s(1)', i);
        END LOOP;
    END LOOP;
END;
$$;
SELECT 'ok';
));
is($ev_res, 'ok', 'L1 eviction loop with L2 sharing succeeded');
my ($he1, $me1) = plan_stats();
cmp_ok($he1, '>', $he0, 'L1-evicted plans hit shared plan L2 on re-execution');

# 9. shared_plan_cache = off disables L2 plan lookups/stores cleanly.
my ($hoff0, $moff0) = plan_stats();
$node->safe_psql(
	'postgres', q(
SET shared_plan_cache = off;
SET plan_cache_mode = force_generic_plan;
PREPARE p_off(int) AS SELECT val FROM t2 WHERE id = $1;
EXECUTE p_off(1);
));
my ($hoff1, $moff1) = plan_stats();
is($hoff1, $hoff0, 'shared_plan_cache=off recorded no L2 hits');
is($moff1, $moff0, 'shared_plan_cache=off recorded no L2 misses');

# Anonymous record constants carry a backend-local typmod, so plans that
# contain one must not be shared.  Register a different record type first, so
# that a wrongly shared plan would be read with the wrong descriptor.
foreach my $expr (q{row(1, 'x'::text)}, q{array[row(1, 'x'::text)]})
{
	my $first = $node->safe_psql(
		'postgres', qq(
SET plan_cache_mode = force_generic_plan;
PREPARE p_rec AS SELECT $expr;
EXECUTE p_rec;
));
	my $second = $node->safe_psql(
		'postgres', qq(
SET plan_cache_mode = force_generic_plan;
SET shared_plan_cache = off;
PREPARE p_other AS SELECT row(42, 43, 44);
EXECUTE p_other;
SET shared_plan_cache = on;
PREPARE p_rec AS SELECT $expr;
EXECUTE p_rec;
));
	is($second, "(42,43,44)\n$first", "plan with constant $expr is not shared");
}

# What a literal means is fixed when the statement is analyzed, which can
# happen under other settings than planning.  A plan must only be shared with
# backends whose analyzed query is the same.
my $dmy = qq(to_char('01/02/2026'::date, 'YYYY-MM-DD'));
is( $node->safe_psql(
		'postgres', qq(
SET plan_cache_mode = force_generic_plan;
SET datestyle = dmy;
PREPARE p_ds AS SELECT $dmy;
SET datestyle = mdy;
EXECUTE p_ds;
)),
	'2026-02-01',
	'literal keeps the meaning it had at PREPARE');
is( $node->safe_psql(
		'postgres', qq(
SET plan_cache_mode = force_generic_plan;
SET datestyle = mdy;
PREPARE p_ds AS SELECT $dmy;
EXECUTE p_ds;
)),
	'2026-01-02',
	'plan analyzed under another DateStyle is not shared');

my $now_sql = qq(
SET plan_cache_mode = force_generic_plan;
PREPARE p_now AS SELECT 'now'::timestamptz;
EXECUTE p_now;
);
my $now1 = $node->safe_psql('postgres', $now_sql);
my $now2 = $node->safe_psql('postgres', $now_sql);
isnt($now2, $now1, q(plan with a frozen 'now' literal is not shared));

# 10. EvictedQueryMeta fast path skips RevalidateCachedQuery while still
#     honoring DDL, function, search_path, and temp-table invalidations.
$node->safe_psql(
	'postgres', q(
CREATE TABLE evm_t (id int PRIMARY KEY, v text);
INSERT INTO evm_t VALUES (1, 'orig');
CREATE FUNCTION evm_fn(int) RETURNS int LANGUAGE sql AS 'SELECT $1 + 10';
));
my $ev_sess = $node->background_psql('postgres');
$ev_sess->query_safe("SET plan_cache_mode = force_generic_plan");
$ev_sess->query_safe("SET plan_cache_max_size = '64kB'");
$ev_sess->query_safe("SET search_path = s1, public");
$ev_sess->query_safe("PREPARE p_evm_tbl(int) AS SELECT v FROM evm_t WHERE id = \$1");
$ev_sess->query_safe("PREPARE p_evm_fn(int) AS SELECT evm_fn(\$1)");
$ev_sess->query_safe("PREPARE p_evm_sp(int) AS SELECT tag FROM shadow WHERE id = \$1");
is($ev_sess->query_safe("EXECUTE p_evm_tbl(1)"), 'orig', 'evm initial table execute');
is($ev_sess->query_safe("EXECUTE p_evm_fn(5)"), '15', 'evm initial function execute');
is($ev_sess->query_safe("EXECUTE p_evm_sp(1)"), 'from_s1', 'evm initial search_path execute');

# Evict their CachedPlanQuery (and L1 CachedPlan) using 25 filler statements.
for my $i (1 .. 25)
{
	$ev_sess->query_safe(
		"PREPARE p_fill_$i(int) AS SELECT val, $i FROM t1 WHERE id = \$1"
	);
	$ev_sess->query_safe("EXECUTE p_fill_$i(1)");
}

# Confirm CachedPlanQuery was evicted and re-executing p_evm_tbl hits L2
# without recreating a CachedPlanQuery for it.
my $qc_before = $ev_sess->query_safe(
	"SELECT count(*) FROM pg_backend_memory_contexts WHERE name = 'CachedPlanQuery' AND ident LIKE '%evm_t%'"
);
is($qc_before, '0', 'p_evm_tbl query_context was evicted under 64kB limit');
my ($hm0, $mm0) = plan_stats();
is($ev_sess->query_safe("EXECUTE p_evm_tbl(1)"), 'orig', 'p_evm_tbl fast-path hit after eviction');
my ($hm1, $mm1) = plan_stats();
cmp_ok($hm1, '>', $hm0, 'p_evm_tbl hit shared plan L2 via EvictedQueryMeta fast path');
my $qc_after = $ev_sess->query_safe(
	"SELECT count(*) FROM pg_backend_memory_contexts WHERE name = 'CachedPlanQuery' AND ident LIKE '%evm_t%'"
);
is($qc_after, '0', 'p_evm_tbl skipped RevalidateCachedQuery (no CachedPlanQuery recreated)');

# Re-evict p_evm_tbl and verify DDL (ALTER TABLE) invalidates evicted_meta.
for my $i (1 .. 15)
{
	$ev_sess->query_safe("EXECUTE p_fill_$i(1)");
}
$node->safe_psql('postgres', "ALTER TABLE evm_t RENAME COLUMN v TO v2");
my $ddl_err = $ev_sess->query_safe(q(
DO $$
BEGIN
    EXECUTE 'EXECUTE p_evm_tbl(1)';
    RAISE EXCEPTION 'expected undefined_column';
EXCEPTION WHEN undefined_column THEN
    NULL;
END $$;
SELECT 'invalidated_ok';
));
is($ddl_err, 'invalidated_ok',
	'ALTER TABLE RENAME COLUMN invalidated EvictedQueryMeta');

# Verify function replacement invalidates evicted_meta.
$node->safe_psql('postgres',
	"CREATE OR REPLACE FUNCTION evm_fn(int) RETURNS int LANGUAGE sql AS 'SELECT \$1 + 100'");
is($ev_sess->query_safe("EXECUTE p_evm_fn(5)"), '105',
	'CREATE OR REPLACE FUNCTION invalidated EvictedQueryMeta');

# Verify search_path change bypasses evicted_meta.
$ev_sess->query_safe("SET search_path = s2, public");
is($ev_sess->query_safe("EXECUTE p_evm_sp(1)"), 'from_s2',
	'SET search_path bypassed EvictedQueryMeta');

# Verify CREATE TEMP TABLE shadowing bypasses evicted_meta.
$ev_sess->query_safe("SET search_path = s1, public");
$ev_sess->query_safe("CREATE TEMP TABLE shadow (id int, tag text)");
$ev_sess->query_safe("INSERT INTO shadow VALUES (1, 'from_temp_evm')");
is($ev_sess->query_safe("EXECUTE p_evm_sp(1)"), 'from_temp_evm',
	'CREATE TEMP TABLE bypassed EvictedQueryMeta');

$ev_sess->quit;

# A plan built under EXPLAIN may reflect planner tricks (hypothetical or
# hidden indexes), so it must not be shared.
my $prep = "SET plan_cache_mode = force_generic_plan;\n"
  . "PREPARE p_explain(int) AS SELECT \$1 + 41;\n";
my $hits = 'SELECT shcache_plan_hits FROM pg_cache_stats()';
$node->safe_psql('postgres', $prep . 'EXPLAIN EXECUTE p_explain(1);');
my $before = $node->safe_psql('postgres', $hits);
is($node->safe_psql('postgres', $prep . 'EXECUTE p_explain(1);'),
	'42', 'statement first planned under EXPLAIN runs');
is($node->safe_psql('postgres', $hits),
	$before, 'plan built under EXPLAIN was not shared');
is($node->safe_psql('postgres', $prep . 'EXECUTE p_explain(1);'), '42');
cmp_ok($node->safe_psql('postgres', $hits),
	'>', $before, 'plan built by EXECUTE is shared');

$node->stop;
done_testing();

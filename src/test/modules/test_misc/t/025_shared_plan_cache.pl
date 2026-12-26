# Copyright (c) 2026, PostgreSQL Global Development Group

# Correctness tests for cross-backend shared generic plan caching
# (shared_plan_cache + shared_cache_max_size): cross-session hits,
# GUC isolation and order-independence, DDL/function invalidation,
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
autovacuum = off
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

CREATE FUNCTION f_mul(int) RETURNS int LANGUAGE sql IMMUTABLE RETURN $1 * 2;

CREATE SCHEMA s1;
CREATE SCHEMA s2;
CREATE TABLE s1.shadow (id int, tag text);
INSERT INTO s1.shadow VALUES (1, 'from_s1');
CREATE TABLE s2.shadow (id int, tag text);
INSERT INTO s2.shadow VALUES (1, 'from_s2');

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

# TimeZone decides what a timestamptz literal means, so sessions with
# different zones must not share the plan.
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
is($tz_utc, '2026-06-01 12:00:00+00', 'literal read in UTC');
is($tz_ny, '2026-06-01 12:00:00-04',
	'TimeZone change isolates shared plan cache keys');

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
EXECUTE p_k(3) \g /dev/null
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
	q(CREATE OR REPLACE FUNCTION f_mul(int) RETURNS int LANGUAGE sql IMMUTABLE RETURN $1 * 3));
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
my ($su_ret, $su_out, $su_err) = $node->psql(
	'postgres', q(
CREATE ROLE spc_nonsuper;
SET SESSION AUTHORIZATION spc_nonsuper;
SET shared_plan_cache = on;
));
like($su_err, qr/permission denied to set parameter "shared_plan_cache"/,
	'non-superuser cannot change shared_plan_cache');
$node->safe_psql('postgres', 'DROP ROLE spc_nonsuper');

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
CREATE FUNCTION evm_fn(int) RETURNS int LANGUAGE sql RETURN $1 + 10;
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

# Executing p_evm_tbl over the protocol must not rebuild its query tree.  SQL EXECUTE
# would, to describe its result.  With the limit lifted nothing is evicted, so
# a rebuilt tree shows up as one more CachedPlanQuery context.
my $trees =
  "SELECT count(*) FROM pg_backend_memory_contexts WHERE name = 'CachedPlanQuery'";
$ev_sess->query_safe("SET plan_cache_max_size = 0");
my $trees_before = $ev_sess->query_safe($trees);
my ($hm0, $mm0) = plan_stats();
is($ev_sess->query_safe("\\bind_named p_evm_tbl 1 \\g"),
	'orig', 'p_evm_tbl fast-path hit after eviction');
my ($hm1, $mm1) = plan_stats();
cmp_ok($hm1, '>', $hm0, 'p_evm_tbl hit shared plan L2 via EvictedQueryMeta fast path');
is($ev_sess->query_safe($trees), $trees_before,
	'p_evm_tbl skipped RevalidateCachedQuery');
$ev_sess->query_safe("SET plan_cache_max_size = '64kB'");

# Re-evict p_evm_tbl and verify DDL (ALTER TABLE) invalidates evicted_meta.
for my $i (1 .. 15)
{
	$ev_sess->query_safe("EXECUTE p_fill_$i(1)");
}
$node->safe_psql('postgres', "ALTER TABLE evm_t RENAME COLUMN v TO v2");
$ev_sess->query_safe("\\unset ON_ERROR_STOP");
$ev_sess->query("\\bind_named p_evm_tbl 1 \\g");
like($ev_sess->{stderr}, qr/column "v" does not exist/,
	'ALTER TABLE RENAME COLUMN invalidated EvictedQueryMeta');
$ev_sess->{stderr} = '';
$ev_sess->query_safe("\\set ON_ERROR_STOP 1");

# Verify function replacement invalidates evicted_meta.
$node->safe_psql('postgres',
	"CREATE OR REPLACE FUNCTION evm_fn(int) RETURNS int LANGUAGE sql RETURN \$1 + 100");
is($ev_sess->query_safe("\\bind_named p_evm_fn 5 \\g"), '105',
	'CREATE OR REPLACE FUNCTION invalidated EvictedQueryMeta');

# Verify search_path change bypasses evicted_meta.
$ev_sess->query_safe("SET search_path = s2, public");
is($ev_sess->query_safe("\\bind_named p_evm_sp 1 \\g"), 'from_s2',
	'SET search_path bypassed EvictedQueryMeta');

# Verify CREATE TEMP TABLE shadowing bypasses evicted_meta.
$ev_sess->query_safe("SET search_path = s1, public");
$ev_sess->query_safe("CREATE TEMP TABLE shadow (id int, tag text)");
$ev_sess->query_safe("INSERT INTO shadow VALUES (1, 'from_temp_evm')");
is($ev_sess->query_safe("\\bind_named p_evm_sp 1 \\g"), 'from_temp_evm',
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

# EXPLAIN plans locally even when a shared plan exists.
$before = $node->safe_psql('postgres', $hits);
$node->safe_psql('postgres', $prep . 'EXPLAIN EXECUTE p_explain(1);');
is($node->safe_psql('postgres', $hits),
	$before, 'EXPLAIN did not use the shared plan');

# ALTER SERVER and ALTER FOREIGN DATA WRAPPER discard every plan.
$node->safe_psql('postgres',
		'CREATE FOREIGN DATA WRAPPER spc_fdw; '
	  . 'CREATE SERVER spc_srv FOREIGN DATA WRAPPER spc_fdw;');
foreach my $ddl (
	"ALTER SERVER spc_srv OPTIONS (ADD host 'h')",
	"ALTER FOREIGN DATA WRAPPER spc_fdw OPTIONS (ADD debug 'true')")
{
	$node->safe_psql('postgres', $prep . 'EXECUTE p_explain(1);');
	$node->safe_psql('postgres', $ddl);
	$before = $node->safe_psql('postgres', $hits);
	$node->safe_psql('postgres', $prep . 'EXECUTE p_explain(1);');
	is($node->safe_psql('postgres', $hits), $before, "$ddl discards plans");
}

# The planner checks EXECUTE when it inlines a function, so revoking a role
# membership must discard plans, including for new sessions.
$node->safe_psql(
	'postgres', q(
CREATE ROLE spc_grp;
CREATE ROLE spc_u;
CREATE ROLE spc_owner;
GRANT spc_grp TO spc_u;
CREATE FUNCTION spc_secret(int) RETURNS int LANGUAGE sql IMMUTABLE
  RETURN $1 + 1000;
CREATE FUNCTION spc_dbo(int) RETURNS int LANGUAGE sql IMMUTABLE
  RETURN $1 + 2000;
REVOKE EXECUTE ON FUNCTION spc_secret(int), spc_dbo(int) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION spc_secret(int) TO spc_grp;
GRANT EXECUTE ON FUNCTION spc_dbo(int) TO pg_database_owner;
));
# The argument is a parameter, so the function is inlined rather than folded,
# and its body was parsed at creation, so the plan can be shared.
my $sec = "SET SESSION AUTHORIZATION spc_u;\n"
  . "SET plan_cache_mode = force_generic_plan;\n"
  . "PREPARE p_sec(int) AS SELECT spc_secret(\$1);\n"
  . "EXECUTE p_sec(7);\n";
is($node->safe_psql('postgres', $sec), '1007');
$before = $node->safe_psql('postgres', $hits);
is($node->safe_psql('postgres', $sec), '1007');
cmp_ok($node->safe_psql('postgres', $hits),
	'>', $before, 'plan with an inlined function is shared');
$node->safe_psql('postgres', 'REVOKE spc_grp FROM spc_u');
my ($ret, $stdout, $stderr) = $node->psql('postgres', $sec);
like(
	$stderr,
	qr/permission denied for function spc_secret/,
	'revoked role membership is enforced on new sessions');

# pg_database_owner membership follows the database owner.
my $dbo = "SET SESSION AUTHORIZATION spc_owner;\n"
  . "SET plan_cache_mode = force_generic_plan;\n"
  . "PREPARE p_dbo(int) AS SELECT spc_dbo(\$1);\n"
  . "EXECUTE p_dbo(7);\n";
my $owner = $node->safe_psql('postgres',
	q(SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname = 'postgres')
);
$node->safe_psql('postgres', 'ALTER DATABASE postgres OWNER TO spc_owner');
is($node->safe_psql('postgres', $dbo), '2007');
$before = $node->safe_psql('postgres', $hits);
is($node->safe_psql('postgres', $dbo), '2007');
cmp_ok($node->safe_psql('postgres', $hits),
	'>', $before, 'database owner plan is shared');
$node->safe_psql('postgres', qq(ALTER DATABASE postgres OWNER TO "$owner"));
($ret, $stdout, $stderr) = $node->psql('postgres', $dbo);
like(
	$stderr,
	qr/permission denied for function spc_dbo/,
	'database owner change is enforced on new sessions');

# Other changes to pg_database keep the shared plans.
$node->safe_psql('postgres', $prep . 'EXECUTE p_explain(1);');
$node->safe_psql('postgres', 'ALTER DATABASE postgres CONNECTION LIMIT 100');
$before = $node->safe_psql('postgres', $hits);
$node->safe_psql('postgres', $prep . 'EXECUTE p_explain(1);');
cmp_ok($node->safe_psql('postgres', $hits),
	'>', $before, 'pg_database update keeps shared plans');

# Constants computed at planning time depend on things the plan does not
# record: text search configurations, and whatever a user function reads.
$node->safe_psql(
	'postgres', q(
CREATE TEXT SEARCH CONFIGURATION spc_cfg (COPY = english);
CREATE FUNCTION spc_inner() RETURNS int LANGUAGE plpgsql IMMUTABLE
  AS 'BEGIN RETURN 1; END';
CREATE FUNCTION spc_outer() RETURNS int LANGUAGE plpgsql IMMUTABLE
  AS 'BEGIN RETURN spc_inner(); END';
));
my $ts = "SET plan_cache_mode = force_generic_plan;\n"
  . "PREPARE p_ts AS SELECT to_tsvector('spc_cfg', 'running dogs');\n"
  . "EXECUTE p_ts;\n";
is($node->safe_psql('postgres', $ts), q('dog':2 'run':1));
$node->safe_psql('postgres',
	'ALTER TEXT SEARCH CONFIGURATION spc_cfg ALTER MAPPING FOR asciiword WITH simple'
);
is($node->safe_psql('postgres', $ts),
	q('dogs':2 'running':1),
	'text search configuration change discards plans');

my $nest = "SET plan_cache_mode = force_generic_plan;\n"
  . "PREPARE p_nest AS SELECT spc_outer();\n"
  . "EXECUTE p_nest;\n";
is($node->safe_psql('postgres', $nest), '1');
$before = $node->safe_psql('postgres', $hits);
is($node->safe_psql('postgres', $nest), '1');
is($node->safe_psql('postgres', $hits),
	$before, 'plan folding a user function is not shared');
$node->safe_psql('postgres',
	q(CREATE OR REPLACE FUNCTION spc_inner() RETURNS int LANGUAGE plpgsql IMMUTABLE
	  AS 'BEGIN RETURN 2; END'));
is($node->safe_psql('postgres', $nest),
	'2', 'replacing the called function changes the result');

# Folding GREATEST runs the type's comparison function, a user function here.
$node->safe_psql(
	'postgres', q(
CREATE FUNCTION spc_jcmp(json, json) RETURNS int LANGUAGE plpgsql IMMUTABLE
  AS 'BEGIN RETURN bttextcmp($1::text, $2::text); END';
CREATE FUNCTION spc_jlt(json, json) RETURNS bool LANGUAGE sql IMMUTABLE
  AS 'SELECT spc_jcmp($1, $2) < 0';
CREATE FUNCTION spc_jle(json, json) RETURNS bool LANGUAGE sql IMMUTABLE
  AS 'SELECT spc_jcmp($1, $2) <= 0';
CREATE FUNCTION spc_jeq(json, json) RETURNS bool LANGUAGE sql IMMUTABLE
  AS 'SELECT spc_jcmp($1, $2) = 0';
CREATE FUNCTION spc_jge(json, json) RETURNS bool LANGUAGE sql IMMUTABLE
  AS 'SELECT spc_jcmp($1, $2) >= 0';
CREATE FUNCTION spc_jgt(json, json) RETURNS bool LANGUAGE sql IMMUTABLE
  AS 'SELECT spc_jcmp($1, $2) > 0';
CREATE OPERATOR < (LEFTARG = json, RIGHTARG = json, FUNCTION = spc_jlt);
CREATE OPERATOR <= (LEFTARG = json, RIGHTARG = json, FUNCTION = spc_jle);
CREATE OPERATOR = (LEFTARG = json, RIGHTARG = json, FUNCTION = spc_jeq);
CREATE OPERATOR >= (LEFTARG = json, RIGHTARG = json, FUNCTION = spc_jge);
CREATE OPERATOR > (LEFTARG = json, RIGHTARG = json, FUNCTION = spc_jgt);
CREATE OPERATOR CLASS spc_json_ops DEFAULT FOR TYPE json USING btree AS
  OPERATOR 1 <, OPERATOR 2 <=, OPERATOR 3 =, OPERATOR 4 >=, OPERATOR 5 >,
  FUNCTION 1 spc_jcmp(json, json);
));
my $greatest = "SET plan_cache_mode = force_generic_plan;\n"
  . "PREPARE p_max AS SELECT GREATEST('1'::json, '2'::json)::text;\n"
  . "EXECUTE p_max;\n";
is($node->safe_psql('postgres', $greatest), '2');
$before = $node->safe_psql('postgres', $hits);
is($node->safe_psql('postgres', $greatest), '2');
is($node->safe_psql('postgres', $hits),
	$before, 'plan folding a user comparison function is not shared');
$node->safe_psql('postgres',
	q(CREATE OR REPLACE FUNCTION spc_jcmp(json, json) RETURNS int
	  LANGUAGE plpgsql IMMUTABLE
	  AS 'BEGIN RETURN bttextcmp($2::text, $1::text); END'));
is($node->safe_psql('postgres', $greatest),
	'1', 'replacing the comparison function changes the result');

# Taking a field out of a composite value is simplified away if the type still
# has that field.  The composite type may no longer appear in the finished plan,
# so it is not shared unless the value is a row of a table in the query.  A
# dropped field reads as NULL.
$node->safe_psql(
	'postgres', q(
CREATE TYPE spc_ct AS (a int, b int);
CREATE TABLE spc_row (a int, b int);
INSERT INTO spc_row VALUES (1, 2);
CREATE FUNCTION spc_field(spc_row) RETURNS int LANGUAGE sql STABLE
  RETURN ($1).a;
));
my $table_field = "SET plan_cache_mode = force_generic_plan;\n"
  . "PREPARE p_field AS SELECT spc_field(r) FROM spc_row r;\n"
  . "EXECUTE p_field;\n";
$node->safe_psql('postgres', $table_field);
$before = $node->safe_psql('postgres', $hits);
is($node->safe_psql('postgres', $table_field), '1');
cmp_ok($node->safe_psql('postgres', $hits),
	'>', $before, 'plan taking a field of a table row is shared');

foreach my $case ([ 'ROW', '(ROW($1, 2)::spc_ct).a' ],
	[ 'constant', q{('(1,2)'::spc_ct).a + $1 - 1} ])
{
	my ($what, $expr) = @$case;
	my $prepare = "SET plan_cache_mode = force_generic_plan;\n"
	  . "PREPARE p_field(int) AS SELECT coalesce($expr, -1);\n";

	my $session = $node->background_psql('postgres');
	$session->query_safe($prepare);
	is($node->safe_psql('postgres', $prepare . 'EXECUTE p_field(1);'), '1');
	$node->safe_psql('postgres',
		'ALTER TYPE spc_ct DROP ATTRIBUTE a');
	is($session->query_safe('EXECUTE p_field(1);'),
		'-1', "$what: plan reading a dropped field is not used");
	$session->quit;
	$node->safe_psql('postgres',
		'DROP TYPE spc_ct; CREATE TYPE spc_ct AS (a int, b int)');
}

# The same for a row that a function returns
$node->safe_psql(
	'postgres', q(
CREATE FUNCTION spc_ct_field(spc_ct) RETURNS int LANGUAGE sql STABLE
  RETURN ($1).a;
CREATE FUNCTION spc_ct_make(int) RETURNS spc_ct LANGUAGE plpgsql STABLE
  AS 'BEGIN RETURN ROW($1, 2)::spc_ct; END';
));
my $func_field = "SET plan_cache_mode = force_generic_plan;\n"
  . "PREPARE p_field(int) AS SELECT spc_ct_field(f) FROM spc_ct_make(\$1) f;\n"
  . "EXECUTE p_field(7);\n";
$node->safe_psql('postgres', $func_field);
$before = $node->safe_psql('postgres', $hits);
is($node->safe_psql('postgres', $func_field), '7');
is($node->safe_psql('postgres', $hits),
	$before, 'plan taking a field of a function result is not shared');

# Planning reads catalogs that the finished plan does not mention: the cast that
# an inlined function applies to its result, the columns of the composite type a
# set-returning function returns, and the initial values of two aggregates that
# share a transition state.  Changing them must not leave a stale shared plan.
$node->safe_psql(
	'postgres', q(
CREATE TYPE spc_src AS (x int);
CREATE TYPE spc_dst AS (x int);
CREATE FUNCTION spc_cast1(spc_src) RETURNS spc_dst LANGUAGE plpgsql IMMUTABLE
  AS 'BEGIN RETURN ROW(($1).x + 1)::spc_dst; END';
CREATE FUNCTION spc_cast2(spc_src) RETURNS spc_dst LANGUAGE plpgsql IMMUTABLE
  AS 'BEGIN RETURN ROW(($1).x + 100)::spc_dst; END';
CREATE CAST (spc_src AS spc_dst) WITH FUNCTION spc_cast1(spc_src) AS ASSIGNMENT;
CREATE FUNCTION spc_conv(spc_src) RETURNS spc_dst LANGUAGE sql STABLE
  RETURN $1;
CREATE TYPE spc_ret AS (a int, b int);
CREATE FUNCTION spc_srf(int) RETURNS SETOF spc_ret LANGUAGE sql STABLE
  BEGIN ATOMIC SELECT $1, -1; END;
CREATE TYPE spc_state AS (a int, b int);
CREATE FUNCTION spc_sfunc(spc_state, int) RETURNS spc_state
  LANGUAGE plpgsql AS 'BEGIN RETURN $1; END';
CREATE FUNCTION spc_ffunc(spc_state) RETURNS text
  LANGUAGE plpgsql AS 'BEGIN RETURN $1::text; END';
CREATE AGGREGATE spc_agg1(int)
  (SFUNC = spc_sfunc, STYPE = spc_state, FINALFUNC = spc_ffunc,
   INITCOND = '(1,01)');
CREATE AGGREGATE spc_agg2(int)
  (SFUNC = spc_sfunc, STYPE = spc_state, FINALFUNC = spc_ffunc,
   INITCOND = '(1,1)');
));
my $p_cast = "SET plan_cache_mode = force_generic_plan;\n"
  . "PREPARE p(spc_src) AS SELECT spc_conv(\$1);\n"
  . "EXECUTE p(ROW(5)::spc_src);\n";
is($node->safe_psql('postgres', $p_cast), '(6)');
$node->safe_psql(
	'postgres', q(
DROP CAST (spc_src AS spc_dst);
CREATE CAST (spc_src AS spc_dst) WITH FUNCTION spc_cast2(spc_src) AS ASSIGNMENT;
));
is($node->safe_psql('postgres', $p_cast),
	'(105)', 'plan with a replaced cast is not used');

my $p_srf = "SET plan_cache_mode = force_generic_plan;\n"
  . "PREPARE p(int) AS SELECT a FROM spc_srf(\$1);\n"
  . "EXECUTE p(10);\n";
is($node->safe_psql('postgres', $p_srf), '10');
$node->safe_psql('postgres',
	'ALTER TYPE spc_ret ALTER ATTRIBUTE b TYPE point');
my ($srf_ret, $srf_out, $srf_err) = $node->psql('postgres', $p_srf);
like($srf_err, qr/return type mismatch/,
	'plan of a function whose result type changed is not used');

my $p_agg = "SET plan_cache_mode = force_generic_plan;\n"
  . "PREPARE p(int) AS SELECT spc_agg1(g), spc_agg2(g)"
  . " FROM generate_series(1, \$1) g;\n"
  . "EXECUTE p(1);\n";
is($node->safe_psql('postgres', $p_agg), '(1,1)|(1,1)');
$node->safe_psql('postgres',
	'ALTER TYPE spc_state ALTER ATTRIBUTE b TYPE text');
is($node->safe_psql('postgres', $p_agg),
	'(1,01)|(1,1)', 'plan sharing an outdated aggregate state is not used');

# The same when initial values of a built-in type are equal only for now.
$node->safe_psql(
	'postgres', q(
CREATE TABLE spc_reg (x int);
CREATE FUNCTION spc_reg_sfunc(regclass, int) RETURNS regclass
  LANGUAGE sql IMMUTABLE RETURN $1;
CREATE AGGREGATE spc_reg1(int)
  (SFUNC = spc_reg_sfunc, STYPE = regclass, INITCOND = 'spc_reg');
DO $$ BEGIN
  EXECUTE format('CREATE AGGREGATE spc_reg2(int)
    (SFUNC = spc_reg_sfunc, STYPE = regclass, INITCOND = %L)',
    'spc_reg'::regclass::oid);
END $$;
));
my $p_reg = "SET plan_cache_mode = force_generic_plan;\n"
  . "PREPARE p(int) AS SELECT spc_reg1(g) = spc_reg2(g)"
  . " FROM generate_series(1, \$1) g;\n"
  . "EXECUTE p(1);\n";
is($node->safe_psql('postgres', $p_reg), 't');
$node->safe_psql('postgres',
	'ALTER TABLE spc_reg RENAME TO spc_reg_old; CREATE TABLE spc_reg (x int)'
);
is($node->safe_psql('postgres', $p_reg),
	'f', 'plan merging aggregates whose initial values changed is not used');

# Parallel array_agg() needs the send and receive functions of its input type.
$node->safe_psql(
	'postgres', q(
CREATE TYPE spc_bin;
CREATE FUNCTION spc_bin_in(cstring) RETURNS spc_bin
  LANGUAGE internal IMMUTABLE STRICT AS 'textin';
CREATE FUNCTION spc_bin_out(spc_bin) RETURNS cstring
  LANGUAGE internal IMMUTABLE STRICT AS 'textout';
CREATE FUNCTION spc_bin_recv(internal) RETURNS spc_bin
  LANGUAGE internal STABLE STRICT AS 'textrecv';
CREATE FUNCTION spc_bin_send(spc_bin) RETURNS bytea
  LANGUAGE internal STABLE STRICT AS 'textsend';
CREATE TYPE spc_bin (INPUT = spc_bin_in, OUTPUT = spc_bin_out,
  RECEIVE = spc_bin_recv, SEND = spc_bin_send, LIKE = text);
CREATE TABLE spc_bins (v spc_bin);
INSERT INTO spc_bins SELECT g::text::spc_bin FROM generate_series(1, 20000) g;
ANALYZE spc_bins;
));
my $p_bin = "SET plan_cache_mode = force_generic_plan;\n"
  . "SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0;\n"
  . "SET min_parallel_table_scan_size = 0;\n"
  . "PREPARE p AS SELECT cardinality(array_agg(v)) FROM spc_bins;\n"
  . "EXECUTE p;\n";
my $bin_session = $node->background_psql('postgres');
$bin_session->query_safe($p_bin);
$before = $node->safe_psql('postgres', $hits);
is($node->safe_psql('postgres', $p_bin), '20000');
cmp_ok($node->safe_psql('postgres', $hits),
	'>', $before, 'parallel array_agg plan is shared');
like(
	$node->safe_psql('postgres', $p_bin . 'EXPLAIN (COSTS OFF) EXECUTE p;'),
	qr/Partial Aggregate/,
	'array_agg plan is parallel');
$node->safe_psql('postgres',
	'ALTER TYPE spc_bin SET (SEND = NONE, RECEIVE = NONE)');
is($node->safe_psql('postgres', $p_bin),
	'20000', 'shared plan using a removed send function is not used');
is($bin_session->query_safe('EXECUTE p;'),
	'20000', 'nor is a local one');
$bin_session->quit;

# A comparison of anonymous records calls the functions of their fields' types.
$node->safe_psql(
	'postgres', q(
CREATE TYPE spc_fld AS ENUM ('a', 'b');
));
my $p_rec = "SET plan_cache_mode = force_generic_plan;\n"
  . "PREPARE p AS SELECT ARRAY[ROW('a'::spc_fld)] < ARRAY[ROW('b'::spc_fld)];\n"
  . "EXECUTE p;\n";
$node->safe_psql('postgres', $p_rec);
$before = $node->safe_psql('postgres', $hits);
is($node->safe_psql('postgres', $p_rec), 't');
is($node->safe_psql('postgres', $hits),
	$before, 'folded comparison of records with user types is not shared');

# A set-returning function returning a composite type is no obstacle when it is
# not inlined.
$node->safe_psql(
	'postgres', q(
CREATE FUNCTION spc_srf_one(int) RETURNS SETOF spc_ret LANGUAGE sql STABLE
  BEGIN ATOMIC SELECT ROW($1, NULL)::spc_ret; END;
));
my $p_one = "SET plan_cache_mode = force_generic_plan;\n"
  . "PREPARE p(int) AS SELECT a FROM spc_srf_one(\$1);\n"
  . "EXECUTE p(10);\n";
is($node->safe_psql('postgres', $p_one), '10');
$before = $node->safe_psql('postgres', $hits);
is($node->safe_psql('postgres', $p_one), '10');
cmp_ok($node->safe_psql('postgres', $hits),
	'>', $before, 'plan with a function that is not inlined is shared');

# A plan depends on the columns of the composite types it uses, also of nested
# ones: they decide whether the type can be hashed or sorted, and a function
# scan returns all of them.  Use a separate table for each wrapper type so the
# scan's physical target list does not expose spc_in directly.
$node->safe_psql(
	'postgres', q(
CREATE TYPE spc_in AS (a int, b int);
CREATE TYPE spc_out AS (x spc_in);
CREATE DOMAIN spc_dom AS spc_in;
CREATE TYPE spc_rng AS RANGE (subtype = spc_in, multirange_type_name = spc_mrng);
CREATE TABLE spc_rowt (a int, b int);
CREATE TABLE spc_jc (c spc_in);
CREATE TABLE spc_jn (n spc_out);
CREATE TABLE spc_jd (d spc_dom);
CREATE TABLE spc_ja (a spc_in[]);
CREATE TABLE spc_jrg (rg spc_rng);
CREATE TABLE spc_jmrg (mrg spc_mrng);
CREATE TABLE spc_jr (r spc_rowt);
INSERT INTO spc_jc SELECT ROW(g, g)::spc_in FROM generate_series(1, 1000) g;
INSERT INTO spc_jn SELECT ROW(ROW(g, g)::spc_in)::spc_out FROM generate_series(1, 1000) g;
INSERT INTO spc_jd SELECT ROW(g, g)::spc_in FROM generate_series(1, 1000) g;
INSERT INTO spc_ja SELECT ARRAY[ROW(g, g)::spc_in] FROM generate_series(1, 1000) g;
INSERT INTO spc_jrg SELECT spc_rng(ROW(g, g)::spc_in, ROW(g + 1, g)::spc_in) FROM generate_series(1, 1000) g;
INSERT INTO spc_jmrg SELECT spc_mrng(spc_rng(ROW(g, g)::spc_in, ROW(g + 1, g)::spc_in)) FROM generate_series(1, 1000) g;
INSERT INTO spc_jr SELECT ROW(g, g)::spc_rowt FROM generate_series(1, 1000) g;
ANALYZE spc_jc, spc_jn, spc_jd, spc_ja, spc_jrg, spc_jmrg, spc_jr;
CREATE FUNCTION spc_join() RETURNS SETOF bigint LANGUAGE sql STABLE
  BEGIN ATOMIC SELECT count(*) FROM spc_jc x JOIN spc_jc y ON x.c = y.c; END;
CREATE TYPE spc_fr AS (a int, b int);
CREATE FUNCTION spc_fscan(int) RETURNS SETOF spc_fr LANGUAGE plpgsql
  AS 'DECLARE r spc_fr; BEGIN r.a := $1; RETURN NEXT r; END';
));
my $add = 'ALTER TYPE spc_in ADD ATTRIBUTE h bit(3)';
my $del = 'ALTER TYPE spc_in DROP ATTRIBUTE h';
foreach my $case (
	[ 'hash join', 'SELECT count(*) FROM spc_jc x JOIN spc_jc y ON x.c = y.c', '1000', $add, $del ],
	[ 'nested type', 'SELECT count(*) FROM spc_jn x JOIN spc_jn y ON x.n = y.n', '1000', $add, $del ],
	[ 'domain', 'SELECT count(*) FROM spc_jd x JOIN spc_jd y ON x.d = y.d', '1000', $add, $del ],
	[ 'array', 'SELECT count(*) FROM spc_ja x JOIN spc_ja y ON x.a = y.a', '1000', $add, $del ],
	[ 'range', 'SELECT count(*) FROM spc_jrg x JOIN spc_jrg y ON x.rg = y.rg', '1000', $add, $del ],
	[ 'multirange', 'SELECT count(*) FROM spc_jmrg x JOIN spc_jmrg y ON x.mrg = y.mrg', '1000', $add, $del ],
	[ 'inlined function', 'SELECT * FROM spc_join()', '1000', $add, $del ],
	[
		'table row',
		'SELECT count(*) FROM spc_jr x JOIN spc_jr y ON x.r = y.r',
		'1000',
		'ALTER TABLE spc_rowt ADD COLUMN h bit(3)',
		'ALTER TABLE spc_rowt DROP COLUMN h'
	],
	[
		'function scan',
		'SELECT sum(a) FROM spc_fscan(3)',
		'3',
		'ALTER TYPE spc_fr ALTER ATTRIBUTE b TYPE text',
		'DROP FUNCTION spc_fscan'
	])
{
	my ($what, $query, $expected, $ddl, $undo) = @$case;
	my $sql = "SET plan_cache_mode = force_generic_plan;\n"
	  . "SET enable_mergejoin = off;\n"
	  . "PREPARE p AS $query;\n"
	  . "EXECUTE p;\n";
	$node->safe_psql('postgres', $sql);
	$before = $node->safe_psql('postgres', $hits);
	is($node->safe_psql('postgres', $sql), $expected);
	cmp_ok($node->safe_psql('postgres', $hits),
		'>', $before, "$what: plan using a composite type is shared");
	$node->safe_psql('postgres', $ddl);
	$before = $node->safe_psql('postgres', $hits);
	my ($ret, $out, $err) = $node->psql('postgres', $sql);
	is($out, $expected, "$what: changing the type discards the plan")
	  or diag($err);
	is($node->safe_psql('postgres', $hits),
		$before, "$what: old plan was not reused");
	$node->safe_psql('postgres', $undo);
}

# A shared generic plan rejected on cost must not keep the locks that restoring
# it took on every partition.
$node->safe_psql(
	'postgres', q(
CREATE TABLE spc_pt (k int) PARTITION BY LIST (k);
CREATE TABLE spc_pt1 PARTITION OF spc_pt FOR VALUES IN (1);
CREATE TABLE spc_pt2 PARTITION OF spc_pt FOR VALUES IN (2);
));
my $prune = "PREPARE p_pt(int) AS SELECT count(*) FROM spc_pt WHERE k = \$1;\n";
$node->safe_psql('postgres',
	"SET plan_cache_mode = force_generic_plan;\n" . $prune . "EXECUTE p_pt(1);");
$before = $node->safe_psql('postgres', $hits);
is( $node->safe_psql(
		'postgres',
		$prune
		  . ("EXECUTE p_pt(1);\n" x 5)
		  . "BEGIN;\n"
		  . "EXECUTE p_pt(1);\n"
		  . "SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid()"
		  . " AND relation = 'spc_pt2'::regclass;\n"
		  . "COMMIT;"),
	join("\n", ('0') x 7),
	'rejected shared plan leaves no partition locked');
cmp_ok($node->safe_psql('postgres', $hits),
	'>', $before, 'the generic plan was restored from the shared cache');

# An operator family's support functions are looked up while planning.
$node->safe_psql(
	'postgres', q(
CREATE TABLE spc_am (k int);
CREATE OPERATOR FAMILY spc_fam USING btree;
));
my $am = "SET plan_cache_mode = force_generic_plan;\n"
  . "PREPARE p_am AS SELECT count(*) FROM spc_am;\n"
  . "EXECUTE p_am;\n";
$node->safe_psql('postgres', $am);
$before = $node->safe_psql('postgres', $hits);
$node->safe_psql('postgres', $am);
cmp_ok($node->safe_psql('postgres', $hits), '>', $before, 'plan is shared');
$node->safe_psql('postgres',
	'ALTER OPERATOR FAMILY spc_fam USING btree '
	  . 'ADD FUNCTION 1 (int4, int8) btint48cmp(int4, int8)');
$before = $node->safe_psql('postgres', $hits);
$node->safe_psql('postgres', $am);
is($node->safe_psql('postgres', $hits),
	$before, 'operator family change discards shared plans');

# So are default operator classes.  This one has no members of its own, so only
# pg_opclass changes.
$node->safe_psql('postgres', $am);
$node->safe_psql('postgres',
	'CREATE OPERATOR CLASS spc_empty FOR TYPE int4 USING btree '
	  . 'FAMILY spc_fam AS STORAGE int4');
$before = $node->safe_psql('postgres', $hits);
$node->safe_psql('postgres', $am);
is($node->safe_psql('postgres', $hits),
	$before, 'operator class change discards shared plans');

# Changing any function discards the plans of its database only.
$node->safe_psql('postgres', 'CREATE DATABASE spc_db2');
$node->safe_psql('spc_db2', 'CREATE TABLE spc_am (k int)');
$node->safe_psql('spc_db2', $am);
$node->safe_psql('postgres', $am);
$node->safe_psql('postgres', 'ALTER FUNCTION f_mul(int) COST 2');
$before = $node->safe_psql('postgres', $hits);
$node->safe_psql('postgres', $am);
is($node->safe_psql('postgres', $hits),
	$before, 'function change discards plans that do not use it');
$node->safe_psql('spc_db2', $am);
cmp_ok($node->safe_psql('postgres', $hits),
	'>', $before, 'but not those of another database');

# A constraint added to a parent domain applies to plans that cast to a child.
$node->safe_psql('postgres',
	'CREATE DOMAIN spc_d1 AS int; CREATE DOMAIN spc_d2 AS spc_d1');
my $dom = "SET plan_cache_mode = force_generic_plan;\n"
  . "PREPARE p_dom(int) AS SELECT \$1::spc_d2;\n"
  . "EXECUTE p_dom(-5);\n";
is($node->safe_psql('postgres', $dom), '-5');
$before = $node->safe_psql('postgres', $hits);
is($node->safe_psql('postgres', $dom), '-5');
cmp_ok($node->safe_psql('postgres', $hits), '>', $before, 'cast is shared');
$node->safe_psql('postgres',
	'ALTER DOMAIN spc_d1 ADD CONSTRAINT spc_pos CHECK (VALUE > 0)');
my ($rc, $out, $err) = $node->psql('postgres', $dom);
like($err, qr/violates check constraint/,
	'parent domain constraint is enforced by new sessions');

# A literal in an inlined SQL function body is converted while planning.
$node->safe_psql(
	'postgres', q(
CREATE FUNCTION spc_now() RETURNS timestamptz LANGUAGE sql STABLE
  AS $$ SELECT 'now'::timestamptz $$;
CREATE FUNCTION spc_nows() RETURNS SETOF timestamptz LANGUAGE sql STABLE
  AS $$ SELECT 'now'::timestamptz $$;
));
foreach my $query ('SELECT spc_now()', 'SELECT * FROM spc_nows()')
{
	my $sql = "SET plan_cache_mode = force_generic_plan;\n"
	  . "PREPARE p_fnow AS $query;\n"
	  . "EXECUTE p_fnow;\n";
	my $first = $node->safe_psql('postgres', $sql);
	isnt($node->safe_psql('postgres', $sql),
		$first, "frozen 'now' is not shared: $query");
}

# New statistics discard shared plans even when pg_class stays the same.
$node->safe_psql('postgres',
	'CREATE TABLE spc_an AS SELECT g AS v FROM generate_series(1, 1000) g');
# relallvisible must not change between the two ANALYZEs.
$node->safe_psql('postgres', 'VACUUM (FREEZE, ANALYZE) spc_an');
my $an = "SET plan_cache_mode = force_generic_plan;\n"
  . "PREPARE p_an AS SELECT count(*) FROM spc_an;\n"
  . "EXECUTE p_an;\n";
$node->safe_psql('postgres', $an);
$before = $node->safe_psql('postgres', $hits);
$node->safe_psql('postgres', $an);
cmp_ok($node->safe_psql('postgres', $hits), '>', $before, 'count is shared');
$node->safe_psql('postgres', 'ANALYZE spc_an');
$before = $node->safe_psql('postgres', $hits);
$node->safe_psql('postgres', $an);
is($node->safe_psql('postgres', $hits),
	$before, 'ANALYZE discards shared plans');

# Hints precede the statement, so they are part of the key.
my $hinted = sub {
	return "SET plan_cache_mode = force_generic_plan;\n"
	  . "/*+ $_[0] */ PREPARE p_hint AS SELECT count(*) FROM spc_an;\n"
	  . "EXECUTE p_hint;\n";
};
$node->safe_psql('postgres', $hinted->('SeqScan(spc_an)'));
$before = $node->safe_psql('postgres', $hits);
$node->safe_psql('postgres', $hinted->('SeqScan(spc_an)'));
cmp_ok($node->safe_psql('postgres', $hits),
	'>', $before, 'same hint shares the plan');
$before = $node->safe_psql('postgres', $hits);
$node->safe_psql('postgres', $hinted->('IndexScan(spc_an)'));
is($node->safe_psql('postgres', $hits),
	$before, 'different hint does not share the plan');

# Utility statements sent over the protocol are not shared.
my $explain = "SET plan_cache_mode = force_generic_plan;\n"
  . "EXPLAIN (COSTS OFF) SELECT v FROM spc_an WHERE v = \$1 \\bind 1 \\g\n";
$node->safe_psql('postgres', $explain);
$before = $node->safe_psql('postgres', $hits);
$node->safe_psql('postgres', $explain);
is($node->safe_psql('postgres', $hits),
	$before, 'EXPLAIN over the protocol neither publishes nor reads plans');

# A statement whose query tree was evicted still locks every relation that
# planning would, including one its plan does not reference.
$node->safe_psql('postgres',
	'CREATE TABLE spc_lk (k int); CREATE TABLE spc_lk_unused (k int)');
my $holder = $node->background_psql('postgres');
my $evicted = $node->background_psql('postgres', on_error_stop => 0);
$evicted->query_safe("SET plan_cache_mode = force_generic_plan");
$evicted->query_safe("SET plan_cache_max_size = '1kB'");
$evicted->query_safe(
	"PREPARE p_lk AS WITH unused AS (SELECT * FROM spc_lk_unused) "
	  . "SELECT count(*) FROM spc_lk");
$evicted->query_safe("EXECUTE p_lk");
$evicted->query_safe("PREPARE p_push AS SELECT count(*) FROM spc_am");
$evicted->query_safe("EXECUTE p_push");
$holder->query_safe("BEGIN; LOCK TABLE spc_lk_unused");
$evicted->query_safe("SET lock_timeout = '200ms'");
$evicted->query("\\bind_named p_lk \\g");
like($evicted->{stderr}, qr/lock timeout/,
	'evicted statement waits for a lock on an unreferenced relation');
$evicted->{stderr} = '';
$holder->query_safe('COMMIT');
is($evicted->query_safe("\\bind_named p_lk \\g"),
	'0', 'and runs once it is released');
$holder->quit;
$evicted->quit;

# An evicted statement locks relations in the order planning does.
$node->safe_psql('postgres',
		'CREATE TABLE spc_lo1 (k int); CREATE TABLE spc_lo2 (k int);'
	  . 'INSERT INTO spc_lo1 VALUES (1)');
$holder = $node->background_psql('postgres');
$evicted = $node->background_psql('postgres');
$evicted->query_safe("SET plan_cache_mode = force_generic_plan");
$evicted->query_safe("SET plan_cache_max_size = '1kB'");
$evicted->query_safe(
	"PREPARE p_lo AS SELECT (SELECT count(*) FROM spc_lo2) FROM spc_lo1");
$evicted->query_safe("EXECUTE p_lo");
$evicted->query_safe("PREPARE p_push AS SELECT count(*) FROM spc_am");
$evicted->query_safe("EXECUTE p_push");
$holder->query_safe("BEGIN; LOCK TABLE spc_lo2");
$evicted->query_until(qr/sent/, "\\echo sent\n\\bind_named p_lo \\g\n");
$node->poll_query_until('postgres',
		"SELECT count(*) = 1 FROM pg_locks "
	  . "WHERE relation = 'spc_lo2'::regclass AND NOT granted")
  or die "statement did not block";
is( $node->safe_psql(
		'postgres',
		"SELECT count(*) FROM pg_locks l JOIN pg_locks w USING (pid) "
		  . "WHERE w.relation = 'spc_lo2'::regclass AND NOT w.granted "
		  . "AND l.relation = 'spc_lo1'::regclass AND l.granted"),
	'1',
	'evicted statement locks the outer relation before the sublink one');
$holder->query_safe('COMMIT');
$holder->quit;
$evicted->quit;

# A folded composite value has the layout its type had then.  Further
# simplification can remove the type from the finished plan, so it is not
# shared.
$node->safe_psql(
	'postgres', q(
CREATE TYPE spc_comp AS (a int, b int);
CREATE FUNCTION spc_mk() RETURNS spc_comp LANGUAGE sql STABLE
  RETURN ROW(10, 20)::spc_comp;
));
my $comp = "SET plan_cache_mode = force_generic_plan;\n"
  . "PREPARE p_comp AS SELECT spc_mk();\n"
  . "EXECUTE p_comp;\n";
is($node->safe_psql('postgres', $comp), '(10,20)');
$before = $node->safe_psql('postgres', $hits);
is($node->safe_psql('postgres', $comp), '(10,20)');
is($node->safe_psql('postgres', $hits),
	$before, 'folded composite value plan is not shared');

# Changing a function that an expression node calls implicitly, or the handler
# of a subscripted type, discards the shared plans that contain it.
$node->safe_psql(
	'postgres', q(
CREATE TYPE spc_int;
CREATE FUNCTION spc_int_in(cstring) RETURNS spc_int
  LANGUAGE internal IMMUTABLE STRICT LEAKPROOF AS 'int4in';
CREATE FUNCTION spc_int_out(spc_int) RETURNS cstring
  LANGUAGE internal IMMUTABLE STRICT LEAKPROOF AS 'int4out';
CREATE TYPE spc_int (INPUT = spc_int_in, OUTPUT = spc_int_out, LIKE = int4);
CREATE FUNCTION spc_int_lt(spc_int, spc_int) RETURNS bool
  LANGUAGE internal IMMUTABLE STRICT AS 'int4lt';
CREATE FUNCTION spc_int_le(spc_int, spc_int) RETURNS bool
  LANGUAGE internal IMMUTABLE STRICT AS 'int4le';
CREATE FUNCTION spc_int_eq(spc_int, spc_int) RETURNS bool
  LANGUAGE internal IMMUTABLE STRICT AS 'int4eq';
CREATE FUNCTION spc_int_ge(spc_int, spc_int) RETURNS bool
  LANGUAGE internal IMMUTABLE STRICT AS 'int4ge';
CREATE FUNCTION spc_int_gt(spc_int, spc_int) RETURNS bool
  LANGUAGE internal IMMUTABLE STRICT AS 'int4gt';
CREATE FUNCTION spc_int_cmp(spc_int, spc_int) RETURNS int
  LANGUAGE internal IMMUTABLE STRICT AS 'btint4cmp';
CREATE OPERATOR < (LEFTARG = spc_int, RIGHTARG = spc_int, FUNCTION = spc_int_lt);
CREATE OPERATOR <= (LEFTARG = spc_int, RIGHTARG = spc_int, FUNCTION = spc_int_le);
CREATE OPERATOR = (LEFTARG = spc_int, RIGHTARG = spc_int, FUNCTION = spc_int_eq);
CREATE OPERATOR >= (LEFTARG = spc_int, RIGHTARG = spc_int, FUNCTION = spc_int_ge);
CREATE OPERATOR > (LEFTARG = spc_int, RIGHTARG = spc_int, FUNCTION = spc_int_gt);
CREATE OPERATOR CLASS spc_int_ops DEFAULT FOR TYPE spc_int USING btree AS
  OPERATOR 1 <, OPERATOR 2 <=, OPERATOR 3 =, OPERATOR 4 >=, OPERATOR 5 >,
  FUNCTION 1 spc_int_cmp(spc_int, spc_int);
CREATE TABLE spc_leak (id int, v spc_int);
CREATE VIEW spc_barrier WITH (security_barrier)
  AS SELECT * FROM spc_leak WHERE id > 0;

CREATE TYPE spc_pair;
CREATE FUNCTION spc_pair_in(cstring) RETURNS spc_pair
  LANGUAGE internal IMMUTABLE STRICT AS 'point_in';
CREATE FUNCTION spc_pair_out(spc_pair) RETURNS cstring
  LANGUAGE internal IMMUTABLE STRICT AS 'point_out';
CREATE FUNCTION spc_pair_sub(internal) RETURNS internal
  LANGUAGE internal IMMUTABLE STRICT AS 'raw_array_subscript_handler';
CREATE TYPE spc_pair (INPUT = spc_pair_in, OUTPUT = spc_pair_out,
  LIKE = point, ELEMENT = float8, SUBSCRIPT = spc_pair_sub);
CREATE FUNCTION spc_pair_sub2(internal) RETURNS internal
  LANGUAGE internal IMMUTABLE STRICT AS 'raw_array_subscript_handler';
CREATE TABLE spc_pairs (p spc_pair);

CREATE FUNCTION spc_tsm(internal) RETURNS tsm_handler
  LANGUAGE internal STRICT AS 'tsm_bernoulli_handler';
));
foreach my $case (
	[
		'a cast through I/O functions',
		q{SELECT count(*) FROM spc_barrier WHERE v::text = '1'},
		'ALTER FUNCTION spc_int_out NOT LEAKPROOF'
	],
	[
		'a row comparison',
		'SELECT count(*) FROM spc_leak a, spc_leak b WHERE (a.v, a.id) < (b.v, b.id)',
		'ALTER FUNCTION spc_int_lt COST 2'
	],
	[
		'GREATEST',
		'SELECT GREATEST(a.v, b.v) FROM spc_leak a, spc_leak b',
		'ALTER FUNCTION spc_int_cmp COST 2'
	],
	[
		'subscripting',
		'SELECT p[0] FROM spc_pairs',
		'ALTER TYPE spc_pair SET (SUBSCRIPT = spc_pair_sub2)'
	],
	[
		'TABLESAMPLE',
		'SELECT count(*) FROM spc_leak TABLESAMPLE spc_tsm (50)',
		'ALTER FUNCTION spc_tsm COST 2'
	])
{
	my ($what, $query, $ddl) = @$case;
	my $sql = "SET plan_cache_mode = force_generic_plan;\n"
	  . "PREPARE p_impl AS $query;\n"
	  . "EXECUTE p_impl;\n";
	$node->safe_psql('postgres', $sql);
	$before = $node->safe_psql('postgres', $hits);
	$node->safe_psql('postgres', $sql);
	cmp_ok($node->safe_psql('postgres', $hits),
		'>', $before, "plan with $what is shared");
	$node->safe_psql('postgres', $ddl);
	$before = $node->safe_psql('postgres', $hits);
	$node->safe_psql('postgres', $sql);
	is($node->safe_psql('postgres', $hits),
		$before, "and discarded by $ddl");
}

# Names in a function body kept as text are looked up while planning.  Creating
# a table that hides another one invalidates nothing.
$node->safe_psql(
	'postgres', q(
SET check_function_bodies = off;
CREATE SCHEMA spc_s1;
CREATE SCHEMA spc_s2;
CREATE TABLE spc_s2.spc_hidden AS SELECT 'old' AS v;
CREATE FUNCTION spc_text_set() RETURNS SETOF text LANGUAGE sql STABLE
  AS 'SELECT v FROM spc_hidden';
CREATE FUNCTION spc_s2.spc_name(int) RETURNS text LANGUAGE sql STABLE
  RETURN 'old' || $1;
CREATE FUNCTION spc_text_scalar(int) RETURNS text LANGUAGE sql STABLE
  AS 'SELECT spc_name($1)';
));
my $shadow = "SET search_path = spc_s1, spc_s2, public;\n"
  . "SET plan_cache_mode = force_generic_plan;\n"
  . "PREPARE p_set AS SELECT * FROM spc_text_set();\n"
  . "PREPARE p_scalar(int) AS SELECT spc_text_scalar(\$1);\n"
  . "EXECUTE p_set;\n"
  . "EXECUTE p_scalar(1);\n";
is($node->safe_psql('postgres', $shadow), "old\nold1");
$node->safe_psql(
	'postgres', q(
CREATE TABLE spc_s1.spc_hidden AS SELECT 'new' AS v;
CREATE FUNCTION spc_s1.spc_name(int) RETURNS text LANGUAGE sql STABLE
  RETURN 'new' || $1;
));
is($node->safe_psql('postgres', $shadow),
	"new\nnew1", 'names in a function body are looked up again');

# The planner relies on functions that the plan does not record.  Each of these
# plans is shared, and may be wrong once the function changes.
$node->safe_psql(
	'postgres', q(
CREATE FUNCTION spc_strict(int) RETURNS int LANGUAGE plpgsql STRICT
  AS 'BEGIN RETURN 42; END';
CREATE FUNCTION spc_wrap() RETURNS int LANGUAGE sql RETURN spc_strict(NULL);

CREATE FUNCTION spc_key(int) RETURNS int LANGUAGE sql IMMUTABLE RETURN $1;
CREATE TABLE spc_kp (v int) PARTITION BY LIST (spc_key(v));
CREATE TABLE spc_kp1 PARTITION OF spc_kp FOR VALUES IN (1);

CREATE TABLE spc_chk (v spc_int CHECK (v > '10'));

CREATE TABLE spc_up (v spc_int[]) PARTITION BY LIST (v);
CREATE TABLE spc_up1 PARTITION OF spc_up FOR VALUES IN ('{1}');
CREATE TABLE spc_up2 PARTITION OF spc_up FOR VALUES IN ('{2}');
INSERT INTO spc_up VALUES ('{1}'), ('{2}');
));
foreach my $case (
	[
		'strict function called with NULL',
		'SELECT spc_wrap()',
		'',
		'ALTER FUNCTION spc_strict CALLED ON NULL INPUT',
		'42'
	],
	[
		'function in a partition key',
		'SELECT count(*) FROM spc_kp1 WHERE v = 2',
		'0',
		q{CREATE OR REPLACE FUNCTION spc_key(int) RETURNS int LANGUAGE sql
		  IMMUTABLE RETURN $1 - 1;
		  INSERT INTO spc_kp1 VALUES (2)},
		'1'
	],
	[
		'comparison in constraint exclusion',
		q{SELECT count(*) FROM spc_chk WHERE v < '5'},
		'0',
		q{CREATE OR REPLACE FUNCTION spc_int_gt(spc_int, spc_int) RETURNS bool
		  LANGUAGE internal IMMUTABLE STRICT AS 'int4ne'},
		undef
	],
	[
		'comparison in partition pruning',
		q{SELECT count(*) FROM spc_up WHERE v = '{1}'},
		'1',
		q{CREATE OR REPLACE FUNCTION spc_int_cmp(spc_int, spc_int) RETURNS int
		  LANGUAGE plpgsql IMMUTABLE STRICT AS 'BEGIN RETURN 0; END'},
		undef
	])
{
	my ($what, $query, $old_result, $ddl, $new_result) = @$case;
	my $sql = "SET plan_cache_mode = force_generic_plan;\n"
	  . "SET constraint_exclusion = on;\n"
	  . "PREPARE p_unrec AS $query;\n"
	  . "EXECUTE p_unrec;\n";
	is($node->safe_psql('postgres', $sql), $old_result, "$what: result");
	$before = $node->safe_psql('postgres', $hits);
	is($node->safe_psql('postgres', $sql), $old_result);
	cmp_ok($node->safe_psql('postgres', $hits),
		'>', $before, "$what: plan is shared");
	$node->safe_psql('postgres', $ddl);
	$before = $node->safe_psql('postgres', $hits);
	my $result = $node->safe_psql('postgres', $sql);
	is($result, $new_result, "$what: new result") if defined $new_result;
	is($node->safe_psql('postgres', $hits),
		$before, "$what: change discards the plan");
}

# Plans that a foreign-data wrapper took part in are not shared: the plan does
# not record what the wrapper depends on.
my $datadir = $node->data_dir;
$node->safe_psql(
	'postgres', qq(
CREATE EXTENSION file_fdw;
CREATE SERVER spc_files FOREIGN DATA WRAPPER file_fdw;
CREATE FOREIGN TABLE spc_ft (v text) SERVER spc_files
  OPTIONS (filename '$datadir/PG_VERSION');
));
my $ft = "SET plan_cache_mode = force_generic_plan;\n"
  . "PREPARE p_ft AS SELECT count(*) FROM spc_ft;\n"
  . "EXECUTE p_ft;\n";
$node->safe_psql('postgres', $ft);
$before = $node->safe_psql('postgres', $hits);
$node->safe_psql('postgres', $ft);
is($node->safe_psql('postgres', $hits),
	$before, 'plan using a foreign table is not shared');

# A backend that may use an index with broken HOT chains must not share its
# plan with one whose snapshot is too old to use that index.  Both sessions
# run at the same isolation level.
$node->safe_psql(
	'postgres', q(
CREATE TABLE hot_t (id int, v int) WITH (autovacuum_enabled = off, fillfactor = 50);
INSERT INTO hot_t VALUES (1, 10);
INSERT INTO hot_t SELECT g, g + 100 FROM generate_series(2, 2000) g;
CREATE INDEX hot_t_id ON hot_t (id);
ANALYZE hot_t;
CREATE TABLE hot_other (a int);
));
my $old = $node->background_psql('postgres');
$old->query_safe('SET plan_cache_mode = force_generic_plan');
$old->query_safe('PREPARE p_hot(int) AS SELECT id FROM hot_t WHERE v = $1');
$old->query_safe('BEGIN ISOLATION LEVEL REPEATABLE READ');
# Take the snapshot without locking hot_t: the later EXECUTE then processes the
# pending invalidations and looks into the shared cache.
$old->query_safe('SELECT * FROM hot_other');
$node->safe_psql('postgres', 'UPDATE hot_t SET v = 20 WHERE id = 1');
$node->safe_psql('postgres', 'CREATE INDEX hot_t_v ON hot_t (v)');
is( $node->safe_psql(
		'postgres',
		"SELECT indcheckxmin FROM pg_index WHERE indexrelid = 'hot_t_v'::regclass"
	),
	't',
	'index has broken HOT chains');
# The same calls as above, since the statement text is part of the key.
my $new = $node->background_psql('postgres');
$new->query_safe('SET plan_cache_mode = force_generic_plan');
$new->query_safe('PREPARE p_hot(int) AS SELECT id FROM hot_t WHERE v = $1');
$new->query_safe('BEGIN ISOLATION LEVEL REPEATABLE READ');
$new->query_safe('EXECUTE p_hot(20)');
$new->query_safe('COMMIT');
$new->quit;
is($old->query_safe('EXECUTE p_hot(10)'),
	'1', 'old snapshot still sees its row');
$old->query_safe('COMMIT');
$old->quit;

# A partition being detached is visible to some snapshots only.
$node->safe_psql(
	'postgres', q(
CREATE TABLE det (a int) PARTITION BY RANGE (a);
CREATE TABLE det_1 PARTITION OF det FOR VALUES FROM (0) TO (10);
CREATE TABLE det_2 PARTITION OF det FOR VALUES FROM (10) TO (20);
));
my $reader = $node->background_psql('postgres');
$reader->query_safe('BEGIN');
$reader->query_safe('SELECT * FROM det');
my $detacher = $node->background_psql('postgres');
$detacher->query_until(qr/detaching/,
	"\\echo detaching\nALTER TABLE det DETACH PARTITION det_2 CONCURRENTLY;\n");
$node->poll_query_until('postgres',
	'SELECT inhdetachpending FROM pg_inherits WHERE inhrelid = \'det_2\'::regclass'
) or die 'detach did not start';
my $det = "SET plan_cache_mode = force_generic_plan;\n"
  . "PREPARE p_det AS SELECT count(*) FROM det;\n"
  . "EXECUTE p_det;\n";
$node->safe_psql('postgres', $det);
$before = $node->safe_psql('postgres', $hits);
$node->safe_psql('postgres', $det);
is($node->safe_psql('postgres', $hits),
	$before, 'plan made during a detach is not shared');
$reader->query_safe('COMMIT');
$reader->quit;
$detacher->quit;

# A shared plan can be invalidated while a backend locks its tables.  The
# statement is then analyzed again, under the current settings, and the result
# must not be published under the key of the old analysis.
$node->safe_psql(
	'postgres', q(
CREATE TABLE race_t (id int);
INSERT INTO race_t VALUES (1);
CREATE FUNCTION race_fn() RETURNS TABLE(x int) LANGUAGE sql STABLE
  BEGIN ATOMIC SELECT id FROM race_t; END;
));
my $race = "SET plan_cache_mode = force_generic_plan;\n"
  . "SET datestyle = 'ISO, DMY';\n"
  . "PREPARE p_race AS SELECT '01/02/2026'::date AS d, x FROM race_fn();\n"
  . "SET datestyle = 'ISO, MDY';\n";
is($node->safe_psql('postgres', $race . 'EXECUTE p_race;'), '2026-02-01|1');
my $victim = $node->background_psql('postgres', on_error_stop => 0);
$victim->query_safe($race);
my $locker = $node->background_psql('postgres');
$locker->query_safe('BEGIN');
$locker->query_safe('LOCK TABLE race_t IN ACCESS EXCLUSIVE MODE');
$locker->query_safe(
	q(CREATE OR REPLACE FUNCTION race_fn() RETURNS TABLE(x int) LANGUAGE sql STABLE
	  BEGIN ATOMIC SELECT id + 10 FROM race_t; END));
# Bind, unlike SQL EXECUTE, has no error handler of its own around the lookup.
$victim->query_until(qr/executing/,
	"\\echo executing\n\\bind_named p_race \\g\n");
$node->poll_query_until('postgres',
	"SELECT count(*) > 0 FROM pg_stat_activity WHERE wait_event_type = 'Lock'"
) or die 'victim did not block';
$locker->query_safe('COMMIT');
$locker->quit;
# The exception handler around restoring a shared plan must be gone once the
# plan is rejected, so a later error is reported normally.  This waits for the
# blocked Bind first.
$victim->query('SELECT 1/0');
like($victim->{stderr}, qr/division by zero/,
	'error after a rejected shared plan is handled');
$victim->{stderr} = '';
is($victim->query_safe('SELECT 1'), '1', 'the session is still usable');
$victim->quit;
is($node->safe_psql('postgres', $race . 'EXECUTE p_race;'),
	'2026-02-01|11', 'other sessions keep their analysis');

# A planning error after a shared plan lookup has missed must leave the key
# publishable.  The planner locks partitions, and lock_timeout is not part of
# the key, so planning fails only while one is locked.
$node->safe_psql(
	'postgres', q(
CREATE TABLE pt_abort (id int, val text) PARTITION BY RANGE (id);
CREATE TABLE pt_abort1 PARTITION OF pt_abort FOR VALUES FROM (0) TO (100);
INSERT INTO pt_abort VALUES (1, 'x');
));
my $prep_abort = q(
SET lock_timeout = '100ms';
SET plan_cache_mode = force_generic_plan;
PREPARE p_abort(int) AS SELECT val FROM pt_abort WHERE id = $1;
);
my $part_locker = $node->background_psql('postgres');
$part_locker->query_safe('BEGIN; LOCK TABLE pt_abort1 IN ACCESS EXCLUSIVE MODE;');
my $timed_out = $node->background_psql('postgres', on_error_stop => 0);
$timed_out->query_safe($prep_abort);
my ($h_a0, $m_a0) = plan_stats();
$timed_out->query('EXECUTE p_abort(1);');
like($timed_out->{stderr}, qr/lock timeout/,
	'planning fails on the locked partition');
$timed_out->{stderr} = '';
$part_locker->query_safe('COMMIT;');
$part_locker->quit;
my ($h_a1, $m_a1) = plan_stats();
cmp_ok($m_a1, '>', $m_a0, 'the failed execution had looked up a shared plan');

# The failed session stays connected while others use the same key.
is($node->safe_psql('postgres', $prep_abort . 'EXECUTE p_abort(1);'),
	'x', 'another session plans after the failure');
my ($h_a2, $m_a2) = plan_stats();
is($node->safe_psql('postgres', $prep_abort . 'EXECUTE p_abort(1);'),
	'x', 'a third session runs the statement');
my ($h_a3, $m_a3) = plan_stats();
cmp_ok($h_a3, '>', $h_a2, 'the plan was published after the failed planning');
is($timed_out->query_safe('EXECUTE p_abort(1);'),
	'x', 'the failed session recovers');
$timed_out->quit;

$node->stop;

# pg_stat_statements slices query_string with the positions in the plan, so a
# restored plan must carry this backend's positions.
my $pgss = PostgreSQL::Test::Cluster->new('pgss');
$pgss->init;
$pgss->append_conf(
	'postgresql.conf', q(
shared_preload_libraries = 'pg_stat_statements'
shared_cache_max_size = 16MB
shared_plan_cache = on
autovacuum = off
));
$pgss->start;
$pgss->safe_psql('postgres', 'CREATE EXTENSION pg_stat_statements');
my $pgss_hits = 'SELECT shcache_plan_hits FROM pg_cache_stats()';
my $padding = 'x' x 300;
$pgss->safe_psql('postgres',
		"/* $padding */ SET plan_cache_mode = force_generic_plan\\;"
	  . " PREPARE p_loc(int) AS SELECT \$1 + 5;\n"
	  . "EXECUTE p_loc(1);");
$before = $pgss->safe_psql('postgres', $pgss_hits);
is( $pgss->safe_psql(
		'postgres',
		"SET plan_cache_mode = force_generic_plan;\n"
		  . "PREPARE p_loc(int) AS SELECT \$1 + 5;\n"
		  . "EXECUTE p_loc(2);"),
	'7',
	'plan from a longer query string runs');
cmp_ok($pgss->safe_psql('postgres', $pgss_hits),
	'>', $before, 'it was the shared plan');
$pgss->stop;
done_testing();

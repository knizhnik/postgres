# Copyright (c) 2026, PostgreSQL Global Development Group

# Test releasing rejected generic plans and per-backend plan_cache_max_size
# soft limit (evicting generic plans and cold query trees).

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('plancache');
$node->init;
$node->append_conf('postgresql.conf', "autovacuum = off\n");
$node->start;

# 1. Partitioned table: rejected generic plan must be freed immediately in auto mode
$node->safe_psql(
	'postgres', q{
CREATE TABLE p (id int PRIMARY KEY, v text) PARTITION BY RANGE (id);
SELECT format('CREATE TABLE p%s PARTITION OF p FOR VALUES FROM (%s) TO (%s)',
			  g, g * 10, (g + 1) * 10) FROM generate_series(0, 99) g \gexec
INSERT INTO p SELECT g, 'v' || g FROM generate_series(0, 999) g;
ANALYZE p;
});

my $s = $node->background_psql('postgres');
$s->query_safe('PREPARE sp(int) AS SELECT v FROM p WHERE id = $1');
for my $i (1 .. 8)
{
	is($s->query_safe("EXECUTE sp($i)"), "v$i", "partitioned execute $i");
}
my $plan_bytes = $s->query_safe(
	"SELECT coalesce(sum(total_bytes), 0) FROM pg_backend_memory_contexts WHERE name = 'CachedPlan'"
);
is($plan_bytes, '0', 'rejected generic plan on partitioned table was freed');
my ($gp, $cp) = split(/\|/,
	$s->query_safe(
		"SELECT generic_plans, custom_plans FROM pg_prepared_statements WHERE name = 'sp'"
	));
is($gp, '0', 'generic plan was not executed');
is($cp, '8', 'all 8 executions used custom plans');
$s->quit;

# 2. plan_cache_max_size bounds CachedPlan + CachedPlanQuery across many statements
$node->safe_psql(
	'postgres', q{
DO $$
DECLARE
  cols text;
  i int;
BEGIN
  SELECT string_agg(format('c%s int DEFAULT %s', g, g), ', ') INTO cols FROM generate_series(1, 30) g;
  FOR i IN 0..39 LOOP
    EXECUTE format('CREATE TABLE w%s (id int PRIMARY KEY, %s)', i, cols);
    EXECUTE format('INSERT INTO w%s (id) SELECT g FROM generate_series(1, 20) g', i);
  END LOOP;
END $$;
CREATE FUNCTION helper_inc(int) RETURNS int LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE r int;
BEGIN
  SELECT $1 + 1 INTO r;
  RETURN r;
END $$;
CREATE FUNCTION helper_sql(int) RETURNS int LANGUAGE sql AS $$
  SELECT id FROM w0 WHERE id = $1
$$;
});

$s = $node->background_psql('postgres');
$s->query_safe("SET plan_cache_mode = 'force_generic_plan'");
$s->query_safe("SET plan_cache_max_size = '128kB'");

for my $i (0 .. 39)
{
	$s->query_safe(
		"PREPARE q$i(int) AS SELECT id, c1, c10, c20, c30 FROM w$i WHERE id = helper_inc(\$1)"
	);
	my $res = $s->query_safe("EXECUTE q$i(5)");
	is($res, '6|1|10|20|30', "initial execute q$i") if $i < 3 || $i == 39;
}

my $bounded = $s->query_safe(
	"SELECT coalesce(sum(total_bytes), 0) FROM pg_backend_memory_contexts WHERE name IN ('CachedPlan', 'CachedPlanQuery')"
);
cmp_ok($bounded, '<=', 160 * 1024,
	"CachedPlan + CachedPlanQuery bounded under 128kB limit (got $bounded bytes)");

# Evicted cold statements still execute and return exact results
is($s->query_safe('EXECUTE q0(4)'), '5|1|10|20|30', 'cold statement q0 rebuilds cleanly');
is($s->query_safe('EXECUTE q1(7)'), '8|1|10|20|30', 'cold statement q1 rebuilds cleanly');
is($s->query_safe('SELECT helper_sql(3)'), '3', 'SQL function works under plan_cache_max_size');

# DDL invalidation on an already-evicted and on a live statement
$node->safe_psql('postgres', 'ALTER TABLE w0 ADD COLUMN extra int DEFAULT 99');
$node->safe_psql('postgres', 'ALTER TABLE w39 ADD COLUMN extra int DEFAULT 99');
is($s->query_safe('EXECUTE q0(2)'), '3|1|10|20|30', 'q0 works after ALTER TABLE');
is($s->query_safe('EXECUTE q39(2)'), '3|1|10|20|30', 'q39 works after ALTER TABLE');

# Lowering plan_cache_max_size trims cached plans on next execute
$s->query_safe("SET plan_cache_max_size = '64kB'");
is($s->query_safe('EXECUTE q2(1)'), '2|1|10|20|30', 'q2 works after lowering limit');
my $smaller = $s->query_safe(
	"SELECT coalesce(sum(total_bytes), 0) FROM pg_backend_memory_contexts WHERE name IN ('CachedPlan', 'CachedPlanQuery')"
);
cmp_ok($smaller, '<=', 96 * 1024,
	"lowered 64kB limit trimmed plan cache (got $smaller bytes)");

# Disabling limit and deallocating cleans up cleanly
$s->query_safe('SET plan_cache_max_size = 0');
$s->query_safe('DEALLOCATE ALL');
my $after_dealloc = $s->query_safe(
	"SELECT coalesce(sum(total_bytes), 0) FROM pg_backend_memory_contexts WHERE name IN ('CachedPlan', 'CachedPlanQuery')"
);
# helper_inc() and helper_sql() keep their own cached plans (~12kB) independent of DEALLOCATE ALL
cmp_ok($after_dealloc, '<', $smaller,
	"DEALLOCATE ALL freed prepared statement plan/query contexts (now $after_dealloc bytes)");

$s->quit;

# 3. Dropping a query tree must not repeat parse analysis: the statement keeps
# the meaning it had, although settings and visible names have changed since.
$node->safe_psql(
	'postgres', q{
CREATE SCHEMA s1;
CREATE TABLE shadow(a int);
INSERT INTO shadow VALUES (1);
CREATE FUNCTION date_plpgsql() RETURNS text LANGUAGE plpgsql AS $$
DECLARE r text;
BEGIN
  SELECT to_char('01/02/2020'::date, 'YYYY-MM-DD') FROM public.shadow INTO r;
  RETURN r;
END $$;
CREATE FUNCTION explain_plpgsql() RETURNS text LANGUAGE plpgsql AS $$
DECLARE r text;
BEGIN
  FOR r IN EXPLAIN (VERBOSE, COSTS OFF) SELECT a FROM shadow LOOP
    RETURN r;
  END LOOP;
END $$;
CREATE FUNCTION date_sql() RETURNS text LANGUAGE sql VOLATILE AS $$
  SELECT to_char('01/02/2020'::date, 'YYYY-MM-DD') FROM public.shadow
$$;
});
$s = $node->background_psql('postgres');
$s->query_safe(
	q{SET search_path = s1, public;
SET DateStyle = 'ISO, MDY';
SET plan_cache_max_size = '64kB';
PREPARE dated AS SELECT to_char('01/02/2020'::date, 'YYYY-MM-DD');
PREPARE shadowed AS SELECT a FROM shadow;
PREPARE reanalyzed AS SELECT a FROM shadow;});
my @kept = (
	[ 'EXECUTE dated', '2020-01-02' ],
	[ 'EXECUTE shadowed', '1' ],
	[ 'SELECT explain_plpgsql()', 'Seq Scan on public.shadow' ],
	[ 'SELECT date_plpgsql()', '2020-01-02' ],
	[ 'SELECT date_sql()', '2020-01-02' ]);
is($s->query_safe($_->[0]), $_->[1], "$_->[0] before eviction") for @kept;

# A setting that parse analysis uses, and a table that hides another one.
# Neither invalidates a cached statement.
$s->query_safe(q{SET DateStyle = 'ISO, DMY'; CREATE TABLE s1.shadow(a text);});
for my $round (1 .. 2)
{
	$s->query_safe(join("\n",
		map { "PREPARE f${round}_$_ AS SELECT $_, relname FROM pg_class WHERE oid = $_; EXECUTE f${round}_$_;" }
		  (1 .. 60)));
	is( $s->query_safe(
			"SELECT count(*) < 20 FROM pg_backend_memory_contexts WHERE name = 'CachedPlanQuery'"
		),
		't',
		"query trees were evicted, round $round");
	is($s->query_safe($_->[0]), $_->[1],
		"$_->[0] after eviction, round $round")
	  for @kept;
}

# Real invalidation of an evicted statement does repeat parse analysis, which
# now finds the other table
$s->query_safe('DROP TABLE s1.shadow; CREATE TABLE s1.shadow AS SELECT 99 AS a');
is($s->query_safe('EXECUTE reanalyzed'), '1',
	'unrelated DDL leaves an evicted statement alone');
$s->query_safe("EXECUTE f1_$_") for (1 .. 20);
$s->query_safe('ALTER TABLE public.shadow ADD COLUMN b int');
is($s->query_safe('EXECUTE reanalyzed'), '99',
	'DDL on its table makes an evicted statement be analyzed again');

# The copy of a query tree must not outlive an invalidation, whether that
# arrives while the tree is evicted or after it was restored.
$s->query_safe('CREATE VIEW changing AS SELECT 0 AS a');
$s->query_safe('PREPARE changing AS SELECT a FROM changing');
for my $value (1 .. 4)
{
	$s->query_safe("CREATE OR REPLACE VIEW changing AS SELECT $value AS a");
	for my $round (1 .. 2)
	{
		is($s->query_safe('EXECUTE changing'),
			$value, "view returns $value, round $round");
		$s->query_safe("EXECUTE f1_$_") for (1 .. 20);
	}
	is($s->query_safe('EXECUTE changing'),
		$value, "view returns $value after eviction")
	  if $value % 2 == 0;
}

# Is the query tree of this prepared statement in memory?
sub has_tree
{
	my $name = shift;
	return $s->query_safe(
		qq{SELECT count(*) FROM pg_backend_memory_contexts q
		   JOIN pg_backend_memory_contexts s
		     ON s.path = q.path[1:cardinality(q.path) - 1]
		   WHERE q.name = 'CachedPlanQuery' AND s.name = 'CachedPlanSource'
		     AND s.ident LIKE 'PREPARE $name %'});
}

# A rule can leave a statement without any query
$s->query_safe('CREATE RULE nothing AS ON INSERT TO shadow DO INSTEAD NOTHING');
$s->query_safe('PREPARE nothing AS INSERT INTO shadow VALUES (5)');
$s->query_safe('EXECUTE nothing');
$s->query_safe("EXECUTE f1_$_") for (1 .. 20);
is(has_tree('nothing'), '0', 'statement without a query is evicted');
$s->query_safe('EXECUTE nothing');
is($s->query_safe('SELECT count(*) FROM shadow WHERE a = 5'),
	'0', 'statement without a query works after eviction');

# Too little stack to copy or restore a tree must neither fail the statement
# that needs room nor keep the tree in memory once there is enough stack.
# Planning this one could need more than the default stack, so it is only
# executed with a small stack, where restoring its tree fails first.
my $deep = 'SELECT (SELECT 1)' . (' + a' x 2500) . ' FROM public.shadow LIMIT 1';
$s->query_safe("PREPARE deep AS $deep");
is(has_tree('deep'), '1', 'deep statement has its tree');
$s->query_safe("SET max_stack_depth = '100kB'");
$s->query_safe("EXECUTE f1_$_") for (1 .. 20);
is(has_tree('deep'), '1', 'tree is kept when there is no stack to copy it');
$s->query_safe('RESET max_stack_depth');
$s->query_safe("EXECUTE f1_$_") for (1 .. 20);
is(has_tree('deep'), '0', 'tree is evicted when there is enough stack');

$s->query_safe("SET max_stack_depth = '100kB'");
$s->query_safe(
	q{DO $$ BEGIN EXECUTE 'EXECUTE deep';
	  EXCEPTION WHEN statement_too_complex THEN
	    PERFORM set_config('test.deep', 'failed', false); END $$});
is($s->query_safe("SELECT current_setting('test.deep', true)"),
	'failed', 'restoring a deep statement can run out of stack');
is(has_tree('deep'), '0', 'failed restore leaves no tree in memory');
$s->query_safe('RESET max_stack_depth');
$s->quit;

# 4. Changing how a type is subscripted replans statements in which the
# expression was folded, also one that came from an inlined function.
$node->safe_psql(
	'postgres', q{
CREATE FUNCTION sub_inline() RETURNS jsonb LANGUAGE sql VOLATILE
RETURN ('{"a":1}'::jsonb)['a'];
});
foreach my $query (q{SELECT ('{"a":1}'::jsonb)['a']}, 'SELECT sub_inline()')
{
	my ($ret, $stdout, $stderr) = $node->psql(
		'postgres', qq{
SET plan_cache_mode = force_generic_plan;
PREPARE folded AS $query;
EXECUTE folded;
BEGIN;
ALTER TYPE jsonb SET (SUBSCRIPT = raw_array_subscript_handler);
EXECUTE folded;
});
	is($stdout, '1', "$query uses the old handler only before ALTER TYPE");
	isnt($ret, 0, "$query is not answered from the folded constant");
}

# 5. Like the limits on the other caches, only superusers may change this one
$node->safe_psql('postgres', 'CREATE ROLE regress_plan_user');
my ($ret, $stdout, $stderr) = $node->psql('postgres',
	"SET ROLE regress_plan_user; SET plan_cache_max_size = '1MB'");
like(
	$stderr,
	qr/permission denied to set parameter "plan_cache_max_size"/,
	'plan_cache_max_size needs superuser');

$node->stop;
done_testing();

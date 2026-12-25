# Copyright (c) 2026, PostgreSQL Global Development Group

# Correctness tests for the shared L2 metadata cache (shared_cache_max_size):
#
# - a session that started with L2 disabled and attached to it later, while
#   running CREATE DATABASE (which uses PG_ENSURE_ERROR_CLEANUP), works;
# - temporary tables are not published;
# - uncommitted, rolled-back and savepoint-rolled-back DDL is never served to
#   other sessions;
# - databases do not see each other's entries;
# - a zoo of object kinds gives the same results with L2 off, cold and warm.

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
wal_level = logical
max_replication_slots = 4
shared_cache_max_size = 0
catalog_cache_max_size = 128kB
relation_cache_max_size = 128kB
});
$node->start;

sub set_shared_cache_max_size
{
	my ($value) = @_;

	$node->adjust_conf('postgresql.conf', 'shared_cache_max_size', $value);
	$node->reload;
	$node->poll_query_until('postgres',
		"SELECT current_setting('shared_cache_max_size') = '$value'")
	  or die "timed out waiting for shared_cache_max_size = $value";
}

sub l2_activity
{
	return $node->safe_psql('postgres',
		q{SELECT shcache_cat_hits + shcache_cat_misses + shcache_rel_hits
		         + shcache_rel_misses FROM pg_cache_stats()});
}

# ---------------------------------------------------------------------------
# Late attach to L2.  The session starts with L2 disabled and only then is L2
# enabled, so that its first use of the cache happens in the middle of a
# database-level command.  Attaching must not register exit callbacks in the
# middle of a PG_ENSURE_ERROR_CLEANUP block, which would break the LIFO
# cancel_before_shmem_exit() there.

foreach my $strategy ('wal_log', 'file_copy')
{
	my $s = $node->background_psql('postgres');
	$s->query_safe('SELECT 1');

	set_shared_cache_max_size('64MB');
	my $before = l2_activity();

	$s->query_safe("CREATE DATABASE db_$strategy STRATEGY = $strategy");
	$s->query_safe("ALTER DATABASE db_$strategy RENAME TO db_${strategy}_2");
	$s->query_safe("DROP DATABASE db_${strategy}_2");
	is($s->query_safe('SELECT 42'),
		'42', "session that attached to L2 during CREATE DATABASE ($strategy)");
	cmp_ok(l2_activity(), '>', $before,
		"the session used L2 after it was enabled ($strategy)");
	ok($s->quit);

	set_shared_cache_max_size('0');
}

set_shared_cache_max_size('64MB');

# ---------------------------------------------------------------------------
# Temporary tables are not published to L2 (their names are session-local and
# their OIDs are never reused by another session).

my $temp_script = sub {
	my ($suffix) = @_;
	return qq{
CREATE TEMP TABLE tt_$suffix (a int PRIMARY KEY, b text DEFAULT 'tmp', c serial);
CREATE INDEX tt_${suffix}_b ON tt_$suffix (b);
INSERT INTO tt_$suffix (a) SELECT generate_series(1, 20);
SELECT count(*) FROM tt_$suffix WHERE b = 'tmp';
ANALYZE tt_$suffix;
};
};

# Warm up everything that is not specific to a temporary table
$node->safe_psql('postgres', $temp_script->('warm1'));
$node->safe_psql('postgres', $temp_script->('warm2'));
my $tsess = $node->background_psql('postgres');
$tsess->query_safe("SELECT 1");
my $entries_before = $node->safe_psql('postgres',
	'SELECT shcache_entries FROM pg_cache_stats()');
$tsess->query_safe($temp_script->('measured'));
is( $node->safe_psql('postgres', 'SELECT shcache_entries FROM pg_cache_stats()'),
	$entries_before,
	'temporary tables add nothing to L2 while session is still connected');
ok($tsess->quit);

# Two sessions with temp tables of the same name but different shapes do not
# see each other's definition
my $t1 = $node->background_psql('postgres');
my $t2 = $node->background_psql('postgres');
$t1->query_safe('CREATE TEMP TABLE same_name (a int)');
$t2->query_safe('CREATE TEMP TABLE same_name (b text, c int)');
$t1->query_safe('INSERT INTO same_name VALUES (1)');
$t2->query_safe("INSERT INTO same_name VALUES ('x', 2)");
is($t1->query_safe('SELECT * FROM same_name'), '1', 'temp table of session 1');
is($t2->query_safe('SELECT * FROM same_name'), 'x|2', 'temp table of session 2');
ok($t1->quit);
ok($t2->quit);

# ---------------------------------------------------------------------------
# Uncommitted, rolled-back and savepoint-rolled-back DDL.

$node->safe_psql(
	'postgres', q{
CREATE TABLE rb (id int PRIMARY KEY, v text DEFAULT 'v');
INSERT INTO rb VALUES (1);
CREATE FUNCTION rb_f(int) RETURNS text LANGUAGE sql AS $$ SELECT 'int' $$;
CREATE TYPE rb_enum AS ENUM ('a', 'b');
});

# While a transaction with DDL is open, others use the committed definitions
# (and may publish them); after the rollback, the committed ones remain.
my $ddl = $node->background_psql('postgres');
$ddl->query_safe(q{
BEGIN;
ALTER TABLE rb ADD COLUMN extra int DEFAULT 5;
CREATE INDEX rb_v_idx ON rb (v);
CREATE FUNCTION rb_f(text) RETURNS text LANGUAGE sql AS $$ SELECT 'text' $$;
ALTER TYPE rb_enum ADD VALUE 'c';
CREATE TABLE rb_new (x int);
ALTER TABLE rb RENAME TO rb_renamed;
});

# The DDL session itself sees its own changes
is($ddl->query_safe('SELECT extra FROM rb_renamed'), '5', 'DDL session sees its own uncommitted column');
is($ddl->query_safe("SELECT rb_f('x')"), 'text', 'DDL session sees its own uncommitted overload');

# Others still see the committed state.  rb is locked exclusively by the DDL
# session, so only look at it through its catalog row (which is cached).
is( $node->safe_psql(
		'postgres', q{SELECT relnatts FROM pg_class WHERE relname = 'rb'}),
	'2', 'others see the committed pg_class row during an open DDL transaction');
is( $node->safe_psql('postgres', q{SELECT rb_f(1)}),
	'int', 'others see the committed function during an open DDL transaction');
$ddl->query_safe('ROLLBACK');
ok($ddl->quit);

is($node->safe_psql('postgres', 'SELECT * FROM rb'), '1|v', 'rolled-back DDL: table');
is($node->safe_psql('postgres', q{SELECT rb_f(1)}), 'int', 'rolled-back DDL: function');
my ($ret, $out, $err) = $node->psql('postgres', q{SELECT rb_f('x')});
isnt($ret, 0, 'rolled-back overload is not visible');
like($err, qr/invalid input syntax for type integer/,
	'rolled-back overload: the call resolves to the int variant');
($ret, $out, $err) = $node->psql('postgres', q{SELECT 'c'::rb_enum});
isnt($ret, 0, 'rolled-back enum label is not visible');
($ret, $out, $err) = $node->psql('postgres', q{SELECT * FROM rb_new});
isnt($ret, 0, 'rolled-back CREATE TABLE is not visible');

# Savepoint rollback of DDL inside a transaction that then commits
$node->safe_psql(
	'postgres', q{
BEGIN;
SAVEPOINT s1;
ALTER TABLE rb ADD COLUMN sp int DEFAULT 1;
SELECT count(sp) FROM rb;
ROLLBACK TO s1;
ALTER TABLE rb ADD COLUMN kept int DEFAULT 2;
SELECT count(kept) FROM rb;
COMMIT;
});
is($node->safe_psql('postgres', 'SELECT * FROM rb'), '1|v|2',
	'savepoint-rolled-back column is gone, later column is visible');

# Committed DDL of every kind becomes visible to new sessions
$node->safe_psql(
	'postgres', q{
BEGIN;
CREATE FUNCTION rb_f(text) RETURNS text LANGUAGE sql AS $$ SELECT 'text' $$;
ALTER TABLE rb ALTER COLUMN v SET DEFAULT 'new';
CREATE INDEX rb_v_idx ON rb (v);
ALTER TYPE rb_enum ADD VALUE 'c';
COMMIT;
});
is($node->safe_psql('postgres', q{SELECT rb_f('x')}), 'text', 'committed overload is visible');
is($node->safe_psql('postgres', q{INSERT INTO rb (id) VALUES (2); SELECT v FROM rb WHERE id = 2}),
	'new', 'committed default is visible');
is($node->safe_psql('postgres', q{SELECT 'c'::rb_enum}), 'c', 'committed enum label is visible');

# DROP and re-CREATE of the same name must not resurrect the old definition
$node->safe_psql('postgres', q{
CREATE TABLE recycled (a int, b int);
INSERT INTO recycled VALUES (1, 2);
});
is($node->safe_psql('postgres', 'SELECT * FROM recycled'), '1|2', 'before drop');
$node->safe_psql('postgres', q{
DROP TABLE recycled;
CREATE TABLE recycled (x text, y text, z text);
INSERT INTO recycled VALUES ('p', 'q', 'r');
});
is($node->safe_psql('postgres', 'SELECT * FROM recycled'), 'p|q|r', 'after drop and re-create');

# ---------------------------------------------------------------------------
# Two databases with same-named objects of different shapes

$node->safe_psql('postgres', 'CREATE DATABASE dba');
$node->safe_psql('postgres', 'CREATE DATABASE dbb');
$node->safe_psql('dba', q{CREATE TABLE same (a int PRIMARY KEY); INSERT INTO same VALUES (10);
	CREATE FUNCTION fn() RETURNS int LANGUAGE sql AS 'SELECT 1'});
$node->safe_psql('dbb', q{CREATE TABLE same (x text, y text, z text); INSERT INTO same VALUES ('u', 'v', 'w');
	CREATE FUNCTION fn() RETURNS int LANGUAGE sql AS 'SELECT 2'});
for my $i (1 .. 2)
{
	is($node->safe_psql('dba', 'SELECT *, fn() FROM same'), '10|1', "database a, session $i");
	is($node->safe_psql('dbb', 'SELECT *, fn() FROM same'), 'u|v|w|2', "database b, session $i");
}

# Template-copy a database whose entries are in L2, change the original and
# the copy independently
$node->safe_psql('postgres', 'CREATE DATABASE dbc TEMPLATE dba');
$node->safe_psql('dbc', 'ALTER TABLE same ADD COLUMN c text DEFAULT $$copy$$');
$node->safe_psql('dba', 'ALTER TABLE same ADD COLUMN c int DEFAULT 99');
is($node->safe_psql('dba', 'SELECT * FROM same'), '10|99', 'original after template copy');
is($node->safe_psql('dbc', 'SELECT * FROM same'), '10|copy', 'copy after template copy');

# Drop and re-create a database with the same name (new OID, same name)
$node->safe_psql('postgres', 'DROP DATABASE dbb');
$node->safe_psql('postgres', 'CREATE DATABASE dbb');
$node->safe_psql('dbb', q{CREATE TABLE same (only_col bigint); INSERT INTO same VALUES (7)});
is($node->safe_psql('dbb', 'SELECT * FROM same'), '7', 're-created database does not see old entries');

# ---------------------------------------------------------------------------
# Object zoo: the same inspection queries give identical results with L2 off,
# with L2 cold and with L2 warm.

$node->safe_psql(
	'postgres', q{
CREATE SCHEMA zoo;
CREATE TYPE zoo.mood AS ENUM ('sad', 'ok', 'happy');
CREATE TYPE zoo.pair AS (a int, b text);
CREATE DOMAIN zoo.posint AS int CHECK (VALUE > 0);
CREATE SEQUENCE zoo.seq START 100;
CREATE TABLE zoo.base (
    id int PRIMARY KEY,
    m zoo.mood DEFAULT 'ok',
    p zoo.pair,
    d zoo.posint DEFAULT 1,
    g int GENERATED ALWAYS AS (id * 2) STORED,
    s text DEFAULT 'abc' COLLATE "C",
    n int DEFAULT nextval('zoo.seq')
);
CREATE TABLE zoo.child (extra int) INHERITS (zoo.base);
CREATE INDEX zoo_base_expr ON zoo.base ((id % 10)) WHERE id > 5;
CREATE INDEX zoo_base_s ON zoo.base (s) INCLUDE (g);
CREATE TABLE zoo.parted (k int, v text, PRIMARY KEY (k)) PARTITION BY RANGE (k);
CREATE TABLE zoo.parted_1 PARTITION OF zoo.parted FOR VALUES FROM (0) TO (10);
CREATE TABLE zoo.parted_2 PARTITION OF zoo.parted FOR VALUES FROM (10) TO (20)
    PARTITION BY HASH (k);
CREATE TABLE zoo.parted_2_h0 PARTITION OF zoo.parted_2 FOR VALUES WITH (MODULUS 2, REMAINDER 0);
CREATE TABLE zoo.parted_2_h1 PARTITION OF zoo.parted_2 FOR VALUES WITH (MODULUS 2, REMAINDER 1);
CREATE TABLE zoo.parted_def PARTITION OF zoo.parted DEFAULT;
CREATE TABLE zoo.lst (c text) PARTITION BY LIST (c);
CREATE TABLE zoo.lst_a PARTITION OF zoo.lst FOR VALUES IN ('a', 'b');
CREATE VIEW zoo.v AS SELECT id, g, m FROM zoo.base WHERE id > 0;
CREATE MATERIALIZED VIEW zoo.mv AS SELECT id % 3 AS k, count(*) FROM zoo.base GROUP BY 1;
CREATE UNIQUE INDEX zoo_mv_k ON zoo.mv (k);
CREATE FUNCTION zoo.f(int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT $1 + 1';
CREATE FUNCTION zoo.f(text) RETURNS text LANGUAGE sql IMMUTABLE AS 'SELECT $1 || ''!''';
CREATE FUNCTION zoo.trg() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
CREATE TRIGGER zoo_t BEFORE INSERT OR UPDATE ON zoo.base FOR EACH ROW EXECUTE FUNCTION zoo.trg();
CREATE RULE zoo_r AS ON UPDATE TO zoo.child DO ALSO NOTIFY zoo_rule;
CREATE FUNCTION zoo.noop(anyelement) RETURNS anyelement LANGUAGE sql AS 'SELECT $1';
CREATE ROLE zoo_user;
GRANT USAGE ON SCHEMA zoo TO zoo_user;
GRANT SELECT ON zoo.base TO zoo_user;
ALTER TABLE zoo.base ENABLE ROW LEVEL SECURITY;
CREATE POLICY zoo_pol ON zoo.base FOR SELECT TO zoo_user USING (id % 2 = 0);
CREATE STATISTICS zoo_st (dependencies) ON id, s FROM zoo.base;
CREATE FOREIGN DATA WRAPPER zoo_fdw;
CREATE SERVER zoo_srv FOREIGN DATA WRAPPER zoo_fdw;
CREATE FOREIGN TABLE zoo.ft (a int, b text) SERVER zoo_srv OPTIONS (k 'v');
CREATE TABLE zoo.unl (a int) ;
ALTER TABLE zoo.unl SET UNLOGGED;
CREATE TABLE zoo.wide (c1 int, c2 int, c3 int, c4 int, c5 int, c6 text, c7 text, c8 text);
ALTER TABLE zoo.wide ADD CONSTRAINT zoo_wide_chk CHECK (c1 < c2) NOT VALID;
CREATE TABLE zoo.fk (id int REFERENCES zoo.base (id) ON DELETE CASCADE, c int);
INSERT INTO zoo.base (id, p) SELECT g, ROW(g, 'x')::zoo.pair FROM generate_series(1, 12) g;
INSERT INTO zoo.parted SELECT g, 'v' || g FROM generate_series(0, 25) g;
INSERT INTO zoo.lst VALUES ('a'), ('b');
INSERT INTO zoo.fk VALUES (1, 1), (2, 2);
REFRESH MATERIALIZED VIEW zoo.mv;
ANALYZE;
});

my @zoo_queries = (
	q{SELECT c.relname, c.relkind, c.relhasindex, c.relhastriggers, c.relrowsecurity, c.relispartition, c.relpersistence
	  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'zoo' ORDER BY 1},
	q{SELECT a.attrelid::regclass, a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull, a.attgenerated, pg_get_expr(d.adbin, d.adrelid)
	  FROM pg_attribute a LEFT JOIN pg_attrdef d ON (d.adrelid, d.adnum) = (a.attrelid, a.attnum)
	  WHERE a.attrelid IN (SELECT oid FROM pg_class WHERE relnamespace = 'zoo'::regnamespace) AND a.attnum > 0 AND NOT a.attisdropped ORDER BY 1, a.attnum},
	q{SELECT indexrelid::regclass, pg_get_indexdef(indexrelid) FROM pg_index WHERE indrelid IN (SELECT oid FROM pg_class WHERE relnamespace = 'zoo'::regnamespace) ORDER BY 1},
	q{SELECT conrelid::regclass, conname, pg_get_constraintdef(oid) FROM pg_constraint WHERE connamespace = 'zoo'::regnamespace ORDER BY 1, 2},
	q{SELECT tgrelid::regclass, tgname, pg_get_triggerdef(oid) FROM pg_trigger WHERE tgrelid IN (SELECT oid FROM pg_class WHERE relnamespace = 'zoo'::regnamespace) AND NOT tgisinternal ORDER BY 1, 2},
	q{SELECT pg_get_viewdef('zoo.v'::regclass), pg_get_viewdef('zoo.mv'::regclass)},
	q{SELECT proname, pg_get_function_arguments(oid), pg_get_functiondef(oid) FROM pg_proc WHERE pronamespace = 'zoo'::regnamespace ORDER BY 1, 2},
	q{SELECT zoo.f(1), zoo.f('a'), zoo.noop(5), zoo.noop('t'::text)},
	q{SELECT id, m, p, d, g, s, n FROM zoo.base ORDER BY id},
	q{SELECT id, m, g FROM zoo.v ORDER BY id},
	q{SELECT * FROM zoo.mv ORDER BY 1},
	q{SELECT tableoid::regclass, k, v FROM zoo.parted ORDER BY k},
	q{SELECT tableoid::regclass, count(*) FROM zoo.parted WHERE k BETWEEN 3 AND 14 GROUP BY 1 ORDER BY 1},
	q{SELECT tableoid::regclass, c FROM zoo.lst ORDER BY 2},
	q{SELECT relname, pg_get_partkeydef(oid), pg_get_expr(relpartbound, oid) FROM pg_class WHERE relnamespace = 'zoo'::regnamespace AND (relkind IN ('p') OR relispartition) ORDER BY 1},
	q{SET enable_seqscan = off; EXPLAIN (COSTS OFF) SELECT * FROM zoo.base WHERE id % 10 = 3 AND id > 5},
	q{EXPLAIN (COSTS OFF) SELECT * FROM zoo.parted WHERE k = 12},
	q{SELECT polname, pg_get_expr(polqual, polrelid) FROM pg_policy ORDER BY 1},
	q{SET ROLE zoo_user; SELECT id FROM zoo.base ORDER BY id},
	q{SELECT stxname, stxkeys, stxkind FROM pg_statistic_ext ORDER BY 1},
	q{SELECT ftrelid::regclass, ftoptions FROM pg_foreign_table ORDER BY 1},
	q{SELECT enumlabel FROM pg_enum WHERE enumtypid = 'zoo.mood'::regtype ORDER BY enumsortorder},
	q{SELECT 'happy'::zoo.mood > 'sad'::zoo.mood, ROW(1, 'a')::zoo.pair, 5::zoo.posint},
	q{SELECT count(*) FROM zoo.fk JOIN zoo.base USING (id)},
	q{BEGIN; INSERT INTO zoo.base (id) VALUES (100) RETURNING id, g; ROLLBACK},
	q{BEGIN; DELETE FROM zoo.base WHERE id = 1; SELECT * FROM zoo.fk ORDER BY id; ROLLBACK},
	q{SELECT * FROM zoo.child},
	q{UPDATE zoo.child SET extra = 1},
);

sub run_zoo
{
	my @res;
	foreach my $q (@zoo_queries)
	{
		my ($ret, $out, $err) = $node->psql('postgres', $q);
		push @res, "[$ret] $out" . ($err =~ /ERROR:\s*(.*)/ ? " ERR:$1" : '');
	}
	return @res;
}

set_shared_cache_max_size('0');
my @off = run_zoo();

# The comparison is only meaningful if the queries mostly work
my @failing = grep { $off[$_] =~ /ERR:/ } 0 .. $#off;
note("zoo queries that fail in every run: "
	  . join(', ', map { "$_ ($off[$_])" } @failing));
cmp_ok(scalar(@failing), '<=', 2, 'nearly all zoo queries succeed');

set_shared_cache_max_size('64MB');
my @cold = run_zoo();
my $hits = $node->safe_psql('postgres',
	'SELECT shcache_cat_hits + shcache_rel_hits FROM pg_cache_stats()');
my @warm = run_zoo();
is($node->safe_psql('postgres', 'SELECT shcache_entries > 100 FROM pg_cache_stats()'),
	't', 'the zoo populated L2');
cmp_ok($node->safe_psql('postgres', 'SELECT shcache_cat_hits + shcache_rel_hits FROM pg_cache_stats()'),
	'>', $hits, 'the warm run used L2');

for my $i (0 .. $#zoo_queries)
{
	is($cold[$i], $off[$i], "zoo query $i: cold L2 matches L2 off")
	  or diag($zoo_queries[$i]);
	is($warm[$i], $off[$i], "zoo query $i: warm L2 matches L2 off");
}

# The same under a tiny L2 that evicts constantly
set_shared_cache_max_size('256kB');
my @tiny = run_zoo();
@tiny = run_zoo();
for my $i (0 .. $#zoo_queries)
{
	is($tiny[$i], $off[$i], "zoo query $i: tiny evicting L2 matches L2 off");
}

# ALTER everything in the zoo, with L2 warm, and compare with L2 off again
set_shared_cache_max_size('64MB');
run_zoo();
my @alters = (
	q{ALTER TABLE zoo.base ADD COLUMN late int DEFAULT 3},
	q{ALTER TABLE zoo.base ALTER COLUMN s SET DEFAULT 'zzz'},
	q{ALTER TYPE zoo.mood ADD VALUE 'ecstatic'},
	q{CREATE OR REPLACE FUNCTION zoo.f(int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT $1 + 100'},
	q{ALTER TABLE zoo.parted DETACH PARTITION zoo.parted_1},
	q{CREATE TABLE zoo.parted_3 PARTITION OF zoo.parted FOR VALUES FROM (30) TO (40)},
	q{DROP TRIGGER zoo_t ON zoo.base},
	q{ALTER POLICY zoo_pol ON zoo.base USING (id % 3 = 0)},
	q{CREATE OR REPLACE VIEW zoo.v AS SELECT id, g, m, s FROM zoo.base},
	q{DROP INDEX zoo.zoo_base_expr},
	q{ALTER FOREIGN TABLE zoo.ft ADD COLUMN c int},
	q{DROP TABLE zoo.child},
);
foreach my $a (@alters)
{
	$node->safe_psql('postgres', $a);
}
my @warm2 = run_zoo();
set_shared_cache_max_size('0');
my @off2 = run_zoo();
for my $i (0 .. $#zoo_queries)
{
	is($warm2[$i], $off2[$i], "zoo query $i after ALTERs: L2 matches L2 off");
}

# ---------------------------------------------------------------------------
# Consistency regression scenarios:
# 1. DROP DATABASE + CREATE DATABASE ... OID = <same> must not expose ghost
#    metadata from the dropped database.
# 2. Logical decoding historic snapshot teardown must not publish historic
#    catalog schemas into L2.
# 3. ALTER OPERATOR FAMILY (AMPROCNUM) must refresh PartitionKey + PartitionDesc
#    coherently in both L1 and L2.
# 4. ALTER INDEX ... ATTACH PARTITION validating a partitioned replica-identity
#    index must invalidate the parent partitioned table in L1 and L2.
# 5. synchronous_commit = off enum additions + VACUUM FREEZE pg_enum must keep
#    cached HeapTupleHeader hint bits coherent.

set_shared_cache_max_size('64MB');

# 1. Database OID reuse (while another backend holds warm L1 entries filled
#    from L2, and without wiping other databases' L2 working sets on
#    CREATE/DROP DATABASE or routine VACUUM pg_class)
$node->safe_psql(
	'postgres', q{
CREATE TABLE keep_across_dbops (k int PRIMARY KEY, v text DEFAULT 'warm');
INSERT INTO keep_across_dbops VALUES (1, 'ok');
SELECT * FROM keep_across_dbops;
CREATE DATABASE ghost_db;
});
my $ghost_dboid = $node->safe_psql('postgres',
	"SELECT oid FROM pg_database WHERE datname = 'ghost_db'");
# Warm shared pg_database(DATABASEOID) in L2, then populate a long-lived
# backend's L1 from L2 for both pg_database and keep_across_dbops.
$node->safe_psql('postgres',
	"SELECT datname FROM pg_database WHERE oid = $ghost_dboid");
my $keep_sess = $node->background_psql('postgres');
is( $keep_sess->query_safe(
		"SELECT datname FROM pg_database WHERE oid = $ghost_dboid"),
	'ghost_db',
	'long-lived session warms pg_database entry from L2');
is($keep_sess->query_safe('SELECT k, v FROM keep_across_dbops'),
	'1|ok', 'long-lived session warms user table from L2');

$node->safe_psql(
	'ghost_db', q{
CREATE TABLE ghost_only (x int PRIMARY KEY);
CREATE FUNCTION ghost_fn() RETURNS int LANGUAGE sql AS 'SELECT 99';
SELECT count(*) FROM ghost_only;
SELECT ghost_fn();
});
$node->safe_psql('postgres', 'DROP DATABASE ghost_db');
$node->safe_psql('postgres', "CREATE DATABASE ghost_db2 OID = $ghost_dboid");
$node->safe_psql('postgres', 'VACUUM pg_class');

is( $keep_sess->query_safe(
		"SELECT datname FROM pg_database WHERE oid = $ghost_dboid"),
	'ghost_db2',
	'long-lived session refreshes reused database OID entry in L1');
ok($keep_sess->quit);

my $rel_hits_before = $node->safe_psql('postgres',
	'SELECT shcache_rel_hits FROM pg_cache_stats()');
is($node->safe_psql('postgres', 'SELECT k, v FROM keep_across_dbops'),
	'1|ok', 'postgres table still readable after sibling DB drop/create and VACUUM pg_class');
my $rel_hits_after = $node->safe_psql('postgres',
	'SELECT shcache_rel_hits FROM pg_cache_stats()');
cmp_ok($rel_hits_after, '>', $rel_hits_before,
	'CREATE/DROP DATABASE on sibling DB and VACUUM pg_class preserve L2 working set');

is( $node->safe_psql(
		'ghost_db2',
		"SELECT coalesce(to_regclass('public.ghost_only')::text, '') || '|' || coalesce(to_regproc('public.ghost_fn')::text, '')"
	),
	'|',
	'reused database OID does not see ghost table or function from dropped DB');
$node->safe_psql('postgres', 'DROP DATABASE ghost_db2');

# 2. Logical decoding historic snapshot teardown
$node->safe_psql('postgres',
	"SELECT pg_create_logical_replication_slot('hist_slot', 'test_decoding')");
$node->safe_psql(
	'postgres', q{
CREATE TABLE hist_tbl (a int PRIMARY KEY);
INSERT INTO hist_tbl VALUES (1);
ALTER TABLE hist_tbl ADD COLUMN b text DEFAULT 'added';
INSERT INTO hist_tbl VALUES (2, 'two');
});

# Decode across the ALTER TABLE so HistoricSnapshot builds the old 1-column
# relcache entry for hist_tbl, then run a normal query in the SAME session
# right after TeardownHistoricSnapshot() as well as in a fresh session.
my $decode_sess = $node->background_psql('postgres');
$decode_sess->query_safe(
	"SELECT count(*) FROM pg_logical_slot_get_changes('hist_slot', NULL, NULL)"
);
is( $decode_sess->query_safe('SELECT a, b FROM hist_tbl ORDER BY a'),
	"1|added\n2|two",
	'decoding session refreshes historic-tainted L1 and sees current schema');
ok($decode_sess->quit, 'decode_sess quit cleanly');

is( $node->safe_psql('postgres', 'SELECT a, b FROM hist_tbl ORDER BY a'),
	"1|added\n2|two",
	'logical decoding historic snapshot teardown does not poison L2');
$node->safe_psql('postgres',
	"SELECT pg_drop_replication_slot('hist_slot')");

# 3. ALTER OPERATOR FAMILY (AMPROCNUM) with PartitionKey + PartitionDesc
$node->safe_psql(
	'postgres', q{
CREATE FUNCTION amproc_cmp_asc(int, int) RETURNS int LANGUAGE sql IMMUTABLE
  AS 'SELECT CASE WHEN $1 < $2 THEN -1 WHEN $1 > $2 THEN 1 ELSE 0 END';
CREATE FUNCTION amproc_cmp_inv(int, int) RETURNS int LANGUAGE sql IMMUTABLE
  AS 'SELECT CASE WHEN ($1 % 10) < ($2 % 10) THEN -1 WHEN ($1 % 10) > ($2 % 10) THEN 1 ELSE 0 END';
CREATE OPERATOR FAMILY amproc_fam USING btree;
ALTER OPERATOR FAMILY amproc_fam USING btree
  ADD FUNCTION 1 (int, int) amproc_cmp_asc(int, int);
CREATE OPERATOR CLASS amproc_int_ops FOR TYPE int USING btree FAMILY amproc_fam
  AS OPERATOR 1 < (int, int);
CREATE TABLE amproc_part (k int) PARTITION BY RANGE (k amproc_int_ops);
CREATE TABLE amproc_p1 PARTITION OF amproc_part FOR VALUES FROM (1) TO (5);
CREATE TABLE amproc_p2 PARTITION OF amproc_part FOR VALUES FROM (5) TO (9);
});
my $am_sess = $node->background_psql('postgres');
$am_sess->query_safe('INSERT INTO amproc_part VALUES (2), (7)');
is($am_sess->query_safe('SELECT count(*) FROM amproc_p1'), '1',
	'custom opclass partition routing before AMPROCNUM change');

# Swap support function 1 in the operator family while am_sess holds idle L1
# rd_partkey + rd_partdesc and L2 holds PartDescImage.
$node->safe_psql(
	'postgres', q{
BEGIN;
ALTER OPERATOR FAMILY amproc_fam USING btree DROP FUNCTION 1 (int, int);
ALTER OPERATOR FAMILY amproc_fam USING btree ADD FUNCTION 1 (int, int) amproc_cmp_inv(int, int);
COMMIT;
});
# Value 12 has (12 % 10) = 2 -> routes to amproc_p1 [1, 5) under amproc_cmp_inv,
# whereas stale amproc_cmp_asc would fail with "no partition of relation found".
$am_sess->query_safe('INSERT INTO amproc_part VALUES (12)');
is($am_sess->query_safe('SELECT k FROM amproc_p1 ORDER BY k'), "2\n12",
	'existing session refreshes PartitionKey + PartitionDesc after AMPROCNUM change');
is($node->safe_psql('postgres', 'INSERT INTO amproc_part VALUES (16); SELECT k FROM amproc_p2 ORDER BY k'),
	"7\n16",
	'fresh backend routes using updated AMPROCNUM PartitionKey + PartitionDesc');
ok($am_sess->quit);

# 4. Partitioned REPLICA IDENTITY USING INDEX validated via ATTACH PARTITION
$node->safe_psql(
	'postgres', q{
CREATE TABLE ri_part (a int NOT NULL) PARTITION BY RANGE (a);
CREATE TABLE ri_p1 PARTITION OF ri_part FOR VALUES FROM (1) TO (100);
SELECT pg_get_replica_identity_index('ri_part'::regclass);
CREATE UNIQUE INDEX ri_idx ON ONLY ri_part (a);
ALTER TABLE ONLY ri_part REPLICA IDENTITY USING INDEX ri_idx;
SELECT pg_get_replica_identity_index('ri_part'::regclass);
CREATE UNIQUE INDEX ri_p1_idx ON ri_p1 (a);
ALTER INDEX ri_idx ATTACH PARTITION ri_p1_idx;
});
is( $node->safe_psql('postgres',
		"SELECT pg_get_replica_identity_index('ri_part'::regclass)::regclass::text"),
	'ri_idx',
	'ATTACH PARTITION validating partitioned replica identity index invalidates L2');

# 5. synchronous_commit = off enum addition + VACUUM FREEZE pg_enum
$node->safe_psql(
	'postgres', q{
CREATE TYPE sc_enum AS ENUM ('v1');
SET synchronous_commit = off;
ALTER TYPE sc_enum ADD VALUE 'v2';
});
is($node->safe_psql('postgres', "SELECT 'v2'::sc_enum::text"), 'v2',
	'synchronous_commit = off enum value cached in L2');
$node->safe_psql('postgres', 'VACUUM FREEZE pg_enum');
is($node->safe_psql('postgres', "SELECT 'v2'::sc_enum::text"), 'v2',
	'enum lookup from L2 succeeds after VACUUM FREEZE pg_enum');

$node->stop;

done_testing();

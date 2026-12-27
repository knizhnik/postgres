/*-------------------------------------------------------------------------
 *
 * sharedplan.c
 *	  Generic plans in the shared L2 cache.
 *
 * This file builds the key of a shared plan, publishes a plan with its
 * dependencies, and restores one in another backend.  plancache.c decides when
 * to do so, and shcache.c stores the entries.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *	  src/backend/utils/cache/sharedplan.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/htup_details.h"
#include "access/parallel.h"
#include "access/transam.h"
#include "catalog/pg_class.h"
#include "catalog/pg_database.h"
#include "catalog/pg_type.h"
#include "common/cryptohash.h"
#include "common/hashfn.h"
#include "common/sha2.h"
#include "miscadmin.h"
#include "nodes/flatcopy.h"
#include "nodes/nodeFuncs.h"
#include "nodes/plannodes.h"
#include "utils/guc.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rls.h"
#include "utils/sharedplan.h"
#include "utils/syscache.h"

/* GUC parameter */
bool		shared_plan_cache = false;

int			plan_cache_explain_depth = 0;
uint64		plan_cache_unshareable_events = 0;

/*
 * Shared L2 generic plan cache payload format.
 */
#define SHARED_PLAN_PAYLOAD_MAGIC	0x53504C4E	/* "SPLN" */

typedef struct SharedPlanDep
{
	uint16		bucket;
	uint16		pad[3];
	uint64		epoch;
} SharedPlanDep;

typedef struct SharedPlanPayloadHeader
{
	uint32		magic;
	uint16		ndep;
	uint8		depends_on_role;
	uint8		pad;
	uint64		plan_role_epoch;
	double		generic_cost;
	uint32		flat_len;
	uint32		pad2;
} SharedPlanPayloadHeader;

StaticAssertDecl(sizeof(SharedPlanPayloadHeader) == MAXALIGN(sizeof(SharedPlanPayloadHeader)),
				 "SharedPlanPayloadHeader must be MAXALIGN'd");
StaticAssertDecl(SHCACHE_PLAN_EPOCH_BUCKETS % 64 == 0,
				 "dependency bitmap holds whole words");
StaticAssertDecl(sizeof(SharedPlanDep) == MAXALIGN(sizeof(SharedPlanDep)),
				 "SharedPlanDep must be MAXALIGN'd");
StaticAssertDecl(sizeof(((CachedPlanSource *) 0)->query_hash) == PG_SHA256_DIGEST_LENGTH,
				 "query_hash must hold a SHA-256 digest");

/*
 * Fingerprint the analyzed and rewritten query tree.
 *
 * Parse analysis depends on more than the query text and the objects it
 * references: DateStyle or TimeZone decide what a literal means, and 'now' is
 * frozen at analysis time.  The settings in force when the statement is
 * planned may differ from those, so only the tree itself tells whether two
 * backends are planning the same query.  nodeToString() omits parse
 * locations, so equal trees give equal strings in every backend.
 *
 * The caller must have checked that query_list is valid.
 */
static void
SharedPlanQueryHash(CachedPlanSource *plansource)
{
	pg_cryptohash_ctx *ctx;
	char	   *str;
	Size		len;

	if (plansource->has_query_hash)
		return;

	str = nodeToString(plansource->query_list);
	len = strlen(str);
	ctx = pg_cryptohash_create(PG_SHA256);
	if (ctx == NULL || pg_cryptohash_init(ctx) < 0 ||
		pg_cryptohash_update(ctx, (const uint8 *) str, len) < 0)
	{
		pg_cryptohash_free(ctx);
		pfree(str);
		elog(ERROR, "could not hash query tree");
	}

	/* nodeToString() omits queryId, which restored plans carry */
	foreach_node(Query, query, plansource->query_list)
	{
		uint64		qid = (uint64) query->queryId;

		if (pg_cryptohash_update(ctx, (const uint8 *) &qid, sizeof(qid)) < 0)
		{
			pg_cryptohash_free(ctx);
			pfree(str);
			elog(ERROR, "could not hash query tree");
		}
	}

	if (pg_cryptohash_final(ctx, plansource->query_hash,
							sizeof(plansource->query_hash)) < 0)
	{
		pg_cryptohash_free(ctx);
		pfree(str);
		elog(ERROR, "could not finalize query tree hash");
	}

	pg_cryptohash_free(ctx);
	plansource->has_query_hash = true;
	pfree(str);
}

/*
 * Build the lookup key for a generic CachedPlan in the shared L2 cache.
 * Keys are compared byte for byte; settings and the query tree enter as hashes.
 * When use_evicted_meta is true, reads search_path/relationOids/invalItems
 * from plansource->evicted_meta instead of plansource's live query_context.
 *
 * A backend may run another backend's plan only if planning the statement
 * itself would give an equivalent plan.  So everything the planner reads must
 * be covered by one of:
 *
 * - this key: the planner settings, query string and analyzed query tree,
 *   role, database owner, search_path, cursor options, parameter and result
 *   types, and the relations and catalog items of the query tree;
 * - the version counters checked before a plan is used: those it records for
 *   its relations, catalog items and user-defined types (with the columns of
 *   composite types) and for the database's functions; the role counter; and
 *   the global counter for objects the planner reads without recording them
 *   (see SharedCacheSyncInvalidations());
 * - MarkPlanUnshareable(), for anything else, such as state of this
 *   transaction (snapshot-dependent index use, detached partitions) or what
 *   an extension's code reads.
 *
 * A new planner input must be added to one of these.  Nothing detects a
 * missing one: another backend just gets a wrong plan.  Likewise, a node type
 * that carries a type of its own must be listed in flat_note_type().
 * Node types that FlatNodeSerialize() refuses, such as custom scans and
 * extensible nodes, are never shared.
 */
bool
BuildSharedPlanKey(CachedPlanSource *plansource,
				   QueryEnvironment *queryEnv,
				   bool use_evicted_meta,
				   char *stack_buf, Size stack_cap,
				   char **key_out, uint16 *key_len_out, uint32 *hash_out)
{
	Oid			tempNs;
	Oid			tempToastNs;
	uint64		guc_hash[2];
	Oid			role_id;
	Oid			db_owner;
	HeapTuple	dbtup;
	uint32		flags;
	uint32		nparams;
	uint32		nschemas;
	uint32		nrels;
	uint32		ninvals;
	uint32		natts;
	const SearchPathMatcher *sp;
	const EvictedQueryMeta *meta = NULL;
	const char *qstr;
	Size		qlen;
	Size		full_qlen;
	Size		need;
	char	   *buf;
	char	   *p;
	ListCell   *lc;

	/*
	 * Under EXPLAIN, extensions such as hypopg show the planner indexes that
	 * don't exist, or hide ones that do.  Plan locally: a shared plan would
	 * ignore them, and a plan using them must not reach other backends.
	 */
	/* Parallel workers cannot run a leader's Gather plan */
	if (!shared_plan_cache || plan_cache_explain_depth > 0 ||
		IsParallelWorker() || !SharedCacheCanUse())
		return false;
	if (!plansource->is_saved || plansource->is_oneshot)
		return false;
	if (plansource->parserSetup != NULL || plansource->postRewrite != NULL ||
		queryEnv != NULL)
		return false;
	if (plansource->query_string == NULL)
		return false;
	if (!StmtPlanRequiresRevalidation(plansource))
		return false;

	/*
	 * The database owner holds pg_database_owner, which planning-time
	 * permission checks and row security see.  Read it before evicted_meta,
	 * which invalidation callbacks may free during a catalog lookup.
	 */
	dbtup = SearchSysCache1(DATABASEOID, ObjectIdGetDatum(MyDatabaseId));
	if (!HeapTupleIsValid(dbtup))
		return false;
	db_owner = ((Form_pg_database) GETSTRUCT(dbtup))->datdba;
	ReleaseSysCache(dbtup);

	if (use_evicted_meta)
	{
		meta = plansource->evicted_meta;
		if (meta == NULL || !plansource->has_query_hash)
			return false;
		sp = &meta->search_path;
	}
	else
	{
		if (!plansource->is_valid || plansource->search_path == NULL)
			return false;
		sp = plansource->search_path;

		/* Utility statements are not planned, so sharing gains nothing */
		foreach(lc, plansource->query_list)
		{
			if (lfirst_node(Query, lc)->commandType == CMD_UTILITY)
				return false;
		}
	}

	/* Never share plans from a backend with temporary objects */
	GetTempNamespaceState(&tempNs, &tempToastNs);
	if (OidIsValid(tempNs))
		return false;

	/*
	 * Slice multi-statement query_string to this statement's exact range.
	 * Keep it all if it has planner hints: they precede the statement.
	 */
	qstr = plansource->query_string;
	full_qlen = strlen(qstr);
	qlen = full_qlen;
	if (plansource->raw_parse_tree != NULL &&
		plansource->raw_parse_tree->stmt_location >= 0 &&
		plansource->raw_parse_tree->stmt_len > 0 &&
		strstr(plansource->query_string, "/*+") == NULL &&
		(Size) plansource->raw_parse_tree->stmt_location +
		(Size) plansource->raw_parse_tree->stmt_len <= full_qlen)
	{
		qstr += plansource->raw_parse_tree->stmt_location;
		qlen = (Size) plansource->raw_parse_tree->stmt_len;
	}

	nparams = (uint32) plansource->num_params;
	nschemas = (uint32) list_length(sp->schemas);
	nrels = use_evicted_meta ? (uint32) meta->nrels :
		(uint32) list_length(plansource->relationOids);
	ninvals = use_evicted_meta ? (uint32) meta->ninvals :
		(uint32) list_length(plansource->invalItems);
	natts = (plansource->resultDesc != NULL) ? (uint32) plansource->resultDesc->natts : 0;

	need = sizeof(guc_hash) + sizeof(plansource->query_hash) + sizeof(Oid) * 2 + sizeof(int) + sizeof(uint32) * 7 +
		(Size) nparams * sizeof(Oid) +
		(Size) nschemas * sizeof(Oid) +
		(Size) nrels * sizeof(Oid) +
		(Size) ninvals * (sizeof(int32) + sizeof(uint32)) +
		(Size) natts * (sizeof(Oid) + sizeof(int32)) +
		qlen;

	if (need > PG_UINT16_MAX)
		return false;

	/* Hashing serializes the tree, so only do it for keys that fit */
	if (!use_evicted_meta)
		SharedPlanQueryHash(plansource);

	if (need <= stack_cap)
		buf = stack_buf;
	else
		buf = (char *) palloc(need);

	GetPlanCacheGucHash(guc_hash);
	role_id = GetUserId();
	flags = (sp->addCatalog ? 1U : 0U) |
		(sp->addTemp ? 2U : 0U) |
		(plansource->dependsOnRLS ? 4U : 0U);

	p = buf;
	memcpy(p, guc_hash, sizeof(guc_hash));
	p += sizeof(guc_hash);
	memcpy(p, plansource->query_hash, sizeof(plansource->query_hash));
	p += sizeof(plansource->query_hash);
	memcpy(p, &role_id, sizeof(role_id));
	p += sizeof(role_id);
	memcpy(p, &db_owner, sizeof(db_owner));
	p += sizeof(db_owner);
	memcpy(p, &plansource->cursor_options, sizeof(plansource->cursor_options));
	p += sizeof(plansource->cursor_options);
	memcpy(p, &flags, sizeof(flags));
	p += sizeof(flags);
	memcpy(p, &nparams, sizeof(nparams));
	p += sizeof(nparams);
	memcpy(p, &nschemas, sizeof(nschemas));
	p += sizeof(nschemas);
	memcpy(p, &nrels, sizeof(nrels));
	p += sizeof(nrels);
	memcpy(p, &ninvals, sizeof(ninvals));
	p += sizeof(ninvals);
	memcpy(p, &natts, sizeof(natts));
	p += sizeof(natts);
	{
		uint32		qlen32 = (uint32) qlen;

		memcpy(p, &qlen32, sizeof(qlen32));
		p += sizeof(qlen32);
	}

	if (nparams > 0)
	{
		memcpy(p, plansource->param_types, (Size) nparams * sizeof(Oid));
		p += (Size) nparams * sizeof(Oid);
	}
	foreach(lc, sp->schemas)
	{
		Oid			oid = lfirst_oid(lc);

		memcpy(p, &oid, sizeof(Oid));
		p += sizeof(Oid);
	}
	if (use_evicted_meta)
	{
		if (nrels > 0)
		{
			memcpy(p, meta->rels, (Size) nrels * sizeof(Oid));
			p += (Size) nrels * sizeof(Oid);
		}
		for (uint32 i = 0; i < ninvals; i++)
		{
			int32		cid = meta->invals[i].cacheId;
			uint32		hv = meta->invals[i].hashValue;

			memcpy(p, &cid, sizeof(cid));
			p += sizeof(cid);
			memcpy(p, &hv, sizeof(hv));
			p += sizeof(hv);
		}
	}
	else
	{
		foreach(lc, plansource->relationOids)
		{
			Oid			oid = lfirst_oid(lc);

			memcpy(p, &oid, sizeof(Oid));
			p += sizeof(Oid);
		}
		foreach(lc, plansource->invalItems)
		{
			PlanInvalItem *item = (PlanInvalItem *) lfirst(lc);
			int32		cid = (int32) item->cacheId;
			uint32		hv = item->hashValue;

			memcpy(p, &cid, sizeof(cid));
			p += sizeof(cid);
			memcpy(p, &hv, sizeof(hv));
			p += sizeof(hv);
		}
	}
	for (uint32 i = 0; i < natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(plansource->resultDesc, i);
		Oid			typid = att->atttypid;
		int32		typmod = att->atttypmod;

		memcpy(p, &typid, sizeof(typid));
		p += sizeof(typid);
		memcpy(p, &typmod, sizeof(typmod));
		p += sizeof(typmod);
	}
	if (qlen > 0)
	{
		memcpy(p, qstr, qlen);
		p += qlen;
	}

	Assert((Size) (p - buf) == need);

	*key_out = buf;
	*key_len_out = (uint16) need;
	*hash_out = hash_bytes((const unsigned char *) buf, (int) need);
	return true;
}

static bool
SharedPlanDepsStillValid(const SharedPlanPayloadHeader *hdr,
						 const SharedPlanDep *deps)
{
	/*
	 * Every plan depends on role definitions: the planner checks EXECUTE when
	 * it inlines or constant-folds a function, leaving nothing for the
	 * executor to check.
	 */
	if (SharedCachePlanReadRoleEpoch() != hdr->plan_role_epoch)
		return false;

	for (uint16 i = 0; i < hdr->ndep; i++)
	{
		if (SharedCachePlanReadDepEpoch(deps[i].bucket) != deps[i].epoch)
			return false;
	}
	return true;
}

static inline void
SharedPlanAddDepBucket(uint16 bucket, uint64 *seen,
					   SharedPlanDep *deps, uint16 *ndep)
{
	uint64		mask = (uint64) 1 << (bucket & 63);
	int			word = bucket >> 6;

	Assert(bucket < SHCACHE_PLAN_EPOCH_BUCKETS);
	if ((seen[word] & mask) != 0)
		return;
	seen[word] |= mask;
	deps[*ndep].bucket = bucket;
	deps[*ndep].pad[0] = 0;
	deps[*ndep].pad[1] = 0;
	deps[*ndep].pad[2] = 0;
	deps[*ndep].epoch = SharedCachePlanReadDepEpoch(bucket);
	(*ndep)++;
}

/*
 * Give restored statements this backend's positions in query_string.
 *
 * The plan may have been built from a longer string holding the same statement
 * at another offset, and callers such as pg_stat_statements use these to
 * slice their own query_string.
 */
static void
SharedPlanAdoptStmtLocations(CachedPlanSource *plansource, List *stmt_list)
{
	int			location = -1;
	int			len = 0;
	ListCell   *lc;
	ListCell   *lc2;

	if (plansource->is_valid &&
		list_length(plansource->query_list) == list_length(stmt_list))
	{
		forboth(lc, plansource->query_list, lc2, stmt_list)
		{
			Query	   *query = lfirst_node(Query, lc);
			PlannedStmt *pstmt = lfirst_node(PlannedStmt, lc2);

			pstmt->stmt_location = query->stmt_location;
			pstmt->stmt_len = query->stmt_len;
		}
		return;
	}

	/* The query tree was evicted: all statements share the source position */
	if (plansource->raw_parse_tree != NULL)
	{
		location = plansource->raw_parse_tree->stmt_location;
		len = plansource->raw_parse_tree->stmt_len;
	}
	else if (plansource->analyzed_parse_tree != NULL)
	{
		location = plansource->analyzed_parse_tree->stmt_location;
		len = plansource->analyzed_parse_tree->stmt_len;
	}
	foreach(lc, stmt_list)
	{
		PlannedStmt *pstmt = lfirst_node(PlannedStmt, lc);

		/* Rule actions have no position in any statement string */
		if (pstmt->stmt_location < 0)
			continue;
		pstmt->stmt_location = location;
		pstmt->stmt_len = len;
	}
}

/*
 * Attempt to restore a generic CachedPlan from an SHCACHE_FOUND payload
 * allocated directly in plan_context.  Takes ownership of plan_context
 * (deleting it on error or rejection).  Returns a valid, executor-locked
 * CachedPlan on success (after calling SharedCacheConfirmHitInstall), or NULL
 * on stale/race failure.  *stale_deps_out is set when the entry's dependencies
 * have changed, so the caller should delete it.
 */
CachedPlan *
RestoreSharedPlan(CachedPlanSource *plansource,
				  MemoryContext plan_context,
				  void *payload, Size payload_len,
				  const ShCacheLoadHandle *handle,
				  bool expect_evicted_meta,
				  double *generic_cost_out,
				  bool *stale_deps_out)
{
	const SharedPlanPayloadHeader *hdr;
	const SharedPlanDep *deps;
	FlatNodeImage *flat_img;
	Size		deps_bytes;
	MemoryContext oldcxt = CurrentMemoryContext;
	List	   *plist;
	CachedPlan *plan = NULL;

	*stale_deps_out = false;

	if (payload_len < sizeof(SharedPlanPayloadHeader))
	{
		SharedCacheRejectHitInstall(handle);
		MemoryContextDelete(plan_context);
		return NULL;
	}
	hdr = (const SharedPlanPayloadHeader *) payload;
	if (hdr->magic != SHARED_PLAN_PAYLOAD_MAGIC || hdr->ndep > SHCACHE_PLAN_EPOCH_BUCKETS)
	{
		SharedCacheRejectHitInstall(handle);
		MemoryContextDelete(plan_context);
		return NULL;
	}

	deps_bytes = (Size) hdr->ndep * sizeof(SharedPlanDep);
	if (sizeof(SharedPlanPayloadHeader) + deps_bytes + (Size) hdr->flat_len != payload_len)
	{
		SharedCacheRejectHitInstall(handle);
		MemoryContextDelete(plan_context);
		return NULL;
	}

	deps = (const SharedPlanDep *) ((const char *) payload + sizeof(SharedPlanPayloadHeader));
	flat_img = (FlatNodeImage *) ((char *) payload + sizeof(SharedPlanPayloadHeader) + deps_bytes);

	for (uint16 i = 0; i < hdr->ndep; i++)
	{
		if (deps[i].bucket >= SHCACHE_PLAN_EPOCH_BUCKETS)
		{
			SharedCacheRejectHitInstall(handle);
			MemoryContextDelete(plan_context);
			return NULL;
		}
	}
	if (!SharedPlanDepsStillValid(hdr, deps))
	{
		SharedCacheRejectHitInstall(handle);
		*stale_deps_out = true;
		MemoryContextDelete(plan_context);
		return NULL;
	}

	MemoryContextCopyAndSetIdentifier(plan_context, plansource->query_string);

	/* Do not return from inside PG_TRY: it would leave the handler installed */
	PG_TRY();
	{
		plist = (List *) FlatNodeRestoreInPlace(flat_img, hdr->flat_len);
		if (plist == NULL)
			SharedCacheRejectHitInstall(handle);
		else
		{
			CachedPlan *restored;
			bool		deps_valid;
			bool		ps_still_valid;

			SharedPlanAdoptStmtLocations(plansource, plist);
			restored = (CachedPlan *) MemoryContextAlloc(plan_context,
														 sizeof(CachedPlan));
			restored->magic = CACHEDPLAN_MAGIC;
			restored->stmt_list = plist;
			restored->planRoleId = GetUserId();
			restored->dependsOnRole = (hdr->depends_on_role != 0);
			restored->saved_xmin = InvalidTransactionId;
			restored->refcount = 0;
			restored->context = plan_context;
			restored->is_oneshot = false;
			restored->is_saved = false;
			restored->is_valid = true;
			restored->generation = ++(plansource->generation);

			/*
			 * Acquire executor locks on all tables/indexes/partitions
			 * referenced by the restored plan, then re-verify invalidation
			 * state in case DDL committed while we waited for locks.
			 */
			AcquireExecutorLocks(restored->stmt_list, true);
			AcceptInvalidationMessages();
			SharedCacheSyncInvalidations();

			ps_still_valid = expect_evicted_meta ?
				(plansource->evicted_meta != NULL) :
				plansource->is_valid;
			deps_valid = SharedPlanDepsStillValid(hdr, deps);

			if (!ps_still_valid || !deps_valid)
			{
				*stale_deps_out = !deps_valid;
				SharedCacheRejectHitInstall(handle);
				AcquireExecutorLocks(restored->stmt_list, false);
			}
			else if (!SharedCacheConfirmHitInstall(handle))
				AcquireExecutorLocks(restored->stmt_list, false);
			else
				plan = restored;
		}
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(oldcxt);
		MemoryContextDelete(plan_context);
		PG_RE_THROW();
	}
	PG_END_TRY();

	if (plan == NULL)
	{
		MemoryContextDelete(plan_context);
		return NULL;
	}

	*generic_cost_out = hdr->generic_cost;
	return plan;
}

/*
 * Add the types that the given types are made of: array elements, base types
 * of domains, subtypes of ranges and columns of composite types.  *relids gets
 * the relations of the composite types.
 *
 * Returns false if a type no longer exists.
 */
static bool
SharedPlanExpandTypes(List **types, List **relids)
{
	/* The list grows while we scan it */
	for (int i = 0; i < list_length(*types); i++)
	{
		Oid			typid = list_nth_oid(*types, i);
		HeapTuple	tup;
		Form_pg_type typform;
		Oid			part = InvalidOid;
		Oid			relid = InvalidOid;
		bool		missing = false;
		int			natts;

		tup = SearchSysCache1(TYPEOID, ObjectIdGetDatum(typid));
		if (!HeapTupleIsValid(tup))
			return false;
		typform = (Form_pg_type) GETSTRUCT(tup);
		switch (typform->typtype)
		{
			case TYPTYPE_DOMAIN:
				part = typform->typbasetype;
				break;
			case TYPTYPE_RANGE:
				part = get_range_subtype(typid);
				missing = !OidIsValid(part);
				break;
			case TYPTYPE_MULTIRANGE:
				part = get_multirange_range(typid);
				missing = !OidIsValid(part);
				break;
			case TYPTYPE_COMPOSITE:
				relid = typform->typrelid;
				break;
			default:
				part = typform->typelem;
				break;
		}
		ReleaseSysCache(tup);
		if (missing)
			return false;

		if (part >= FirstUnpinnedObjectId)
			*types = list_append_unique_oid(*types, part);
		if (!OidIsValid(relid))
			continue;

		*relids = lappend_oid(*relids, relid);
		tup = SearchSysCache1(RELOID, ObjectIdGetDatum(relid));
		if (!HeapTupleIsValid(tup))
			return false;
		natts = ((Form_pg_class) GETSTRUCT(tup))->relnatts;
		ReleaseSysCache(tup);

		for (int attno = 1; attno <= natts; attno++)
		{
			tup = SearchSysCache2(ATTNUM, ObjectIdGetDatum(relid),
								  Int16GetDatum(attno));
			if (!HeapTupleIsValid(tup))
				return false;
			/* zero if the column is dropped */
			part = ((Form_pg_attribute) GETSTRUCT(tup))->atttypid;
			ReleaseSysCache(tup);
			if (part >= FirstUnpinnedObjectId)
				*types = list_append_unique_oid(*types, part);
		}
	}
	return true;
}

/*
 * Serialize and publish a newly built generic CachedPlan to the shared L2 cache.
 */
void
PublishSharedPlan(CachedPlanSource *plansource, CachedPlan *plan,
				  double generic_cost, ShCacheLoadHandle *handle)
{
	Size		max_flat;
	Size		flat_len = 0;
	FlatNodeImage *flat_img;
	uint64		seen[SHCACHE_PLAN_EPOCH_BUCKETS / 64];
	SharedPlanDep deps[SHCACHE_PLAN_EPOCH_BUCKETS];
	uint16		ndep = 0;
	ListCell   *lc;
	ListCell   *lc2;
	Size		deps_bytes;
	Size		total_len;
	char	   *payload;
	SharedPlanPayloadHeader *hdr;
	List	   *user_types;
	List	   *type_relids = NIL;

	/*
	 * A query tree revalidated since the key was built (has_query_hash is
	 * false) must not be published under that key.
	 */
	if (!plansource->is_valid ||
		!plansource->has_query_hash ||
		TransactionIdIsValid(plan->saved_xmin) ||
		plan->stmt_list == NIL)
	{
		SharedCacheAbortLoad(handle);
		return;
	}

	max_flat = SharedCacheMaxPlanPayloadBytes();
	if (max_flat <= sizeof(SharedPlanPayloadHeader))
	{
		SharedCacheAbortLoad(handle);
		return;
	}
	max_flat -= sizeof(SharedPlanPayloadHeader);

	flat_img = FlatNodeSerialize(plan->stmt_list, max_flat, &flat_len,
								 &user_types, NULL);
	if (flat_img == NULL)
	{
		SharedCacheAbortLoad(handle);
		return;
	}
	/* Also depend on result column types, in case no expression names one */
	if (plansource->resultDesc != NULL)
	{
		for (int i = 0; i < plansource->resultDesc->natts; i++)
		{
			Form_pg_attribute att = TupleDescAttr(plansource->resultDesc, i);

			if (att->atttypid >= FirstUnpinnedObjectId)
				user_types = list_append_unique_oid(user_types, att->atttypid);
		}
	}

	if (!SharedPlanExpandTypes(&user_types, &type_relids))
	{
		list_free(user_types);
		list_free(type_relids);
		pfree(flat_img);
		SharedCacheAbortLoad(handle);
		return;
	}

	memset(seen, 0, sizeof(seen));

	/*
	 * Reading the epochs after planning is safe: SharedCacheFinishLoad()
	 * publishes nothing if any invalidation arrived since the lookup.
	 */

	/* Every plan depends on the database's functions, recorded or not */
	SharedPlanAddDepBucket(SharedCachePlanObjBucket(MyDatabaseId, PROCOID, 0),
						   seen, deps, &ndep);

	foreach(lc, plansource->relationOids)
		SharedPlanAddDepBucket(SharedCachePlanRelBucket(lfirst_oid(lc)),
							   seen, deps, &ndep);

	foreach(lc, plansource->invalItems)
	{
		PlanInvalItem *item = (PlanInvalItem *) lfirst(lc);

		SharedPlanAddDepBucket(SharedCachePlanObjBucket(MyDatabaseId,
														item->cacheId,
														item->hashValue),
							   seen, deps, &ndep);
	}

	/*
	 * The planner relies on properties of types that the plan does not
	 * record, such as the columns of a composite type and whether all of them
	 * can be hashed.  Changing a composite type only invalidates its
	 * relation.
	 */
	foreach(lc, user_types)
		SharedPlanAddDepBucket(SharedCachePlanObjBucket(MyDatabaseId, TYPEOID,
														GetSysCacheHashValue1(TYPEOID,
																			  ObjectIdGetDatum(lfirst_oid(lc)))),
							   seen, deps, &ndep);
	foreach(lc, type_relids)
		SharedPlanAddDepBucket(SharedCachePlanRelBucket(lfirst_oid(lc)),
							   seen, deps, &ndep);
	list_free(user_types);
	list_free(type_relids);

	foreach(lc, plan->stmt_list)
	{
		PlannedStmt *pstmt = lfirst_node(PlannedStmt, lc);

		if (pstmt->commandType == CMD_UTILITY)
			continue;

		foreach(lc2, pstmt->relationOids)
			SharedPlanAddDepBucket(SharedCachePlanRelBucket(lfirst_oid(lc2)),
								   seen, deps, &ndep);

		foreach(lc2, pstmt->invalItems)
		{
			PlanInvalItem *item = (PlanInvalItem *) lfirst(lc2);

			SharedPlanAddDepBucket(SharedCachePlanObjBucket(MyDatabaseId,
															item->cacheId,
															item->hashValue),
								   seen, deps, &ndep);
		}
	}

	deps_bytes = (Size) ndep * sizeof(SharedPlanDep);
	total_len = sizeof(SharedPlanPayloadHeader) + deps_bytes + flat_len;
	if (total_len > SharedCacheMaxPlanPayloadBytes())
	{
		pfree(flat_img);
		SharedCacheAbortLoad(handle);
		return;
	}

	payload = (char *) MemoryContextAllocExtended(CurrentMemoryContext,
												  total_len,
												  MCXT_ALLOC_NO_OOM);
	if (payload == NULL)
	{
		pfree(flat_img);
		SharedCacheAbortLoad(handle);
		return;
	}

	hdr = (SharedPlanPayloadHeader *) payload;
	hdr->magic = SHARED_PLAN_PAYLOAD_MAGIC;
	hdr->ndep = ndep;
	hdr->depends_on_role = plan->dependsOnRole ? 1 : 0;
	hdr->pad = 0;
	hdr->plan_role_epoch = SharedCachePlanReadRoleEpoch();
	hdr->generic_cost = generic_cost;
	hdr->flat_len = (uint32) flat_len;
	hdr->pad2 = 0;

	if (deps_bytes > 0)
		memcpy(payload + sizeof(SharedPlanPayloadHeader), deps, deps_bytes);
	memcpy(payload + sizeof(SharedPlanPayloadHeader) + deps_bytes,
		   flat_img, flat_len);

	SharedCacheFinishLoad(handle, payload, total_len, true);
	pfree(payload);
	pfree(flat_img);
}

/*-------------------------------------------------------------------------
 *
 * funccache.c
 *	  Function cache management.
 *
 * funccache.c manages a cache of function execution data.  The cache
 * is used by SQL-language and PL/pgSQL functions, and could be used by
 * other function languages.  Each cache entry is specific to the execution
 * of a particular function (identified by OID) with specific input data
 * types; so a polymorphic function could have many associated cache entries.
 * Trigger functions similarly have a cache entry per trigger.  These rules
 * allow the cached data to be specific to the particular data types the
 * function call will be dealing with.
 *
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *	  src/backend/utils/cache/funccache.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "catalog/pg_proc.h"
#include "commands/event_trigger.h"
#include "commands/trigger.h"
#include "common/hashfn.h"
#include "funcapi.h"
#include "utils/funccache.h"
#include "utils/guc_hooks.h"
#include "utils/hsearch.h"
#include "utils/syscache.h"


/* GUC parameter (kilobytes, 0 = unlimited) */
int			function_cache_max_size = 0;

/*
 * True once function_cache_max_size has been non-zero in this backend; never
 * reset.  Until then nothing frees a CachedFunction header, so callers may keep
 * pointers to them without cached_function_ref_link().  It stays set if the
 * limit returns to 0: eviction may already have freed headers under unlinked
 * pointers, and releasing the last link still frees a header.
 */
bool		funccache_links_required = false;

#define FUNCCACHE_EVICT_MAX_HEADROOM	(256 * 1024)
#define FUNCCACHE_MAX_ACCESS_COUNT		3

/*
 * Hash table for cached functions
 */
static HTAB *cfunc_hashtable = NULL;

/*
 * CLOCK list and accounting for evictable entries (those with scallback != NULL).
 * FuncCacheCompiles counts all compilations through cached_function_compile(),
 * including non-evictable entries (scallback == NULL).
 */
static dlist_head FuncCacheClockList = DLIST_STATIC_INIT(FuncCacheClockList);
static uint64 FuncCacheTotalBytes = 0;
static int64 FuncCacheEntries = 0;
static uint64 FuncCacheCompiles = 0;
static uint64 FuncCacheEvictions = 0;

/*
 * Transaction-tick and sweep-suppression state for FuncCacheEvictSome().
 *
 * funccache_tick advances at every transaction end.  If a mid-transaction
 * sweep cannot bring FuncCacheTotalBytes below the limit (all entries are
 * pinned or touched in this transaction), funccache_exhausted_tick records
 * funccache_tick so further mid-transaction compiles do not re-scan the list.
 * Similarly, if an AtEOXact_FuncCache() sweep still leaves the cache over the
 * limit (entries pinned across transactions), funccache_eoxact_dirty is
 * cleared until an entry is added, grows, becomes unused, or the GUC changes.
 */
static uint32 funccache_tick = 1;
static uint32 funccache_exhausted_tick = 0;
static bool funccache_eoxact_dirty = false;
static bool funccache_evicting = false;

typedef struct CachedFunctionHashEntry
{
	CachedFunctionHashKey key;	/* hash key, must be first */
	CachedFunction *function;	/* points to data of language-specific size */
} CachedFunctionHashEntry;

#define FUNCS_PER_USER		128 /* initial table size */

static uint32 cfunc_hash(const void *key, Size keysize);
static int	cfunc_match(const void *key1, const void *key2, Size keysize);
static void cfunc_clock_insert(CachedFunction *function);
static void cfunc_clock_delete(CachedFunction *function);
static void FuncCacheRefreshAllSizes(void);
static void FuncCacheEvictSome(bool at_eoxact);


/*
 * Initialize the hash table on first use.
 *
 * The hash table will be in TopMemoryContext regardless of caller's context.
 */
static void
cfunc_hashtable_init(void)
{
	HASHCTL		ctl;

	/* don't allow double-initialization */
	Assert(cfunc_hashtable == NULL);

	ctl.keysize = sizeof(CachedFunctionHashKey);
	ctl.entrysize = sizeof(CachedFunctionHashEntry);
	ctl.hash = cfunc_hash;
	ctl.match = cfunc_match;
	cfunc_hashtable = hash_create("Cached function hash",
								  FUNCS_PER_USER,
								  &ctl,
								  HASH_ELEM | HASH_FUNCTION | HASH_COMPARE);
}

/*
 * cfunc_hash: hash function for cfunc hash table
 *
 * We need special hash and match functions to deal with the optional
 * presence of a TupleDesc in the hash keys.  As long as we have to do
 * that, we might as well also be smart about not comparing unused
 * elements of the argtypes arrays.
 */
static uint32
cfunc_hash(const void *key, Size keysize)
{
	const CachedFunctionHashKey *k = (const CachedFunctionHashKey *) key;
	uint32		h;

	Assert(keysize == sizeof(CachedFunctionHashKey));
	/* Hash all the fixed fields except callResultType */
	h = hash_bytes((const unsigned char *) k,
				   offsetof(CachedFunctionHashKey, callResultType));
	/* Incorporate input argument types */
	if (k->nargs > 0)
		h = hash_combine(h,
						 hash_bytes((const unsigned char *) k->argtypes,
									k->nargs * sizeof(Oid)));
	/* Incorporate callResultType if present */
	if (k->callResultType)
		h = hash_combine(h, hashRowType(k->callResultType));
	return h;
}

/*
 * cfunc_match: match function to use with cfunc_hash
 */
static int
cfunc_match(const void *key1, const void *key2, Size keysize)
{
	const CachedFunctionHashKey *k1 = (const CachedFunctionHashKey *) key1;
	const CachedFunctionHashKey *k2 = (const CachedFunctionHashKey *) key2;

	Assert(keysize == sizeof(CachedFunctionHashKey));
	/* Compare all the fixed fields except callResultType */
	if (memcmp(k1, k2, offsetof(CachedFunctionHashKey, callResultType)) != 0)
		return 1;				/* not equal */
	/* Compare input argument types (we just verified that nargs matches) */
	if (k1->nargs > 0 &&
		memcmp(k1->argtypes, k2->argtypes, k1->nargs * sizeof(Oid)) != 0)
		return 1;				/* not equal */
	/* Compare callResultType */
	if (k1->callResultType)
	{
		if (k2->callResultType)
		{
			if (!equalRowTypes(k1->callResultType, k2->callResultType))
				return 1;		/* not equal */
		}
		else
			return 1;			/* not equal */
	}
	else
	{
		if (k2->callResultType)
			return 1;			/* not equal */
	}
	return 0;					/* equal */
}

/*
 * Look up the CachedFunction for the given hash key.
 * Returns NULL if not present.
 */
static CachedFunction *
cfunc_hashtable_lookup(CachedFunctionHashKey *func_key)
{
	CachedFunctionHashEntry *hentry;

	if (cfunc_hashtable == NULL)
		return NULL;

	hentry = (CachedFunctionHashEntry *) hash_search(cfunc_hashtable,
													 func_key,
													 HASH_FIND,
													 NULL);
	if (hentry)
		return hentry->function;
	else
		return NULL;
}

/*
 * Insert a hash table entry.
 */
static void
cfunc_hashtable_insert(CachedFunction *function,
					   CachedFunctionHashKey *func_key)
{
	CachedFunctionHashEntry *hentry;
	bool		found;

	if (cfunc_hashtable == NULL)
		cfunc_hashtable_init();

	hentry = (CachedFunctionHashEntry *) hash_search(cfunc_hashtable,
													 func_key,
													 HASH_ENTER,
													 &found);
	if (found)
		elog(WARNING, "trying to insert a function that already exists");

	/*
	 * If there's a callResultType, copy it into TopMemoryContext.  If we're
	 * unlucky enough for that to fail, leave the entry with null
	 * callResultType, which will probably never match anything.
	 */
	if (func_key->callResultType)
	{
		MemoryContext oldcontext = MemoryContextSwitchTo(TopMemoryContext);

		hentry->key.callResultType = NULL;
		hentry->key.callResultType = CreateTupleDescCopy(func_key->callResultType);
		MemoryContextSwitchTo(oldcontext);
	}

	hentry->function = function;

	/* Set back-link from function to hashtable key */
	function->fn_hashkey = &hentry->key;
}

/*
 * Delete a hash table entry.
 */
static void
cfunc_hashtable_delete(CachedFunction *function)
{
	CachedFunctionHashEntry *hentry;
	TupleDesc	tupdesc;

	/* do nothing if not in table */
	if (function->fn_hashkey == NULL)
		return;

	/*
	 * We need to free the callResultType if present, which is slightly tricky
	 * because it has to be valid during the hashtable search.  Fortunately,
	 * because we have the hashkey back-link, we can grab that pointer before
	 * deleting the hashtable entry.
	 */
	tupdesc = function->fn_hashkey->callResultType;

	hentry = (CachedFunctionHashEntry *) hash_search(cfunc_hashtable,
													 function->fn_hashkey,
													 HASH_REMOVE,
													 NULL);
	if (hentry == NULL)
		elog(WARNING, "trying to delete function that does not exist");

	/* Remove back link, which no longer points to allocated storage */
	function->fn_hashkey = NULL;

	/* Release the callResultType if present */
	if (tupdesc)
		FreeTupleDesc(tupdesc);
}

/*
 * Compute the hashkey for a given function invocation
 *
 * The hashkey is returned into the caller-provided storage at *hashkey.
 * Note however that if a callResultType is incorporated, we've not done
 * anything about copying that.
 *
 * See comments for cached_function_compile() about how much of *fcinfo
 * we're allowed to consider when forValidator is true.
 */
static void
compute_function_hashkey(FunctionCallInfo fcinfo,
						 Form_pg_proc procStruct,
						 CachedFunctionHashKey *hashkey,
						 Size cacheEntrySize,
						 bool includeResultType,
						 bool forValidator)
{
	/* Make sure pad bytes within fixed part of the struct are zero */
	memset(hashkey, 0, offsetof(CachedFunctionHashKey, argtypes));

	/* get function OID */
	hashkey->funcOid = fcinfo->flinfo->fn_oid;

	/* get call context */
	hashkey->isTrigger = CALLED_AS_TRIGGER(fcinfo);
	hashkey->isEventTrigger = CALLED_AS_EVENT_TRIGGER(fcinfo);

	/* record cacheEntrySize so multiple languages can share hash table */
	hashkey->cacheEntrySize = cacheEntrySize;

	/*
	 * If DML trigger, include trigger's OID in the hash, so that each trigger
	 * usage gets a different hash entry, allowing for e.g. different relation
	 * rowtypes or transition table names.  In validation mode we do not know
	 * what relation or transition table names are intended to be used, so we
	 * leave trigOid zero; the hash entry built in this case will never be
	 * used for any actual calls.
	 *
	 * We don't currently need to distinguish different event trigger usages
	 * in the same way, since the special parameter variables don't vary in
	 * type in that case.
	 */
	if (hashkey->isTrigger && !forValidator)
	{
		TriggerData *trigdata = (TriggerData *) fcinfo->context;

		hashkey->trigOid = trigdata->tg_trigger->tgoid;
	}

	/* get input collation, if known */
	hashkey->inputCollation = fcinfo->fncollation;

	/*
	 * We include only input arguments in the hash key, since output argument
	 * types can be deduced from those, and it would require extra cycles to
	 * include the output arguments.  But we have to resolve any polymorphic
	 * argument types to the real types for the call.
	 */
	if (procStruct->pronargs > 0)
	{
		/*
		 * Protect against overrun of fixed-size hashkey->argtypes array. This
		 * also protects later code in places such as PL/pgSQL. Ordinarily the
		 * parser would have checked this long since, but it's possible that
		 * we are looking at a pg_proc entry that was made by a server
		 * executable with a different value of FUNC_MAX_ARGS.
		 */
		if (procStruct->pronargs > FUNC_MAX_ARGS)
			ereport(ERROR,
					(errcode(ERRCODE_TOO_MANY_ARGUMENTS),
					 errmsg_plural("cannot pass more than %d argument to a function",
								   "cannot pass more than %d arguments to a function",
								   FUNC_MAX_ARGS,
								   FUNC_MAX_ARGS)));
		hashkey->nargs = procStruct->pronargs;
		memcpy(hashkey->argtypes, procStruct->proargtypes.values,
			   procStruct->pronargs * sizeof(Oid));
		cfunc_resolve_polymorphic_argtypes(procStruct->pronargs,
										   hashkey->argtypes,
										   NULL,	/* all args are inputs */
										   fcinfo->flinfo->fn_expr,
										   forValidator,
										   NameStr(procStruct->proname));
	}

	/*
	 * While regular OUT arguments are sufficiently represented by the
	 * resolved input arguments, a function returning composite has additional
	 * variability: ALTER TABLE/ALTER TYPE could affect what it returns. Also,
	 * a function returning RECORD may depend on a column definition list to
	 * determine its output rowtype.  If the caller needs the exact result
	 * type to be part of the hash lookup key, we must run
	 * get_call_result_type() to find that out.  However, in validation mode
	 * the supplied fcinfo will likely not be complete enough for that to
	 * work, so leave callResultType unfilled (implying that the resulting
	 * hash entry will never match any actual calls for such functions).
	 */
	if (includeResultType && !forValidator)
	{
		Oid			resultTypeId;
		TupleDesc	tupdesc;

		switch (get_call_result_type(fcinfo, &resultTypeId, &tupdesc))
		{
			case TYPEFUNC_COMPOSITE:
			case TYPEFUNC_COMPOSITE_DOMAIN:
				hashkey->callResultType = tupdesc;
				break;
			default:
				/* scalar result, or indeterminate rowtype */
				break;
		}
	}
}

/*
 * This is the same as the standard resolve_polymorphic_argtypes() function,
 * except that:
 * 1. We go ahead and report the error if we can't resolve the types.
 * 2. We treat RECORD-type input arguments (not output arguments) as if
 *    they were polymorphic, replacing their types with the actual input
 *    types if we can determine those.  This allows us to create a separate
 *    function cache entry for each named composite type passed to such an
 *    argument.
 * 3. In validation mode, we have no inputs to look at, so assume that
 *    polymorphic arguments are integer, integer-array or integer-range.
 */
void
cfunc_resolve_polymorphic_argtypes(int numargs,
								   Oid *argtypes, char *argmodes,
								   Node *call_expr, bool forValidator,
								   const char *proname)
{
	int			i;

	if (!forValidator)
	{
		int			inargno;

		/* normal case, pass to standard routine */
		if (!resolve_polymorphic_argtypes(numargs, argtypes, argmodes,
										  call_expr))
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("could not determine actual argument "
							"type for polymorphic function \"%s\"",
							proname)));
		/* also, treat RECORD inputs (but not outputs) as polymorphic */
		inargno = 0;
		for (i = 0; i < numargs; i++)
		{
			char		argmode = argmodes ? argmodes[i] : PROARGMODE_IN;

			if (argmode == PROARGMODE_OUT || argmode == PROARGMODE_TABLE)
				continue;
			if (argtypes[i] == RECORDOID || argtypes[i] == RECORDARRAYOID)
			{
				Oid			resolvedtype = get_call_expr_argtype(call_expr,
																 inargno);

				if (OidIsValid(resolvedtype))
					argtypes[i] = resolvedtype;
			}
			inargno++;
		}
	}
	else
	{
		/* special validation case (no need to do anything for RECORD) */
		for (i = 0; i < numargs; i++)
		{
			switch (argtypes[i])
			{
				case ANYELEMENTOID:
				case ANYNONARRAYOID:
				case ANYENUMOID:	/* XXX dubious */
				case ANYCOMPATIBLEOID:
				case ANYCOMPATIBLENONARRAYOID:
					argtypes[i] = INT4OID;
					break;
				case ANYARRAYOID:
				case ANYCOMPATIBLEARRAYOID:
					argtypes[i] = INT4ARRAYOID;
					break;
				case ANYRANGEOID:
				case ANYCOMPATIBLERANGEOID:
					argtypes[i] = INT4RANGEOID;
					break;
				case ANYMULTIRANGEOID:
				case ANYCOMPATIBLEMULTIRANGEOID:
					argtypes[i] = INT4MULTIRANGEOID;
					break;
				default:
					break;
			}
		}
	}
}

/*
 * Add an evictable function to the CLOCK list and account for its initial size.
 * When function_cache_max_size == 0, defer measuring fn_memsize until the limit
 * is enabled or pg_cache_stats() runs FuncCacheRefreshAllSizes().
 */
static void
cfunc_clock_insert(CachedFunction *function)
{
	Size		sz = 0;

	Assert(function->scallback != NULL);
	Assert(dlist_node_is_detached(&function->clock_node));

	if (unlikely(function_cache_max_size > 0))
		sz = function->scallback(function);
	function->fn_memsize = sz;
	function->fn_cache_tick = funccache_tick;
	function->fn_cache_count = 0;

	FuncCacheTotalBytes += sz;
	FuncCacheEntries++;
	dlist_push_tail(&FuncCacheClockList, &function->clock_node);
	funccache_eoxact_dirty = true;
}

/*
 * Remove a function from the CLOCK list and uncount its bytes.  Idempotent.
 */
static void
cfunc_clock_delete(CachedFunction *function)
{
	if (dlist_node_is_detached(&function->clock_node))
		return;

	dlist_delete_thoroughly(&function->clock_node);
	Assert(FuncCacheTotalBytes >= function->fn_memsize);
	FuncCacheTotalBytes -= function->fn_memsize;
	function->fn_memsize = 0;
	Assert(FuncCacheEntries > 0);
	FuncCacheEntries--;
}

/*
 * delete_function - clean up as much as possible of a stale function cache
 *
 * We can't release the CachedFunction struct itself here, because the caller
 * may still be about to reuse it or hold an fn_extra pointer to it.  We can
 * release the subsidiary storage, but only if there are no active evaluations
 * in progress.  Otherwise we'll just leak that storage.  Since that case
 * would only occur if a pg_proc update is detected during a nested recursive
 * call on the function, a leak seems acceptable.
 *
 * Note that this can be called more than once if there are multiple fn_extra
 * pointers to the same function cache.  Hence be careful not to do things
 * twice.
 */
static void
delete_function(CachedFunction *func)
{
	/* remove function from CLOCK list and hash table (might be done already) */
	cfunc_clock_delete(func);
	cfunc_hashtable_delete(func);

	/*
	 * invalidate pg_proc match fields so any fn_extra holder revalidates
	 * (adopts a replacement from the hash table, or recompiles)
	 */
	func->fn_xmin = InvalidTransactionId;
	ItemPointerSetInvalid(&func->fn_tid);
	func->scallback = NULL;

	/* release the function's storage if safe and not done already */
	if (func->use_count == 0 &&
		func->dcallback != NULL)
	{
		func->dcallback(func);
		func->dcallback = NULL;
	}
}

/*
 * Evict an idle function from the cache, freeing the CachedFunction header
 * too if no fn_extra link references it.
 */
static void
cfunc_evict_one(CachedFunction *func)
{
	Assert(func->use_count == 0);

	delete_function(func);
	FuncCacheEvictions++;

	if (func->link_count == 0)
		pfree(func);
}

/*
 * FuncCacheEvictSome
 *		Shrink the function cache below function_cache_max_size using a CLOCK
 *		sweep with a capped count of transactions that accessed each entry.
 *
 * Only idle, evictable entries not touched in the current transaction (except
 * at transaction end, after funccache_tick has advanced) are eligible.
 */
static void
FuncCacheEvictSome(bool at_eoxact)
{
	uint64		limit_bytes;
	uint64		headroom;
	uint64		target;
	int64		nentries;
	int64		max_steps;

	if (funccache_evicting || function_cache_max_size <= 0)
		return;
	if (dlist_is_empty(&FuncCacheClockList))
		return;

	limit_bytes = (uint64) function_cache_max_size * 1024;
	if (FuncCacheTotalBytes <= limit_bytes)
		return;

	funccache_evicting = true;

	PG_TRY();
	{
		headroom = Min(limit_bytes / 10, (uint64) FUNCCACHE_EVICT_MAX_HEADROOM);
		target = limit_bytes - headroom;
		nentries = FuncCacheEntries;
		max_steps = Max(nentries * (FUNCCACHE_MAX_ACCESS_COUNT + 1), 64);

		for (int64 step = 0;
			 step < max_steps && FuncCacheTotalBytes > target &&
			 !dlist_is_empty(&FuncCacheClockList);
			 step++)
		{
			dlist_node *node = dlist_pop_head_node(&FuncCacheClockList);
			CachedFunction *func = dlist_container(CachedFunction, clock_node, node);

			if (func->use_count != 0 ||
				(!at_eoxact && func->fn_cache_tick == funccache_tick))
			{
				dlist_push_tail(&FuncCacheClockList, &func->clock_node);
				continue;
			}

			if (func->fn_cache_count > 0)
			{
				func->fn_cache_count--;
				dlist_push_tail(&FuncCacheClockList, &func->clock_node);
				continue;
			}

			/*
			 * Push back before refreshing/evicting so that clock_node stays
			 * properly linked until cfunc_clock_delete() unlinks it.
			 */
			dlist_push_tail(&FuncCacheClockList, &func->clock_node);

			/*
			 * Refresh the candidate's size first: plan_cache_max_size may
			 * have already dropped its generic plans or query trees.
			 */
			if (func->scallback != NULL)
			{
				Size		cur_sz = func->scallback(func);

				cached_function_set_size(func, cur_sz);
				if (FuncCacheTotalBytes <= target)
					break;
			}

			cfunc_evict_one(func);
		}

		if (FuncCacheTotalBytes > limit_bytes)
		{
			if (!at_eoxact)
				funccache_exhausted_tick = funccache_tick;
			else
				funccache_eoxact_dirty = false;
		}
	}
	PG_FINALLY();
	{
		funccache_evicting = false;
	}
	PG_END_TRY();
}

/*
 * Recompute fn_memsize for every evictable cached function.
 */
static void
FuncCacheRefreshAllSizes(void)
{
	dlist_iter	iter;

	dlist_foreach(iter, &FuncCacheClockList)
	{
		CachedFunction *func = dlist_container(CachedFunction, clock_node,
											   iter.cur);

		if (func->scallback != NULL)
			cached_function_set_size(func, func->scallback(func));
	}
}

/*
 * Record an fn_extra link pointing to function so eviction will not pfree the
 * CachedFunction header while the FmgrInfo is still live.
 */
void
cached_function_ref_link(CachedFunction *function)
{
	function->link_count++;
}

/*
 * Release an fn_extra link pointing to function.  If the entry is no longer in
 * the hash table and its storage has been released (evicted, superseded after
 * a pg_proc change, or left empty by a failed recompile), and it has no active
 * executions or remaining links, free its CachedFunction header now.  The
 * dcallback == NULL guard avoids freeing an entry that was invalidated by
 * pg_proc replacement while use_count > 0 and intentionally left without
 * running dcallback.
 */
void
cached_function_unref_link(CachedFunction *function)
{
	Assert(function->link_count > 0);
	function->link_count--;

	if (function->link_count == 0 &&
		function->use_count == 0 &&
		function->fn_hashkey == NULL &&
		function->dcallback == NULL)
		pfree(function);
}

/*
 * Update the accounted memory size of an evictable cached function.
 */
void
cached_function_set_size(CachedFunction *function, Size new_size)
{
	if (dlist_node_is_detached(&function->clock_node))
		return;

	if (new_size != function->fn_memsize)
	{
		if (new_size > function->fn_memsize && !funccache_evicting)
			funccache_eoxact_dirty = true;
		Assert(FuncCacheTotalBytes >= function->fn_memsize);
		FuncCacheTotalBytes = FuncCacheTotalBytes - function->fn_memsize + new_size;
		function->fn_memsize = new_size;
	}
}

/*
 * Recompute and update the accounted memory size of function via scallback.
 */
void
cached_function_refresh_size(CachedFunction *function)
{
	if (function->scallback == NULL ||
		dlist_node_is_detached(&function->clock_node))
		return;

	cached_function_set_size(function, function->scallback(function));
}

/*
 * Re-arm AtEOXact_FuncCache() after an evictable function's use_count drops
 * to zero so previously pinned entries can be evicted at transaction end.
 */
void
cached_function_notify_unused(void)
{
	funccache_eoxact_dirty = true;
}

/*
 * Permanently opt an already-compiled function out of function_cache_max_size
 * eviction by detaching it from the CLOCK list and clearing scallback.
 */
void
cached_function_disable_eviction(CachedFunction *function)
{
	cfunc_clock_delete(function);
	function->scallback = NULL;
}

/*
 * GUC assign hook for function_cache_max_size.
 */
void
assign_function_cache_max_size(int newval, void *extra)
{
	if (newval == function_cache_max_size)
		return;

	if (newval > 0)
	{
		funccache_links_required = true;

		/*
		 * While function_cache_max_size was 0, entries were added to the
		 * CLOCK list with fn_memsize == 0 to avoid accounting overhead; fill
		 * in their sizes once on transition to enabled.
		 */
		if (function_cache_max_size <= 0)
			FuncCacheRefreshAllSizes();
		funccache_exhausted_tick = 0;
		funccache_eoxact_dirty = true;
	}
}

/*
 * Advance the CLOCK transaction tick and trim over-limit idle entries at
 * transaction end (called after AtCommit_Memory / AtCleanup_Memory so
 * transaction-scoped fn_extra and SQLFunctionCache callbacks have fired).
 */
void
AtEOXact_FuncCache(void)
{
	funccache_tick++;
	if (funccache_tick == 0)
		funccache_tick = 1;

	if (unlikely(function_cache_max_size > 0) &&
		FuncCacheTotalBytes > (uint64) function_cache_max_size * 1024 &&
		funccache_eoxact_dirty)
		FuncCacheEvictSome(true);
}

/*
 * Report function cache size and compile/eviction counters for pg_cache_stats().
 */
void
FuncCacheGetLimitStats(uint64 *bytes, int64 *nentries,
					   uint64 *compiles, uint64 *evictions)
{
	FuncCacheRefreshAllSizes();
	*bytes = FuncCacheTotalBytes;
	*nentries = FuncCacheEntries;
	*compiles = FuncCacheCompiles;
	*evictions = FuncCacheEvictions;
}

/*
 * Compile a cached function, if no existing cache entry is suitable.
 *
 * fcinfo is the current call information.
 *
 * function should be NULL or the result of a previous call of
 * cached_function_compile() for the same fcinfo.  The caller will
 * typically save the result in fcinfo->flinfo->fn_extra, or in a
 * field of a struct pointed to by fn_extra, to re-use in later
 * calls within the same query.  IMPORTANT: when scallback != NULL,
 * eviction may pfree() the CachedFunction struct once use_count == 0
 * and link_count == 0; callers that store the pointer in fn_extra
 * must either keep use_count > 0 for the pointer's entire lifetime
 * (e.g., via a MemoryContextCallback in fn_mcxt) or bracket the stored
 * pointer with cached_function_ref_link() / cached_function_unref_link()
 * (see funccache_links_required).
 *
 * ccallback and dcallback are function-language-specific callbacks to
 * compile and delete a cached function entry.  dcallback can be NULL
 * if there's nothing for it to do.
 *
 * scallback returns the memory owned by a cached function entry; pass NULL
 * to opt out of eviction under function_cache_max_size.  When scallback
 * is non-NULL, the caller should also call cached_function_notify_unused()
 * whenever use_count drops to zero while function_cache_max_size > 0.
 *
 * cacheEntrySize is the function-language-specific size of the cache entry
 * (which embeds a CachedFunction struct and typically has many more fields
 * after that).
 *
 * If includeResultType is true and the function returns composite,
 * include the actual result descriptor in the cache lookup key.
 *
 * If forValidator is true, we're only compiling for validation purposes,
 * and so some checks are skipped.  In this case the passed fcinfo need
 * only provide the function OID and indications of whether the function
 * is a trigger or event trigger (as tested via CALLED_AS_TRIGGER or
 * CALLED_AS_EVENT_TRIGGER).
 *
 * Note: it's important for this to fall through quickly if the function
 * has already been compiled.
 *
 * Note: this function leaves the "use_count" field as zero.  The caller
 * is expected to increment the use_count and decrement it when done with
 * the cache entry.
 */
CachedFunction *
cached_function_compile(FunctionCallInfo fcinfo,
						CachedFunction *function,
						CachedFunctionCompileCallback ccallback,
						CachedFunctionDeleteCallback dcallback,
						CachedFunctionSizeCallback scallback,
						Size cacheEntrySize,
						bool includeResultType,
						bool forValidator)
{
	Oid			funcOid = fcinfo->flinfo->fn_oid;
	HeapTuple	procTup;
	Form_pg_proc procStruct;
	CachedFunctionHashKey hashkey;
	bool		function_valid = false;
	bool		hashkey_valid = false;
	bool		new_function = false;
	bool		held_link;

	/*
	 * Lookup the pg_proc tuple by Oid; we'll need it in any case
	 */
	procTup = SearchSysCache1(PROCOID, ObjectIdGetDatum(funcOid));
	if (!HeapTupleIsValid(procTup))
		elog(ERROR, "cache lookup failed for function %u", funcOid);
	procStruct = (Form_pg_proc) GETSTRUCT(procTup);

	/*
	 * Do we already have a cache entry for the current FmgrInfo?  If not, try
	 * to find one in the hash table.
	 */
recheck:
	if (!function)
	{
		/* Compute hashkey using function signature and actual arg types */
		compute_function_hashkey(fcinfo, procStruct, &hashkey,
								 cacheEntrySize, includeResultType,
								 forValidator);
		hashkey_valid = true;

		/* And do the lookup */
		function = cfunc_hashtable_lookup(&hashkey);
	}

	if (function)
	{
		/* We have a compiled function, but is it still valid? */
		if (function->fn_xmin == HeapTupleHeaderGetRawXmin(procTup->t_data) &&
			ItemPointerEquals(&function->fn_tid, &procTup->t_self))
			function_valid = true;
		else
		{
			/*
			 * Nope, so remove it from hashtable and try to drop associated
			 * storage (if not done already).
			 */
			delete_function(function);

			/*
			 * If the function isn't in active use then we can overwrite the
			 * func struct with new data, allowing any other existing fn_extra
			 * pointers to make use of the new definition on their next use.
			 * If it is in use then just leave it alone and make a new one.
			 * (The active invocations will run to completion using the
			 * previous definition, and then the cache entry will just be
			 * leaked; doesn't seem worth adding code to clean it up, given
			 * what a corner case this is.)
			 *
			 * If we found the function struct via fn_extra then it's possible
			 * a replacement has already been made (for example, after an
			 * eviction), so check the hashtable before reusing this struct.
			 */
			if (function->use_count != 0)
			{
				function = NULL;
				if (!hashkey_valid)
					goto recheck;
			}
			else if (!hashkey_valid)
			{
				CachedFunction *existing;

				compute_function_hashkey(fcinfo, procStruct, &hashkey,
										 cacheEntrySize, includeResultType,
										 forValidator);
				hashkey_valid = true;
				existing = cfunc_hashtable_lookup(&hashkey);
				if (existing != NULL)
				{
					function = existing;
					goto recheck;
				}
			}
		}
	}

	/*
	 * On a cache hit, either opt out of eviction if the caller now passes
	 * scallback == NULL (e.g. a PLpgSQL_plugin was loaded mid-session), or
	 * record at most one access per transaction for the CLOCK sweep.
	 */
	if (function_valid)
	{
		if (scallback == NULL && function->scallback != NULL)
			cached_function_disable_eviction(function);
		else if (function->scallback != NULL &&
				 function->fn_cache_tick != funccache_tick)
		{
			function->fn_cache_tick = funccache_tick;
			if (function->fn_cache_count < FUNCCACHE_MAX_ACCESS_COUNT)
				function->fn_cache_count++;
		}
	}
	else
	{
		/*
		 * Evict cold functions before compiling a new one if over the limit.
		 * Any stale `function` we are about to reuse was already removed from
		 * FuncCacheClockList by delete_function() above.
		 */
		Assert(function == NULL || dlist_node_is_detached(&function->clock_node));
		if (unlikely(function_cache_max_size > 0) &&
			FuncCacheTotalBytes > (uint64) function_cache_max_size * 1024 &&
			funccache_exhausted_tick != funccache_tick)
			FuncCacheEvictSome(false);

		/*
		 * Calculate hashkey if we didn't already; we'll need it to store the
		 * completed function.
		 */
		if (!hashkey_valid)
			compute_function_hashkey(fcinfo, procStruct, &hashkey,
									 cacheEntrySize, includeResultType,
									 forValidator);

		/*
		 * Create the new function struct, if not done already.  The function
		 * cache entry will be kept until evicted (or for the life of the
		 * backend), so put it in TopMemoryContext.
		 */
		Assert(cacheEntrySize >= sizeof(CachedFunction));
		if (function == NULL)
		{
			function = (CachedFunction *)
				MemoryContextAllocZero(TopMemoryContext, cacheEntrySize);
			new_function = true;
		}
		else
		{
			/*
			 * Re-using a previously existing struct, so clear it out while
			 * preserving link_count for any fn_extra links pointing here.
			 */
			uint64		saved_link_count = function->link_count;

			memset(function, 0, cacheEntrySize);
			function->link_count = saved_link_count;
		}

		/*
		 * A reused struct is out of the hash table while it is rebuilt, so
		 * cached_function_unref_link() would free it if its last fn_extra
		 * link were released during compilation (for example, by a relcache
		 * invalidation).  Hold a link of our own until it is back.
		 */
		held_link = !new_function && function->link_count > 0;
		if (held_link)
			function->link_count++;

		/*
		 * However, if function compilation fails, we'd like not to leak the
		 * function struct, so use a PG_TRY block to prevent that.  (It's up
		 * to the compile callback function to avoid its own internal leakage
		 * in such cases.)  A struct we just allocated can simply be freed.  A
		 * reused one may still have fn_extra pointers to it: releasing our
		 * link frees it only if theirs are all gone, and one that had no link
		 * stays, since there may be pointers to it that hold none.
		 */
		PG_TRY();
		{
			/*
			 * Do the hard, language-specific part.
			 */
			ccallback(fcinfo, procTup, &hashkey, function, forValidator);
		}
		PG_CATCH();
		{
			if (new_function)
				pfree(function);
			else if (held_link)
				cached_function_unref_link(function);
			PG_RE_THROW();
		}
		PG_END_TRY();

		/*
		 * Fill in the CachedFunction part.  (We do this last to prevent the
		 * function from looking valid before it's fully built.)  fn_hashkey
		 * will be set by cfunc_hashtable_insert; use_count remains zero.
		 */
		function->fn_xmin = HeapTupleHeaderGetRawXmin(procTup->t_data);
		function->fn_tid = procTup->t_self;
		function->dcallback = dcallback;
		function->scallback = scallback;

		/*
		 * Add the completed struct to the hash table and CLOCK list.
		 */
		cfunc_hashtable_insert(function, &hashkey);
		if (held_link)
			function->link_count--;
		FuncCacheCompiles++;
		if (scallback != NULL)
			cfunc_clock_insert(function);
	}

	ReleaseSysCache(procTup);

	/*
	 * Finally return the compiled function
	 */
	return function;
}

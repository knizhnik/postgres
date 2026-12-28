/*-------------------------------------------------------------------------
 *
 * funccache.h
 *	  Function cache definitions.
 *
 * See funccache.c for comments.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/utils/funccache.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef FUNCCACHE_H
#define FUNCCACHE_H

#include "access/htup_details.h"
#include "fmgr.h"
#include "lib/ilist.h"
#include "storage/itemptr.h"

extern PGDLLIMPORT int function_cache_max_size;
extern PGDLLIMPORT bool funccache_links_required;

struct CachedFunctionHashKey;	/* forward references */
struct CachedFunction;

/*
 * Callback that cached_function_compile() invokes when it's necessary to
 * compile a cached function.  The callback must fill in *function (except
 * for the fields of struct CachedFunction), or throw an error if trouble.
 *	fcinfo: current call information
 *	procTup: function's pg_proc row from catcache
 *	hashkey: hash key that will be used for the function
 *	function: pre-zeroed workspace, of size passed to cached_function_compile()
 *	forValidator: passed through from cached_function_compile()
 */
typedef void (*CachedFunctionCompileCallback) (FunctionCallInfo fcinfo,
											   HeapTuple procTup,
											   const struct CachedFunctionHashKey *hashkey,
											   struct CachedFunction *function,
											   bool forValidator);

/*
 * Callback called when discarding a cache entry.  Free any free-able
 * subsidiary data of cfunc, but not the struct CachedFunction itself
 * (on eviction, funccache.c frees it once use_count and link_count are zero).
 *
 * When a non-NULL CachedFunctionSizeCallback is registered, this callback
 * may be invoked during transaction end (AtEOXact_FuncCache()) when no
 * transaction or resource owner is active; it must not throw an ERROR,
 * acquire locks, access system catalogs, or allocate memory.
 */
typedef void (*CachedFunctionDeleteCallback) (struct CachedFunction *cfunc);

/*
 * Callback returning the memory (in bytes) currently owned by cfunc,
 * including the CachedFunction struct itself, its compilation context, and
 * any saved plans it references.  Passing NULL opts out of eviction under
 * function_cache_max_size (e.g. for PL/Python, whose per-procedure Python
 * globals and Py_XDECREF() teardown cannot safely be evicted at transaction
 * end).
 *
 * This callback may be invoked from AtEOXact_FuncCache() and from the
 * function_cache_max_size GUC assign hook (including during transaction
 * abort); it must not throw an ERROR, acquire locks, access catalogs,
 * allocate memory, or re-enter funccache.c.
 */
typedef Size (*CachedFunctionSizeCallback) (struct CachedFunction *cfunc);

/*
 * Hash lookup key for functions.  This must account for all aspects
 * of a specific call that might lead to different data types or
 * collations being used within the function.
 */
typedef struct CachedFunctionHashKey
{
	Oid			funcOid;

	bool		isTrigger;		/* true if called as a DML trigger */
	bool		isEventTrigger; /* true if called as an event trigger */

	/* be careful that pad bytes in this struct get zeroed! */

	/*
	 * We include the language-specific size of the function's cache entry in
	 * the cache key.  This covers the case where CREATE OR REPLACE FUNCTION
	 * is used to change the implementation language, and the new language
	 * also uses funccache.c but needs a different-sized cache entry.
	 */
	Size		cacheEntrySize;

	/*
	 * For a trigger function, the OID of the trigger is part of the hash key
	 * --- we want to compile the trigger function separately for each trigger
	 * it is used with, in case the rowtype or transition table names are
	 * different.  Zero if not called as a DML trigger.
	 */
	Oid			trigOid;

	/*
	 * We must include the input collation as part of the hash key too,
	 * because we have to generate different plans (with different Param
	 * collations) for different collation settings.
	 */
	Oid			inputCollation;

	/* Number of arguments (counting input arguments only, ie pronargs) */
	int			nargs;

	/* If you change anything below here, fix hashing code in funccache.c! */

	/*
	 * If relevant, the result descriptor for a function returning composite.
	 */
	TupleDesc	callResultType;

	/*
	 * Input argument types, with any polymorphic types resolved to actual
	 * types.  Only the first nargs entries are valid.
	 */
	Oid			argtypes[FUNC_MAX_ARGS];
} CachedFunctionHashKey;

/*
 * Representation of a compiled function.  This struct contains just the
 * fields that funccache.c needs to deal with.  It will typically be
 * embedded in a larger struct containing function-language-specific data.
 */
typedef struct CachedFunction
{
	/* back-link to hashtable entry, or NULL if not in hash table */
	CachedFunctionHashKey *fn_hashkey;
	/* xmin and ctid of function's pg_proc row; used to detect invalidation */
	TransactionId fn_xmin;
	ItemPointerData fn_tid;
	/* deletion and size callbacks */
	CachedFunctionDeleteCallback dcallback;
	CachedFunctionSizeCallback scallback;

	/* this field changes when the function is used: */
	uint64		use_count;

	/*
	 * number of cached_function_ref_link() references (fn_extra pointers kept
	 * without holding use_count, e.g. PL/pgSQL)
	 */
	uint64		link_count;

	/* bookkeeping for function_cache_max_size; managed by funccache.c only */
	dlist_node	clock_node;
	Size		fn_memsize;
	uint32		fn_cache_tick;	/* funccache_tick of last access */
	uint8		fn_cache_count; /* capped count of accessing transactions (0..3) */
} CachedFunction;

extern CachedFunction *cached_function_compile(FunctionCallInfo fcinfo,
											   CachedFunction *function,
											   CachedFunctionCompileCallback ccallback,
											   CachedFunctionDeleteCallback dcallback,
											   CachedFunctionSizeCallback scallback,
											   Size cacheEntrySize,
											   bool includeResultType,
											   bool forValidator);
/*
 * Reference tracking for callers that store a CachedFunction pointer in
 * fn_extra without keeping use_count > 0 across calls.  A struct is pfree()'d
 * when it is evicted with link_count == 0, or when releasing the last link
 * finds it unused, unhashed and its storage already released (after eviction,
 * a pg_proc change, or a failed recompile), whatever function_cache_max_size
 * is then.
 *
 * A caller may store a pointer without taking a link while
 * funccache_links_required is false, but must not dereference that pointer
 * once it is true.
 */
extern void cached_function_ref_link(CachedFunction *function);
extern void cached_function_unref_link(CachedFunction *function);

/*
 * Incremental and full size-accounting helpers for languages whose cached
 * function memory grows after compilation (e.g., as plans are prepared).
 */
extern void cached_function_set_size(CachedFunction *function, Size new_size);
extern void cached_function_refresh_size(CachedFunction *function);

/*
 * Notify funccache.c that an evictable entry's use_count has dropped to zero,
 * re-arming transaction-end eviction if a prior sweep found only pinned entries.
 */
extern void cached_function_notify_unused(void);

/*
 * Permanently opt an already-compiled function out of function_cache_max_size
 * eviction (removing it from the CLOCK list and clearing scallback).  Used
 * when a PL/pgSQL instrumentation plugin is loaded mid-session and may retain
 * raw PLpgSQL_function pointers across calls.
 */
extern void cached_function_disable_eviction(CachedFunction *function);

/* Transaction-end eviction hook and pg_cache_stats() reporter */
extern void AtEOXact_FuncCache(void);
extern void FuncCacheGetLimitStats(uint64 *bytes, int64 *nentries,
								   uint64 *compiles, uint64 *evictions);
extern void cfunc_resolve_polymorphic_argtypes(int numargs,
											   Oid *argtypes,
											   char *argmodes,
											   Node *call_expr,
											   bool forValidator,
											   const char *proname);

#endif							/* FUNCCACHE_H */

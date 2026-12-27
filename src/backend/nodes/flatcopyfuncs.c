/*-------------------------------------------------------------------------
 *
 * flatcopyfuncs.c
 *	  Relocatable flat binary serialization for PostgreSQL Node trees.
 *
 * Reuses the generated node-copying code from copyfuncs.funcs.c and
 * copyfuncs.switch.c by redirecting allocation macros into a chunked arena
 * and recording every non-NULL internal pointer slot.  After the recursive
 * copy completes, the chunks are compacted into a single FlatNodeImage where
 * internal pointers are converted to base-relative offsets and listed in a
 * trailing uint32 relocation array.
 *
 * Restoration into any backend's MemoryContext takes one MemoryContextAlloc(),
 * one memcpy(), and one tight loop adding the destination base address to
 * each recorded pointer slot.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *	  src/backend/nodes/flatcopyfuncs.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "access/transam.h"
#include "catalog/pg_type.h"
#include "miscadmin.h"
#include "nodes/bitmapset.h"
#include "nodes/flatcopy.h"
#include "nodes/nodeFuncs.h"
#include "nodes/nodes.h"
#include "nodes/pg_list.h"
#include "utils/datum.h"
#include "utils/expandeddatum.h"
#include "utils/memutils.h"
#include "varatt.h"

StaticAssertDecl(sizeof(Datum) == sizeof(uintptr_t),
				 "Datum must match pointer size for flat relocation");

/* Large enough that most plans fit in a single chunk */
#define FLAT_INIT_CHUNK_SIZE	(64 * 1024)
#define FLAT_MAX_CHUNK_SIZE		(8 * 1024 * 1024)
#define FLAT_INIT_RELOC_CAP		256

typedef struct FlatChunk
{
	char	   *base;
	Size		used;
	Size		cap;
	Size		flat_base;		/* byte offset of this chunk in final image */
} FlatChunk;

typedef struct FlatCopyState
{
	FlatChunk  *chunks;
	int			nchunks;
	int			chunk_cap;
	Size		total_bytes;
	Size		max_bytes;

	void	  **reloc_slots;	/* addresses of non-NULL pointer slots in
								 * chunks */
	uint32		nrelocs;
	uint32		reloc_cap;

	bool		collect_types;
	List	   *user_types;		/* user-defined types of expressions */

	bool		unsupported;	/* tree cannot be moved between backends, or
								 * is too large */
	bool		stack_too_deep; /* unsupported because the stack ran out */
} FlatCopyState;

static FlatCopyState *flat_state = NULL;

static void *flat_copyObject(const void *from);

/*
 * Allocate a new arena chunk of at least min_size bytes.
 */
static FlatChunk *
flat_add_chunk(Size min_size)
{
	Size		cap;
	FlatChunk  *ch;

	if (flat_state->nchunks == 0)
		cap = FLAT_INIT_CHUNK_SIZE;
	else
	{
		cap = flat_state->chunks[flat_state->nchunks - 1].cap * 2;
		if (cap > FLAT_MAX_CHUNK_SIZE)
			cap = FLAT_MAX_CHUNK_SIZE;
	}
	if (cap < min_size)
		cap = MAXALIGN(min_size);

	if (flat_state->nchunks >= flat_state->chunk_cap)
	{
		flat_state->chunk_cap *= 2;
		flat_state->chunks = (FlatChunk *) repalloc(flat_state->chunks,
													sizeof(FlatChunk) * flat_state->chunk_cap);
	}

	ch = &flat_state->chunks[flat_state->nchunks++];
	ch->base = (char *) palloc0(cap);	/* padding is shared too */
	ch->used = 0;
	ch->cap = cap;
	ch->flat_base = 0;
	return ch;
}

/*
 * Allocate sz bytes from the flat arena with MAXALIGN alignment.
 * Always succeeds (caller checks max_bytes at node/varlena boundaries so
 * generated _copy* routines never receive a NULL newnode).
 */
static inline void *
flat_alloc_aligned(Size sz)
{
	FlatChunk  *ch;
	Size		aligned_used;
	Size		aligned_sz = MAXALIGN(sz);
	char	   *ptr;

	ch = &flat_state->chunks[flat_state->nchunks - 1];
	aligned_used = MAXALIGN(ch->used);
	if (unlikely(aligned_used + aligned_sz > ch->cap))
	{
		/*
		 * Finalize current chunk's alignment padding so flat_base stays
		 * MAXALIGN'd
		 */
		flat_state->total_bytes += (aligned_used - ch->used);
		ch->used = aligned_used;
		ch = flat_add_chunk(aligned_sz);
		aligned_used = 0;
	}
	else
	{
		flat_state->total_bytes += (aligned_used - ch->used);
	}

	ptr = ch->base + aligned_used;
	ch->used = aligned_used + aligned_sz;
	flat_state->total_bytes += aligned_sz;
	if (unlikely(flat_state->total_bytes > flat_state->max_bytes))
		flat_state->unsupported = true;
	return ptr;
}

/*
 * Allocate sz unaligned bytes (for C strings) from the flat arena.
 */
static inline char *
flat_alloc_bytes(Size sz)
{
	FlatChunk  *ch;
	char	   *ptr;

	if (unlikely(flat_state->unsupported ||
				 flat_state->total_bytes + sz > flat_state->max_bytes))
	{
		flat_state->unsupported = true;
		return NULL;
	}

	ch = &flat_state->chunks[flat_state->nchunks - 1];
	if (unlikely(ch->used + sz > ch->cap))
	{
		Size		aligned_used = MAXALIGN(ch->used);

		flat_state->total_bytes += (aligned_used - ch->used);
		ch->used = aligned_used;
		ch = flat_add_chunk(sz);
	}

	ptr = ch->base + ch->used;
	ch->used += sz;
	flat_state->total_bytes += sz;
	return ptr;
}

static inline void
flat_record_reloc(void *slot_addr)
{
	if (unlikely(flat_state->unsupported))
		return;

	if (unlikely(flat_state->nrelocs >= flat_state->reloc_cap))
	{
		flat_state->reloc_cap *= 2;
		flat_state->reloc_slots = (void **) repalloc(flat_state->reloc_slots,
													 sizeof(void *) * flat_state->reloc_cap);
	}
	flat_state->reloc_slots[flat_state->nrelocs++] = slot_addr;
}

static inline Node *
flat_newNode(Size size, NodeTag tag)
{
	Node	   *result;

	Assert(size >= sizeof(Node));
	result = (Node *) flat_alloc_aligned(size);
	memset(result, 0, size);
	result->type = tag;
	return result;
}

static inline char *
flat_strdup(const char *s)
{
	Size		len = strlen(s) + 1;
	char	   *dst = flat_alloc_bytes(len);

	if (unlikely(dst == NULL))
		return NULL;
	memcpy(dst, s, len);
	return dst;
}

static Bitmapset *
flat_bms_copy(const Bitmapset *a)
{
	Bitmapset  *result;
	Size		size;

	if (a == NULL)
		return NULL;

	size = offsetof(Bitmapset, words) + a->nwords * sizeof(bitmapword);
	result = (Bitmapset *) flat_alloc_aligned(size);
	memcpy(result, a, size);
	return result;
}

/*
 * Redirect generated copyfuncs.funcs.c macros into our flat arena.
 */
#undef newNode
#define newNode(size, tag) flat_newNode(size, tag)

#define COPY_SCALAR_FIELD(fldname) \
	(newnode->fldname = from->fldname)

#define COPY_NODE_FIELD(fldname) \
	do { \
		if (from->fldname != NULL) \
		{ \
			void *_val = flat_copyObject(from->fldname); \
			newnode->fldname = _val; \
			if (_val != NULL) \
				flat_record_reloc(&newnode->fldname); \
		} \
	} while (0)

#define COPY_BITMAPSET_FIELD(fldname) \
	do { \
		if (from->fldname != NULL) \
		{ \
			Bitmapset *_bms = flat_bms_copy(from->fldname); \
			newnode->fldname = _bms; \
			if (_bms != NULL) \
				flat_record_reloc(&newnode->fldname); \
		} \
	} while (0)

#define COPY_STRING_FIELD(fldname) \
	do { \
		if (from->fldname != NULL) \
		{ \
			char *_str = flat_strdup(from->fldname); \
			newnode->fldname = _str; \
			if (_str != NULL) \
				flat_record_reloc(&newnode->fldname); \
		} \
	} while (0)

#define COPY_ARRAY_FIELD(fldname) \
	memcpy(newnode->fldname, from->fldname, sizeof(newnode->fldname))

#define COPY_POINTER_FIELD(fldname, sz) \
	do { \
		Size _size = (sz); \
		if (_size > 0 && from->fldname != NULL) \
		{ \
			void *_ptr = flat_alloc_aligned(_size); \
			if (_ptr != NULL) \
			{ \
				memcpy(_ptr, from->fldname, _size); \
				newnode->fldname = _ptr; \
				flat_record_reloc(&newnode->fldname); \
			} \
		} \
	} while (0)

#define COPY_LOCATION_FIELD(fldname) \
	(newnode->fldname = from->fldname)

#include "copyfuncs.funcs.c"

/*
 * Custom copy functions matching copyfuncs.c.
 */

static Const *
_copyConst(const Const *from)
{
	Const	   *newnode = makeNode(Const);

	COPY_SCALAR_FIELD(consttype);
	COPY_SCALAR_FIELD(consttypmod);
	COPY_SCALAR_FIELD(constcollid);
	COPY_SCALAR_FIELD(constlen);

	/*
	 * An anonymous record value carries a typmod that was assigned by the
	 * backend that built it and means nothing, or something else, in any
	 * other backend.  Such a tree cannot be moved between backends.
	 */
	if ((from->consttype == RECORDOID || from->consttype == RECORDARRAYOID) &&
		(!from->constisnull || from->consttypmod >= 0))
	{
		flat_state->unsupported = true;
		return NULL;
	}

	if (from->constbyval || from->constisnull)
	{
		newnode->constvalue = from->constvalue;
	}
	else if (from->constlen == -1)
	{
		varlena    *vl = (varlena *) DatumGetPointer(from->constvalue);
		char	   *dst;

		if (VARATT_IS_EXTERNAL_INDIRECT(vl))
		{
			flat_state->unsupported = true;
			return NULL;
		}
		else if (VARATT_IS_EXTERNAL_EXPANDED(vl))
		{
			ExpandedObjectHeader *eoh = DatumGetEOHP(from->constvalue);
			Size		resultsize = EOH_get_flat_size(eoh);

			if (flat_state->total_bytes + MAXALIGN(resultsize) > flat_state->max_bytes)
			{
				flat_state->unsupported = true;
				return NULL;
			}
			dst = (char *) flat_alloc_aligned(resultsize);
			EOH_flatten_into(eoh, dst, resultsize);
		}
		else if (VARATT_IS_EXTERNAL(vl))
		{
			/* a TOAST pointer may not outlive the row it points to */
			flat_state->unsupported = true;
			return NULL;
		}
		else
		{
			Size		realSize = (Size) VARSIZE_ANY(vl);

			if (flat_state->total_bytes + MAXALIGN(realSize) > flat_state->max_bytes)
			{
				flat_state->unsupported = true;
				return NULL;
			}
			dst = (char *) flat_alloc_aligned(realSize);
			memcpy(dst, vl, realSize);
		}

		newnode->constvalue = PointerGetDatum(dst);
		flat_record_reloc(&newnode->constvalue);
	}
	else
	{
		Size		realSize;
		char	   *dst;

		if (from->constlen == -2)
			realSize = strlen(DatumGetCString(from->constvalue)) + 1;
		else
		{
			Assert(from->constlen > 0);
			realSize = (Size) from->constlen;
		}

		if (flat_state->total_bytes + MAXALIGN(realSize) > flat_state->max_bytes)
		{
			flat_state->unsupported = true;
			return NULL;
		}
		dst = (char *) flat_alloc_aligned(realSize);
		memcpy(dst, DatumGetPointer(from->constvalue), realSize);
		newnode->constvalue = PointerGetDatum(dst);
		flat_record_reloc(&newnode->constvalue);
	}

	COPY_SCALAR_FIELD(constisnull);
	COPY_SCALAR_FIELD(constbyval);
	COPY_LOCATION_FIELD(location);

	return newnode;
}

static A_Const *
_copyA_Const(const A_Const *from)
{
	A_Const    *newnode = makeNode(A_Const);

	COPY_SCALAR_FIELD(isnull);
	if (!from->isnull)
	{
		COPY_SCALAR_FIELD(val.node.type);
		switch (nodeTag(&from->val))
		{
			case T_Integer:
				COPY_SCALAR_FIELD(val.ival.ival);
				break;
			case T_Float:
				COPY_STRING_FIELD(val.fval.fval);
				break;
			case T_Boolean:
				COPY_SCALAR_FIELD(val.boolval.boolval);
				break;
			case T_String:
				COPY_STRING_FIELD(val.sval.sval);
				break;
			case T_BitString:
				COPY_STRING_FIELD(val.bsval.bsval);
				break;
			default:
				flat_state->unsupported = true;
				return NULL;
		}
	}

	COPY_LOCATION_FIELD(location);

	return newnode;
}

static ExtensibleNode *
_copyExtensibleNode(const ExtensibleNode *from)
{
	flat_state->unsupported = true;
	return NULL;
}

static Bitmapset *
_copyBitmapset(const Bitmapset *from)
{
	return flat_bms_copy(from);
}

static List *
flat_list_copy(const List *oldlist, bool deep)
{
	List	   *newlist;
	Size		sz;

	if (oldlist == NIL)
		return NIL;

	sz = offsetof(List, initial_elements) + (Size) oldlist->length * sizeof(ListCell);
	if (flat_state->total_bytes + MAXALIGN(sz) > flat_state->max_bytes)
	{
		flat_state->unsupported = true;
		return NULL;
	}

	newlist = (List *) flat_alloc_aligned(sz);
	newlist->type = oldlist->type;
	newlist->length = oldlist->length;
	newlist->max_length = oldlist->length;
	newlist->elements = newlist->initial_elements;
	flat_record_reloc(&newlist->elements);

	if (deep)
	{
		for (int i = 0; i < oldlist->length; i++)
		{
			void	   *elem = lfirst(&oldlist->elements[i]);

			if (elem != NULL)
			{
				void	   *val = flat_copyObject(elem);

				lfirst(&newlist->elements[i]) = val;
				if (val != NULL)
					flat_record_reloc(&newlist->elements[i].ptr_value);
			}
			else
				lfirst(&newlist->elements[i]) = NULL;
		}
	}
	else
	{
		memcpy(newlist->elements, oldlist->elements,
			   (Size) oldlist->length * sizeof(ListCell));
	}

	return newlist;
}

/*
 * Remember the type of an expression, if user-defined.  Nodes that always
 * have a built-in type or the type of an argument need not be listed.
 */
static void
flat_note_type(const Node *node)
{
	Oid			typid;

	switch (nodeTag(node))
	{
		case T_SubPlan:
			{
				const SubPlan *subplan = (const SubPlan *) node;

				/*
				 * Read firstColType directly: exprType() looks up the array
				 * type for ARRAY_SUBLINK and errors if it was dropped.
				 */
				if (subplan->subLinkType == EXPR_SUBLINK ||
					subplan->subLinkType == ARRAY_SUBLINK)
					typid = subplan->firstColType;
				else
					return;
			}
			break;
		case T_Var:
		case T_Const:
		case T_Param:
		case T_Aggref:
		case T_WindowFunc:
		case T_SubscriptingRef:
		case T_FuncExpr:
		case T_OpExpr:
		case T_FieldSelect:
		case T_FieldStore:
		case T_RelabelType:
		case T_CoerceViaIO:
		case T_ArrayCoerceExpr:
		case T_ConvertRowtypeExpr:
		case T_CaseExpr:
		case T_CaseTestExpr:
		case T_ArrayExpr:
		case T_RowExpr:
		case T_CoalesceExpr:
		case T_MinMaxExpr:
		case T_JsonConstructorExpr:
		case T_JsonExpr:
		case T_CoerceToDomain:
		case T_CoerceToDomainValue:
		case T_SetToDefault:
			typid = exprType(node);
			break;
		default:
			return;
	}

	if (typid < FirstUnpinnedObjectId)
		return;

	flat_state->user_types = list_append_unique_oid(flat_state->user_types,
													typid);
}

static void *
flat_copyObject(const void *from)
{
	void	   *retval;
	NodeTag		tag;

	if (from == NULL || flat_state->unsupported)
		return NULL;

	if (unlikely(flat_state->total_bytes > flat_state->max_bytes))
	{
		flat_state->unsupported = true;
		return NULL;
	}

	/* The caller can do without a copy, so don't fail */
	if (unlikely(stack_is_too_deep()))
	{
		flat_state->unsupported = true;
		flat_state->stack_too_deep = true;
		return NULL;
	}

	tag = nodeTag(from);

	/*
	 * Reject node types containing process-local C pointers (callback tables,
	 * extension-private structs, planner-internal EquivalenceClass pointers).
	 */
	if (unlikely(tag == T_CustomScan ||
				 tag == T_CustomPath ||
				 tag == T_ExtensibleNode ||
				 tag == T_PathKey ||
				 tag == T_RestrictInfo ||
				 tag == T_GroupingExprInfo))
	{
		flat_state->unsupported = true;
		return NULL;
	}

	if (flat_state->collect_types)
		flat_note_type((const Node *) from);

	switch (tag)
	{
#include "copyfuncs.switch.c"

		case T_List:
			retval = flat_list_copy((const List *) from, true);
			break;

		case T_IntList:
		case T_OidList:
		case T_XidList:
			retval = flat_list_copy((const List *) from, false);
			break;

		default:
			flat_state->unsupported = true;
			retval = NULL;
			break;
	}

	return retval;
}

/*
 * Map an arena pointer to its byte offset inside the compacted flat buffer.
 */
static inline uint32
flat_ptr_to_offset(const FlatCopyState *st, const void *ptr)
{
	const char *p = (const char *) ptr;

	/* Fast path: single chunk (>99% of plans) */
	if (likely(st->nchunks == 1))
	{
		Assert(p >= st->chunks[0].base && p < st->chunks[0].base + st->chunks[0].used);
		return (uint32) (p - st->chunks[0].base);
	}

	for (int i = 0; i < st->nchunks; i++)
	{
		const FlatChunk *ch = &st->chunks[i];

		if (p >= ch->base && p < ch->base + ch->used)
			return (uint32) (ch->flat_base + (Size) (p - ch->base));
	}

	elog(ERROR, "flatcopy: pointer %p outside arena", ptr);
	return 0;
}

/*
 * FlatNodeSerialize
 *		Serialize a Node tree into a relocatable FlatNodeImage allocated in
 *		CurrentMemoryContext.  Returns NULL if root is NULL, holds an
 *		unsupported node, an anonymous record constant or an external TOAST
 *		pointer, is nested too deeply for the remaining stack, or exceeds
 *		max_bytes (0, and anything above 64MB, means 64MB).
 *
 *		If user_types isn't NULL, *user_types is set to a list of the
 *		user-defined types that the expressions in the tree have.
 *
 *		If stack_too_deep isn't NULL, *stack_too_deep tells whether the stack
 *		was the reason for returning NULL.  A caller with more stack left may
 *		then succeed with the same tree.
 */
FlatNodeImage *
FlatNodeSerialize(const void *root, Size max_bytes, Size *out_len,
				  List **user_types, bool *stack_too_deep)
{
	FlatCopyState st;
	FlatCopyState *prev_state = flat_state;
	MemoryContext caller_ctx = CurrentMemoryContext;
	MemoryContext scratch_ctx;
	void	   *copied_root;
	Size		data_len;
	Size		img_len;
	FlatNodeImage *img = NULL;

	if (user_types != NULL)
		*user_types = NIL;
	if (stack_too_deep != NULL)
		*stack_too_deep = false;
	if (root == NULL)
		return NULL;

	/* Cap at 64 MB so uint32 offsets can never overflow */
	if (max_bytes == 0 || max_bytes > (64 * 1024 * 1024))
		max_bytes = 64 * 1024 * 1024;

	scratch_ctx = AllocSetContextCreate(caller_ctx,
										"FlatNodeSerializeScratch",
										ALLOCSET_DEFAULT_SIZES);

	memset(&st, 0, sizeof(st));
	st.max_bytes = max_bytes;
	st.collect_types = (user_types != NULL);

	PG_TRY();
	{
		MemoryContextSwitchTo(scratch_ctx);
		st.chunk_cap = 8;
		st.chunks = (FlatChunk *) palloc(sizeof(FlatChunk) * st.chunk_cap);
		st.reloc_cap = FLAT_INIT_RELOC_CAP;
		st.reloc_slots = (void **) palloc(sizeof(void *) * st.reloc_cap);
		flat_state = &st;
		flat_add_chunk(FLAT_INIT_CHUNK_SIZE);

		copied_root = flat_copyObject(root);
		flat_state = prev_state;
		if (stack_too_deep != NULL)
			*stack_too_deep = st.stack_too_deep;

		if (!st.unsupported && copied_root != NULL)
		{
			Size		off = 0;
			char	   *data_dst;
			uint32	   *reloc_dst;

			for (int i = 0; i < st.nchunks; i++)
			{
				st.chunks[i].used = MAXALIGN(st.chunks[i].used);
				st.chunks[i].flat_base = off;
				off += st.chunks[i].used;
			}
			data_len = off;

			img_len = sizeof(FlatNodeImage) + data_len +
				(Size) st.nrelocs * sizeof(uint32);

			if (img_len <= max_bytes)
			{

				img = (FlatNodeImage *) MemoryContextAlloc(caller_ctx, img_len);
				img->magic = FLAT_NODE_IMAGE_MAGIC;
				img->data_len = (uint32) data_len;
				img->nrelocs = st.nrelocs;
				img->root_off = flat_ptr_to_offset(&st, copied_root);

				data_dst = (char *) img + sizeof(FlatNodeImage);
				reloc_dst = (uint32 *) (data_dst + data_len);

				for (int i = 0; i < st.nchunks; i++)
					memcpy(data_dst + st.chunks[i].flat_base,
						   st.chunks[i].base,
						   st.chunks[i].used);

				for (uint32 i = 0; i < st.nrelocs; i++)
				{
					void	  **slot = (void **) st.reloc_slots[i];
					uint32		slot_off = flat_ptr_to_offset(&st, slot);
					uint32		target_off = flat_ptr_to_offset(&st, *slot);

					*(uintptr_t *) (data_dst + slot_off) = (uintptr_t) target_off;
					reloc_dst[i] = slot_off;
				}

				if (out_len != NULL)
					*out_len = img_len;
				if (st.user_types != NIL)
				{
					MemoryContext oldcxt = MemoryContextSwitchTo(caller_ctx);

					*user_types = list_copy(st.user_types);
					MemoryContextSwitchTo(oldcxt);
				}

#ifdef USE_ASSERT_CHECKING

				/*
				 * The hand-written copy functions above must follow
				 * copyfuncs.c, so check that both give the same result.
				 */
				{
					void	   *restored = FlatNodeRestore(img, img_len,
														   scratch_ctx);

					Assert(restored != NULL);
					Assert(strcmp(nodeToStringWithLocations(copyObject(root)),
								  nodeToStringWithLocations(restored)) == 0);
				}
#endif
			}
		}
	}
	PG_FINALLY();
	{
		flat_state = prev_state;
		MemoryContextSwitchTo(caller_ctx);
		MemoryContextDelete(scratch_ctx);
	}
	PG_END_TRY();

	return img;
}

/*
 * FlatNodeRestore
 *		Restore a FlatNodeImage into target_ctx via one allocation, one
 *		memcpy(), and a linear pointer relocation loop.
 */
static bool
FlatNodeValidateHeader(const FlatNodeImage *img, Size img_len)
{
	/* The image comes from shared memory, so check it before trusting it */
	return img_len >= sizeof(FlatNodeImage) &&
		img->magic == FLAT_NODE_IMAGE_MAGIC &&
		img->data_len > 0 &&
		img->data_len == MAXALIGN(img->data_len) &&
		img->root_off < img->data_len &&
		img->root_off == MAXALIGN(img->root_off) &&
		(uint64) img_len == sizeof(FlatNodeImage) + (uint64) img->data_len +
		(uint64) img->nrelocs * sizeof(uint32);
}

static bool
FlatNodeApplyRelocs(char *dst, uint32 data_len,
					const uint32 *relocs, uint32 nrelocs)
{
	uintptr_t	base = (uintptr_t) dst;

	for (uint32 i = 0; i < nrelocs; i++)
	{
		uint32		off = relocs[i];
		uintptr_t  *slot;

		if (off % sizeof(uintptr_t) != 0 ||
			(uint64) off + sizeof(uintptr_t) > data_len ||
			*(slot = (uintptr_t *) (dst + off)) >= data_len)
			return false;
		*slot += base;
	}

	return true;
}

void *
FlatNodeRestore(const FlatNodeImage *img, Size img_len,
				MemoryContext target_ctx)
{
	char	   *dst;
	const char *data_src;
	const uint32 *relocs;

	Assert(img != NULL);

	if (!FlatNodeValidateHeader(img, img_len))
		return NULL;

	dst = (char *) MemoryContextAlloc(target_ctx, img->data_len);
	data_src = (const char *) img + sizeof(FlatNodeImage);
	relocs = (const uint32 *) (data_src + img->data_len);

	memcpy(dst, data_src, img->data_len);

	if (!FlatNodeApplyRelocs(dst, img->data_len, relocs, img->nrelocs))
	{
		pfree(dst);
		return NULL;
	}

	return (void *) (dst + img->root_off);
}

/*
 * Relocate a FlatNodeImage already sitting in its destination memory context
 * without a second memcpy().  img must be MAXALIGN'd.
 */
void *
FlatNodeRestoreInPlace(FlatNodeImage *img, Size img_len)
{
	char	   *dst;
	const uint32 *relocs;

	Assert(img != NULL);
	Assert((uintptr_t) img == MAXALIGN((uintptr_t) img));

	if (!FlatNodeValidateHeader(img, img_len))
		return NULL;

	dst = (char *) img + sizeof(FlatNodeImage);
	relocs = (const uint32 *) (dst + img->data_len);

	if (!FlatNodeApplyRelocs(dst, img->data_len, relocs, img->nrelocs))
		return NULL;

	return (void *) (dst + img->root_off);
}

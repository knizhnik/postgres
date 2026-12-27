/*-------------------------------------------------------------------------
 *
 * flatcopy.h
 *	  Relocatable flat binary serialization for PostgreSQL Node trees.
 *
 * Produces a self-contained, position-independent binary image of a Node
 * tree (such as a CachedPlan's PlannedStmt list) that can be stored in
 * dynamic shared memory (DSA) and restored into any backend's MemoryContext
 * via a single allocation, a single memcpy(), and a linear pointer-fixup loop.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/nodes/flatcopy.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef FLATCOPY_H
#define FLATCOPY_H

#include "nodes/pg_list.h"
#include "utils/palloc.h"

#define FLAT_NODE_IMAGE_MAGIC	0x464C4E44	/* "FLND" */

/*
 * Header of a serialized flat Node image.  Size is MAXALIGN-aligned (16 bytes).
 * Followed immediately by:
 *   char   data[data_len]          (MAXALIGN'd, internal pointers are offsets)
 *   uint32 relocs[nrelocs]         (byte offsets in data[] of pointer slots)
 */
typedef struct FlatNodeImage
{
	uint32		magic;
	uint32		data_len;
	uint32		nrelocs;
	uint32		root_off;
} FlatNodeImage;

StaticAssertDecl(sizeof(FlatNodeImage) == MAXALIGN(sizeof(FlatNodeImage)),
				 "FlatNodeImage header must be MAXALIGN'd");

extern FlatNodeImage *FlatNodeSerialize(const void *root, Size max_bytes,
										Size *out_len, List **user_types,
										bool *stack_too_deep);
extern void *FlatNodeRestore(const FlatNodeImage *img, Size img_len,
							 MemoryContext target_ctx);
extern void *FlatNodeRestoreInPlace(FlatNodeImage *img, Size img_len);

#endif							/* FLATCOPY_H */

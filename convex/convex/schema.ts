import { defineSchema, defineTable } from "convex/server";
import { v, type Infer } from "convex/values";

const relationLevel = v.object({
  aBool: v.optional(v.boolean()),
  aString: v.optional(v.string()),
  aNumber: v.optional(v.number()),
  aOptionalString: v.optional(v.string()),
});

export const adversarialDocument = {
  id: v.string(),
  aBool: v.optional(v.boolean()),
  aString: v.optional(v.string()),
  aNumber: v.optional(v.number()),
  aDouble: v.optional(v.number()),
  aOptionalString: v.optional(v.string()),
  createdBy: v.string(),
  createdAt: v.optional(v.string()),
  updatedAt: v.optional(v.string()),
  scope: v.optional(v.string()),
  // Convex has no enum, uuid, single-precision, fixed-width, date or decimal type: each typed
  // attribute is the string or double the PDP reads.
  aStatus: v.optional(
    v.union(v.literal("published"), v.literal("draft"), v.literal("archived")),
  ),
  aUuid: v.optional(v.string()),
  anObjectId: v.optional(v.string()),
  aFloat: v.optional(v.number()),
  aChar: v.optional(v.string()),
  aLetter: v.optional(v.string()),
  aDate: v.optional(v.string()),
  aDecimal: v.optional(v.number()),
  owner: v.union(v.string(), v.null()),
  coOwner: v.union(v.string(), v.null()),
  tagNames: v.array(v.union(v.string(), v.null())),
  // Native arrays, so an element keeps its JSON type: a stored `true` is never the number 1, and a
  // null element is a null VALUE rather than a missing one (the `collection/index/*` cases). A
  // null aNumberList is kept apart from [] (seed j4, the `null-list` capability).
  aNumberList: v.union(v.array(v.union(v.number(), v.null())), v.null()),
  aBoolList: v.array(v.union(v.boolean(), v.null())),
  obj: v.object({ inner: v.optional(v.string()) }),
  tags: v.array(
    v.object({
      id: v.string(),
      name: v.optional(v.string()),
    }),
  ),
  categories: v.array(
    v.object({
      name: v.string(),
      subCategories: v.array(
        v.object({
          name: v.string(),
          labels: v.array(v.object({ name: v.optional(v.string()) })),
        }),
      ),
    }),
  ),
  mainCategory: v.optional(
    v.object({
      name: v.string(),
      subCategories: v.array(v.object({ name: v.string() })),
      subNames: v.array(v.string()),
    }),
  ),
  // The corpus's one real to-one relation. A document store has no join, so both levels are
  // nested objects — but the SHAPE is the same to-one chain every other store carries, and an
  // absent level is a missing path here exactly as it is a missing row there.
  parent: v.optional(
    v.object({
      aBool: v.optional(v.boolean()),
      aString: v.optional(v.string()),
      aNumber: v.optional(v.number()),
      aOptionalString: v.optional(v.string()),
      inner: v.optional(
        v.object({
          aBool: v.optional(v.boolean()),
          aString: v.optional(v.string()),
          aNumber: v.optional(v.number()),
          aOptionalString: v.optional(v.string()),
        }),
      ),
    }),
  ),
  peer: v.optional(relationLevel),
  stepParent: v.optional(relationLevel),
};

const adversarialDocumentValidator = v.object(adversarialDocument);

export type AdversarialDocument = Infer<typeof adversarialDocumentValidator>;

export default defineSchema({
  adversarial: defineTable(adversarialDocument),
});

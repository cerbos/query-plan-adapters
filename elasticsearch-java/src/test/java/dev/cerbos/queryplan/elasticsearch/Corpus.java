/*
 * Copyright 2021-2026 Zenauth Ltd.
 * SPDX-License-Identifier: Apache-2.0
 */

package dev.cerbos.queryplan.elasticsearch;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;

import dev.cerbos.api.v1.engine.Engine.PlanResourcesFilter;
import dev.cerbos.api.v1.response.Response.PlanResourcesResponse;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Stream;

/**
 * Reads the shared {@code ../conformance/} corpus: the recorded goldens, the PDP tags they were
 * recorded against, and this adapter's ledger. Also holds the one mapping every case translates
 * through. See conformance/README.md, "The harness contract".
 *
 * <p>Every adapter keeps its own copy of this loader; do not extract a shared one (ADR 0007).
 */
final class Corpus {

    private Corpus() {}

    private static final ObjectMapper JSON = new ObjectMapper();

    static Path conformanceDir() {
        return Path.of(System.getProperty("user.dir"), "..", "conformance").normalize();
    }

    /** A fuzz run recorded with generated rows carries its own dataset, which replaces the corpus's. */
    static Path datasetDir() {
        String fuzzDir = System.getenv().getOrDefault("QPA_FUZZ_DIR", "");
        if (!fuzzDir.isEmpty() && Files.exists(Path.of(fuzzDir, "seeds.json"))) {
            return Path.of(fuzzDir);
        }
        return conformanceDir();
    }

    private static JsonNode read(Path path) {
        try {
            return JSON.readTree(path.toFile());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // -- conformance/pdp-versions.json and conformance/golden/ ----------------------------------

    /** The PDP tags the goldens were recorded against: current first, then previous. */
    static final List<String> PDP_TAGS = Stream.of("current", "previous")
            .map(which -> read(conformanceDir().resolve("pdp-versions.json")).get(which).get("tag").asText())
            .toList();

    static final String CURRENT_TAG = PDP_TAGS.get(0);

    /**
     * The planner folds {@code now() - duration("24h")} into a literal, which the goldens record
     * as this placeholder.
     */
    static final String NOW_PLACEHOLDER = "__NOW_MINUS_24H__";

    /**
     * The real instant that goes back in, at the nanosecond precision the planner emits. The
     * fractional digits are fixed, so a run never lands on a whole millisecond by chance.
     */
    static final String NOW_MINUS_24H = Instant.now().minus(24, ChronoUnit.HOURS)
            .truncatedTo(ChronoUnit.SECONDS).plusNanos(123_456_789).toString();

    /** One golden file: a recorded plan and the seed ids {@code check()} allowed. */
    record Golden(String id, String pdp, String tier, PlanResourcesResponse plan, List<String> allowed,
                  JsonNode plannerDivergence) {

        /** A planner bug for this tag: the plan and {@code check()} disagree, so no adapter can pass. */
        boolean skipped(String tag) {
            return plannerDivergence != null && !plannerDivergence.isNull()
                    && (!plannerDivergence.has("pdp") || strings(plannerDivergence.get("pdp")).contains(tag));
        }
    }

    /** Every golden recorded against one PDP tag (in fuzz mode, the run's), sorted by case id. */
    static List<Golden> goldens(String tag) {
        Path directory = fuzzing() ? Path.of(FUZZ_DIR, tag) : conformanceDir().resolve("golden").resolve(tag);
        try (Stream<Path> files = Files.walk(directory)) {
            return files.filter(path -> path.toString().endsWith(".json")).sorted()
                    .map(path -> golden(path, NOW_MINUS_24H)).toList();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** The recorded plan for one case under the current PDP, with the placeholder filled. */
    static PlanResourcesResponse plan(String caseId) {
        return plan(caseId, NOW_MINUS_24H);
    }

    static PlanResourcesResponse plan(String caseId, String nowMinus24h) {
        return golden(conformanceDir().resolve("golden").resolve(CURRENT_TAG)
                .resolve(caseId + ".json"), nowMinus24h).plan();
    }

    private static Golden golden(Path path, String nowMinus24h) {
        JsonNode golden;
        try {
            golden = JSON.readTree(Files.readString(path).replace(NOW_PLACEHOLDER, nowMinus24h));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        // The plan is the PlanResources `filter`, in protobuf's JSON mapping.
        PlanResourcesFilter.Builder filter = PlanResourcesFilter.newBuilder();
        try {
            JsonFormat.parser().merge(golden.get("plan").toString(), filter);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException(path + " carries a plan protobuf cannot decode", e);
        }
        return new Golden(golden.get("id").asText(), golden.get("pdp").asText(), golden.get("tier").asText(),
                PlanResourcesResponse.newBuilder().setFilter(filter).build(),
                strings(golden.get("allowed")), golden.get("plannerDivergence"));
    }

    private static List<String> strings(JsonNode array) {
        return JSON.convertValue(array, new TypeReference<List<String>>() {});
    }

    // -- conformance-ledger.json ----------------------------------------------------------------

    /** One ledger entry: {@code unsupported} or {@code divergent}, optionally limited to some tags. */
    @JsonIgnoreProperties(ignoreUnknown = true)
    record LedgerEntry(String status, String reason, String issue, List<String> pdp) {}

    private static final JsonNode LEDGER_FILE =
            read(Path.of(System.getProperty("user.dir"), "conformance-ledger.json"));

    static final Map<String, LedgerEntry> LEDGER = JSON.convertValue(
            LEDGER_FILE.get("cases"), new TypeReference<LinkedHashMap<String, LedgerEntry>>() {});

    /** The store capabilities the ledger lacks; a seed requiring one is not indexed. */
    static final Set<String> LACKS = LEDGER_FILE.has("lacks")
            ? JSON.convertValue(LEDGER_FILE.get("lacks"), new TypeReference<Map<String, Object>>() {}).keySet()
            : Set.of();

    /** The ledger entry for a case under one PDP tag, or null. */
    static LedgerEntry ledgerEntry(String caseId, String tag) {
        LedgerEntry entry = LEDGER.get(caseId);
        return entry != null && (entry.pdp() == null || entry.pdp().contains(tag)) ? entry : null;
    }

    // -- the corpus mapped onto the index --------------------------------------------------------

    /**
     * The corpus field map. Every path is mapped, including ones only refused cases read, so an
     * unmapped field throws {@link UnmappedAttributeException} rather than passing for a refusal.
     */
    static final Map<String, String> FIELD_MAP = Map.ofEntries(
            // The primary key (`request.resource.id`), mapped to the indexed `id` keyword field
            // rather than Elasticsearch's `_id` metadata field.
            Map.entry("request.resource.id", "id"),
            Map.entry("request.resource.attr.aBool", "aBool"),
            Map.entry("request.resource.attr.aString", "aString"),
            Map.entry("request.resource.attr.aNumber", "aNumber"),
            Map.entry("request.resource.attr.aDouble", "aDouble"),
            Map.entry("request.resource.attr.aOptionalString", "aOptionalString"),
            Map.entry("request.resource.attr.aStatus", "aStatus"),
            Map.entry("request.resource.attr.aUuid", "aUuid"),
            Map.entry("request.resource.attr.anObjectId", "anObjectId"),
            Map.entry("request.resource.attr.aFloat", "aFloat"),
            Map.entry("request.resource.attr.aChar", "aChar"),
            Map.entry("request.resource.attr.aLetter", "aLetter"),
            Map.entry("request.resource.attr.aDate", "aDate"),
            Map.entry("request.resource.attr.aDecimal", "aDecimal"),
            Map.entry("request.resource.attr.createdBy", "createdBy"),
            Map.entry("request.resource.attr.createdAt", "createdAt"),
            Map.entry("request.resource.attr.updatedAt", "updatedAt"),
            Map.entry("request.resource.attr.owner", "owner"),
            // `coOwner` is the explicit-null alias of `scope`, which is omitted when NULL, so the
            // corpus carries the same field under both conventions.
            Map.entry("request.resource.attr.coOwner", "coOwner"),
            Map.entry("request.resource.attr.scope", "scope"),
            Map.entry("request.resource.attr.obj.inner", "obj.inner"),
            // No document carries it: the corpus reads it only as a key absent from the map.
            Map.entry("request.resource.attr.obj.aString", "obj.aString"),
            Map.entry("request.resource.attr.tags", "tags"),
            Map.entry("request.resource.attr.tagNames", "tagNames"),
            // Flat number and boolean arrays, like tagNames.
            Map.entry("request.resource.attr.aNumberList", "aNumberList"),
            Map.entry("request.resource.attr.aBoolList", "aBoolList"),
            Map.entry("request.resource.attr.categories", "categories"),
            Map.entry("request.resource.attr.mainCategory.subCategories", "mainCategory.subCategories"),
            Map.entry("request.resource.attr.mainCategory.subNames", "mainCategory.subNames"),
            Map.entry("request.resource.attr.mainCategory.name", "mainCategory.name"),
            Map.entry("request.resource.attr.categories.name", "categories.name"),
            // The corpus's to-one relation, indexed as plain objects because
            // Elasticsearch has no join.
            // The whole parent, an object in the index: only the `collection/exists/*map-keys`
            // cases read it, as a CEL map whose keys a macro ranges over.
            Map.entry("request.resource.attr.parent", "parent"),
            Map.entry("request.resource.attr.parent.aBool", "parent.aBool"),
            Map.entry("request.resource.attr.parent.aString", "parent.aString"),
            Map.entry("request.resource.attr.parent.aNumber", "parent.aNumber"),
            Map.entry("request.resource.attr.parent.aOptionalString", "parent.aOptionalString"),
            Map.entry("request.resource.attr.parent.inner", "parent.inner"),
            Map.entry("request.resource.attr.parent.inner.aBool", "parent.inner.aBool"),
            Map.entry("request.resource.attr.parent.inner.aString", "parent.inner.aString"),
            Map.entry("request.resource.attr.parent.inner.aNumber", "parent.inner.aNumber"),
            Map.entry("request.resource.attr.parent.inner.aOptionalString", "parent.inner.aOptionalString"),
            // The whole peer: `null/equals/to-one-relation-against-null` reads it as a value.
            Map.entry("request.resource.attr.peer", "peer"),
            Map.entry("request.resource.attr.peer.aBool", "peer.aBool"),
            Map.entry("request.resource.attr.peer.aString", "peer.aString"),
            Map.entry("request.resource.attr.peer.aNumber", "peer.aNumber"),
            Map.entry("request.resource.attr.peer.aOptionalString", "peer.aOptionalString"),
            Map.entry("request.resource.attr.stepParent", "stepParent"),
            Map.entry("request.resource.attr.stepParent.aBool", "stepParent.aBool"),
            Map.entry("request.resource.attr.stepParent.aString", "stepParent.aString"),
            Map.entry("request.resource.attr.stepParent.aNumber", "stepParent.aNumber"),
            Map.entry("request.resource.attr.stepParent.aOptionalString", "stepParent.aOptionalString"));

    /**
     * Attributes the corpus sends to {@code check()} as explicit nulls ({@code resources.json}
     * shows {@code "owner": null}). Every other attribute follows the omitted convention: a NULL
     * column is a missing attribute, which is this adapter's default. Elasticsearch does not index
     * a JSON null, so the declaration is what tells a null attribute from a missing one.
     */
    static final Set<String> EXPLICIT_NULL_ATTRIBUTES = Set.of(
            "request.resource.attr.owner", "request.resource.attr.coOwner");

    /**
     * The collections {@code resources.json} carries on every resource as a list, {@code []} when
     * it has no element. {@code aNumberList} is null on j4, {@code aBoolList} is a column that
     * could be, and {@code mainCategory} is absent where a seed has no subcategory, so its lists
     * are not declared.
     */
    static final Set<String> PRESENT_COLLECTIONS = Set.of(
            "tags", "tagNames", "categories", "categories.subCategories", "categories.subCategories.labels");

    /** The field paths the corpus index maps as Elasticsearch {@code nested} documents. */
    static final Set<String> NESTED_PATHS = Set.of(
            "tags", "mainCategory.subCategories",
            "categories", "categories.subCategories", "categories.subCategories.labels");

    /**
     * The field paths the corpus index maps as flat arrays of scalars. The adapter cannot tell
     * {@code size(aString)} from {@code size(tagNames)} by itself, so it refuses {@code size()} on
     * a field declared neither here nor in {@link #NESTED_PATHS}.
     */
    static final Set<String> COLLECTION_FIELDS = Set.of("tagNames", "aNumberList", "aBoolList", "mainCategory.subNames");

    /**
     * The CEL scalar type of every scalar field in the corpus index, keyed by Elasticsearch field
     * name. The adapter refuses a comparison against an undeclared field, because Elasticsearch
     * coerces a query term to the field's mapped type where CEL's cross-type equality is false.
     */
    static final Map<String, ElasticsearchQueryPlanAdapter.ScalarType> SCALAR_TYPES = scalarTypes();

    private static Map<String, ElasticsearchQueryPlanAdapter.ScalarType> scalarTypes() {
        ElasticsearchQueryPlanAdapter.ScalarType string = ElasticsearchQueryPlanAdapter.ScalarType.STRING;
        ElasticsearchQueryPlanAdapter.ScalarType number = ElasticsearchQueryPlanAdapter.ScalarType.NUMBER;
        ElasticsearchQueryPlanAdapter.ScalarType integer = ElasticsearchQueryPlanAdapter.ScalarType.INTEGER;
        ElasticsearchQueryPlanAdapter.ScalarType bool = ElasticsearchQueryPlanAdapter.ScalarType.BOOLEAN;
        ElasticsearchQueryPlanAdapter.ScalarType timestamp = ElasticsearchQueryPlanAdapter.ScalarType.TIMESTAMP;
        Map<String, ElasticsearchQueryPlanAdapter.ScalarType> types = new LinkedHashMap<>();
        types.put("id", string);
        types.put("aString", string);
        types.put("aOptionalString", string);
        types.put("aNumber", integer);
        types.put("aDouble", number);
        types.put("aBool", bool);
        types.put("createdAt", timestamp);
        types.put("updatedAt", timestamp);
        types.put("createdBy", timestamp);
        types.put("scope", string);
        for (String typed : List.of("aStatus", "aUuid", "anObjectId", "aChar", "aLetter")) types.put(typed, string);
        types.put("aFloat", ElasticsearchQueryPlanAdapter.ScalarType.FLOAT);
        types.put("aDecimal", number);
        types.put("aDate", timestamp);
        types.put("owner", string);
        types.put("coOwner", string);
        types.put("obj.inner", string);
        types.put("obj.aString", string);
        types.put("mainCategory.name", string);
        types.put("tagNames", string);
        types.put("aNumberList", number);
        types.put("aBoolList", bool);
        types.put("mainCategory.subNames", string);
        types.put("mainCategory.subCategories.name", string);
        types.put("tags.id", string);
        types.put("tags.name", string);
        types.put("categories.name", string);
        types.put("categories.subCategories.name", string);
        types.put("categories.subCategories.labels.name", string);
        for (String level : List.of("parent.", "parent.inner.", "peer.", "stepParent.")) {
            types.put(level + "aBool", bool);
            types.put(level + "aString", string);
            types.put(level + "aNumber", integer);
            types.put(level + "aOptionalString", string);
        }
        return Map.copyOf(types);
    }

    /** The one mapping every case translates through. */
    static final ElasticsearchQueryPlanAdapter.Options OPTIONS =
            ElasticsearchQueryPlanAdapter.Options.of(FIELD_MAP)
                    .withNestedPaths(NESTED_PATHS)
                    .withScalarTypes(SCALAR_TYPES)
                    .withCollectionFields(COLLECTION_FIELDS)
                    .withExplicitNullAttributes(EXPLICIT_NULL_ATTRIBUTES)
                    .withPresentCollections(PRESENT_COLLECTIONS);

    /** Translates one case's current-PDP plan through {@link #OPTIONS}. */
    static ElasticsearchQueryPlanAdapter.Result translate(String caseId) {
        return ElasticsearchQueryPlanAdapter.toElasticsearchQuery(plan(caseId), OPTIONS);
    }

    // -- fuzz mode --------------------------------------------------------------------------------

    /**
     * The directory a fuzz run was recorded into (conformance/README.md, "Fuzzing"), or empty.
     * When it is set, {@code goldens} reads the generated cases from it instead of the corpus, and
     * the harness judges each case with {@link #fuzzVerdict} instead of the ledger: a refusal is
     * always acceptable, since the ledger has no entry for a shape nobody has written down yet.
     */
    static final String FUZZ_DIR = System.getenv().getOrDefault("QPA_FUZZ_DIR", "");

    static boolean fuzzing() {
        return !FUZZ_DIR.isEmpty();
    }

    /** One case's line in {@code <FUZZ_DIR>/results/<adapter>-<store>.json}, for fuzz-report. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    record FuzzVerdict(String pdp, String id, String verdict, List<String> expected, List<String> returned,
                       String detail) {

        /** A match or a refusal, the two answers the invariant allows. */
        boolean ok() {
            return verdict.equals("match") || verdict.equals("refused");
        }
    }

    /** Translates and runs one case, returning the selected ids sorted. */
    @FunctionalInterface
    interface Selection {
        List<String> ids() throws Exception;
    }

    /** Judges one fuzz case: {@code refusal} says which throws are the adapter refusing. */
    static FuzzVerdict fuzzVerdict(String pdp, String id, List<String> expected, Selection selection,
                                   Predicate<Exception> refusal) {
        List<String> returned;
        try {
            returned = selection.ids();
        } catch (Exception e) {
            return refusal.test(e)
                    ? new FuzzVerdict(pdp, id, "refused", null, null, null)
                    : new FuzzVerdict(pdp, id, "error", null, null, e.getClass().getSimpleName() + ": " + e.getMessage());
        }
        if (returned.equals(expected)) return new FuzzVerdict(pdp, id, "match", null, null, null);
        String verdict = !expected.containsAll(returned) ? "over-grant"
                : !returned.containsAll(expected) ? "under-grant" : "error";
        return new FuzzVerdict(pdp, id, verdict, expected, returned,
                verdict.equals("error") ? "the right rows, but some of them repeated" : null);
    }

    /** Writes one store's verdicts; outside fuzz mode it does nothing. */
    static void writeFuzzResults(String adapter, String store, List<FuzzVerdict> results) {
        if (!fuzzing()) return;
        List<FuzzVerdict> sorted = results.stream()
                .sorted(Comparator.comparing(FuzzVerdict::id).thenComparing(FuzzVerdict::pdp)).toList();
        Path dir = Path.of(FUZZ_DIR, "results");
        try {
            Files.createDirectories(dir);
            Files.writeString(dir.resolve(adapter + "-" + store + ".json"), new ObjectMapper()
                    .writerWithDefaultPrettyPrinter()
                    .writeValueAsString(Map.of("adapter", adapter, "store", store, "results", sorted)) + "\n");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // -- fitness functions for "refuse, never best-effort" ---------------------------------------

    /** An operator name no PDP emits. */
    static final String UNKNOWN_OPERATOR = "qpa-unknown-operator";

    /**
     * One copy of the plan per operator node, each with that node's operator renamed to
     * {@link #UNKNOWN_OPERATOR}. A translator that refuses every one of them has no dispatch that
     * falls through to a filter for an operator it does not know.
     */
    static List<PlanResourcesResponse> operatorMutants(PlanResourcesResponse plan) {
        PlanResourcesFilter.Expression.Operand condition = plan.getFilter().getCondition();
        List<PlanResourcesResponse> mutants = new ArrayList<>();
        for (int target = 0; target < expressionCount(condition); target++) {
            PlanResourcesFilter.Expression.Operand renamed = rename(condition, target, new int[1]);
            mutants.add(plan.toBuilder()
                    .setFilter(plan.getFilter().toBuilder().setCondition(renamed)).build());
        }
        return mutants;
    }

    /** Whether the plan holds timeSince, which a translator resolves against the clock. */
    static boolean readsClock(PlanResourcesResponse plan) {
        return readsClock(plan.getFilter().getCondition());
    }

    private static boolean readsClock(PlanResourcesFilter.Expression.Operand operand) {
        return operand.hasExpression() && ("timeSince".equals(operand.getExpression().getOperator())
                || operand.getExpression().getOperandsList().stream().anyMatch(Corpus::readsClock));
    }

    private static int expressionCount(PlanResourcesFilter.Expression.Operand operand) {
        if (!operand.hasExpression()) return 0;
        return 1 + operand.getExpression().getOperandsList().stream()
                .mapToInt(Corpus::expressionCount).sum();
    }

    private static PlanResourcesFilter.Expression.Operand rename(
            PlanResourcesFilter.Expression.Operand operand, int target, int[] seen) {
        if (!operand.hasExpression()) return operand;
        PlanResourcesFilter.Expression expression = operand.getExpression();
        PlanResourcesFilter.Expression.Builder renamed = expression.toBuilder().clearOperands();
        if (seen[0]++ == target) renamed.setOperator(UNKNOWN_OPERATOR);
        expression.getOperandsList().forEach(child -> renamed.addOperands(rename(child, target, seen)));
        return operand.toBuilder().setExpression(renamed).build();
    }
}

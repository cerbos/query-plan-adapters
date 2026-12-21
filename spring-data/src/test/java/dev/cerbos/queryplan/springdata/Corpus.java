/*
 * Copyright 2021-2026 Zenauth Ltd.
 * SPDX-License-Identifier: Apache-2.0
 */

package dev.cerbos.queryplan.springdata;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import com.google.protobuf.util.JsonFormat;

import dev.cerbos.api.v1.engine.Engine.PlanResourcesFilter;
import dev.cerbos.api.v1.response.Response.PlanResourcesResponse;
import dev.cerbos.queryplan.jpa.AttributeMapping;
import dev.cerbos.queryplan.jpa.NullAttributeRepresentation;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Comparator;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Reads the shared {@code conformance/} corpus (the recorded goldens, the dataset and the PDP
 * tags) and this adapter's {@code conformance-ledger.json}, and holds the one
 * {@link AttributeMapping} every conformance case is translated with.
 *
 * <p>Every adapter has its own copy of this loader on purpose; do not extract a shared one. See
 * {@code docs/adr/0007-adapters-share-data-not-code.md}.
 */
final class Corpus {

    private Corpus() {}

    /**
     * Reads floats as doubles, never as {@code BigDecimal}, so a recorded {@code -0.0} keeps its
     * sign on the way to protobuf.
     */
    private static final ObjectMapper JSON = new ObjectMapper()
            // A duplicated ledger key would otherwise keep only its last entry.
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);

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

    static JsonNode readJson(Path file) {
        try {
            return JSON.readTree(file.toFile());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static <T> T readJson(Path file, Class<T> type) {
        try {
            return JSON.readValue(file.toFile(), type);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // -- the PDPs and their goldens ---------------------------------------------------------------

    /** The tags of {@code pdp-versions.json}, current first. */
    static List<String> pdpTags() {
        JsonNode versions = readJson(conformanceDir().resolve("pdp-versions.json"));
        return List.of(versions.get("current").get("tag").asText(),
                versions.get("previous").get("tag").asText());
    }

    /** The current PDP's tag. */
    static String currentTag() {
        return pdpTags().get(0);
    }

    /** Every golden file recorded for {@code tag} (in fuzz mode, the run's), sorted by case id. */
    static List<JsonNode> goldens(String tag) {
        Path dir = fuzzing() ? Path.of(FUZZ_DIR, tag) : conformanceDir().resolve("golden").resolve(tag);
        try (Stream<Path> files = Files.walk(dir)) {
            return files.filter(p -> p.toString().endsWith(".json"))
                    .sorted()
                    .map(Corpus::readJson)
                    .toList();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** One golden file by case id, for example {@code string/equals/case-sensitive}. */
    static JsonNode golden(String tag, String caseId) {
        return readJson(conformanceDir().resolve("golden").resolve(tag).resolve(caseId + ".json"));
    }

    /** The recorded plan of {@code caseId} under the current PDP. */
    static PlanResourcesResponse plan(String caseId) {
        return plan(golden(currentTag(), caseId));
    }

    private static final String NOW_MINUS_24H = "__NOW_MINUS_24H__";

    /** Nanosecond precision, as the PDP writes the literal it folds {@code now()} into. */
    private static final DateTimeFormatter RFC3339_NANOS =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.nnnnnnnnn'Z'")
                    .withZone(ZoneOffset.UTC);

    /**
     * A golden's {@code plan} (the {@code PlanResources} filter, decoded with protobuf's JSON
     * mapping), with {@code __NOW_MINUS_24H__} filled in.
     */
    static PlanResourcesResponse plan(JsonNode golden) {
        JsonNode plan = golden.get("plan");
        if (plan == null || plan.isNull()) {
            throw new IllegalStateException(golden.get("id") + " records no plan");
        }
        String nowMinus24h = RFC3339_NANOS.format(Instant.now().minus(Duration.ofHours(24)));
        PlanResourcesFilter.Builder filter = PlanResourcesFilter.newBuilder();
        try {
            JsonFormat.parser().merge(plan.toString().replace(NOW_MINUS_24H, nowMinus24h), filter);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return PlanResourcesResponse.newBuilder().setFilter(filter).build();
    }

    // -- spring-data/conformance-ledger.json ------------------------------------------------------

    /**
     * One ledger entry. {@code pdp}, when present, limits it to those PDP tags. Unknown keys fail
     * the read, so a misspelt {@code pdp} cannot widen an entry to every tag.
     */
    record LedgerEntry(String status, String reason, String issue, List<String> pdp) {
        boolean appliesTo(String tag) {
            return pdp == null || pdp.contains(tag);
        }
    }

    /** A store capability the ledger lacks: on every store, or on {@code stores} alone. */
    private record Lack(String reason, List<String> stores) {}

    /** {@code lacks} maps each store capability some store lacks to the reason. */
    private record Ledger(String adapter, Map<String, Lack> lacks, Map<String, LedgerEntry> cases) {}

    private static Ledger readLedger() {
        Path file = Path.of(System.getProperty("user.dir"), "conformance-ledger.json");
        Ledger ledger = readJson(file, Ledger.class);
        if (!"spring-data".equals(ledger.adapter()) || ledger.cases() == null) {
            throw new IllegalStateException(file + " is not the spring-data ledger");
        }
        return ledger;
    }

    static Map<String, LedgerEntry> ledger() {
        return readLedger().cases();
    }

    /**
     * The store capabilities {@code store} lacks. A seed requiring one is a resource the store
     * cannot hold: it is not loaded, and its id is struck from every allowed set.
     */
    static Set<String> lacks(String store) {
        Map<String, Lack> lacks = readLedger().lacks();
        if (lacks == null) {
            return Set.of();
        }
        return lacks.entrySet().stream()
                .filter(e -> e.getValue().stores() == null || e.getValue().stores().contains(store))
                .map(Map.Entry::getKey)
                .collect(Collectors.toUnmodifiableSet());
    }

    // -- the corpus mapped onto the JPA model ---------------------------------------------------

    /**
     * The one mapping every case is translated with. Each scalar {@code resources.json} omits when
     * its column is NULL declares {@link NullAttributeRepresentation#OMITTED}; {@code owner} and
     * {@code coOwner}, which send an explicit null, declare {@link NullAttributeRepresentation#EXPLICIT}.
     */
    static final Map<String, AttributeMapping> MAPPING = Map.ofEntries(
            Map.entry("request.resource.id", AttributeMapping.field("id")),
            Map.entry("request.resource.attr.aBool", omitted("aBool")),
            Map.entry("request.resource.attr.aString", omitted("aString")),
            Map.entry("request.resource.attr.aNumber", omitted("aNumber")),
            Map.entry("request.resource.attr.aDouble", omitted("aDouble")),
            Map.entry("request.resource.attr.aOptionalString", omitted("aOptionalString")),
            Map.entry("request.resource.attr.aStatus", omitted("aStatus")),
            Map.entry("request.resource.attr.aUuid", omitted("aUuid")),
            Map.entry("request.resource.attr.anObjectId", omitted("anObjectId")),
            Map.entry("request.resource.attr.aFloat", omitted("aFloat")),
            Map.entry("request.resource.attr.aChar", omitted("aChar")),
            Map.entry("request.resource.attr.aLetter", omitted("aLetter")),
            Map.entry("request.resource.attr.aDate", omitted("aDate")),
            Map.entry("request.resource.attr.aDecimal", omitted("aDecimal")),
            // An ISO-date string column.
            Map.entry("request.resource.attr.createdBy", AttributeMapping.field("createdBy")),
            // A delimited hierarchy path.
            Map.entry("request.resource.attr.scope", omitted("scope")),
            Map.entry("request.resource.attr.createdAt", omitted("createdAt")),
            Map.entry("request.resource.attr.updatedAt", omitted("updatedAt")),
            Map.entry("request.resource.attr.obj.inner", omitted("aString")),
            // The to-one chain. Associations are LEFT-joined, so an absent parent leaves only its
            // own comparison UNKNOWN.
            Map.entry("request.resource.attr.parent.aBool", omitted("parent.aBool")),
            Map.entry("request.resource.attr.parent.aString", omitted("parent.aString")),
            Map.entry("request.resource.attr.parent.aNumber", omitted("parent.aNumber")),
            Map.entry("request.resource.attr.parent.aOptionalString",
                    omitted("parent.aOptionalString")),
            Map.entry("request.resource.attr.parent.inner.aBool",
                    omitted("parent.inner.aBool")),
            Map.entry("request.resource.attr.parent.inner.aString",
                    omitted("parent.inner.aString")),
            Map.entry("request.resource.attr.parent.inner.aNumber",
                    omitted("parent.inner.aNumber")),
            Map.entry("request.resource.attr.parent.inner.aOptionalString",
                    omitted("parent.inner.aOptionalString")),
            // Two more to-one relations: `peer` from the resource table to itself, and `stepParent`
            // into the parent table beside `parent`.
            Map.entry("request.resource.attr.peer.aBool", omitted("peer.aBool")),
            Map.entry("request.resource.attr.peer.aString", omitted("peer.aString")),
            Map.entry("request.resource.attr.peer.aNumber", omitted("peer.aNumber")),
            Map.entry("request.resource.attr.peer.aOptionalString", omitted("peer.aOptionalString")),
            Map.entry("request.resource.attr.stepParent.aBool", omitted("stepParent.aBool")),
            Map.entry("request.resource.attr.stepParent.aString", omitted("stepParent.aString")),
            Map.entry("request.resource.attr.stepParent.aNumber", omitted("stepParent.aNumber")),
            Map.entry("request.resource.attr.stepParent.aOptionalString",
                    omitted("stepParent.aOptionalString")),
            // `owner` and `coOwner` reuse the aOptionalString and scope columns, but send a NULL
            // column as an explicit null instead of omitting the attribute.
            Map.entry("request.resource.attr.owner",
                    AttributeMapping.field("aOptionalString", NullAttributeRepresentation.EXPLICIT)),
            Map.entry("request.resource.attr.coOwner",
                    AttributeMapping.field("scope", NullAttributeRepresentation.EXPLICIT)),
            // Tag names as a scalar list. A NULL name is a null list element. Each list declares
            // the member field holding the element's index, so positional reads translate.
            Map.entry("request.resource.attr.tagNames",
                    AttributeMapping.relation("tags", "name").withPositionField("position")),
            // Scalar lists, one related row per element; a NULL element column is a null element.
            Map.entry("request.resource.attr.aNumberList",
                    AttributeMapping.relation("aNumberList", "element")
                            .withPositionField("position")),
            Map.entry("request.resource.attr.aBoolList",
                    AttributeMapping.relation("aBoolList", "element")
                            .withPositionField("position")),
            Map.entry("request.resource.attr.tags", AttributeMapping.relation("tags", Map.of(
                    "id", AttributeMapping.field("id"),
                    "name", AttributeMapping.field("name")
            )).withPositionField("position")),
            Map.entry("request.resource.attr.categories", AttributeMapping.relation("categories", Map.of(
                    "name", AttributeMapping.field("name"),
                    "subCategories", AttributeMapping.relation("subCategories", Map.of(
                            "name", AttributeMapping.field("name"),
                            "labels", AttributeMapping.relation("labels", Map.of(
                                    "name", AttributeMapping.field("name")
                            ))
                    ))
            ))),
            // A single object on the check side, but two collection hops here (categories, then
            // subCategories), so a chained path joins through every hop.
            Map.entry("request.resource.attr.mainCategory", AttributeMapping.relation("categories", Map.of(
                    "name", AttributeMapping.field("name"),
                    "subCategories", AttributeMapping.relation("subCategories", Map.of(
                            "name", AttributeMapping.field("name")
                    )),
                    // The same chain as a scalar list of names.
                    "subNames", AttributeMapping.relation("subCategories", "name")
            )))
    );

    private static AttributeMapping omitted(String jpaPath) {
        return AttributeMapping.field(jpaPath, NullAttributeRepresentation.OMITTED);
    }

    /** {@link #MAPPING} without per-attribute null conventions, so only the call-level option applies. */
    static final Map<String, AttributeMapping> MAPPING_WITHOUT_NULL_CONVENTIONS =
            MAPPING.entrySet().stream().collect(Collectors.toUnmodifiableMap(
                    Map.Entry::getKey,
                    e -> e.getValue() instanceof AttributeMapping.Field f
                            ? AttributeMapping.field(f.jpaPath())
                            : e.getValue()));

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

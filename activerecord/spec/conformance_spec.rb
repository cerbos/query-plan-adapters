# frozen_string_literal: true

# The conformance harness. It implements conformance/README.md, "The harness contract":
#
# 1. Store the dataset (spec/support/conformance_store.rb) and map it (corpus_attributes.rb).
# 2. For each PDP and each recorded golden file, fetch the plan through the Cerbos Ruby SDK
#    from a stub PDP that answers with the recorded plan (spec/support/stub_pdp.rb), so the
#    adapter gets the SDK's output types. Translate it, run the query, and compare the ids
#    with the ones check() allowed. conformance-ledger.json lists the exceptions: `unsupported`
#    must raise the adapter's refusal error, and `divergent` must still give a wrong answer.
# 3. Fail if the ledger names a case that has no golden file.
#
# Needs no PDP: the plans and decisions are recorded, and the stub only replays them. The store
# is SQLite in memory, or PostgreSQL or MySQL (ADAPTER_TEST_DB, spec/support/database.rb).

RSpec.describe "conformance" do
  before { ConformanceStore.establish! }

  # Every column the dataset omits when NULL declares `null_representation: :omitted` in the
  # mapping. The call-level value covers what is left, list elements and principal-side literals,
  # which the dataset sends as values; the adapter's own default is pinned in
  # adapter_contract_spec.rb.
  def relation(plan)
    Cerbos::ActiveRecord.query_plan_to_relation(
      plan: plan, model: AdvResource, attributes: CorpusAttributes::ATTRIBUTES,
      null_attribute_representation: :explicit
    )
  end

  PLAIN_MACRO_CASE = "collection/exists/object-field-in-literal-list"

  def ids(plan) = relation(plan).pluck(:id).sort

  # Two properties "refuse, never best-effort" rests on, checked without running a query
  # (conformance/README.md, "The harness contract").
  def expect_fitness(plan)
    unless ConformanceCorpus.reads_clock?(plan)
      first = ConformanceCorpus.rendered { relation(plan).to_sql }
      expect(ConformanceCorpus.rendered { relation(plan).to_sql }).to eq(first)
    end

    unrefused = ConformanceCorpus.operator_mutants(plan).filter_map do |mutant|
      "#{mutant.condition.inspect}\ntranslated to #{relation(mutant).to_sql}"
    rescue Cerbos::ActiveRecord::Error
      nil
    rescue => e
      "#{mutant.condition.inspect}\nraised #{e.inspect}"
    end
    expect(unrefused).to be_empty
  end

  # An `unsupported` entry passes on any Cerbos::ActiveRecord::Error, and an attribute the map
  # forgot raises one too. So every attribute check() saw must reach a mapping, exactly or
  # through a mapped ancestor (a relation such as `mainCategory`), or a forgotten mapping would
  # pass as a refusal.
  it "maps every attribute of every resource" do
    mapped = CorpusAttributes::ATTRIBUTES.keys
    unmapped = ConformanceCorpus.resource_attribute_paths.reject { |path|
      mapped.any? { |key| path == key || path.start_with?("#{key}.") }
    }
    expect(unmapped).to be_empty
  end

  ConformanceCorpus::PDP_TAGS.each do |tag|
    describe "PDP #{tag}" do
      it "has a golden file for every case in the ledger" do
        skip "a fuzz run is judged without the ledger" if ConformanceCorpus::FUZZ_DIR
        recorded = ConformanceCorpus.goldens(tag).map { |golden| golden.fetch("id") }
        scoped = ConformanceCorpus::LEDGER.keys.select { |id| ConformanceCorpus.ledger_entry(id, tag) }
        expect(scoped - recorded).to be_empty
      end

      ConformanceCorpus.goldens(tag).each do |golden|
        it "#{golden.fetch("tier")}: #{golden.fetch("id")}" do
          skip "planner divergence" if ConformanceCorpus.skipped?(golden, tag)

          plan = ConformanceCorpus.sdk_plan(golden)
          allowed = golden.fetch("allowed").sort

          if ConformanceCorpus::FUZZ_DIR
            verdict = ConformanceCorpus.fuzz_verdict(golden, allowed) { ids(plan) }
            ConformanceCorpus.fuzz_results << verdict
            expect(%w[match refused]).to include(verdict.fetch("verdict")), verdict.to_s
            next
          end

          expect_fitness(plan)

          if golden.fetch("id") == PLAIN_MACRO_CASE
            # The outer query and the macro's one subquery.
            expect(relation(plan).to_sql.scan(/\bselect\b/i).size).to eq(2)
          end

          case ConformanceCorpus.ledger_entry(golden.fetch("id"), tag)&.fetch("status")
          when nil then expect(ids(plan)).to eq(allowed)
          when "unsupported" then expect { ids(plan) }.to raise_error(Cerbos::ActiveRecord::Error)
          when "divergent" then expect(ids(plan)).not_to eq(allowed)
          else raise "#{golden.fetch("id")}: unknown ledger status"
          end
        end
      end
    end
  end
end

# frozen_string_literal: true

module Cerbos
  module Sequel
    class Translator
      # What a three-valued condition is, as conditions an enclosing macro can read one at a time.
      #
      # A quantifier over a body that can be UNKNOWN asks two questions of each element, such as
      # "is it TRUE" and "is it UNKNOWN". Asked of the body's own SQL, each question embeds the
      # whole body, so a macro nested in a macro doubled its SQL at every level. A condition
      # built here carries four facets instead. A quantifier, a negation, a conjunction and a
      # disjunction each build one facet of their result from one facet of each operand, so the
      # SQL grows linearly with the nesting.
      module Truth
        # Each member holds exactly on the rows where the condition is TRUE, is FALSE, is not
        # TRUE, or is not FALSE. Elsewhere it is FALSE or NULL, so it belongs only in a WHERE or
        # a WHEN, under AND and OR. It is never negated: the complement is another member.
        Facets = Struct.new(:is_true, :is_false, :not_true, :not_false) do
          def negated
            Facets.new(is_false, is_true, not_false, not_true)
          end
        end

        private

        # The facets a condition was built with, else the ones its own SQL spells.
        def facets_of(condition)
          @facets[condition] || plain_facets(condition)
        end

        def facets?(condition)
          @facets.key?(condition)
        end

        def with_facets(condition, facets)
          @facets[condition] = facets if SqlSupport.sql_node?(condition)
          condition
        end

        def plain_facets(condition)
          negation = SqlSupport.not_node(condition)
          return Facets.new(condition, negation, negation, condition) if never_null?(condition)

          Facets.new(
            condition,
            negation,
            SqlSupport.not_node(SqlSupport.function(:COALESCE, [condition, false])),
            SqlSupport.function(:COALESCE, [condition, true])
          )
        end

        # Records that the plan a condition came from holds a macro over a relation, so its SQL
        # holds a subquery for each one. See {Collections#quantifier}.
        def note_macros(plan_node, condition)
          @holds_macro[condition] = true if SqlSupport.sql_node?(condition) && relation_macro_within?(plan_node)
          condition
        end

        def holds_macro?(condition)
          @holds_macro.key?(condition)
        end

        # True when a condition can be read facet by facet: it was built with facets, or it is
        # small, holding no macro that a facet would embed again.
        def readable?(condition)
          facets?(condition) || !holds_macro?(condition)
        end

        RELATION_MACROS = %w[exists all exists_one filter map].freeze

        def relation_macro_within?(plan_node)
          return false unless plan_node.is_a?(Plan::Expression)

          @macro_within.fetch(plan_node) do
            @macro_within[plan_node] =
              (RELATION_MACROS.include?(plan_node.operator) && !plan_node.operands.first.is_a?(Plan::Value)) ||
              plan_node.operands.any? { |operand| relation_macro_within?(operand) }
          end
        end

        def combinable?(conditions)
          conditions.any? { |condition| facets?(condition) } && conditions.all? { |condition| readable?(condition) }
        end

        def conjunction(conditions)
          combined = SqlSupport.and_node(conditions)
          return combined unless combinable?(conditions)

          of = conditions.map { |condition| facets_of(condition) }
          with_facets(combined, Facets.new(
            SqlSupport.and_node(of.map(&:is_true)), SqlSupport.or_node(of.map(&:is_false)),
            SqlSupport.or_node(of.map(&:not_true)), SqlSupport.and_node(of.map(&:not_false))
          ))
        end

        def disjunction(conditions)
          combined = SqlSupport.or_node(conditions)
          return combined unless combinable?(conditions)

          of = conditions.map { |condition| facets_of(condition) }
          with_facets(combined, Facets.new(
            SqlSupport.or_node(of.map(&:is_true)), SqlSupport.and_node(of.map(&:is_false)),
            SqlSupport.and_node(of.map(&:not_true)), SqlSupport.or_node(of.map(&:not_false))
          ))
        end

        def negation(condition)
          negated = SqlSupport.not_node(condition)
          facets?(condition) ? with_facets(negated, facets_of(condition).negated) : negated
        end

        # +CASE WHEN present THEN condition END+, for a +present+ that is never NULL: UNKNOWN
        # where it does not hold.
        def only_where(present, condition)
          guarded = SqlSupport.case_node([[present, condition]])
          return guarded unless facets?(condition) || never_null?(condition)

          absent = SqlSupport.not_node(present)
          of = facets_of(condition)
          with_facets(guarded, Facets.new(
            SqlSupport.and_node([present, of.is_true]), SqlSupport.and_node([present, of.is_false]),
            SqlSupport.or_node([absent, of.not_true]), SqlSupport.or_node([absent, of.not_false])
          ))
        end

        # A condition the translator built to be TRUE or FALSE on every row, which
        # {Collections#never_null?} cannot read from its SQL.
        def two_valued(condition)
          @two_valued[condition] = true if SqlSupport.sql_node?(condition)
          condition
        end
      end
    end
  end
end

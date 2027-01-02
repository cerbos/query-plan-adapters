# frozen_string_literal: true

require "arel"

module Cerbos
  module ActiveRecord
    # Where a three-valued predicate is TRUE and where it is FALSE, read off its tree.
    #
    # An `exists` or `all` is a CASE over two subqueries, each holding the macro's body. A macro
    # around it asks two questions of it in turn, and embedding the whole CASE to answer each
    # doubled the SQL at every level of nesting. A {Witnessed} node instead carries the condition
    # under which it is TRUE and the one under which it is FALSE, each holding the body once. A
    # position that reads NULL as FALSE (a `WHERE`, a `WHEN`) takes the first; AND, OR and NOT
    # pass both through. The SQL then grows linearly with the nesting of `exists` and `all`.
    #
    # Loaded by {ArelSupport}, whose builders it calls.
    #
    # @private
    module Truth
      # A predicate that may be UNKNOWN, with a condition that is TRUE exactly where it is TRUE and
      # one that is TRUE exactly where it is FALSE. Neither condition is ever NULL. They are built
      # on first use: most predicates are only rendered.
      #
      # @private
      class Witnessed < Arel::Nodes::Grouping
        # @param expr [Arel::Nodes::Node] the predicate itself, rendered in parentheses.
        # @param when_true [#call] builds the condition for TRUE.
        # @param when_false [#call] builds the condition for FALSE.
        def initialize(expr, when_true:, when_false:)
          super(expr)
          @builders = {true => when_true, false => when_false}
          @conditions = {}
        end

        # On MySQL and MariaDB each condition is held in a CASE of its own, as the predicate it
        # stands for is. Bare, an EXISTS nested in the WHERE of another is flattened into a
        # semi-join there: MySQL 8.4 then plans five levels for a second where the CASE takes
        # 3 ms, and MariaDB 11.8 drops a row from three levels over one table when it turns the
        # EXISTS into an IN and caches it. PostgreSQL wants it bare: it hashes the semi-join,
        # where it would cost the CASE as a subplan per row and JIT compile the query.
        #
        # @param outcome [Boolean]
        # @return [Arel::Nodes::Node] the never-NULL condition for the predicate being `outcome`.
        def when(outcome)
          @conditions[outcome] ||= begin
            condition = @builders.fetch(outcome).call
            flattened = ArelSupport.current_dialect&.mysql?
            flattened ? ArelSupport.case_node([[condition, true]], else_value: false) : condition
          end
        end
      end

      module_function

      # `CASE WHEN guard THEN predicate END`: UNKNOWN wherever the guard fails. The guard is never
      # NULL.
      def defined_where(guard, predicate)
        Witnessed.new(
          ArelSupport.case_node([[guard, predicate]]).expr,
          when_true: -> { ArelSupport.and_node([guard, settled(predicate, true)]) },
          when_false: -> { ArelSupport.and_node([guard, settled(predicate, false)]) }
        )
      end

      # A condition TRUE exactly where the predicate is, for a position that reads NULL as FALSE.
      # The predicate itself unless it holds a {Witnessed} node.
      def true_where(predicate)
        structural(predicate, true, false) || predicate
      end

      # A never-NULL condition, TRUE exactly where the predicate is anything but `outcome`.
      def unsettled(predicate, outcome)
        invert(settled(predicate, outcome))
      end

      # A never-NULL condition, TRUE exactly where the predicate is `outcome`. Never NULL, so that
      # a NOT over it is TRUE wherever the predicate is anything else, UNKNOWN included.
      def settled(predicate, outcome)
        structural(predicate, outcome, true) || leaf(predicate, outcome, true)
      end

      # The condition for `outcome` read through connectives, or nil if the predicate holds no
      # {Witnessed} node. `strict` asks for a condition that is never NULL; otherwise it may be
      # NULL where the predicate is not `outcome`.
      def structural(predicate, outcome, strict)
        case predicate
        when Witnessed then predicate.when(outcome)
        when Arel::Nodes::Grouping then structural(predicate.expr, outcome, strict)
        when Arel::Nodes::Not then structural(predicate.expr, !outcome, strict)
        when Arel::Nodes::And, Arel::Nodes::Or
          operands = operands_of(predicate)
          return unless operands.any? { |operand| witnessed?(operand) }

          parts = operands.map { |operand| structural(operand, outcome, strict) || leaf(operand, outcome, strict) }
          # De Morgan: an AND is TRUE where all are, and FALSE where any is.
          (predicate.is_a?(Arel::Nodes::And) == outcome) ? ArelSupport.and_node(parts) : ArelSupport.or_node(parts)
        end
      end

      # The condition for a predicate holding no {Witnessed} node: itself or its negation, pinned
      # to FALSE where it would be NULL if `strict`.
      def leaf(predicate, outcome, strict)
        condition = outcome ? predicate : ArelSupport.not_node(predicate)
        return condition unless strict && !ArelSupport.never_null?(predicate)

        ArelSupport.case_node([[condition, true]], else_value: false)
      end

      def witnessed?(predicate)
        case predicate
        when Witnessed then true
        when Arel::Nodes::Grouping, Arel::Nodes::Not then witnessed?(predicate.expr)
        when Arel::Nodes::And, Arel::Nodes::Or then operands_of(predicate).any? { |operand| witnessed?(operand) }
        else false
        end
      end

      # Rails 7.1 holds an OR as two sides, later ones as a list.
      def operands_of(connective)
        connective.respond_to?(:children) ? connective.children : [connective.left, connective.right]
      end

      # `NOT (condition)`, or the condition inside an existing NOT.
      def invert(condition)
        condition.is_a?(Arel::Nodes::Not) ? condition.expr : ArelSupport.not_node(condition)
      end
    end
  end
end

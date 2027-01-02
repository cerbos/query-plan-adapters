# frozen_string_literal: true

require "sequel"

require_relative "errors"
require_relative "timestamps"

module Cerbos
  module Sequel
    # Helper functions that make Sequel expression objects.
    #
    # They are together in one module so every node the translator builds goes through one
    # place, and so the rules that decide the meaning of a filter — where a NULL goes, which
    # CASE has no ELSE arm, how a NOT wraps its operand — are written down once.
    #
    # The translator builds each node with its constructor and never with the operator methods
    # of Sequel (+~+, +&+, +|+). Those methods simplify: +~(a = b)+ becomes +a != b+ and
    # +~(a & b)+ is pushed through De Morgan. Each rewrite is sound under three-valued logic, but
    # an explicit +NOT+ keeps the emitted SQL in the shape of the plan, so it reads as the plan it
    # came from.
    module SqlSupport
      module_function

      BooleanExpression = ::Sequel::SQL::BooleanExpression
      NumericExpression = ::Sequel::SQL::NumericExpression
      CaseExpression = ::Sequel::SQL::CaseExpression

      # True for a value that the database calculates: a column, an expression, or a subquery.
      #
      # +Sequel::LiteralString+ is a subclass of +String+, and the translator reads a +String+
      # as a CEL string constant. This adapter never makes one, so it is not listed here, and a
      # literal string that an operator override gives back reads as the expression it is only
      # because of the check below it.
      def sql_node?(value)
        value.is_a?(::Sequel::SQL::Expression) ||
          value.is_a?(::Sequel::Dataset) ||
          value.is_a?(::Sequel::LiteralString)
      end

      # Changes an operand into a value that a boolean position can use. The translator can
      # calculate a full subtree and get a Ruby boolean. Two constant hierarchies are an
      # example. Sequel literalizes +true+, +false+ and +nil+ in the spelling of the dialect.
      def to_predicate(value)
        value
      end

      def and_node(nodes)
        return true if nodes.empty?
        return nodes.first if nodes.size == 1

        BooleanExpression.new(:AND, *nodes)
      end

      def or_node(nodes)
        return false if nodes.empty?
        return nodes.first if nodes.size == 1

        BooleanExpression.new(:OR, *nodes)
      end

      # Sequel writes +NOT x+ with no parentheses around it, and every store binds +IS+ and the
      # comparison operators tighter than +NOT+: +NOT x IS NULL+ reads as +NOT (x IS NULL)+. A
      # negation that becomes the operand of +IS NULL+ (an element guard in a macro) or of a
      # comparison would test the wrong expression, so the negation carries its own parentheses.
      def not_node(value)
        ::Sequel::SQL::PlaceholderLiteralString.new(["(NOT ", ")"], [value])
      end

      # Makes +CASE WHEN c1 THEN v1 [WHEN c2 THEN v2 ...] ELSE e END+.
      #
      # Sequel always writes an ELSE arm. When the caller gives none, the arm is +ELSE NULL+,
      # which is the same as no arm at all, and that is important: if all the conditions of a
      # CASE are unknown, the result of the CASE is NULL. This is the same result as a CEL error
      # for an element. Thus the row stays out of the result, and it also stays out when a NOT
      # operator is around the CASE. An ELSE arm with a value would put those rows into it.
      def case_node(whens, else_value: nil)
        CaseExpression.new(whens.map { |condition, result| [condition, bindable(result)] }, bindable(else_value))
      end

      # Makes +CASE (NOT c) WHEN FALSE THEN a WHEN TRUE THEN b END+: +a+ where the condition is
      # TRUE, +b+ where it is FALSE, and NULL where it is UNKNOWN, because a NULL operand equals
      # neither WHEN. It selects the rows that +CASE WHEN c THEN a WHEN NOT c THEN b END+
      # selects and writes the condition once, so a branch on a branch does not double the SQL.
      # The operand is the negation because SQLite and MySQL hold a truth value as a number:
      # NOT gives exactly 0 or 1 for whatever number the condition is.
      def branch_node(condition, then_value, else_value)
        CaseExpression.new(
          [[false, bindable(then_value)], [true, bindable(else_value)]], nil, not_node(condition)
        )
      end

      COMPARISON_OPERATORS = {
        "eq" => :"=",
        "ne" => :"!=",
        "lt" => :<,
        "gt" => :>,
        "le" => :<=,
        "ge" => :>=
      }.freeze

      # A comparison in the order of the operands. A +nil+ on the right side of +eq+ or +ne+
      # becomes +IS NULL+ or +IS NOT NULL+: +\= NULL+ is always unknown.
      def comparison(operator, left, right)
        sql_operator = COMPARISON_OPERATORS.fetch(operator) do
          raise UnsupportedOperatorError, "Unsupported comparison operator: #{operator}"
        end

        if right.nil? && operator == "eq"
          return BooleanExpression.new(:IS, left, nil)
        end
        if right.nil? && operator == "ne"
          return BooleanExpression.new(:"IS NOT", left, nil)
        end

        left, right = native_text_form(left, right) if operator == "eq" || operator == "ne"
        BooleanExpression.new(sql_operator, *exact_operands(operator, bindable(left), bindable(right)))
      end

      # A column read as text, compared with another of its kind or with a literal in its own
      # text form, compared natively instead, so its index serves the test.
      def native_text_form(left, right)
        native = ->(side) { side.is_a?(ColumnTypes::TextForm) && NATIVE_KINDS.include?(side.kind) }
        return [left.column, right.column] if native.call(left) && left.same_form?(right)
        return [left.column, right] if native.call(left) && left.native_literal?(right)
        return [left, right.column] if native.call(right) && right.native_literal?(left)

        [left, right]
      end

      NATIVE_KINDS = %i[uuid date padded].freeze

      # A Ruby value about to go into SQL, refused if Sequel would literalize it as another
      # value. A Time keeps six fractional digits there. See {Timestamps.assert_bindable}. A
      # string on MySQL carries the byte-exact collation, whatever the column's or the
      # connection's is.
      def bindable(value)
        Timestamps.assert_bindable(value) if value.is_a?(::Time)
        return exact_mysql(::Sequel.lit("CONVERT(? USING utf8mb4)", value)) if value.is_a?(::String) && !value.is_a?(::Sequel::LiteralString) && current_dialect&.mysql?

        value
      end

      # The dialect of the translation in progress, so every string literal and string ordering
      # is built for it: CEL compares strings byte for byte and orders them by code point, which
      # MySQL's default collation and PostgreSQL's linguistic ones do not.
      def with_dialect(dialect, column_type)
        previous = Thread.current[:cerbos_sequel_dialect]
        Thread.current[:cerbos_sequel_dialect] = [dialect, column_type]
        yield
      ensure
        Thread.current[:cerbos_sequel_dialect] = previous
      end

      def current_dialect
        Thread.current[:cerbos_sequel_dialect]&.first
      end

      ORDERING_OPERATORS = %w[lt gt le ge].freeze

      # A collated operand, so a comparison can tell that one side already carries a collation.
      class Collated < ::Sequel::SQL::PlaceholderLiteralString; end

      def exact_mysql(node)
        Collated.new(["(", " COLLATE utf8mb4_0900_bin)"], [node])
      end

      def code_point_order(node)
        Collated.new(["(", ' COLLATE "C")'], [node])
      end

      def string_operand?(node)
        return true if node.is_a?(Collated) || node.is_a?(::String)
        return true if node.is_a?(::Sequel::SQL::StringExpression) && node.op == :"||"

        column_type = Thread.current[:cerbos_sequel_dialect]&.last
        column_type&.call(node) == :string
      end

      # A string comparison under one explicit collation: MySQL's byte-exact one on a string
      # column when no literal already carries it, and "C" on PostgreSQL for an ordering.
      def exact_operands(operator, left, right)
        dialect = current_dialect
        sides = [left, right]
        return sides unless dialect && sides.any? { |side| string_operand?(side) }

        if dialect.mysql?
          return sides if sides.any? { |side| side.is_a?(Collated) }

          return sides.map { |side| string_operand?(side) ? exact_mysql(side) : side }
        end
        return sides unless dialect.postgres? && ORDERING_OPERATORS.include?(operator)

        sides.map { |side| string_operand?(side) ? code_point_order(side) : side }
      end

      def infix(operator, left, right)
        NumericExpression.new(operator.to_sym, left, right)
      end

      def function(name, args)
        ::Sequel.function(name, *args)
      end

      # Makes +IS NULL+ for an expression of any type. A collection macro uses this to find
      # the elements for which the body of the lambda made an error.
      def is_null(expression)
        BooleanExpression.new(:IS, expression, nil)
      end

      def in_list(needle, values)
        if needle.is_a?(ColumnTypes::TextForm) && !values.empty? && values.all? { |value| needle.native_literal?(value) }
          return BooleanExpression.new(:IN, needle.column, values)
        end
        BooleanExpression.new(:IN, needle, values.map { |value| bindable(value) })
      end
    end
  end
end

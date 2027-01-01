# frozen_string_literal: true

module Cerbos
  module ActiveRecord
    class Translator
      # `eq`, `ne`, `lt`, `gt`, `le` and `ge`, in the order of the CEL source.
      #
      # @private
      module Comparisons
        private

        def compare(operator, left, right)
          return cel_type_error if cel_error?(left) || cel_error?(right)

          operands = [left, right]
          return compare_double_text(operator, left, right) if operands.any?(Values::DoubleText)
          # A kept ternary: compare each arm, then rebuild the branches. The CASE has no ELSE, so
          # an UNKNOWN condition stays UNKNOWN.
          if operands.any?(Values::ConditionalValue)
            return branches(*arm_by_arm(left, right) { |a, b| compare(operator, a, b) }.values)
          end
          return compare_nul_string(operator, left, right) if postgres_nul_comparison?(operator, operands)

          refuse_inexact(operator, operands)
          return compare_non_finite(operator, left, right) if operands.any?(Values::IEEEConstant)
          return compare_temporal(operator, left, right) if operands.any? { |value| temporal_value?(value) }
          return compare_set_operation(operator, left, right) if operands.any?(Values::SetOperation)

          whole = compare_whole_list(operator, left, right)
          whole.nil? ? compare_scalars(operator, left, right) : whole
        end

        # A list compared whole, or nil where no operand is one this can compare.
        def compare_whole_list(operator, left, right)
          operands = [left, right]
          return compare_list_with_scalar(operator, left, right) if list_against_scalar?(operands)
          return unless %w[eq ne].include?(operator)

          # `except(...) == []` and its `!=`: a list is empty exactly when its size is 0.
          filtered = operands.find { |value| filtered_list?(value) }
          return compare(operator, size(filtered), 0) if filtered && operands.include?([])

          relation, literal = left.is_a?(Array) ? [right, left] : [left, right]
          return unless literal.is_a?(Array)
          return ordered_list_equality(operator, relation, literal) if ordered_list?(relation)

          uniform_list_equality(operator, relation, literal) if uniform_list_comparison?(relation, literal)
        end

        # A relation or a map() projection beside a string, number, boolean or scalar column.
        def list_against_scalar?(operands)
          operands.one? { |value| value.is_a?(Values::Collection) || value.is_a?(Values::MappedCollection) } &&
            operands.any? { |value| scalar_column?(value) || [::String, Numeric, true, false].any? { |type| type === value } }
        end

        # CEL never equates a list with a scalar, and has no ordering between them: `==` is
        # false, `!=` is true and `<` is an error, each only where both operands exist.
        def compare_list_with_scalar(operator, left, right)
          return cel_type_error unless %w[eq ne].include?(operator)

          list, scalar = collection?(left) ? [left, right] : [right, left]
          list_guard(list, unknown_if_any(missing_members([scalar]), ArelSupport.to_predicate(operator == "ne")))
        end

        def postgres_nul_comparison?(operator, operands)
          dialect.postgres? && %w[eq ne].include?(operator) && operands.any? { |value| nul_string?(value) } &&
            operands.any? { |value| ArelSupport.arel_node?(value) }
        end

        # PostgreSQL text cannot hold a NUL, so no stored value equals the literal.
        def compare_nul_string(operator, left, right)
          other = nul_string?(left) ? right : left
          return operator == "ne" if explicit_null?(other)

          unknown_if_any([ArelSupport.is_null(other)], operator == "ne")
        end

        # The comparisons SQL would answer from a value CEL does not compare.
        def refuse_inexact(operator, operands)
          if operands.any?(::String) && operands.any? { |value| bare_temporal_column?(value) }
            raise UnsupportedOperatorError,
              "#{operator} between a temporal column read without timestamp() and a string: CEL " \
              "compares the RFC-3339 text the request carried, whose spelling the column does not keep"
          end
          return unless operands.permutation.any? { |int, other| cel_type(int) == :int && beyond_exact_int?(other) }

          raise UnsupportedOperatorError,
            "#{operator} of an int with #{operands.grep(Numeric).first}: the plan carries every " \
            "number as a double, which cannot hold the int literal exactly from 2^53"
        end

        def compare_scalars(operator, left, right)
          operands = [left, right]
          operands.each { |value| reject_collection(operator, value) }
          assert_timestamp_wrapped(left, right)
          return compare_sub_microsecond(operator, left, right) if sub_microsecond_comparison?(operands)
          return compare_list_literal(operator, left, right) if operands.any? { |value| composite?(value) }
          if timestamp_against_another_type?(operands)
            return heterogeneous_comparison(operator, left, right, explicit_null?(left), explicit_null?(right))
          end

          # Two constants: compute the result here instead of emitting constant SQL.
          return fold_comparison(operator, left, right) if constant?(left) && constant?(right)
          return compare_null(operator, left.nil? ? right : left) if operands.any?(&:nil?) && %w[eq ne].include?(operator)
          return heterogeneous_comparison(operator, left, right, false, false) if different_scalar_types?(left, right)

          # An int beside a whole literal: bound as the Integer CEL holds, since MySQL compares a
          # BIGINT with a double literal as doubles, where 2^53 + 1 equals 2^53.
          left = int_constant(left) if cel_type(right) == :int || column_type(right) == :integer
          right = int_constant(right) if cel_type(left) == :int || column_type(left) == :integer
          ArelSupport.comparison(operator, left, right)
        end

        def sub_microsecond_comparison?(operands)
          operands.any? { |value| value.is_a?(::Time) && !Timestamps.bindable?(value) } &&
            operands.any? { |value| timestamp_operand?(value) }
        end

        # A timestamp against a value CEL does not hold as one: a bare temporal column is the
        # RFC-3339 string the request carried. No ordering overload exists, so the comparison
        # is an error; `==` across types is false. Comparing the column as an instant would
        # grant the rows the error denies.
        def timestamp_against_another_type?(operands)
          operands.one?(::Time) && operands.any? { |value| !value.is_a?(::Time) && not_a_timestamp?(value) }
        end

        # `==` or `!=` with a null literal, the operand on the left so Arel emits IS [NOT] NULL:
        # `= NULL` is never true in SQL. CEL never holds a computed value as null, so a NULL one
        # is an error, not a null.
        def compare_null(operator, operand)
          return unknown_if_any([ArelSupport.is_null(operand)], operator == "ne") if computed_node?(operand)

          ArelSupport.comparison(operator, operand, nil)
        end

        def bare_temporal_column?(value)
          ArelSupport.arel_node?(value) && TEMPORAL_COLUMN_TYPES.include?(column_type(value)) &&
            !timestamp_operand?(value)
        end

        def nul_string?(value) = value.is_a?(::String) && value.include?("\0")

        def beyond_exact_int?(value)
          value.is_a?(Numeric) && value.finite? && value == value.truncate && value.abs >= 2**53
        end

        # A timestamp literal with sub-microsecond precision, which the planner folds `now()` to,
        # against a temporal column. Every supported store keeps at most six fractional digits,
        # so the column's instant is on the microsecond grid, and an ordering against the literal
        # is the same ordering against the grid point on the right side of it: `< t` is `< ceil(t)`
        # and `<= t` is `<= floor(t)`. Equality with an instant off the grid is false on every
        # row that holds a value, and a missing one stays the error.
        def compare_sub_microsecond(operator, left, right)
          time_first = left.is_a?(::Time)
          time, other = time_first ? [left, right] : [right, left]
          floor = time.floor(Timestamps::MAX_SUBSECOND_DIGITS)
          ceil = floor + Rational(1, 10**Timestamps::MAX_SUBSECOND_DIGITS)
          rounded =
            case time_first ? Durations::MIRRORED.fetch(operator) : operator
            when "lt", "ge" then ceil
            when "le", "gt" then floor
            else return unknown_if_any([ArelSupport.is_null(other)], operator == "ne")
            end
          time_first ? compare(operator, rounded, other) : compare(operator, other, rounded)
        end

        # A list or map literal. CEL compares lists element by element, in order, and maps key by
        # key; neither ever equals a scalar (heterogeneous equality is FALSE, not an error). A
        # column is always a scalar here: a relation was refused above.
        def compare_list_literal(operator, left, right)
          literals = [left, right].select { |value| value.is_a?(Array) || value.is_a?(Hash) }
          # No ordering overload takes a list or a map, whatever the other operand holds.
          return cel_type_error unless %w[eq ne].include?(operator)
          unless literals.all? { |literal| deep_constant?(literal) }
            raise UnsupportedOperatorError,
              "#{operator} with a list or map literal: only eq and ne against constants are translated"
          end
          return fold_comparison(operator, left, right) unless ArelSupport.arel_node?(left) || ArelSupport.arel_node?(right)

          heterogeneous_comparison(operator, left, right, false, false)
        end

        # Two temporal columns must both go through `timestamp()`. A raw comparison would
        # lose the RFC-3339 spelling that CEL compares.
        def assert_timestamp_wrapped(left, right)
          operands = [left, right]
          return unless operands.all? { |value| TEMPORAL_COLUMN_TYPES.include?(column_type(value)) }
          return if operands.all? { |value| timestamp_operand?(value) }

          raise UnsupportedOperatorError,
            "Raw temporal column comparison loses RFC-3339 string spelling; wrap both operands in timestamp()"
        end

        # A constant that is not an instant, or a node of a known type that did not go through
        # `timestamp()`. A computed node of no recorded type (a ternary of instants) is left
        # alone.
        def not_a_timestamp?(value)
          return !value.is_a?(::Time) if constant?(value)
          return false unless ArelSupport.arel_node?(value)

          !timestamp_operand?(value) && !(column_type(value) || cel_type(value)).nil?
        end

        def scalar_kind(value)
          case value
          when ::String then :string
          when Numeric then :number
          when true, false then :boolean
          when Array then :list
          when Hash then :map
          else
            kind_of_column_type(column_type(value)) || kind_of_cel_type(cel_type(value))
          end
        end

        # The kind a computed node (arithmetic, a concatenation, a ternary) was recorded with.
        def kind_of_cel_type(type)
          case type
          when :int, :double, :ambiguous_number, :number then :number
          when :string then :string
          when :bool then :boolean
          end
        end

        def kind_of_column_type(type)
          if STRING_COLUMN_TYPES.include?(type) then :string
          elsif NUMERIC_COLUMN_TYPES.include?(type) then :number
          elsif type == :boolean then :boolean
          end
        end

        def different_scalar_types?(left, right)
          left_kind, right_kind = scalar_kind(left), scalar_kind(right)
          left_kind && right_kind && left_kind != right_kind
        end

        # Mixed types: SQL may equate "0" and 0, CEL never does. Explicit nulls still compare;
        # an omitted operand stays an error.
        def heterogeneous_comparison(operator, left, right, left_explicit, right_explicit)
          return nil unless %w[eq ne].include?(operator)

          equal = (left_explicit && right_explicit) ? both_null(left, right) : false
          result = (operator == "ne") ? ArelSupport.not_node(equal) : equal
          missing = [[left, left_explicit], [right, right_explicit]]
            .filter_map { |operand, explicit| ArelSupport.is_null(operand) if !explicit && ArelSupport.arel_node?(operand) }

          unknown_if_any(missing, result)
        end

        # In Cerbos 0.55, NaN compares false except `!=` (true). PostgreSQL orders NaN above
        # every number, so compute the result here and keep missing-attribute errors.
        def compare_non_finite(operator, left, right)
          left_value = left.is_a?(Values::IEEEConstant) ? left.value : left
          right_value = right.is_a?(Values::IEEEConstant) ? right.value : right

          nan_side = [left_value, right_value].find { |v| v.is_a?(Float) && v.nan? }
          if nan_side
            other = left_value.equal?(nan_side) ? right_value : left_value
            result = (operator == "ne")

            return result if other.is_a?(Numeric)
            if ArelSupport.arel_node?(other)
              # A missing attribute stays an error, not the TRUE of `ne`.
              return unknown_if_any([ArelSupport.is_null(other)], result)
            end

            raise UnsupportedOperatorError,
              "NaN can only be compared with a number or a column, got #{describe(other)}"
          end

          unless left_value.is_a?(Numeric) && right_value.is_a?(Numeric)
            raise UnsupportedOperatorError,
              "Infinity can only be compared with a number, got " \
              "#{describe(left_value)} and #{describe(right_value)}"
          end

          fold_comparison(operator, left_value, right_value)
        end

        RUBY_COMPARISONS = {
          "eq" => :==, "ne" => :!=, "lt" => :<, "gt" => :>, "le" => :<=, "ge" => :>=
        }.freeze

        def fold_comparison(operator, left, right)
          left.public_send(RUBY_COMPARISONS.fetch(operator), right)
        end

        # A node that is no attribute's column (arithmetic, a connective, a quantifier, a CASE).
        # It is NULL only where CEL errors; see {Translator#null_convention}.
        # A list a macro or `except()` filtered, whose size {#size} counts.
        def filtered_list?(value)
          value.is_a?(Values::FilteredCollection) || value.is_a?(Values::ConstantList)
        end

        def computed_node?(value)
          ArelSupport.arel_node?(value) && null_convention(value).nil?
        end

        # `CASE WHEN <any of missing> THEN NULL ELSE result END`. A missing attribute is an
        # error in CEL, so the row must be UNKNOWN (denied under both polarities).
        def unknown_if_any(missing, result)
          return result if missing.empty?

          ArelSupport.case_node([[ArelSupport.or_node(missing), nil]], else_value: result)
        end
      end
    end
  end
end

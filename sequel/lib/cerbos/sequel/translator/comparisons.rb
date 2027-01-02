# frozen_string_literal: true

module Cerbos
  module Sequel
    class Translator
      # +eq+, +ne+, +lt+, +gt+, +le+ and +ge+, in the order of the CEL source.
      module Comparisons
        private

        def compare(operator, left, right)
          return cel_type_error if [left, right].any? { |value| cel_error?(value) }
          return compare_double_text(operator, left, right) if [left, right].any?(Values::DoubleText)

          # This is a ternary that the translator kept. It compares each arm and then makes the
          # branches again. This CASE also has no ELSE clause. Thus an UNKNOWN condition stays
          # UNKNOWN.
          arms = over_arms(left, right) { |arm_left, arm_right| compare(operator, arm_left, arm_right) }
          return branches(*arms) if arms
          return compare_non_finite(operator, left, right) if [left, right].any?(Values::IEEEConstant)
          return compare_temporal(operator, left, right) if [left, right].any? { |value| temporal_value?(value) }
          return compare_set_operation(operator, left, right) if [left, right].any?(Values::SetOperation)

          compare_collection(operator, left, right)
        end

        # `==` and `!=` of an association with a list literal, where they have a translation.
        # Every other use of a collection is refused.
        def compare_collection(operator, left, right)
          equality = %w[eq ne].include?(operator)
          # `except(...) == []` and its `!=`: a list is empty exactly when its size is 0.
          filtered = [left, right].find { |value| filtered_list?(value) }
          return compare(operator, size(filtered), 0) if equality && filtered && [left, right].include?([])

          ordered = [left, right].find { |value| ordered_list?(value) }
          if equality && ordered && [left, right].any?(Array)
            return ordered_list_equality(operator, ordered, ordered.equal?(left) ? right : left)
          end

          reject_collection(operator, left)
          reject_collection(operator, right)
          assert_timestamp_wrapped(left, right)
          assert_no_bare_temporal_string(left, right)
          compare_values(operator, left, right)
        end

        # A comparison of two values that are each a scalar or a list or map literal.
        def compare_values(operator, left, right)
          return compare_sub_microsecond(operator, left, right) if sub_microsecond_comparison?(left, right)
          if [left, right].any? { |side| cel_type(side) == :int }
            [left, right].each { |side| int_operand(side) if side.is_a?(Numeric) && side.finite? }
          end
          return compare_list_literal(operator, left, right) if [left, right].any? { |value| composite?(value) }

          # A timestamp against a value CEL does not hold as one: a bare temporal column is the
          # RFC-3339 string the request carried. No ordering overload exists, so the comparison
          # is an error; `==` across types is false. Comparing the column as an instant would
          # grant the rows the error denies.
          if [left, right].one?(::Time) && [left, right].any? { |value| !value.is_a?(::Time) && not_a_timestamp?(value) }
            return heterogeneous_comparison(operator, left, right, explicit_null?(left), explicit_null?(right))
          end

          # Both sides are constants. The translator calculates the result here. It does not
          # make SQL that is always true or always false.
          return fold_comparison(operator, left, right) if constant?(left) && constant?(right)
          return compare_null(operator, left, right) if (left.nil? || right.nil?) && %w[eq ne].include?(operator)
          return heterogeneous_comparison(operator, left, right, false, false) if different_scalar_types?(left, right)

          SqlSupport.comparison(operator, left, right)
        end

        def sub_microsecond_comparison?(left, right)
          [left, right].any? { |value| value.is_a?(::Time) && !Timestamps.on_grid?(value) } &&
            [left, right].any? { |value| timestamp_operand?(value) }
        end

        # `x == null` and its `!=`, where one side is a column or a computed value.
        def compare_null(operator, left, right)
          operand = left.nil? ? right : left
          # CEL never holds a computed value as null, so a NULL one is an error, not a null.
          return unknown_if_any([SqlSupport.is_null(operand)], operator == "ne") if computed_node?(operand)

          # `= NULL` is never true. In CEL, `null == x` is a usual equality. Thus the adapter
          # puts the null on the right, and SqlSupport.comparison makes IS NULL or IS NOT NULL.
          SqlSupport.comparison(operator, operand, nil)
        end

        # A timestamp literal finer than a microsecond, which the planner folds `now()` to,
        # against a temporal column. Every supported store keeps at most six fractional digits,
        # so the column's instant is on the microsecond grid, and an ordering against the
        # literal is the same ordering against the grid point on the right side of it: `< t` is
        # `< ceil(t)` and `<= t` is `<= floor(t)`. Equality with an instant off the grid is
        # false on every row that holds a value, and a missing one stays the error.
        def compare_sub_microsecond(operator, left, right)
          time_first = left.is_a?(::Time)
          time, other = time_first ? [left, right] : [right, left]
          floor = time.floor(Timestamps::MAX_SUBSECOND_DIGITS)
          ceil = floor + Rational(1, 10**Timestamps::MAX_SUBSECOND_DIGITS)
          rounded =
            case time_first ? Durations::MIRRORED.fetch(operator) : operator
            when "lt", "ge" then ceil
            when "le", "gt" then floor
            else return unknown_if_any([SqlSupport.is_null(other)], operator == "ne")
            end
          time_first ? compare(operator, rounded, other) : compare(operator, other, rounded)
        end

        # A list or map literal. CEL compares lists element by element, in order, and maps key
        # by key; neither ever equals a scalar (heterogeneous equality is FALSE, not an error).
        # A column is always a scalar here: an association was refused above.
        def compare_list_literal(operator, left, right)
          literals = [left, right].select { |value| value.is_a?(Array) || value.is_a?(Hash) }
          unless literals.all? { |literal| deep_constant?(literal) } && %w[eq ne].include?(operator)
            raise UnsupportedOperatorError,
              "#{operator} with a list or map literal: only eq and ne against constants " \
              "are translated"
          end
          unless literals.all? { |literal| plain_literal?(literal) }
            raise UnsupportedOperatorError,
              "#{operator} with a list or map holding a computed or NaN element: Ruby's equality " \
              "would call NaN equal to itself, where CEL's does not"
          end
          return fold_comparison(operator, left, right) unless SqlSupport.sql_node?(left) || SqlSupport.sql_node?(right)

          heterogeneous_comparison(operator, left, right, false, false)
        end

        def plain_literal?(value)
          case value
          when Array then value.all? { |element| plain_literal?(element) }
          when Hash then value.values.all? { |element| plain_literal?(element) }
          when Float then !value.nan?
          else value.nil? || value.is_a?(::String) || value.is_a?(Numeric) || value == true ||
            value == false || value.is_a?(::Time)
          end
        end

        # Two temporal columns compare as instants only when both went through `timestamp()`.
        # A raw comparison would lose the RFC-3339 spelling that CEL compares.
        def assert_timestamp_wrapped(left, right)
          operands = [left, right]
          return unless operands.all? { |value| TEMPORAL_COLUMN_TYPES.include?(column_type(value)) }
          return if operands.all? { |value| timestamp_operand?(value) }

          raise UnsupportedOperatorError,
            "Raw temporal column comparison loses RFC-3339 string spelling; wrap both operands in timestamp()"
        end

        # A temporal column not wrapped in timestamp() is the RFC-3339 string the caller sent,
        # in a spelling the column does not keep, so comparing it with a string literal is
        # refused: the store would compare instants where CEL compares text.
        def assert_no_bare_temporal_string(left, right)
          [[left, right], [right, left]].each do |column, other|
            next unless other.is_a?(::String) && TEMPORAL_COLUMN_TYPES.include?(column_type(column))
            next if timestamp_operand?(column)

            raise UnsupportedOperatorError,
              "A temporal column compared with a string literal: CEL compares the RFC-3339 text the " \
              "request carried, whose spelling the column does not keep; wrap both sides in timestamp()"
          end
        end

        # A constant that is not an instant, or a node of a known type that did not go through
        # `timestamp()`. A computed node of no recorded type (a ternary of instants) is left
        # alone.
        def not_a_timestamp?(value)
          return !value.is_a?(::Time) if constant?(value)
          return false unless SqlSupport.sql_node?(value)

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

        # SQL affinity can equate a string such as "0" with the number zero. CEL cannot.
        # Explicit nulls remain comparable values; an omitted operand stays an error.
        def heterogeneous_comparison(operator, left, right, left_explicit, right_explicit)
          return nil unless %w[eq ne].include?(operator)

          equal = (left_explicit && right_explicit) ? both_null(left, right) : false
          result = (operator == "ne") ? SqlSupport.not_node(equal) : equal
          missing = [[left, left_explicit], [right, right_explicit]]
            .filter_map { |operand, explicit| SqlSupport.is_null(operand) if !explicit && SqlSupport.sql_node?(operand) }

          unknown_if_any(missing, result)
        end

        # Cerbos 0.55 uses IEEE false for NaN equality and ordering, true for inequality.
        # PostgreSQL instead orders NaN above every finite number, so calculate comparisons
        # here while preserving missing-attribute errors independently.
        def compare_non_finite(operator, left, right)
          left_value = left.is_a?(Values::IEEEConstant) ? left.value : left
          right_value = right.is_a?(Values::IEEEConstant) ? right.value : right

          nan_side = [left_value, right_value].find { |v| v.is_a?(Float) && v.nan? }
          if nan_side
            other = left_value.equal?(nan_side) ? right_value : left_value
            result = (operator == "ne")

            return result if other.is_a?(Numeric)
            if SqlSupport.sql_node?(other)
              # The translator calculates the comparison for each value that is present. But a
              # missing attribute stays an error. It does not become the true result of `ne`.
              return unknown_if_any([SqlSupport.is_null(other)], result)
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

        # A list a macro or `except()` filtered, whose size {#size} counts.
        def filtered_list?(value)
          value.is_a?(Values::FilteredCollection) || value.is_a?(Values::ConstantList)
        end

        # A node that is no attribute's column (arithmetic, a connective, a quantifier, a CASE).
        # It is NULL only where CEL errors; see {Translator#null_convention}.
        def computed_node?(value)
          SqlSupport.sql_node?(value) && null_convention(value).nil?
        end

        # +CASE WHEN <any of missing> THEN NULL ELSE result END+: +result+ for a row where every
        # operand is present, and UNKNOWN for one where an operand is missing, because a missing
        # attribute is an error in CEL and the PDP denies the row under both polarities.
        def unknown_if_any(missing, result)
          return result if missing.empty?

          SqlSupport.case_node([[SqlSupport.or_node(missing), nil]], else_value: result)
        end
      end
    end
  end
end

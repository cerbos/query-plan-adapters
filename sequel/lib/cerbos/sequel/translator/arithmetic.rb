# frozen_string_literal: true

module Cerbos
  module Sequel
    class Translator
      # +add+, +sub+, +mult+, +mod+ and +div+.
      #
      # CEL arithmetic on attributes uses doubles, so a division by zero is not an error: it
      # gives NaN or an Infinity. SQL cannot hold those values. The translator keeps them as
      # {Values::IEEEConstant} and {Values::ConditionalValue} until the comparison around them
      # calculates each branch.
      module Arithmetic
        private

        def arithmetic(operator, left, right)
          return cel_type_error if cel_error?(left) || cel_error?(right)
          return concatenate(left, right) if operator == "add" && (list_operand?(left) || list_operand?(right))
          if [left, right].any? { |operand| temporal_value?(operand) }
            return duration_arithmetic(operator, left, right)
          end
          if %w[add sub mult].include?(operator) && (deferred_value?(left) || deferred_value?(right))
            return deferred_arithmetic(operator, left, right)
          end

          scalar_arithmetic(operator, left, right)
        end

        def scalar_arithmetic(operator, left, right)
          # A division that can give a value which is not finite stays as branches until a
          # comparison calculates it. More arithmetic on those branches has no SQL equivalent,
          # so the adapter raises instead of making an incorrect filter.
          require_scalars(operator, left, right)
          return cel_type_error if arithmetic_type_error?(operator, left, right)
          return cel_type_error if int_beside_non_int?(operator, left, right)

          return add_strings(left, right) if operator == "add" && (string_valued?(left) || string_valued?(right))

          ints = cel_int?(left) && cel_int?(right)
          return modulo_of_non_ints(left, right) if operator == "mod" && !ints
          return left.public_send(ARITHMETIC.fetch(operator), right) if left.is_a?(Numeric) && right.is_a?(Numeric)
          return int_arithmetic(operator, int_operand(left), int_operand(right)) if ints

          # CEL holds every attribute number as a double. PostgreSQL and MySQL would compute an
          # integer or decimal column with a literal like 0.1 in exact decimal, so
          # `aNumber * 0.1 == 0.3` would hold for 3 where CEL computes 0.30000000000000004.
          left, right = [left, right].map { |operand| exact_numeric_column?(operand) ? as_double(operand) : operand }
          record_cel_type(SqlSupport.infix(ARITHMETIC.fetch(operator), left, right), :double)
        end

        # CEL uses `+` for strings and for numbers. SQL does not. On SQLite and MySQL,
        # `'a' + 'b'` is an addition of numbers, and it changes both sides into 0. Thus string
        # operands need the concatenation operation of the dialect.
        def add_strings(left, right)
          return left + right if left.is_a?(::String) && right.is_a?(::String)

          record_cel_type(dialect.concat(left, right), :string)
        end

        # `%` exists for ints only. An operand CEL certainly holds as something else — every
        # attribute number is a double — makes it an error on every row.
        def modulo_of_non_ints(left, right)
          return cel_type_error if certainly_non_int?(left) || certainly_non_int?(right)

          raise UnsupportedOperatorError,
            "% has no double overload in CEL, and every number in a request attribute is a " \
            "double, so % over an attribute that has not gone through int() is an error that " \
            "denies the row. SQL computes a remainder instead. Wrap the operands in int()."
        end

        # CEL's `%` by zero is an error, which denies the row under either polarity. PostgreSQL
        # raises instead, failing the whole query; NULLIF makes it UNKNOWN, as SQLite and MySQL
        # already make it.
        def int_arithmetic(operator, left, right)
          right = SqlSupport.function("NULLIF", [right, 0]) if operator == "mod" && (!right.is_a?(Numeric) || right.zero?)
          record_cel_type(int_overflow_guarded(operator, left, right), :int)
        end

        # `+`, `-` or `*` over a division that may be NaN or an Infinity. CEL carries the non-finite
        # value through the arithmetic; SQL has none to carry. So the arithmetic moves into the
        # branches the division left (a ternary's arms), and each branch is computed where it can
        # be: a finite arm in SQL, a non-finite constant in Ruby with IEEE-754 (`NaN * 0.0` is
        # NaN, `Inf + 1` is Inf), and NaN beside a number column as NaN wherever that column is
        # present — NaN absorbs every double — and UNKNOWN where it is missing. An Infinity beside
        # a column, whose stored value might be the opposite Infinity, and two branching operands
        # are refused. The comparison around the result resolves its branches as before.
        def deferred_arithmetic(operator, left, right)
          if left.is_a?(Values::ConditionalValue) && right.is_a?(Values::ConditionalValue)
            raise UnsupportedOperatorError,
              "#{operator} of two values that may each be NaN or Infinity is not translated"
          end
          arms = over_arms(left, right) { |arm_left, arm_right| arithmetic(operator, arm_left, arm_right) }
          return held_ternary(*arms) if arms

          constant, other = left.is_a?(Values::IEEEConstant) ? [left, right] : [right, left]
          other_value = other.is_a?(Values::IEEEConstant) ? other.value : other
          if other_value.is_a?(Numeric)
            result = left.is_a?(Values::IEEEConstant) ? [constant.value, other_value] : [other_value, constant.value]
            value = result[0].to_f.public_send(ARITHMETIC.fetch(operator), result[1].to_f)
            return value.finite? ? value : Values::IEEEConstant.new(value: value)
          end
          if constant.value.nan? && certainly_double?(other)
            # `other = other` is TRUE wherever the column holds a number and UNKNOWN where it is
            # NULL, so the CASE the comparison builds is NaN or NULL, never the unreachable arm.
            present = SqlSupport.comparison("eq", other, other)
            return held_ternary(present, constant, constant)
          end

          raise UnsupportedOperatorError,
            "#{operator} cannot take an operand that may be NaN or Infinity beside " \
            "#{describe(other)}: only a number, or NaN beside a number column, is carried"
        end

        # A value CEL holds as a double: a number column that has not gone through int(), or a
        # computed double.
        def certainly_double?(value)
          SqlSupport.sql_node?(value) && cel_type(value) != :int &&
            (NUMERIC_COLUMN_TYPES.include?(column_type(value)) || cel_type(value) == :double)
        end

        def exact_numeric_column?(value)
          SqlSupport.sql_node?(value) && EXACT_NUMERIC_COLUMN_TYPES.include?(column_type(value))
        end

        # CEL has no overload mixing an int with anything else: `int(x) + R.attr.d` is an error
        # that denies the row under either polarity, where SQL adds the two numbers and a
        # negation turns the sum into a grant. Beside an operand CEL certainly holds as
        # something other than an int (an attribute column, whose number is a double, or a
        # fractional constant), the result is that error on every row: true, and the caller
        # renders it UNKNOWN. Beside an operand whose CEL type the plan does not settle — a
        # ternary of whole constants, say — it is refused.
        def int_beside_non_int?(operator, left, right)
          mixed = (cel_type(left) == :int && !cel_int?(right)) ||
            (cel_type(right) == :int && !cel_int?(left))
          return false unless mixed
          return true if certainly_non_int?(left) || certainly_non_int?(right)

          raise UnsupportedOperatorError,
            "#{operator} of an int() result and an operand that is not an int: CEL has no " \
            "overload mixing int and double, so the expression is an error that denies the row, " \
            "but SQL computes it. Every number in a request attribute is a double; wrap both " \
            "operands in int(), or neither."
        end

        # CEL has no arithmetic over a boolean, and over a string only `+` of two strings. Each
        # such operand is an error on every row, where SQL concatenates a string with a number,
        # and SQLite and MySQL read a boolean or a string as a number. An operand of unknown kind
        # decides nothing.
        def arithmetic_type_error?(operator, left, right)
          [left, right].each { |operand| reject_non_scalar_arithmetic(operator, operand) }
          kinds = [scalar_kind(left), scalar_kind(right)]
          return true if kinds.include?(:boolean)
          return false unless kinds.include?(:string)

          operator != "add" || kinds.include?(:number)
        end

        # List concatenation is valid CEL with no SQL form, and the adapter has no durations: a
        # temporal column is an RFC-3339 string to CEL unless timestamp() wraps it, and a
        # timestamp takes only a duration. Each is refused.
        def reject_non_scalar_arithmetic(operator, operand)
          if operand.is_a?(Array) || operand.is_a?(Hash)
            raise UnsupportedOperatorError, "#{operator} over a list or map literal is not translated"
          end
          return unless TEMPORAL_COLUMN_TYPES.include?(column_type(operand))

          raise UnsupportedOperatorError,
            "#{operator} over a temporal column is not translated: CEL reads it as an RFC-3339 " \
            "string, or as a timestamp that takes only a duration"
        end

        # An operand CEL holds as something other than an int whatever the row: a mapped
        # attribute column that has not gone through int() (a request attribute is never an
        # int), a computed double or boolean, a fractional constant, a string or a boolean.
        def certainly_non_int?(value)
          return value != value.truncate || !value.finite? if value.is_a?(Float)
          return true if value.is_a?(::String) || value == true || value == false
          return false unless SqlSupport.sql_node?(value)
          return false if cel_type(value) == :int
          return true if %i[double string bool].include?(cel_type(value))

          !column_type(value).nil?
        end

        # An operand CEL holds as an int: an int() result, or arithmetic on those. A whole
        # constant counts too, since the plan does not say whether a literal was `2` or `2.0`
        # and CEL's type checker rejects an int mixed with a double.
        def cel_int?(value)
          return value.finite? && value == value.truncate if value.is_a?(Float)
          return true if value.is_a?(Integer)

          cel_type(value) == :int
        end

        # A whole constant beside an int, bound as the Integer CEL holds. The plan carries every
        # number as a double, so past 2^53 the literal the policy wrote is not known.
        def int_operand(value)
          return value unless value.is_a?(Numeric)

          if value.abs >= 2**53
            raise UnsupportedOperatorError,
              "An int compared or computed with a whole number of 2^53 or more: the plan carries " \
              "numbers as doubles, so the int the policy wrote is not known"
          end
          value.to_i
        end

        INT64_MIN = -(2**63)
        INT64_MAX = 2**63 - 1

        # CEL's int `+`, `-` and `*` make an error on int64 overflow, which denies the row under
        # either polarity. SQLite turns the result into a REAL and PostgreSQL and MySQL abort the
        # query, so the arithmetic is computed only where it stays in range and is NULL elsewhere.
        def int_overflow_guarded(operator, left, right)
          return expression_over(left, right) { |l, r| range_guarded(operator, l, r) } if %w[add sub mult].include?(operator)

          range_guarded(operator, left, right)
        end

        def range_guarded(operator, left, right)
          # PostgreSQL computes two `integer` operands in 32 bits, where CEL computes in 64.
          wide = dialect.postgres? ? ::Sequel.cast(left, :Bignum) : left
          expression = SqlSupport.infix(ARITHMETIC.fetch(operator), wide, right)
          return expression unless %w[add sub mult].include?(operator)

          guard =
            if right.is_a?(Integer) || left.is_a?(Integer)
              int_constant_range(operator, left, right)
            else
              result = SqlSupport.infix(ARITHMETIC.fetch(operator), as_double(left), as_double(right))
              # Below 2^63 by more than the rounding of two casts and one operation, so a sum or
              # product the doubles place in range is in range exactly.
              bound = 2.0**63 * (1 - 2.0**-40)
              SqlSupport.and_node([
                SqlSupport.comparison("lt", result, bound), SqlSupport.comparison("gt", result, -bound)
              ])
            end
          return expression if guard.nil?

          SqlSupport.case_node([[guard, expression]])
        end

        # An expression that reads each operand more than once, such as a range guard beside the
        # arithmetic it guards. An operand that is itself guarded arithmetic, a cast or a
        # subquery is written once, as a column of +(SELECT <expression> FROM (SELECT <operand>
        # AS v0, ...) AS <alias>)+, and the block gets that column: written in place, each
        # level of arithmetic would multiply the SQL of the level under it.
        def expression_over(*operands)
          return yield(*operands) unless operands.any? { |operand| compound?(operand) }

          alias_name = aliaser.next_alias(:operands)
          columns = {}
          names = operands.each_with_index.map do |operand, index|
            next operand unless compound?(operand)

            columns[:"v#{index}"] = operand
            ::Sequel[alias_name][:"v#{index}"]
          end
          held = model.db.select(*columns.map { |name, operand| ::Sequel.as(operand, name) })
          model.db.from(::Sequel.as(held, alias_name)).select(yield(*names))
        end

        # True for an operand whose SQL holds a CASE or a subquery.
        def compound?(node)
          case node
          when SqlSupport::CaseExpression, ::Sequel::Dataset then true
          when ::Sequel::SQL::ComplexExpression, ::Sequel::SQL::Function then node.args.any? { |arg| compound?(arg) }
          when ::Sequel::SQL::Cast then compound?(node.expr)
          when ::Sequel::SQL::PlaceholderLiteralString then node.args.is_a?(Array) && node.args.any? { |arg| compound?(arg) }
          else false
          end
        end

        # The range of the column operand in which `left operator right` stays in int64, with the
        # bounds that lie outside int64 left out.
        def int_constant_range(operator, left, right)
          constant_left = left.is_a?(Integer)
          constant, other = constant_left ? [left, right] : [right, left]
          low, high =
            case operator
            when "add" then [INT64_MIN - constant, INT64_MAX - constant]
            when "sub" then constant_left ? [constant - INT64_MAX, constant - INT64_MIN] : [INT64_MIN + constant, INT64_MAX + constant]
            when "mult"
              return nil if constant.zero? || constant == 1

              bounds = [Rational(INT64_MIN, constant), Rational(INT64_MAX, constant)].sort
              [bounds[0].ceil, bounds[1].floor]
            end
          checks = []
          checks << SqlSupport.comparison("ge", other, low) if low > INT64_MIN
          checks << SqlSupport.comparison("le", other, high) if high < INT64_MAX
          checks.empty? ? nil : SqlSupport.and_node(checks)
        end

        # Divides as doubles, like CEL. Otherwise SQLite and PostgreSQL make `5 / 2` into `2`.
        # Two ints are the exception: CEL's int division truncates toward zero.
        def divide(numerator, denominator)
          require_scalars("div", numerator, denominator)
          return cel_type_error if arithmetic_type_error?("div", numerator, denominator)
          return cel_type_error if int_beside_non_int?("div", numerator, denominator)
          return int_divide(numerator, denominator) if int_division?(numerator, denominator)

          if numerator.is_a?(Numeric) && denominator.is_a?(Numeric)
            return divide_constants(numerator.to_f, denominator.to_f)
          end

          # A constant denominator that is not zero can never divide by zero. Thus a plain
          # division is exact, and it keeps the SQL small.
          if denominator.is_a?(Numeric) && !denominator.to_f.zero?
            return record_cel_type(SqlSupport.infix("/", as_double(numerator), denominator.to_f), :double)
          end

          divide_with_zero_denominator(numerator, denominator)
        end

        # Int division: both operands are CEL ints and at least one is an int() result (or int
        # arithmetic on one), since a bare whole constant may have been written `2.0`.
        def int_division?(numerator, denominator)
          (cel_type(numerator) == :int || cel_type(denominator) == :int) &&
            cel_int?(numerator) && cel_int?(denominator)
        end

        # CEL's `int / int` truncates toward zero, as SQLite's and PostgreSQL's integer `/`
        # and MySQL's `DIV` do. A zero divisor is a CEL error that denies the row under either
        # polarity, where PostgreSQL aborts the query, so only a non-zero constant divisor is
        # translated.
        def int_divide(numerator, denominator)
          unless denominator.is_a?(Numeric) && !denominator.zero?
            raise UnsupportedOperatorError,
              "int division by a value that may be zero: CEL makes an error that denies the " \
              "row, but PostgreSQL aborts the whole query, so only a non-zero constant divisor " \
              "is translated"
          end

          return (numerator.to_i.to_r / denominator.to_i).truncate if numerator.is_a?(Numeric)

          divided = dialect.int_divide(numerator, denominator.to_i)
          return record_cel_type(divided, :int) unless denominator.to_i == -1

          # INT64_MIN / -1 overflows, which CEL makes an error.
          negated = expression_over(numerator) { |value|
            SqlSupport.case_node([[SqlSupport.comparison("gt", value, INT64_MIN), dialect.int_divide(value, -1)]])
          }
          record_cel_type(negated, :int)
        end

        def divide_constants(numerator, denominator)
          return Values::IEEEConstant.new(value: numerator / denominator) if denominator.zero?

          numerator / denominator
        end

        # A division by zero is not an error in CEL, because CEL arithmetic on attributes uses
        # doubles. IEEE-754 gives NaN for 0/0, +Infinity for a positive numerator, and -Infinity
        # for a negative one. SQL cannot hold those three values, and NULL is not equal to any of
        # them: `NaN != 1.0` is TRUE in CEL, but `NULL != 1.0` is UNKNOWN in SQL, and thus a
        # NULL would remove a row that the PDP permits.
        #
        # The translator keeps the three cases as branches. The comparison around the division
        # then calculates each branch, in the same way as any other constant that is not finite.
        def divide_with_zero_denominator(numerator, denominator)
          # The denominator is a constant zero, so the sign of that zero is known.
          return zero_denominator_value(numerator, zero_sign(denominator)) if denominator.is_a?(Numeric)

          # The denominator is row-dependent. SQL cannot tell -0.0 from 0.0 — both satisfy
          # `= 0` and no portable function reads the sign bit — so the sign of an Infinity is
          # unknowable here. The one shape that stays safe is a division of a value by itself:
          # the denominator can only be zero when the numerator is zero too, which gives NaN,
          # and NaN has no sign question.
          unless numerator == denominator
            raise UnsupportedOperatorError,
              "Cannot divide by a column that may be zero: IEEE-754 keeps the sign of a zero, " \
              "SQL cannot tell -0.0 from 0.0, and thus the sign of the Infinity is unknown. " \
              "Divide by a constant, or keep this shape out of the policy."
          end

          Values::ConditionalValue.new(
            condition: SqlSupport.comparison("eq", as_double(denominator), 0.0),
            then_value: Values::IEEEConstant.new(value: Float::NAN),
            else_value: SqlSupport.infix("/", as_double(numerator), as_double(denominator))
          )
        end

        # IEEE-754 keeps the sign of a zero. `2.0 / -0.0` is -Infinity, not +Infinity, because the
        # sign of the result is the sign of the numerator against the sign of the denominator.
        def zero_sign(denominator)
          (1.0 / denominator.to_f).negative? ? -1.0 : 1.0
        end

        def zero_denominator_value(numerator, sign)
          if numerator.is_a?(Numeric)
            return Values::IEEEConstant.new(value: numerator.to_f / (sign * 0.0))
          end

          Values::ConditionalValue.new(
            condition: SqlSupport.comparison("eq", as_double(numerator), 0.0),
            then_value: Values::IEEEConstant.new(value: Float::NAN),
            else_value: Values::ConditionalValue.new(
              condition: SqlSupport.comparison("gt", as_double(numerator), 0.0),
              then_value: Values::IEEEConstant.new(value: sign * Float::INFINITY),
              else_value: Values::IEEEConstant.new(value: -sign * Float::INFINITY)
            )
          )
        end
      end
    end
  end
end

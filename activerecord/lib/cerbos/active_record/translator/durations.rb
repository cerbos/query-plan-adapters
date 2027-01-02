# frozen_string_literal: true

module Cerbos
  module ActiveRecord
    class Translator
      # `duration()`, `timeSince()`, `getFullYear()`, and a timestamp shifted by a duration.
      #
      # SQL has no portable interval arithmetic or UTC date part, so nothing here reaches the
      # database as either: the duration moves to the constant side of the comparison and is
      # applied to the instant in Ruby, and a year becomes the instants that bound it, leaving
      # `column <op> instant`.
      #
      # @private
      module Durations
        # Go's duration units, which CEL's `duration()` accepts, in seconds.
        DURATION_UNITS = {
          "h" => 3600, "m" => 60, "s" => 1,
          "ms" => Rational(1, 1_000), "us" => Rational(1, 1_000_000), "µs" => Rational(1, 1_000_000),
          "ns" => Rational(1, 1_000_000_000)
        }.freeze
        DURATION_TERM = /(\d+(?:\.\d*)?|\.\d+)(h|ms|m|s|us|µs|ns)/
        DURATION = /\A[+-]?(?:#{DURATION_TERM})+\z/

        # `<` with its operands swapped is `>`.
        MIRRORED = {"eq" => "eq", "ne" => "ne", "lt" => "gt", "gt" => "lt", "le" => "ge", "ge" => "le"}.freeze

        private

        def duration(value)
          unless value.is_a?(::String) && DURATION.match?(value)
            raise UnsupportedOperatorError,
              "duration() is translated only over a literal such as \"86400s\", got #{describe(value)}"
          end

          seconds = value.scan(DURATION_TERM).sum { |amount, unit| amount.to_r * DURATION_UNITS.fetch(unit) }
          Values::Duration.new(seconds: value.start_with?("-") ? -seconds : seconds)
        end

        # `timeSince()` reads the clock. The plan leaves it unevaluated, so the translation's
        # clock is the query's: {#now}, read once per plan.
        def time_since(value)
          return Values::Duration.new(seconds: now.to_r - value.to_r) if value.is_a?(::Time)
          return Values::TimeSince.new(timestamp: value) if timestamp_operand?(value)

          raise UnsupportedOperatorError,
            "timeSince() needs timestamp() over a temporal column, got #{describe(value)}"
        end

        # `getFullYear()` reads the year in UTC. With a time zone operand it is refused.
        def full_year(value, zone = nil)
          unless zone.nil?
            raise UnsupportedOperatorError, "getFullYear() with a time zone is not translated: only the UTC year is"
          end
          return value.year if value.is_a?(::Time)
          return Values::TimestampYear.new(timestamp: value) if timestamp_operand?(value)

          raise UnsupportedOperatorError,
            "getFullYear() needs timestamp() over a temporal column, got #{describe(value)}"
        end

        # The year is `>= y` from January 1 of `y` on, and `> y` from January 1 of `y + 1` on.
        YEAR_BOUNDS = {
          "ge" => [["ge", 0]], "lt" => [["lt", 0]], "gt" => [["ge", 1]], "le" => [["lt", 1]],
          "eq" => [["ge", 0], ["lt", 1]], "ne" => [["lt", 0], ["ge", 1]]
        }.freeze

        def compare_year(operator, column, year)
          unless year.finite? && year == year.truncate && (1..9998).cover?(year)
            raise UnsupportedOperatorError,
              "getFullYear() compared with #{year}: only a whole year from 1 to 9998 has bounds a store holds"
          end

          bounds = YEAR_BOUNDS.fetch(operator).map { |bound, offset| compare(bound, column, ::Time.utc(year.to_i + offset)) }
          (operator == "ne") ? ArelSupport.or_node(bounds) : ArelSupport.and_node(bounds)
        end

        def temporal_value?(value)
          value.is_a?(Values::Duration) || value.is_a?(Values::TimeSince) ||
            value.is_a?(Values::ShiftedTimestamp) || value.is_a?(Values::TimestampYear)
        end

        # The operators that resolve a held duration, timeSince(), shifted timestamp or
        # getFullYear(), or pass it on to one that does. `in` does over a list literal, as `==`
        # with each element.
        TEMPORAL_OPERATORS = %w[eq ne lt gt le ge add sub list].freeze

        def reject_temporal(operator, values)
          return if TEMPORAL_OPERATORS.include?(operator) || (operator == "in" && values.last.is_a?(Array))

          held = values.flatten.find { |value| temporal_value?(value) }
          raise UnsupportedOperatorError, "#{operator} cannot take #{describe(held)}: only a comparison resolves it" if held
        end

        # `+` or `-` with a duration operand.
        def duration_arithmetic(operator, left, right)
          unless %w[add sub].include?(operator)
            raise UnsupportedOperatorError, "#{operator} cannot take a duration: only + and - are translated"
          end

          sign = (operator == "add") ? 1 : -1
          left, right = right, left if operator == "add" && left.is_a?(Values::Duration) && !right.is_a?(Values::Duration)

          case [left, right]
          in [Values::Duration, Values::Duration]
            Values::Duration.new(seconds: left.seconds + sign * right.seconds)
          in [::Time, Values::Duration]
            ::Time.at(left.to_r + sign * right.seconds).utc
          in [Values::ShiftedTimestamp, Values::Duration]
            Values::ShiftedTimestamp.new(timestamp: left.timestamp, seconds: left.seconds + sign * right.seconds)
          in [_, Values::Duration] if timestamp_operand?(left)
            Values::ShiftedTimestamp.new(timestamp: left, seconds: sign * right.seconds)
          else
            raise UnsupportedOperatorError,
              "#{operator} of #{describe(left)} and #{describe(right)}: only an instant shifted " \
              "by a duration, or two durations, are translated"
          end
        end

        # A comparison with a duration, `timeSince()` or a shifted timestamp on one side.
        # `now - ts > d` becomes `ts < now - d`, and `ts + o < t` becomes `ts < t - o`.
        def compare_temporal(operator, left, right)
          case [left, right]
          in [Values::Duration, Values::Duration]
            fold_comparison(operator, left.seconds, right.seconds)
          in [Values::TimeSince, Values::Duration]
            compare(MIRRORED.fetch(operator), left.timestamp, shifted(now, -right.seconds))
          in [Values::Duration, Values::TimeSince]
            compare(operator, right.timestamp, shifted(now, -left.seconds))
          in [Values::ShiftedTimestamp, ::Time]
            within_timestamp_range(left, compare(operator, left.timestamp, shifted(right, -left.seconds)))
          in [::Time, Values::ShiftedTimestamp]
            within_timestamp_range(right, compare(operator, shifted(left, -right.seconds), right.timestamp))
          in [Values::TimestampYear, Numeric]
            compare_year(operator, left.timestamp, right)
          in [Numeric, Values::TimestampYear]
            compare_year(MIRRORED.fetch(operator), right.timestamp, left)
          else
            raise UnsupportedOperatorError,
              "#{operator} between #{describe(left)} and #{describe(right)}: a duration compares " \
              "only with a duration or timeSince(), a shifted timestamp only with a timestamp " \
              "literal, and getFullYear() only with a number"
          end
        end

        CEL_MIN_TIMESTAMP = ::Time.utc(1, 1, 1)
        CEL_MAX_TIMESTAMP = ::Time.at(::Time.utc(10_000, 1, 1).to_r - Rational(1, 10**9)).utc

        # CEL errors when `ts + d` leaves years 1 to 9999, which denies the row under either
        # polarity, so the comparison is NULL for an instant the shift carries out.
        def within_timestamp_range(shifted_timestamp, result)
          seconds = shifted_timestamp.seconds
          return result if seconds.zero?

          column = shifted_timestamp.timestamp
          bound =
            if seconds.positive?
              ::Time.at((CEL_MAX_TIMESTAMP.to_r - seconds).floor(6)).utc
            else
              ::Time.at((CEL_MIN_TIMESTAMP.to_r - seconds).ceil(6)).utc
            end
          return result unless (1..9999).cover?(bound.year)

          inside = Arel::Nodes.const_get(seconds.positive? ? :LessThanOrEqual : :GreaterThanOrEqual)
            .new(column, ArelSupport.quote(bound))
          ArelSupport.case_node([[inside, result]])
        end

        # A store holds years 1 to 9999 only, and SQLite compares the text of a five-digit year
        # below every four-digit one.
        def shifted(instant, seconds)
          moved = ::Time.at(instant.to_r + seconds).utc
          unless (1..9999).cover?(moved.year)
            raise UnsupportedOperatorError,
              "A timestamp compared across a duration moves the literal to #{moved.iso8601}, " \
              "outside years 1 to 9999 that a store holds"
          end
          moved
        end

        # The translation's clock, at the microsecond precision a bound Time keeps.
        def now
          @now ||= ::Time.now.utc.floor(Timestamps::MAX_SUBSECOND_DIGITS)
        end
      end
    end
  end
end

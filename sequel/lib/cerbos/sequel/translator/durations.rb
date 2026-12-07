# frozen_string_literal: true

module Cerbos
  module Sequel
    class Translator
      # `duration()`, `timeSince()`, and a timestamp shifted by a duration.
      #
      # SQL has no portable interval arithmetic, so nothing here reaches the database as
      # arithmetic: the duration moves to the constant side of the comparison and is applied to
      # the instant in Ruby, leaving `column <op> instant`.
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

        def temporal_value?(value)
          value.is_a?(Values::Duration) || value.is_a?(Values::TimeSince) ||
            value.is_a?(Values::ShiftedTimestamp)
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
            seconds = left.seconds + sign * right.seconds
            Values::ShiftedTimestamp.new(timestamp: left.timestamp, seconds: seconds,
              low: [left.low, seconds].min, high: [left.high, seconds].max)
          in [_, Values::Duration] if timestamp_operand?(left)
            seconds = sign * right.seconds
            Values::ShiftedTimestamp.new(timestamp: left, seconds: seconds, low: [seconds, 0].min, high: [seconds, 0].max)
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
            in_timestamp_range(left, compare_instant(operator, left.timestamp, shifted(right, -left.seconds)))
          in [::Time, Values::ShiftedTimestamp]
            in_timestamp_range(right, compare_instant(MIRRORED.fetch(operator), right.timestamp, shifted(left, -right.seconds)))
          else
            raise UnsupportedOperatorError,
              "#{operator} between #{describe(left)} and #{describe(right)}: a duration compares " \
              "only with a duration or timeSince(), and a shifted timestamp only with a timestamp " \
              "literal"
          end
        end

        # CEL's timestamps run from 0001-01-01 to the last nanosecond of 9999, and a shift past
        # either end is an error that denies the row under either polarity. The comparison is
        # kept where every shift stays in range and is NULL elsewhere.
        TIMESTAMP_MIN = Rational(::Time.utc(1, 1, 1).to_r)
        TIMESTAMP_MAX = Rational(::Time.utc(10_000, 1, 1).to_r) - Rational(1, 1_000_000_000)

        def in_timestamp_range(shift, comparison)
          digits = Timestamps.current_bindable_digits
          checks = []
          if shift.high.positive?
            checks << SqlSupport.comparison("le", shift.timestamp, ::Time.at(TIMESTAMP_MAX - shift.high).utc.floor(digits))
          end
          if shift.low.negative?
            checks << SqlSupport.comparison("ge", shift.timestamp, ::Time.at(TIMESTAMP_MIN - shift.low).utc.ceil(digits))
          end
          return comparison if checks.empty?

          SqlSupport.case_node([[SqlSupport.and_node(checks), comparison]])
        end

        # A column against an instant moved past CEL's range, which no store can bind (MySQL
        # rejects year 10000): every stored instant lies on one side of it, so the comparison is
        # made against the range's end, which gives the same answer.
        def compare_instant(operator, column, instant)
          digits = Timestamps.current_bindable_digits
          last = ::Time.at(TIMESTAMP_MAX).utc.floor(digits)
          first = ::Time.at(TIMESTAMP_MIN).utc
          if instant > last
            return compare(%w[lt le ne].include?(operator) ? "le" : "gt", column, last)
          end
          if instant < first
            return compare(%w[gt ge ne].include?(operator) ? "ge" : "lt", column, first)
          end

          compare(operator, column, instant)
        end

        def shifted(instant, seconds)
          ::Time.at(instant.to_r + seconds).utc
        end

        # The translation's clock, at the precision a bound Time keeps.
        def now
          @now ||= ::Time.now.utc.floor(Timestamps.current_bindable_digits)
        end
      end
    end
  end
end

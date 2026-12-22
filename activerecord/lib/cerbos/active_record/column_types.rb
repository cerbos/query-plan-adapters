# frozen_string_literal: true

require "date"
require_relative "errors"

module Cerbos
  module ActiveRecord
    # The column types a mapping may name, and how the adapter reads each one. A type outside
    # this list is refused when it is mapped: comparing a value the adapter does not understand
    # could match rows the PDP denies.
    #
    # @private
    module ColumnTypes
      RECOGNISED = %i[string text integer bigint float decimal boolean datetime timestamp timestamptz time].freeze

      BLANK_PADDED = /\A(character|bpchar)(\(|\z)/

      CANONICAL_UUID = /\A\h{8}-\h{4}-\h{4}-\h{4}-\h{12}\z/

      CANONICAL_DATE = /\A(\d{4})-(\d{2})-(\d{2})\z/

      # A column read as the text the application sends: a uuid in lower case, an enum's label,
      # a char(n) with its padding, a date as `YYYY-MM-DD`. A literal that is the column's own
      # text form compares equal to the column natively, which keeps its index.
      class TextForm < Arel::Nodes::NamedFunction
        def initialize(attribute, kind, name, args, width: nil)
          super(name, args)
          @attribute = attribute
          @kind = kind
          @width = width
        end

        attr_reader :attribute, :kind, :width

        # Two columns whose text forms are equal exactly when the columns are: a char(n) only
        # with another of the same n.
        def same_form?(other)
          other.is_a?(TextForm) && other.kind == kind && other.width == width
        end

        def native_literal?(value)
          return false unless value.is_a?(::String)

          case kind
          when :uuid then value.match?(CANONICAL_UUID) && value == value.downcase
          # RPAD returns exactly n characters, and bpchar equality ignores trailing spaces.
          when :padded then value.length == width
          when :date
            parts = CANONICAL_DATE.match(value)
            !parts.nil? && parts[1].to_i.positive? && ::Date.valid_date?(*parts.captures.map(&:to_i))
          else false
          end
        end
      end

      module_function

      # The column type the translator reasons with.
      def type(model, name)
        column = model.columns_hash[name.to_s]
        return if column.nil?

        text_form(model, column) ? :string : column.type
      end

      # The column as the filter reads it.
      #
      # @raise [UnmappedAttributeError] for a type the adapter does not compare soundly.
      def read(model, attribute, column)
        reason = refusal(model, column)
        if reason
          raise UnmappedAttributeError,
            "#{model.name}##{column.name} is #{reason}, so a filter over it could return rows " \
            "the PDP denies"
        end

        kind = text_form(model, column)
        # SQLite keeps a date as its `YYYY-MM-DD` text.
        return attribute if kind.nil? || (kind == :date && adapter(model) == :sqlite)

        quoted = ->(value) { Arel::Nodes.build_quoted(value) }
        cast = [Arel::Nodes::As.new(attribute, Arel.sql("TEXT"))]
        case kind
        # A cast drops a char(n) value's padding, which the application reads.
        when :padded
          width = column.limit || 1
          TextForm.new(attribute, kind, "RPAD", [Arel::Nodes::NamedFunction.new("CAST", cast), quoted.call(width)], width: width)
        when :date
          if adapter(model) == :postgres
            TextForm.new(attribute, kind, "TO_CHAR", [attribute, quoted.call("YYYY-MM-DD")])
          else
            TextForm.new(attribute, kind, "DATE_FORMAT", [attribute, quoted.call("%Y-%m-%d")])
          end
        else TextForm.new(attribute, kind, "CAST", cast)
        end
      end

      def refusal(model, column)
        sql_type = column.sql_type.to_s.downcase
        if single_precision?(adapter(model), sql_type)
          return "a single-precision #{column.sql_type} column: the database compares its binary value, but the application reads a rounded decimal"
        end
        if adapter(model) == :mysql && sql_type.start_with?("set(")
          return "a #{column.sql_type} column, which MySQL compares as a set of members"
        end
        return if text_form(model, column) || RECOGNISED.include?(column.type)

        "a #{column.sql_type} column, a type the adapter does not recognise"
      end

      # SQLite stores every float in eight bytes, so only a declared precision makes one single.
      def single_precision?(adapter, sql_type)
        case adapter
        when :postgres then sql_type == "real"
        when :mysql then sql_type.start_with?("float")
        else sql_type.match?(/\Afloat\((\d|1\d|2[0-4])\)\z/)
        end
      end

      def text_form(model, column)
        return :date if column.type == :date
        return unless adapter(model) == :postgres
        return column.type if %i[uuid enum].include?(column.type)

        :padded if column.sql_type.to_s.downcase.match?(BLANK_PADDED)
      end

      def adapter(model)
        name = model.connection.adapter_name.downcase
        if name.include?("postg") then :postgres
        elsif Dialect::MYSQL_ADAPTERS.include?(name) then :mysql
        elsif name.include?("sqlite") then :sqlite
        end
      end
    end
  end
end

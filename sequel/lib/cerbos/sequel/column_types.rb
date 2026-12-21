# frozen_string_literal: true

require "date"
require_relative "errors"

module Cerbos
  module Sequel
    # The column types a mapping may name, and how the adapter reads each one. A type outside
    # this list is refused when it is mapped: comparing a value the adapter does not understand
    # could match rows the PDP denies.
    #
    # @api private
    module ColumnTypes
      RECOGNISED = %i[string integer float decimal boolean datetime time].freeze

      BLANK_PADDED = /\A(character|bpchar)(\(|\z)/

      CANONICAL_UUID = /\A[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\z/

      CANONICAL_DATE = /\A(\d{4})-(\d{2})-(\d{2})\z/

      # A column read as the text the application sends: a uuid in lower case, an enum's label,
      # a char(n) with its padding, a date as +YYYY-MM-DD+. A literal that is the column's own
      # text form compares equal to the column natively, which keeps its index.
      class TextForm < ::Sequel::SQL::GenericExpression
        def initialize(column, kind, expression, width: nil)
          @column = column
          @kind = kind
          @expression = expression
          @width = width
          super()
        end

        attr_reader :column, :kind, :width

        # Two columns whose text forms are equal exactly when the columns are: a char(n) only
        # with another of the same n.
        def same_form?(other)
          other.is_a?(TextForm) && other.kind == kind && other.width == width
        end

        def to_s_append(dataset, sql)
          dataset.literal_append(sql, @expression)
        end

        def native_literal?(value)
          return false unless value.is_a?(::String)

          case kind
          when :uuid then value.match?(CANONICAL_UUID)
          # rpad returns exactly n characters, and bpchar equality ignores trailing spaces.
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
        column = model&.db_schema&.[](name.to_sym)
        return if column.nil?
        return :string if text_form(model, column) || column[:type] == :enum

        column[:type] || fractional_temporal_type(column[:db_type])
      end

      # The column as the filter reads it.
      #
      # @raise [UnmappedAttributeError] for a column the adapter does not compare soundly.
      def read(model, node, name)
        return node if model.nil?

        reason = refusal(model, name.to_sym)
        if reason
          raise UnmappedAttributeError,
            "#{model.name}##{name} is #{reason}, so a filter over it could return rows the PDP denies"
        end

        column = model.db_schema[name.to_sym]
        kind = text_form(model, column)
        database = model.db.database_type
        # SQLite keeps a date as its +YYYY-MM-DD+ text.
        return node if kind.nil? || (kind == :date && database == :sqlite)

        text = ::Sequel.cast(node, :text)
        width = (kind == :padded) ? column[:max_length] || 1 : nil
        expression =
          case kind
          # A cast drops a char(n) value's padding, which the application reads.
          when :padded then ::Sequel.function(:rpad, text, width)
          when :date
            (database == :postgres) ? ::Sequel.function(:to_char, node, "YYYY-MM-DD") : ::Sequel.function(:date_format, node, "%Y-%m-%d")
          else text
          end
        TextForm.new(node, kind, expression, width: width)
      end

      def refusal(model, name)
        column = model.db_schema[name]
        return "not a column of its table" if column.nil?

        decoration = decoration_of(model, name)
        return "#{decoration} column: the database holds its stored form, not the value the application sends to Cerbos" if decoration

        db_type = column[:db_type].to_s.downcase
        database = model.db.database_type
        if single_precision?(database, db_type)
          return "a single-precision #{column[:db_type]} column: the database compares its binary value, but the application reads a rounded decimal"
        end
        return if RECOGNISED.include?(type(model, name))

        "a #{column[:db_type]} column, a type the adapter does not recognise"
      end

      # The plugins that hand the application a value other than the stored one. The
      # column_encryption plugin is built on serialization.
      def decoration_of(model, name)
        return "an enum" if model.instance_variable_get(:@enum_methods)&.method_defined?(name)
        "a serialized" if model.respond_to?(:serialization_map) && model.serialization_map.key?(name)
      end

      # SQLite stores every float in eight bytes, so only a declared precision makes one single.
      def single_precision?(database, db_type)
        case database
        when :postgres then db_type == "real"
        when :mysql then db_type.start_with?("float")
        else db_type.match?(/\Afloat\((\d|1\d|2[0-4])\)\z/)
        end
      end

      def text_form(model, column)
        return :date if column[:type] == :date
        return unless model.db.database_type == :postgres

        db_type = column[:db_type].to_s.downcase
        return :uuid if db_type == "uuid"
        return :padded if db_type.match?(BLANK_PADDED)

        :enum if column[:type] == :enum
      end

      # Sequel from 5.32 until 5.91 types a fractional-second `datetime(6)` column as nil,
      # although it types `datetime` and `timestamp(6)` as +:datetime+ (jeremyevans/sequel#2293).
      def fractional_temporal_type(db_type)
        :datetime if db_type.to_s.match?(/\Adatetime\(\d+\)\z/i)
      end
    end
  end
end

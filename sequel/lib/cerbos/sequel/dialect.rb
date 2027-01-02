# frozen_string_literal: true

require_relative "sql_support"

module Cerbos
  module Sequel
    # The small number of operations for which no portable SQL is available. For each of them,
    # an incorrect selection changes the meaning of the filter. It does not change only the
    # text of the SQL.
    #
    # Sequel already hides two of the differences that the ActiveRecord adapter handles itself:
    # a +||+ string expression is written +CONCAT+ on MySQL and +||+ elsewhere, and +Sequel.char_length+ counts
    # characters on every dialect (MySQL's +LENGTH+ counts bytes). What is left is the name of
    # the type a CAST must use.
    class Dialect
      def initialize(database_type)
        @database_type = database_type.to_s.downcase
      end

      attr_reader :database_type

      def mysql?
        database_type == "mysql"
      end

      def postgres?
        database_type == "postgres"
      end

      def sqlite?
        database_type == "sqlite"
      end

      def self.for(model)
        new(model.db.database_type)
      end

      # Not +Sequel.join+, which writes an operand that is not an expression (a to-one
      # association's scalar subquery is a dataset) as the text of its +to_s+.
      def concat(left, right)
        ::Sequel::SQL::StringExpression.new(:"||", left, right)
      end

      # CEL's +int / int+, which truncates toward zero. SQLite's and PostgreSQL's +/+ over two
      # integers already does; MySQL's +/+ gives a decimal, and its +DIV+ truncates.
      def int_divide(left, right)
        return ::Sequel.lit("(? DIV ?)", left, right) if mysql?

        SqlSupport.infix("/", left, right)
      end

      # A double truncated toward zero, as a whole-number type: CEL's +int()+ of a double in
      # its range. SQLite's CAST of a REAL to INTEGER already truncates; PostgreSQL's and
      # MySQL's CAST round, so the fraction is dropped first with TRUNC and TRUNCATE, after
      # which the CAST is exact.
      def truncate_to_int(expression)
        case database_type
        when "sqlite" then ::Sequel.cast(expression, "INTEGER")
        when "mysql" then ::Sequel.cast(::Sequel.function(:TRUNCATE, expression, 0), "SIGNED")
        else ::Sequel.cast(::Sequel.function(:trunc, expression), "bigint")
        end
      end

      # CEL +size()+ counts the characters of a string. SQLite's +LENGTH+ stops at the first NUL,
      # and its +REPLACE+ cannot match one, so each NUL becomes a space inside the string's JSON
      # text, where it is the escape \u0000.
      def char_length(expression)
        return ::Sequel.char_length(expression) unless database_type == "sqlite"

        json = ::Sequel.function(:replace, ::Sequel.function(:json_quote, expression), "\\\\", "\u0001")
        json = ::Sequel.function(:replace, json, "\\u0000", " ")
        json = ::Sequel.function(:replace, json, "\u0001", "\\\\")
        ::Sequel.function(:length, ::Sequel.function(:json_extract, json, "$"))
      end

      # True for the column type whose value is a wall-clock time with no zone, so its fields
      # do not depend on the session's time zone. MySQL converts a TIMESTAMP to the session
      # zone when it reads it, and PostgreSQL a +timestamp with time zone+.
      def zoneless_datetime?(db_type)
        case database_type
        when "postgres" then db_type.to_s.match?(/\Atimestamp(\(\d\))? without time zone\z/)
        when "mysql" then db_type.to_s.match?(/\Adatetime(\(\d\))?\z/)
        else %w[datetime timestamp].include?(db_type.to_s)
        end
      end

      # The year of a zoneless datetime column, as a whole number.
      def year(expression)
        return ::Sequel.cast(::Sequel.function(:strftime, "%Y", expression), "INTEGER") if sqlite?

        ::Sequel.cast(::Sequel.extract(:year, expression), int_type)
      end

      # The whole-number type a CAST must name.
      def int_type
        case database_type
        when "sqlite" then "INTEGER"
        when "mysql" then "SIGNED"
        else "bigint"
        end
      end

      # True where a string is spelled as Go's +strconv.ParseInt+ reads it, which CEL's +int()+
      # over a string requires: an optional sign and then ASCII digits only, nothing else, not
      # even a newline at the end. SQLite has no regex, so the digits are stripped from both
      # ends and only a sign at the front may be left; PostgreSQL does the same with BTRIM;
      # MySQL's ICU regex anchors with +\A+ and +\z+, since +$+ would match before a final
      # newline.
      def integer_text(expression)
        if mysql?
          return ::Sequel.lit("(? REGEXP ?)", expression, SqlSupport.bindable("\\A[+-]?[0-9]+\\z"))
        end

        trim = ::Sequel.function(postgres? ? :btrim : :trim, expression, "0123456789")
        SqlSupport.and_node([
          SqlSupport.in_list(trim, ["", "+", "-"]),
          SqlSupport.comparison("eq", ::Sequel.function(:substr, expression, 1, ::Sequel.function(:length, trim)), trim),
          SqlSupport.comparison("gt", ::Sequel.function(:length, expression), ::Sequel.function(:length, trim))
        ])
      end

      # The digits of a string {#integer_text} accepted, without its sign and leading zeros, so
      # their count and text order give the number's magnitude.
      def integer_digits(expression)
        return ::Sequel.function(:regexp_replace, expression, "\\A[+-]?0*", "") if mysql?

        ::Sequel.function(:ltrim, ::Sequel.function(:ltrim, expression, "+-"), "0")
      end

      # The type name that a CAST must use to get an IEEE-754 binary64 value. The correct name
      # is important. The +numeric+ type of PostgreSQL is an exact decimal type. If the
      # adapter used it, arithmetic with fractions would not agree with the doubles of CEL.
      def double_type
        case database_type
        when "sqlite" then "REAL"
        when "mysql" then "DOUBLE"
        else "double precision"
        end
      end

      # The type name that a CAST to a string must use. MySQL has no +TEXT+ target for a CAST.
      def text_type
        mysql? ? "CHAR" : "TEXT"
      end
    end
  end
end

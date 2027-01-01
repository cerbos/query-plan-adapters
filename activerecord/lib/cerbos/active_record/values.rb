# frozen_string_literal: true

module Cerbos
  module ActiveRecord
    # Intermediate values passed between translator steps. Not Arel nodes.
    #
    # @private
    module Values
      # A non-finite CEL double: NaN, +Infinity or -Infinity.
      #
      # Kept out of the database: PostgreSQL sorts NaN above every other double, while Cerbos
      # 0.55 treats unordered comparisons as false (IEEE). Keeping them in Ruby preserves that
      # result under negation.
      IEEEConstant = Struct.new(:value)

      # A ternary held until the enclosing comparison, so a non-finite arm can be evaluated in
      # Ruby instead of going into SQL.
      ConditionalValue = Struct.new(:condition, :then_value, :else_value)

      # A `hierarchy()` path: either a value (string constant or column) with a delimiter, or
      # a list of segments with no delimiter, as `hierarchy(["a", R.id])` makes.
      Hierarchy = Struct.new(:value, :segments, :delimiter)

      # `filter()` over a list of constants, or a list of constants `except()` another list: the
      # constant elements, and for each one whether it stays (a predicate, or a Ruby boolean
      # where the translator could decide). Held until `size()` counts it.
      ConstantList = Struct.new(:elements, :keeps)

      # `map()` over a list of constants: one projection per element. Held until `in` looks a
      # needle up in it.
      ConstantProjection = Struct.new(:projections)

      # One `set-field` of a map literal: a key and its constant value, held until the `struct`
      # around it builds the Hash.
      MapEntry = Struct.new(:key, :value)

      # `string()` of a value CEL holds as a double, held until `eq` or `ne` compares it with
      # a literal. See {Translator::Casts#compare_double_text}.
      DoubleText = Struct.new(:value)

      # A resolved collection: the correlated subquery scope from a relation mapping. Used by
      # macros and membership tests.
      Collection = Struct.new(:scope)

      # `filter(collection, lambda)`, held until `size()` consumes it.
      FilteredCollection = Struct.new(:scope, :body)

      # `relation[position]` over an ordered relation of structs, held until `get-field` reads a
      # member of the element.
      IndexedElement = Struct.new(:scope, :position)

      # `map(collection, lambda)`, held until `hasIntersection()` or `in` consumes it.
      MappedCollection = Struct.new(:scope, :projection)

      # `a + b` over lists where a part is a relation: the parts in order, each a constant list
      # or a {Collection}. Held until `in` consumes it, which only asks whether some part holds
      # the needle, so the order the relation cannot give never matters.
      ConcatenatedList = Struct.new(:parts)

      # `intersect(relation, list)` or `except(relation, list)` over a relation of scalar
      # members and a list of constants. Held until `size()`, or `==`/`!=` against an empty
      # list, gives it a meaning that needs no element order.
      SetOperation = Struct.new(:kind, :scope, :values)

      # A CEL duration, as a Rational number of seconds.
      Duration = Struct.new(:seconds)

      # `timeSince(timestamp(column))`: the duration from the column's instant to the
      # translation's clock. Held until a comparison against a duration moves it onto the
      # column, as `column <op> now - duration`.
      TimeSince = Struct.new(:timestamp)

      # `timestamp(column) + duration`. Held until a comparison against an instant moves the
      # offset onto the constant side, as `column <op> instant - offset`.
      ShiftedTimestamp = Struct.new(:timestamp, :seconds)

      # `timestamp(column).getFullYear()`. Held until a comparison against a whole number turns
      # it into the instants that bound the year, as `column >= <Jan 1> AND column < <next Jan 1>`.
      TimestampYear = Struct.new(:timestamp)
    end
  end
end

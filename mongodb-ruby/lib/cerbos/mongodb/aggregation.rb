# frozen_string_literal: true

require_relative "errors"
require_relative "operands"
require_relative "regex"
require_relative "timestamp"
require_relative "logic"

module Cerbos
  module MongoDB
    # Aggregation-expression lowering, for everything that has to be evaluated inside +$expr+:
    # arithmetic, conversions, ternaries, +size+, positional reads, and comparisons between two
    # fields.
    #
    # Each operator may also declare a GUARD: the filter that keeps out every document on which
    # the expression cannot be evaluated — where CEL raises and +check()+ denies, while the
    # pipeline would carry on with a null or a wrongly typed value. The enclosing filter walks
    # its operands for guards and ANDs each one alongside itself (see Guards.with_evaluation).
    module Aggregation
      include Operands
      extend Operands

      COMPARISONS = {
        "eq" => "$eq", "ne" => "$ne", "lt" => "$lt", "le" => "$lte", "gt" => "$gt", "ge" => "$gte"
      }.freeze

      VARIADIC = {"and" => "$and", "or" => "$or"}.freeze

      # CEL's double arithmetic, spelled as MongoDB's.
      ARITHMETIC = {"add" => "$add", "sub" => "$subtract", "mult" => "$multiply", "div" => "$divide"}.freeze

      # Operators whose second operand is a lambda, which Logic evaluates rather than guards.
      LAMBDA_OPERATORS = %w[exists exists_one all filter map lambda].freeze

      # Guarded by "the expression is not null": each evaluates to null exactly where CEL raises.
      NOT_NULL_GUARDED = %w[
        string double int size contains startsWith endsWith add sub mult div mod in except
        hierarchy ancestorOf descendentOf overlaps hasIntersection map intersect isSubset
        upperAscii lowerAscii timeSince getFullYear
      ].freeze

      # The comparisons that are orderings: an ordering between two types is an error to CEL,
      # where `==` between two types is false (heterogeneous equality).
      ORDERINGS = %w[lt le gt ge].freeze

      module_function

      # A plan operand as an aggregation expression: a variable becomes a +$field.path+, a
      # value becomes a constant (see #constant), an expression recurses.
      def build(operand, mapper)
        return field_path(operand, mapper) if variable?(operand)
        return constant(operand.value) if value?(operand)
        return build_expression(operand, mapper) if expression?(operand)

        raise InvalidPlanError, "Invalid operand structure"
      end

      # A variable's value. A to-many relation's projected field is a $map over its elements,
      # where the dotted path would skip an element that lacks the field instead of reading it
      # as null, and so shorten the list.
      def field_path(variable, mapper)
        if mapper.opaque?(variable.name)
          raise UnsupportedError,
            "#{variable.name} declares a value_parser, so it stores a type an expression cannot compare with the value CEL sees"
        end

        stored = stored_field_path(variable, mapper)
        mapper.object_ids?(variable.name) ? object_ids_as_hex(stored) : stored
      end

      # +value+ with each ObjectId, itself or an element of it, as the lower-case hex string the
      # application sends CEL. Any other value, a missing one included, is left as it is.
      def object_ids_as_hex(value)
        hex = ->(input) { {"$cond" => [{"$eq" => [{"$type" => input}, "objectId"]}, {"$toString" => input}, input]} }
        {"$let" => {
          "vars" => {"cerbos_oid" => value},
          "in" => {"$cond" => [
            {"$isArray" => "$$cerbos_oid"},
            {"$map" => {"input" => "$$cerbos_oid", "as" => "cerbos_oid_element", "in" => hex.call("$$cerbos_oid_element")}},
            hex.call("$$cerbos_oid")
          ]}
        }}
      end

      def stored_field_path(variable, mapper)
        resolved = mapper.resolve_field(variable.name)
        relation = resolved.relation
        return "$#{resolved.path.join(".")}" unless relation&.type == :many

        field = resolved.path[1]
        return relation_elements(relation, field) if relation.requires_parent
        return "$#{relation.name}" if field.nil?

        {"$map" => {"input" => "$#{relation.name}", "as" => "cerbos_element", "in" => "$$cerbos_element.#{field}"}}
      end

      # The elements of a to-many relation reached through a to-one parent stored as an array
      # (+requires_parent+): the parent's list, or null (a CEL error) where no parent is stored.
      def relation_elements(relation, field)
        parent = relation.requires_parent
        unless relation.name.start_with?("#{parent}.")
          raise UnsupportedError, "A relation's requires_parent must be a prefix of its path"
        end

        child = relation.name.delete_prefix("#{parent}.")
        element = field ? "$$cerbos_element.#{field}" : "$$cerbos_element"
        elements = {"$reduce" => {
          "input" => "$#{parent}",
          "initialValue" => [],
          "in" => {"$concatArrays" => ["$$value", {"$cond" => [
            {"$isArray" => "$$this.#{child}"},
            {"$map" => {"input" => "$$this.#{child}", "as" => "cerbos_element", "in" => element}},
            []
          ]}]}
        }}
        parents = {"$cond" => [{"$isArray" => "$#{parent}"}, "$#{parent}", []]}
        # The parent is stored, and holds the list: a parent without it is a missing attribute.
        stored = {"$and" => [
          {"$gt" => [{"$size" => parents}, 0]},
          {"$allElementsTrue" => [{"$map" => {"input" => parents, "in" => {"$isArray" => "$$this.#{child}"}}}]}
        ]}
        {"$cond" => [stored, elements, nil]}
      end

      # A plan constant as an aggregation expression. Inside $expr a string that starts with `$`
      # is a field path (and `$$` a variable), and an array or a document is evaluated element by
      # element, so `R.attr.a + "q" == "$b"` would compare with the document's own `b` field and
      # return documents the PDP denies. $literal keeps each such constant the value it is.
      def constant(value)
        if value.is_a?(Hash) || (value.is_a?(Array) && value.any? { |element| !comparable_element?(element) })
          raise UnsupportedError,
            "A map constant inside an expression is unsupported: MongoDB compares embedded documents in stored field order, CEL's maps ignore it"
        end
        return {"$literal" => value} if value.is_a?(Array) || (value.is_a?(String) && value.start_with?("$"))
        return {"$toDouble" => value.to_s} if beyond_int64?(value)

        value
      end

      # An integral Float outside int64, which Mongoid narrows to an Integer BSON cannot encode.
      def beyond_int64?(value)
        value.is_a?(Float) && value.finite? && value == value.floor && !Plan::INT64_RANGE.cover?(value.to_i)
      end

      # Each operator built from its operands alone.
      BUILDERS = {
        "add" => :build_add, "mod" => :build_mod, "not" => :build_not, "string" => :build_string,
        "int" => :build_int, "in" => :build_in, "except" => :build_except, "intersect" => :build_intersect,
        "isSubset" => :build_is_subset, "hasIntersection" => :build_has_intersection,
        "getFullYear" => :build_full_year, "duration" => :build_duration, "timeSince" => :build_time_since,
        "hierarchy" => :build_hierarchy, "list" => :build_list, "double" => :build_double, "if" => :build_if,
        "index" => :build_index, "get-field" => :build_get_field, "size" => :build_size,
        "matches" => :build_matches, "timestamp" => :build_timestamp
      }.freeze

      def build_expression(expression, mapper)
        operator = expression.operator
        operands = expression.operands
        assert_exact_int_literals(operator, operands)
        return {VARIADIC.fetch(operator) => operands.map { |op| build(op, mapper) }} if VARIADIC.key?(operator)
        return build_comparison(operator, operands, mapper) if COMPARISONS.key?(operator)
        return send(BUILDERS.fetch(operator), operands, mapper) if BUILDERS.key?(operator)

        case operator
        when "sub", "mult", "div" then build_arithmetic(operator, operands, mapper)
        when "filter" then Logic.filter_value(expression, mapper)
        when "map" then Logic.map_value(expression, mapper)
        when "upperAscii", "lowerAscii" then build_ascii_case(operator, operands, mapper)
        when "ancestorOf" then hierarchy_prefix(operands.map { |op| build(op, mapper) }, :ancestor)
        when "descendentOf" then hierarchy_prefix(operands.map { |op| build(op, mapper) }.reverse, :ancestor)
        when "overlaps" then hierarchy_prefix(operands.map { |op| build(op, mapper) }, :overlaps)
        when "contains" then build_string_predicate(expression, mapper) { |index, _, _| {"$gte" => [index, 0]} }
        when "startsWith" then build_string_predicate(expression, mapper) { |index, _, _| {"$eq" => [index, 0]} }
        when "endsWith" then build_string_predicate(expression, mapper) { |_, receiver, needle| ends_with(receiver, needle) }
        else
          raise UnsupportedError, "Unsupported operator inside aggregation expression: #{operator}"
        end
      end

      def build_comparison(operator, operands, mapper)
        # A timestamp or duration against a value of another CEL type: an ordering is an error
        # (null), and `==` is decided without reading either side.
        if temporal_mismatch?(*operands, mapper)
          return ORDERINGS.include?(operator) ? nil : operator == "ne"
        end
        return operator == "ne" if scalar_against_map?(operator, operands, mapper)

        compare(operator, *operands.map { |op| build(op, mapper) })
      end

      # `==` or `!=` between a map constant and a field that declares a scalar value_type, which
      # never equals a map: the answer is settled without reading the field's value.
      def scalar_against_map?(operator, operands, mapper)
        map = operands.find { |op| value?(op) && op.value.is_a?(Hash) }
        field = operands.find { |op| variable?(op) }
        return false unless map && field && %w[eq ne].include?(operator)

        config = mapper.resolve_config(field.name)
        !config.nil? && !config.value_type.nil? && config.value_type != :object_id && config.value_parser.nil?
      end

      def build_not(operands, mapper)
        {"$not" => [build(operand_at(operands, 0, "not operator requires an operand"), mapper)]}
      end

      def build_list(operands, mapper) = operands.map { |op| build(op, mapper) }

      def build_index(operands, mapper)
        return build_map_lookup(operands, mapper) if map_literal_index?(operands)

        collection, index = constant_index(operands)
        # A negative or fractional position is an error on every document; its guard
        # (index_guard) keeps every document out, so the value the expression stands for is never
        # read. $arrayElemAt would instead count a negative position from the end.
        return nil if index.nil?

        # $arrayElemAt keeps each element's BSON type, so `true` is never `1` here and a null
        # element stays a null value, as it is to CEL.
        {"$arrayElemAt" => [build(collection, mapper), index]}
      end

      # The evaluation guards for every guarded expression below +operand+, outermost first.
      def evaluation_guards(operand, mapper)
        return [] unless expression?(operand)

        guard = guard_for(operand, mapper)
        # A lambda's body reads its own element, and its value (Logic) is already null where
        # the body raises; the collection is guarded where the value is.
        return guard ? [guard] : [] if LAMBDA_OPERATORS.include?(operand.operator)

        if %w[and or].include?(operand.operator)
          absorbing = logic_guard(operand, mapper)
          return [absorbing] if absorbing
        end

        nested = if operand.operator == "if" && operand.operands.length == 3
          branch_guards(operand, mapper)
        else
          operand.operands.flat_map { |child| evaluation_guards(child, mapper) }
        end
        guard ? [guard] + nested : nested
      end

      # CEL's && is false once any operand evaluates to false, whatever the others raise, and ||
      # true once any is true; otherwise every operand must evaluate to a boolean. Nil when an
      # operand's guard is not an $expr, and then every guard applies, which never denies less.
      def logic_guard(expression, mapper)
        decisive = expression.operator == "or"
        operands = expression.operands.map { |child| [evaluation_guards(child, mapper) + read_guards(child, mapper), build(child, mapper)] }
        return nil unless operands.all? { |guards, _| guards.all? { |guard| guard.is_a?(Hash) && guard.keys == ["$expr"] } }

        # Each operand's value where its guards hold and null where it raises, read once: an
        # operand written out per test would double a nested `&&` or `||` at every level.
        values = operands.map { |guards, value|
          guards.empty? ? value : {"$cond" => [{"$and" => guards.map { |guard| guard["$expr"] }}, value, nil]}
        }
        {"$expr" => Logic.decided_or_boolean(values, decisive)}
      end

      # Each attribute +operand+ reads can be read: a nullable one is not null, and a to-one parent
      # is stored. CEL raises otherwise, where the operand's value here would be decided.
      def read_guards(operand, mapper)
        names = Guards.names_outside_bodies(operand).uniq.select { |name| name.start_with?("request.") }
        Logic.variable_oks(names, mapper, []).map { |ok| {"$expr" => ok} }
      end

      # A ternary evaluates only the branch its condition selects, so a branch's guards apply
      # only where it is selected: {$cond: [condition, then-guards, else-guards]} inside $expr.
      # A guard that is not an $expr cannot sit in a $cond, so then every guard applies
      # unconditionally, which denies more than CEL does but never less.
      def branch_guards(expression, mapper)
        condition, then_branch, else_branch = expression.operands
        condition_guards = evaluation_guards(condition, mapper)
        then_guards = evaluation_guards(then_branch, mapper) + read_guards(then_branch, mapper)
        else_guards = evaluation_guards(else_branch, mapper) + read_guards(else_branch, mapper)
        return condition_guards if then_guards.empty? && else_guards.empty?

        branches = [then_guards, else_guards]
        unless branches.flatten.all? { |guard| guard.is_a?(Hash) && guard.keys == ["$expr"] }
          return condition_guards + then_guards + else_guards
        end

        selected = branches.map { |guards| guards.empty? || {"$and" => guards.map { |guard| guard["$expr"] }} }
        condition_guards + [{"$expr" => {"$cond" => [build(condition, mapper), *selected]}}]
      end

      def guard_for(expression, mapper)
        operator = expression.operator
        operands = expression.operands
        return comparison_guard(operator, operands, mapper) if COMPARISONS.key?(operator)

        case operator
        when *NOT_NULL_GUARDED then not_null_guard(expression, mapper)
        when "and", "or", "not"
          # MongoDB reads any value as truthy or falsy, where CEL's logic has no overload for
          # anything but a boolean.
          {"$expr" => {"$and" => operands.map { |op| {"$eq" => [{"$type" => build(op, mapper)}, "bool"]} }}}
        when "if"
          # A ternary over anything but a boolean condition raises in CEL; $cond reads any value
          # as truthy or falsy instead.
          {"$expr" => {"$eq" => [{"$type" => build(operand_at(operands, 0, "if requires a condition"), mapper)}, "bool"]}}
        when "timestamp"
          # A literal is validated at translation time; only a field can fail per document.
          (operands[0] && !value?(operands[0])) ? not_null_guard(expression, mapper) : nil
        when "index" then index_guard(expression, mapper)
        when "get-field" then get_field_guard(operands, mapper)
        when "matches" then matches_guard(operands, mapper)
        end
      end

      def comparison_guard(operator, operands, mapper)
        if temporal_mismatch?(*operands, mapper)
          # No overload: an ordering raises on every document. `==` is false and needs no guard.
          return ORDERINGS.include?(operator) ? {"$expr" => false} : nil
        end
        if ORDERINGS.include?(operator)
          left, right = operands.map { |op| build(op, mapper) }
          return {"$expr" => orderable(left, right)}
        end

        left, right = operands
        return nil if [left, right].any? { |op| op.nil? || (value?(op) && !composite?(op.value)) }
        return nil if scalar_against_map?(operator, operands, mapper)

        {"$expr" => equality_decidable(build(left, mapper), build(right, mapper))}
      end

      def index_guard(expression, mapper)
        operands = expression.operands
        # A key the map literal does not hold is an error to CEL, and null here.
        return not_null_guard(expression, mapper) if map_literal_index?(operands)

        # An out-of-range index is an error to CEL, not a missing value.
        collection_operand, index = constant_index(operands)
        # CEL raises for a negative or fractional list position whatever the document holds.
        return {"$expr" => false} if index.nil?

        collection = build(collection_operand, mapper)
        {"$expr" => {"$cond" => {
          "if" => {"$isArray" => [collection]},
          "then" => {"$gt" => [{"$size" => [collection]}, index]},
          "else" => false
        }}}
      end

      # A field the element lacks is a missing-key error to CEL, and so is a stored null on a
      # field the relation declares nullable; $getField yields missing or null, which a negated
      # comparison would read as unequal.
      def get_field_guard(operands, mapper)
        input, field = operands
        return nil unless input && field && variable?(field)

        value = build_get_field(operands, mapper)
        collection = (expression?(input) && input.operator == "index") ? input.operands[0] : nil
        nullable = collection && variable?(collection) && mapper.nullable?("#{collection.name}.#{field.name}")
        {"$expr" => nullable ? {"$ne" => [{"$ifNull" => [value, nil]}, nil]} : {"$ne" => [{"$type" => value}, "missing"]}}
      end

      def matches_guard(operands, mapper)
        input = operand_at(operands, 0, "matches operator requires an input operand")
        pattern = operands[1]
        # An invalid RE2 pattern raises whatever the document holds.
        return {"$expr" => false} if value?(pattern) && string?(pattern.value) && Regex.translate_or_invalid(pattern.value).nil?

        {"$expr" => {"$eq" => [{"$type" => build(input, mapper)}, "string"]}}
      end

      def not_null_guard(expression, mapper)
        {"$expr" => {"$ne" => [build_expression(expression, mapper), nil]}}
      end

      # CEL overloads `+` on strings and MongoDB does not: `$add` takes numeric and date types
      # only, and the server aborts the whole query rather than returning no documents.
      # `$concat` is the string spelling. A CONSTANT settles which overload it is — CEL has no
      # mixed-type `+`, so one string operand means every operand is a string. Between two field
      # paths there is no constant and the plan carries no field types, so neither spelling can
      # be chosen and the shape is refused.
      def build_add(operands, mapper)
        if operands.any? { |op| value?(op) && string?(op.value) }
          # $concat raises on anything but a string, where CEL has no overload: null instead.
          return with_operands(operands, mapper) { |values|
            {"$cond" => [{"$and" => values.map { |value| {"$eq" => [{"$type" => value}, "string"]} }}, {"$concat" => values}, nil]}
          }
        end
        return build_temporal_arithmetic("add", operands, mapper) if operands.any? { |op| temporal?(op, mapper) }
        # A list operand settles the overload the same way: every operand is a list, and `+`
        # concatenates them in order. A non-list operand is an error to CEL, and null here.
        if operands.any? { |op| list_typed?(op) }
          return with_operands(operands, mapper) { |values|
            {"$cond" => [{"$and" => values.map { |value| {"$isArray" => value} }}, {"$concatArrays" => values}, nil]}
          }
        end

        return build_arithmetic("add", operands, mapper) if operands.any? { |op| int_typed?(op) || value?(op) }

        # No constant settles the overload, so the operands' runtime types do, as they do in
        # CEL: two strings concatenate, two numbers add as doubles, two lists concatenate, and
        # anything else has no overload (null).
        with_operands(operands, mapper) { |values|
          all = ->(check) { {"$and" => values.map { |value| check.call(value) }} }
          {"$switch" => {
            "branches" => [
              {"case" => all.call(->(value) { {"$eq" => [{"$type" => value}, "string"]} }), "then" => {"$concat" => values}},
              {"case" => all.call(->(value) { {"$isNumber" => value} }), "then" => {"$add" => values.map { |value| {"$toDouble" => value} }}},
              {"case" => all.call(->(value) { {"$isArray" => value} }), "then" => {"$concatArrays" => values}}
            ],
            "default" => nil
          }}
        }
      end

      # `needle in list` inside $expr: null (a CEL error) where the list is not an array. $in
      # compares as $eq does, which agrees with CEL's equality for scalars but NaN, which CEL
      # never finds; a map or list needle is null too, since MongoDB compares embedded documents
      # in stored field order where CEL's maps ignore it (which denies where CEL might allow),
      # unless the list is a constant holding only scalars, which no map or list equals.
      def build_in(operands, mapper)
        needle, list = operands
        raise InvalidPlanError, "in requires two operands" unless needle && list
        if variable?(list) && mapper.relation_of(list.name)&.type == :one
          raise UnsupportedError,
            "`in` over a to-one relation tests the related object's keys in CEL, and the adapter has no expression for a subdocument's field names"
        end
        scalar_list = value?(list) && list.value.is_a?(Array) && list.value.none? { |element| composite?(element) }
        composite_needle = scalar_list ? false : nil

        {"$let" => {
          "vars" => {"cerbos_needle" => build(needle, mapper), "cerbos_list" => build(list, mapper)},
          "in" => {"$switch" => {
            "branches" => [
              {"case" => {"$not" => [{"$isArray" => "$$cerbos_list"}]}, "then" => nil},
              {"case" => {"$in" => [{"$type" => "$$cerbos_needle"}, %w[object array]]}, "then" => composite_needle},
              {"case" => {"$eq" => ["$$cerbos_needle", Float::NAN]}, "then" => false}
            ],
            "default" => {"$in" => ["$$cerbos_needle", "$$cerbos_list"]}
          }}
        }}
      end

      # An element a constant list may hold inside $expr: a scalar other than NaN, or a map of
      # one such scalar, whose equality has no field order to disagree on.
      def comparable_element?(element)
        return element.length == 1 && comparable_element?(element.values.first) && !element.values.first.is_a?(Hash) if element.is_a?(Hash)

        !element.is_a?(Array) && !(element.is_a?(Float) && element.nan?)
      end

      # hasIntersection(a, b): some element of +a+ that +b+ contains; null where either is not a
      # list of scalars (see scalar_lists). NaN is never contained in CEL.
      def build_has_intersection(operands, mapper) = contained_elements("hasIntersection", "$anyElementTrue", operands, mapper)

      # Cerbos's `a.isSubset(b)`: every element of +a+ is one +b+ contains, which an empty +a+
      # vacuously is and NaN never is. Null where either is not a list of scalars.
      def build_is_subset(operands, mapper) = contained_elements("isSubset", "$allElementsTrue", operands, mapper)

      # Whether +quantifier+ holds of "+right+ contains it" over the elements of +left+.
      def contained_elements(operator, quantifier, operands, mapper)
        left, right = operands
        raise InvalidPlanError, "#{operator} requires two operands" unless left && right

        scalar_lists(left, right, mapper) {
          {quantifier => [{"$map" => {"input" => "$$cerbos_left", "as" => "cerbos_item", "in" => {"$and" => [
            {"$ne" => ["$$cerbos_item", Float::NAN]},
            {"$in" => ["$$cerbos_item", "$$cerbos_right"]}
          ]}}}]}
        }
      end

      # Cerbos's `a.except(b)`: the elements of +a+, in order and with repeats, that +b+ does not
      # contain. Null (a CEL error) where either is not a list. $in compares as $eq does, which is
      # CEL's equality for scalars but NaN (never contained in CEL); an element that is a list or
      # a map makes the whole value null, since MongoDB compares embedded documents in stored
      # field order (which denies where CEL might allow).
      def build_except(operands, mapper)
        left, right = operands
        raise InvalidPlanError, "except requires two operands" unless left && right

        scalar_lists(left, right, mapper) {
          {"$filter" => {"input" => "$$cerbos_left", "as" => "cerbos_item", "cond" => {"$or" => [
            {"$eq" => ["$$cerbos_item", Float::NAN]},
            {"$not" => [{"$in" => ["$$cerbos_item", "$$cerbos_right"]}]}
          ]}}}
        }
      end

      # Cerbos's `intersect(a, b)`: Cerbos walks the shorter list (the first on a tie) and keeps,
      # in order and with its repeats, each element the other list contains, so
      # `intersect(["x", "x"], ["x", "y", "z"])` is ["x", "x"] and the reverse is ["x"]. Null (a
      # CEL error) where either is not a list, and for a list or map element, as for except().
      def build_intersect(operands, mapper)
        left, right = operands
        raise InvalidPlanError, "intersect requires two operands" unless left && right

        scalar_lists(left, right, mapper) {
          {"$let" => {
            "vars" => {"cerbos_swap" => {"$gt" => [{"$size" => "$$cerbos_left"}, {"$size" => "$$cerbos_right"}]}},
            "in" => {"$filter" => {
              "input" => {"$cond" => ["$$cerbos_swap", "$$cerbos_right", "$$cerbos_left"]},
              "as" => "cerbos_item",
              "cond" => {"$and" => [
                {"$ne" => ["$$cerbos_item", Float::NAN]},
                {"$in" => ["$$cerbos_item", {"$cond" => ["$$cerbos_swap", "$$cerbos_left", "$$cerbos_right"]}]}
              ]}
            }}
          }}
        }
      end

      # Binds +left+ and +right+ to $$cerbos_left and $$cerbos_right, and evaluates the block's
      # expression where both are lists of scalars; null (a CEL error) where either is not a list.
      # A list or map element makes the whole value null too, since MongoDB compares embedded
      # documents in stored field order where CEL's maps ignore it (which denies where CEL might
      # allow). A map constant is never a list, so the value is null on every document.
      def scalar_lists(left, right, mapper)
        return nil if [left, right].any? { |operand| value?(operand) && operand.value.is_a?(Hash) }

        scalars = ->(list) { {"$allElementsTrue" => [{"$map" => {"input" => list, "in" => {"$not" => [{"$in" => [{"$type" => "$$this"}, %w[object array]]}]}}}]} }
        {"$let" => {
          "vars" => {"cerbos_left" => build(left, mapper), "cerbos_right" => build(right, mapper)},
          "in" => {"$cond" => [
            {"$and" => [{"$isArray" => "$$cerbos_left"}, {"$isArray" => "$$cerbos_right"}]},
            {"$cond" => [{"$and" => [scalars.call("$$cerbos_left"), scalars.call("$$cerbos_right")]}, yield, nil]},
            nil
          ]}
        }}
      end

      # CEL's upperAscii() folds a-z only, and lowerAscii() A-Z only, leaving every other
      # character as it is, which is what $toUpper and $toLower do to a string. They also turn a
      # null into "" and a number into its digits, where CEL has no overload: anything but a
      # string is null here.
      def build_ascii_case(operator, operands, mapper)
        input = build(operand_at(operands, 0, "#{operator} requires an operand"), mapper)
        {"$let" => {
          "vars" => {"cerbos_input" => input},
          "in" => {"$cond" => [
            {"$eq" => [{"$type" => "$$cerbos_input"}, "string"]},
            {((operator == "upperAscii") ? "$toUpper" : "$toLower") => "$$cerbos_input"},
            nil
          ]}
        }}
      end

      # getFullYear() of a timestamp, in UTC as CEL reads it without a time zone argument, which
      # is $year's default; null where the timestamp is.
      def build_full_year(operands, mapper)
        unless operands.length == 1 && cel_kind(operands[0], mapper) == :timestamp
          raise UnsupportedError, "getFullYear() is translated only over a timestamp, in UTC"
        end

        of_instant(operands[0], mapper, {"$year" => "$$cerbos_instant"})
      end

      # +value+, which reads $$cerbos_instant, where +operand+ is a date; null where it is not.
      def of_instant(operand, mapper, value)
        {"$let" => {
          "vars" => {"cerbos_instant" => build(operand, mapper)},
          "in" => {"$cond" => [{"$eq" => [{"$type" => "$$cerbos_instant"}, "date"]}, value, nil]}
        }}
      end

      # A duration is carried as its length in milliseconds, the unit $add and $subtract apply to a
      # date and the one the difference of two dates is in. A duration finer than a millisecond
      # has no exact spelling, and is refused as a sub-millisecond timestamp literal is.
      def build_duration(operands, _mapper = nil)
        operand = operand_at(operands, 0, "duration requires an operand")
        raise UnsupportedError, "duration() is translated only over a constant string" unless value?(operand) && string?(operand.value)

        Timestamp.duration_milliseconds(operand.value) or raise UnsupportedError,
          "duration #{operand.value.inspect} is not a millisecond-exact duration in CEL's range: a BSON " \
          "date carries milliseconds, so a finer duration has no exact spelling"
      end

      # timeSince() is relative to the clock of whoever evaluates it, so it is read from the
      # server's own $$NOW at query time, in milliseconds like every duration here.
      def build_time_since(operands, mapper)
        operand = operand_at(operands, 0, "timeSince requires an operand")
        unless cel_kind(operand, mapper) == :timestamp
          raise UnsupportedError, "timeSince() is translated only over a timestamp"
        end

        of_instant(operand, mapper, {"$subtract" => ["$$NOW", "$$cerbos_instant"]})
      end

      # timestamp ± duration, timestamp - timestamp and duration ± duration, with a timestamp as a
      # BSON date and a duration as its milliseconds. A timestamp computed outside CEL's range is
      # an error to CEL, and null here. CEL has no other overload of `+` or `-` on these types.
      def build_temporal_arithmetic(operator, operands, mapper)
        kinds = operands.map { |op| cel_kind(op, mapper) }
        result = temporal_result(operator, kinds)
        if result.nil?
          raise UnsupportedError,
            "#{operator} over #{kinds.map { |kind| kind || "an untyped operand" }.join(" and ")}: CEL's " \
            "only temporal overloads are timestamp ± duration, timestamp - timestamp and duration ± duration"
        end

        with_operands(operands, mapper) { |values|
          typed = values.zip(kinds).map { |value, kind|
            (kind == :timestamp) ? {"$eq" => [{"$type" => value}, "date"]} : {"$isNumber" => value}
          }
          computed = {ARITHMETIC.fetch(operator) => values}
          if result == :timestamp
            computed = {"$let" => {
              "vars" => {"cerbos_instant" => computed},
              "in" => {"$cond" => [
                {"$and" => [{"$gte" => ["$$cerbos_instant", Timestamp::MIN]}, {"$lte" => ["$$cerbos_instant", Timestamp::MAX]}]},
                "$$cerbos_instant",
                nil
              ]}
            }}
          end
          {"$cond" => [{"$and" => typed}, computed, nil]}
        }
      end

      # The CEL type of a temporal `+` or `-`, or nil where CEL has no such overload.
      def temporal_result(operator, kinds)
        case [operator, *kinds]
        when ["add", :timestamp, :duration], ["add", :duration, :timestamp], ["sub", :timestamp, :duration] then :timestamp
        when ["sub", :timestamp, :timestamp], ["add", :duration, :duration], ["sub", :duration, :duration] then :duration
        end
      end

      # The CEL type +operand+ evaluates to, as far as the plan and the mapper settle it: a
      # constant's own, a field's declared value_type (a :date_time field is the string the
      # application sends), and the result type of an operator that has one. Nil where the plan
      # does not say.
      def cel_kind(operand, mapper)
        if value?(operand)
          value = operand.value
          return :string if string?(value)
          return :bool if boolean?(value)

          return number?(value) ? :number : nil
        end
        if variable?(operand)
          return {string: :string, date_time: :string, object_id: :string, number: :number, boolean: :bool}[mapper.value_type(operand.name)]
        end
        return nil unless expression?(operand)

        case operand.operator
        when "timestamp" then :timestamp
        when "duration", "timeSince" then :duration
        when "add", "sub" then temporal_result(operand.operator, operand.operands.map { |op| cel_kind(op, mapper) })
        when "upperAscii", "lowerAscii", "string" then :string
        when "int", "double", "size", "getFullYear" then :number
        end
      end

      def temporal?(operand, mapper) = %i[timestamp duration].include?(cel_kind(operand, mapper))

      # A date field compared bare, which is refused whatever form the filter takes. A null
      # constant asks only whether the field is stored, which a Date still says.
      def assert_no_bare_date(operands, mapper)
        return unless operands.any? { |op| variable?(op) && mapper.value_type(op.name) == :date_time }
        return if operands.any? { |op| value?(op) && op.value.nil? }

        raise FinalUnsupportedError,
          "Bare temporal field comparison cannot preserve CEL string comparison: stored Dates " \
          "discard the original lexical spelling; compare timestamp(...) values instead"
      end

      # Whether a comparison sets a timestamp or a duration against a value of another known CEL
      # type. An ordering between them has no overload, which raises; `==` between them is false.
      # MongoDB would instead order a date against a string by BSON type, and a duration (a
      # number of milliseconds) against any number.
      def temporal_mismatch?(left, right, mapper)
        return false if left.nil? || right.nil?

        kinds = [cel_kind(left, mapper), cel_kind(right, mapper)]
        return false if kinds.include?(nil) || kinds.uniq.length == 1

        kinds.any? { |kind| %i[timestamp duration].include?(kind) }
      end

      # Whether +operand+ is a list the plan settles as one: a list constant or constructor, a
      # ternary whose branches are both lists, a `+` with a list operand, or a list function.
      def list_typed?(operand)
        return operand.value.is_a?(Array) if value?(operand)
        return false unless expression?(operand)

        case operand.operator
        when "list", "intersect", "except", "filter", "map" then true
        when "add" then operand.operands.any? { |op| list_typed?(op) }
        when "if" then operand.operands.length == 3 && operand.operands.drop(1).all? { |op| list_typed?(op) }
        else false
        end
      end

      def map_literal_index?(operands)
        collection, key = operands
        value?(collection) && collection.value.is_a?(Hash) && !key.nil?
      end

      # A map literal indexed by a key the document supplies (`{"a": "X"}[R.attr.k]`): the value
      # under that key, or null, CEL's no-such-key error, where the map holds none. A key of
      # another type than string is never one of the map's keys. Only a map of scalars other than
      # null and NaN is read this way: a null value could not be told from the error.
      def build_map_lookup(operands, mapper)
        map, key = operands
        entries = map.value
        unless entries.values.all? { |value| !value.nil? && !value.is_a?(Hash) && comparable_element?(value) }
          raise UnsupportedError,
            "A map literal is indexed only when every value is a scalar other than null and NaN: a " \
            "null value reads as the missing key's error"
        end
        return nil if entries.empty?

        {"$let" => {
          "vars" => {"cerbos_key" => build(key, mapper)},
          "in" => {"$switch" => {
            "branches" => entries.map { |name, value| {"case" => {"$eq" => ["$$cerbos_key", constant(name)]}, "then" => constant(value)} },
            "default" => nil
          }}
        }}
      end

      # Cerbos's hierarchy(): the segments of a string split on the separator ("." when none is
      # given; an empty one splits into code points, as Go's strings.Split does), or a list of
      # strings as it is. Anything else is null (a CEL error).
      def build_hierarchy(operands, mapper)
        path, separator = operands
        raise InvalidPlanError, "hierarchy requires a path" if path.nil?
        if separator && !(value?(separator) && string?(separator.value))
          raise UnsupportedError, "hierarchy separator must be a string constant"
        end

        delimiter = separator ? separator.value : "."
        split = if delimiter.empty?
          {"$map" => {"input" => {"$range" => [0, {"$strLenCP" => "$$cerbos_path"}]}, "in" => {"$substrCP" => ["$$cerbos_path", "$$this", 1]}}}
        else
          {"$split" => ["$$cerbos_path", constant(delimiter)]}
        end
        branches = [{"case" => {"$eq" => [{"$type" => "$$cerbos_path"}, "string"]}, "then" => split}]
        if separator.nil?
          every_string = {"$allElementsTrue" => [{"$map" => {"input" => "$$cerbos_path", "in" => {"$eq" => [{"$type" => "$$this"}, "string"]}}}]}
          branches << {"case" => {"$and" => [{"$isArray" => "$$cerbos_path"}, every_string]}, "then" => "$$cerbos_path"}
        end
        {"$let" => {"vars" => {"cerbos_path" => build(path, mapper)}, "in" => {"$switch" => {"branches" => branches, "default" => nil}}}}
      end

      # ancestorOf (the second strictly longer, starting with the first) and overlaps (the shorter
      # starting the longer) between two hierarchies; null where either is not one.
      def hierarchy_prefix(hierarchies, relation)
        first, second = hierarchies
        raise InvalidPlanError, "a hierarchy comparison requires two operands" unless first && second

        starts = ->(short, long) {
          {"$cond" => [{"$eq" => [{"$size" => short}, 0]}, true, {"$eq" => [{"$slice" => [long, {"$size" => short}]}, short]}]}
        }
        compared = if relation == :ancestor
          {"$and" => [{"$gt" => [{"$size" => "$$cerbos_second"}, {"$size" => "$$cerbos_first"}]}, starts.call("$$cerbos_first", "$$cerbos_second")]}
        else
          {"$cond" => [
            {"$lte" => [{"$size" => "$$cerbos_first"}, {"$size" => "$$cerbos_second"}]},
            starts.call("$$cerbos_first", "$$cerbos_second"),
            starts.call("$$cerbos_second", "$$cerbos_first")
          ]}
        end
        {"$let" => {
          "vars" => {"cerbos_first" => first, "cerbos_second" => second},
          "in" => {"$cond" => [{"$and" => [{"$isArray" => "$$cerbos_first"}, {"$isArray" => "$$cerbos_second"}]}, compared, nil]}
        }}
      end

      # A CEL comparison inside $expr. MongoDB orders NaN below every number and equal to itself,
      # where every CEL comparison with NaN is false but `!=`, which is true. Two lists are equal
      # element by element, so NaN inside them is compared the same way (see equality_decidable
      # for the lists and maps that are not compared at all).
      def compare(operator, left, right)
        unordered = %w[eq ne].include?(operator)
        scalar = {COMPARISONS.fetch(operator) => ["$$left", "$$right"]}
        if unordered
          # Every array operator reads an operand that is an array on any document: MongoDB 9
          # folds a constant operand before $cond would skip the branch.
          lists = ->(variable) { {"$cond" => [{"$isArray" => variable}, variable, []]} }
          equal = {"$cond" => [
            {"$and" => [{"$isArray" => "$$left"}, {"$isArray" => "$$right"}]},
            {"$and" => [
              {"$eq" => [{"$size" => lists.call("$$left")}, {"$size" => lists.call("$$right")}]},
              {"$allElementsTrue" => [{"$map" => {
                "input" => {"$zip" => {"inputs" => [lists.call("$$left"), lists.call("$$right")]}},
                "as" => "cerbos_pair",
                "in" => {"$and" => [
                  {"$ne" => [{"$arrayElemAt" => ["$$cerbos_pair", 0]}, Float::NAN]},
                  {"$eq" => [{"$arrayElemAt" => ["$$cerbos_pair", 0]}, {"$arrayElemAt" => ["$$cerbos_pair", 1]}]}
                ]}
              }}]}
            ]},
            {"$eq" => ["$$left", "$$right"]}
          ]}
          scalar = (operator == "eq") ? equal : {"$not" => [equal]}
        end
        {"$let" => {
          "vars" => {"left" => left, "right" => right},
          "in" => {"$cond" => [
            {"$or" => [{"$eq" => ["$$left", Float::NAN]}, {"$eq" => ["$$right", Float::NAN]}]},
            operator == "ne",
            scalar
          ]}
        }}
      end

      # Whether MongoDB's equality can decide CEL's between +left+ and +right+: not between two
      # maps (MongoDB compares embedded documents in stored field order, CEL ignores it), nor
      # between two lists where either holds a list or a map. Those are kept out under either
      # polarity, which denies where CEL might allow.
      def equality_decidable(left, right)
        composite = ->(list) {
          {"$anyElementTrue" => [{"$map" => {"input" => {"$cond" => [{"$isArray" => list}, list, []]}, "in" => {"$in" => [{"$type" => "$$this"}, %w[object array]]}}}]}
        }
        {"$let" => {
          "vars" => {"left" => left, "right" => right},
          "in" => {"$not" => [{"$or" => [
            {"$and" => [{"$eq" => [{"$type" => "$$left"}, "object"]}, {"$eq" => [{"$type" => "$$right"}, "object"]}]},
            {"$and" => [
              {"$isArray" => "$$left"},
              {"$isArray" => "$$right"},
              {"$or" => [composite.call("$$left"), composite.call("$$right")]}
            ]}
          ]}]}
        }}
      end

      # Whether CEL can order +left+ against +right+ at all: two numbers, two strings, two
      # booleans or two timestamps. Anything else is a no-such-overload error, which denies under
      # either polarity, where MongoDB orders every pair of BSON types. cel-go answers an ordering
      # whose left side is NaN false whatever the right side is, and one whose right side is NaN
      # false when the left side is a number, a string, a boolean or a timestamp; it raises for
      # null, a list or a map on the left.
      def orderable(left, right)
        {"$let" => {
          "vars" => {"left" => left, "right" => right},
          "in" => {"$or" => [
            {"$eq" => ["$$left", Float::NAN]},
            {"$and" => [
              {"$eq" => ["$$right", Float::NAN]},
              {"$in" => [{"$type" => "$$left"}, %w[double int long decimal string bool date]]}
            ]},
            {"$and" => [{"$isNumber" => "$$left"}, {"$isNumber" => "$$right"}]},
            {"$and" => [
              {"$eq" => [{"$type" => "$$left"}, {"$type" => "$$right"}]},
              {"$in" => [{"$type" => "$$left"}, %w[string bool date]]}
            ]}
          ]}
        }}
      end

      # Binds each operand to a variable (+$$operand0+, ...) so an expression can read it more
      # than once without building it twice.
      def with_operands(operands, mapper)
        names = operands.each_index.map { |index| "operand#{index}" }
        {"$let" => {
          "vars" => names.zip(operands.map { |op| build(op, mapper) }).to_h,
          "in" => yield(names.map { |name| "$$#{name}" })
        }}
      end

      # CEL arithmetic over doubles: every attribute number reaches CEL as a double, and a plan
      # literal is read as the double it was spelled as (an int literal beside an attribute is a
      # planner divergence the corpus declares). MongoDB keeps an int an int, so int 0 times -1 is
      # 0 where CEL's double is -0.0, and 1 over that is +Infinity where CEL's is -Infinity; so
      # every operand is converted with $toDouble first. A non-number operand is an error to CEL
      # and null here (MongoDB would abort the query instead), which the expression's not-null
      # guard keeps out.
      #
      # Division is IEEE 754's, which $divide is except by zero, where it aborts the query: x / 0
      # is NaN when x is NaN or zero, and otherwise an infinity whose sign is x's, flipped by a
      # negative zero divisor ($toString spells -0.0 "-0").
      #
      # Arithmetic over a CEL int is int arithmetic instead (build_int_arithmetic).
      def build_arithmetic(operator, operands, mapper)
        return build_temporal_arithmetic(operator, operands, mapper) if operands.any? { |op| temporal?(op, mapper) }
        return build_int_arithmetic(operator, operands, mapper) if operands.any? { |op| int_typed?(op) }

        with_operands(operands, mapper) { |values|
          doubles = values.map { |value| {"$toDouble" => value} }
          result = if operator == "div"
            numerator, denominator = doubles
            divisor = operands[1]
            if value?(divisor) && number?(divisor.value)
              divisor.value.zero? ? divide_by_zero(numerator, denominator, divisor.value) : {"$divide" => doubles}
            else
              {"$cond" => [{"$eq" => [denominator, 0]}, divide_by_zero(numerator, denominator), {"$divide" => doubles}]}
            end
          else
            {ARITHMETIC.fetch(operator) => doubles}
          end
          {"$cond" => [{"$and" => values.map { |value| {"$isNumber" => value} }}, result, nil]}
        }
      end

      # A constant denominator's sign is settled here rather than read back from the server:
      # Mongoid's leg does not keep the sign of a -0.0 literal.
      def divide_by_zero(numerator, denominator, constant = nil)
        negative_zero = if constant.nil?
          {"$eq" => [{"$toString" => denominator}, "-0"]}
        else
          (1.0 / constant.to_f).negative?
        end
        {"$cond" => [
          {"$or" => [{"$eq" => [numerator, Float::NAN]}, {"$eq" => [numerator, 0]}]},
          Float::NAN,
          {"$cond" => [{"$eq" => [{"$lt" => [numerator, 0]}, negative_zero]}, Float::INFINITY, -Float::INFINITY]}
        ]}
      end

      # CEL's `%` is integer-only: it has no double overload, and every number a resource
      # attribute carries reaches CEL as a double, so `R.attr.x % 2` is a no-such-overload error
      # that denies the document under either polarity, where $mod computes a floating remainder.
      def build_mod(operands, mapper)
        return nil unless operands.any? { |op| int_typed?(op) }

        build_int_arithmetic("mod", operands, mapper)
      end

      def build_string(operands, mapper)
        operand = operand_at(operands, 0, "string conversion requires an operand")
        if renders_untyped_integral_constant?(operand)
          raise UnsupportedError,
            "string() over an integral constant whose int or double type the plan does not carry: " \
            "CEL renders the int 1000000 as \"1000000\" and the double as \"1e+06\", and the plan " \
            "ships both as the same bare number"
        end

        input = build(operand, mapper)
        # A CEL int renders in plain decimal, which $toString of a long is.
        return {"$cond" => [{"$isNumber" => input}, {"$toString" => input}, nil]} if int_typed?(operand)

        {"$switch" => {
          "branches" => [
            {"case" => {"$in" => [{"$type" => input}, %w[int long double decimal]]},
             "then" => cel_double_to_string({"$toDouble" => input})},
            {"case" => {"$in" => [{"$type" => input}, %w[string bool]]}, "then" => {"$toString" => input}}
          ],
          "default" => nil
        }}
      end

      # Whether string() over the operand could render a numeric constant, bare or as a ternary
      # branch, whose int or double type the plan dropped: the plan ships 1000000 and 1000000.0
      # alike. Only an integral magnitude of 1e6 or more renders differently, since Go's shortest
      # %g switches a double to an exponent there ("1e+06") while an int stays plain decimal.
      def renders_untyped_integral_constant?(operand)
        if value?(operand)
          return number?(operand.value) && integral?(operand.value) && operand.value.abs >= 1_000_000
        end
        return false unless expression_with?(operand, "if")
        # A branch CEL types int fixes the ternary's type, and so every literal branch's.
        return false if int_typed?(operand)

        operand.operands.drop(1).any? { |branch| renders_untyped_integral_constant?(branch) }
      end

      # CEL's string() of a double: every attribute number reaches CEL as a double, which cel-go
      # prints as Go's shortest %g (strconv.FormatFloat(d, 'g', -1, 64)). $toString agrees with
      # it (shortest digits, e+XX/e-XX exponents, -0, NaN) except in two places: it keeps fixed
      # notation up to an exponent of 15 where Go switches at 6 ("1000000" for "1e+06"), and it
      # spells the infinities "Infinity" where Go spells them "+Inf" and "-Inf". Both are
      # rewritten here; for 1e6 <= |d| < 1e16 the fixed form holds exactly the shortest digits,
      # so moving the point is enough.
      def cel_double_to_string(double)
        exponent_form = {"$let" => {
          "vars" => {"fixed" => {"$toString" => {"$abs" => "$$d"}}},
          "in" => {"$let" => {
            "vars" => {
              "point" => {"$indexOfCP" => ["$$fixed", "."]},
              "digits" => {"$rtrim" => {
                "input" => {"$replaceAll" => {"input" => "$$fixed", "find" => ".", "replacement" => ""}},
                "chars" => "0"
              }}
            },
            "in" => {"$let" => {
              "vars" => {"exponent" => {"$subtract" => [
                {"$cond" => [{"$eq" => ["$$point", -1]}, {"$strLenCP" => "$$fixed"}, "$$point"]}, 1
              ]}},
              "in" => {"$concat" => [
                {"$cond" => [{"$lt" => ["$$d", 0]}, "-", ""]},
                {"$substrCP" => ["$$digits", 0, 1]},
                {"$cond" => [
                  {"$gt" => [{"$strLenCP" => "$$digits"}, 1]},
                  {"$concat" => [".", {"$substrCP" => ["$$digits", 1, {"$strLenCP" => "$$digits"}]}]},
                  ""
                ]},
                "e+",
                {"$cond" => [{"$lt" => ["$$exponent", 10]}, "0", ""]},
                {"$toString" => "$$exponent"}
              ]}
            }}
          }}
        }}
        {"$let" => {
          "vars" => {"d" => double},
          "in" => {"$switch" => {
            "branches" => [
              {"case" => {"$eq" => ["$$d", Float::INFINITY]}, "then" => "+Inf"},
              {"case" => {"$eq" => ["$$d", -Float::INFINITY]}, "then" => "-Inf"},
              {"case" => {"$and" => [{"$gte" => [{"$abs" => "$$d"}, 1e6]}, {"$lt" => [{"$abs" => "$$d"}, 1e16]}]},
               "then" => exponent_form}
            ],
            "default" => {"$toString" => "$$d"}
          }}
        }}
      end

      # int() as cel-go converts: a number truncates toward zero, and raises outside
      # (-2^63, 2^63), NaN and the infinities included; a string must be a whole base-10 int64,
      # an optional sign then ASCII digits and nothing else. The number is read as the double
      # CEL receives. Anything else raises, and is null here, which the not-null guard keeps out.
      # $convert on its own would parse a numeric prefix and round.
      def build_int(operands, mapper)
        truncated = {"$let" => {
          "vars" => {"double" => {"$toDouble" => "$$input"}},
          "in" => {"$cond" => [
            {"$and" => [{"$gt" => ["$$double", {"$multiply" => [two_to_the_63, -1]}]}, {"$lt" => ["$$double", two_to_the_63]}]},
            {"$toLong" => {"$trunc" => ["$$double"]}},
            nil
          ]}
        }}
        convert(operand_at(operands, 0, "int conversion requires an operand"), mapper, truncated, '^[+-]?[0-9]+\\z', "long")
      end

      # A conversion of a number (+number+, over $$input) or of a string matching +pattern+
      # ($convert to +type+); null for anything else.
      def convert(operand, mapper, number, pattern, type)
        {"$let" => {
          "vars" => {"input" => build(operand, mapper)},
          "in" => {"$switch" => {
            "branches" => [
              {"case" => {"$isNumber" => "$$input"}, "then" => number},
              {"case" => {"$eq" => [{"$type" => "$$input"}, "string"]}, "then" => {"$cond" => [
                {"$regexMatch" => {"input" => "$$input", "regex" => pattern}},
                {"$convert" => {"input" => "$$input", "to" => type, "onError" => nil, "onNull" => nil}},
                nil
              ]}}
            ],
            "default" => nil
          }}
        }}
      end

      # double() as cel-go converts: a number as itself, and a string that is a decimal
      # floating-point literal. Go's ParseFloat also reads "Inf", "NaN" and hexadecimal forms,
      # which this refuses to guess at: such a string is null here, and denied, where CEL might
      # allow. A literal beyond the double range raises in CEL and is null here too.
      def build_double(operands, mapper)
        convert(
          operand_at(operands, 0, "double conversion requires an operand"), mapper,
          {"$toDouble" => "$$input"}, '^[+-]?([0-9]+(\\.[0-9]*)?|\\.[0-9]+)([eE][+-]?[0-9]+)?\\z', "double"
        )
      end

      # 2^63 as a double, built on the server: an integral Float literal beyond int64 would be
      # narrowed to an Integer BSON cannot encode on Mongoid's way through.
      def two_to_the_63 = {"$toDouble" => "9223372036854775808"}
      INT64_MIN = -9_223_372_036_854_775_808

      # The operators whose value is a CEL int.
      INT_VALUED = %w[int size mod getFullYear].freeze

      # Whether CEL types +operand+ int: int(), size(), `%`, getFullYear(), and arithmetic or a
      # ternary over one.
      # CEL's checker then types every literal beside it int too, since int never meets double
      # in a well-typed expression.
      def int_typed?(operand)
        return false unless expression?(operand)

        case operand.operator
        when *INT_VALUED then true
        when *ARITHMETIC.keys then operand.operands.any? { |child| int_typed?(child) }
        when "if" then operand.operands.drop(1).any? { |child| int_typed?(child) }
        else false
        end
      end

      # Whether +operand+ may stand beside a CEL int: an int-typed expression, a numeric literal,
      # or a ternary whose branches all are, which CEL's checker types int beside an int.
      def int_operand?(operand)
        return true if int_typed?(operand) || (value?(operand) && number?(operand.value))

        expression?(operand) && operand.operator == "if" && operand.operands.drop(1).all? { |branch| int_operand?(branch) }
      end

      # CEL int arithmetic over int64. A literal beside an int is an int; an attribute beside
      # one is a double, which has no overload with an int, so the whole expression raises and
      # is null here. Overflow raises in CEL, where MongoDB widens a long to a double; division
      # and `%` by zero raise; division truncates toward zero, spelled exactly as
      # (n - n % d) / d while both are within 2^53 and null (denied) beyond.
      def build_int_arithmetic(operator, operands, mapper)
        return nil unless operands.all? { |op| int_operand?(op) }

        operands.each do |op|
          next unless value?(op) && !integral?(op.value)

          raise UnsupportedError, "A fractional literal beside a CEL int does not type-check"
        end

        with_operands(operands, mapper) { |values|
          longs = values.map { |value| {"$toLong" => value} }
          result = case operator
          when "div", "mod"
            numerator, denominator = longs
            invalid = if operator == "div"
              {"$or" => [
                {"$eq" => [denominator, 0]},
                {"$gt" => [{"$abs" => numerator}, SAFE_INTEGER]},
                {"$gt" => [{"$abs" => denominator}, SAFE_INTEGER]}
              ]}
            else
              {"$or" => [{"$eq" => [denominator, 0]}, {"$and" => [{"$eq" => [numerator, INT64_MIN]}, {"$eq" => [denominator, -1]}]}]}
            end
            quotient = if operator == "div"
              {"$toLong" => {"$divide" => [{"$subtract" => [numerator, {"$mod" => [numerator, denominator]}]}, denominator]}}
            else
              {"$mod" => [numerator, denominator]}
            end
            {"$cond" => [invalid, nil, quotient]}
          else
            computed = {ARITHMETIC.fetch(operator) => longs}
            {"$let" => {"vars" => {"long" => computed}, "in" => {"$cond" => [{"$eq" => [{"$type" => "$$long"}, "long"]}, "$$long", nil]}}}
          end
          # A ternary typed int by one branch can select an attribute in the other, which reaches
          # CEL as a double and has no overload with an int. Which branch is an int is settled by
          # the plan, not by the stored BSON type: a driver may store an integral double as an int.
          typed = values.zip(operands).map { |value, op| {"$and" => [{"$isNumber" => value}, int_selected(op, mapper)]} }
          {"$cond" => [{"$and" => typed}, result, nil]}
        }
      end

      SAFE_INTEGER = 9_007_199_254_740_992

      # A literal beside a CEL int is an int, which the plan carries as a double: from 2^53 a
      # double cannot hold the int the policy wrote, so the comparison or arithmetic is refused.
      def assert_exact_int_literals(operator, operands)
        return unless COMPARISONS.key?(operator) || ARITHMETIC.key?(operator) || %w[mod in].include?(operator)
        return unless operands.any? { |op| int_typed?(op) }

        literals = operands.select { |op| value?(op) }.flat_map { |op| Array(op.value) }
        return unless literals.any? { |value| number?(value) && value.to_f.finite? && value.abs >= SAFE_INTEGER }

        raise UnsupportedError,
          "An int literal of 2^53 or more: the plan carries every number as a double, which cannot hold it exactly"
      end

      # Whether +operand+ evaluates to a CEL int (or is a numeric literal beside one), as an
      # aggregation boolean: int(), size() and `%` are ints, arithmetic is an int when every
      # operand is, a ternary when the branch it selects is, and an attribute never is.
      def int_selected(operand, mapper)
        return number?(operand.value) if value?(operand)
        return false unless expression?(operand)

        case operand.operator
        when *INT_VALUED then true
        when *ARITHMETIC.keys
          parts = operand.operands.map { |op| int_selected(op, mapper) }
          return false if parts.include?(false)

          parts -= [true]
          parts.empty? || {"$and" => parts}
        when "if"
          condition, then_branch, else_branch = operand.operands
          return false unless condition && then_branch && else_branch

          branches = [int_selected(then_branch, mapper), int_selected(else_branch, mapper)]
          return branches.first if branches.uniq.length == 1 && [true, false].include?(branches.first)

          {"$cond" => [build(condition, mapper), *branches]}
        else false
        end
      end

      def build_if(operands, mapper)
        condition, then_operand, else_operand = operands
        raise InvalidPlanError, "if operator requires three operands" unless condition && then_operand && else_operand

        {"$cond" => {
          "if" => build(condition, mapper),
          "then" => build(then_operand, mapper),
          "else" => build(else_operand, mapper)
        }}
      end

      def build_get_field(operands, mapper)
        input, field = operands
        raise InvalidPlanError, "get-field requires an input and a field name" unless input && field && variable?(field)

        {"$getField" => {"field" => field.name, "input" => build(input, mapper)}}
      end

      def build_size(operands, mapper)
        operand = operand_at(operands, 0, "size operator requires an operand")
        if variable?(operand) && mapper.value_type(operand.name) == :date_time
          raise UnsupportedError, "size() of a timestamp attribute measures the string CEL is sent, which a stored Date discards"
        end
        # $size for an array, $strLenCP for a string, and null — an error to CEL — otherwise. A
        # relation reached through a parent array (field_path) is already the one parent's list,
        # or null where no parent is stored: an absent to-one parent is UNKNOWN, not 0 (#309).
        {"$let" => {
          "vars" => {"cerbos_sized" => build(operand, mapper)},
          "in" => {"$cond" => [
            {"$isArray" => "$$cerbos_sized"},
            {"$size" => "$$cerbos_sized"},
            {"$cond" => [{"$eq" => [{"$type" => "$$cerbos_sized"}, "string"]}, {"$strLenCP" => "$$cerbos_sized"}, nil]}
          ]}
        }}
      end

      def build_matches(operands, mapper)
        input, pattern = operands
        unless input && pattern && value?(pattern) && string?(pattern.value)
          raise InvalidPlanError, "matches operator requires two operands"
        end

        translated = Regex.translate_or_invalid(pattern.value)
        # An invalid RE2 pattern raises in CEL; its guard (guard_for) keeps every document out.
        return nil if translated.nil?

        {"$regexMatch" => {"input" => build(input, mapper), "regex" => constant(translated)}}
      end

      # contains/startsWith/endsWith over two strings; null (an error to CEL) otherwise.
      def build_string_predicate(expression, mapper)
        receiver_operand, needle_operand = expression.operands
        raise InvalidPlanError, "#{expression.operator} requires two operands" unless receiver_operand && needle_operand

        receiver = build(receiver_operand, mapper)
        needle = build(needle_operand, mapper)
        {"$cond" => [
          {"$and" => [
            {"$eq" => [{"$type" => receiver}, "string"]},
            {"$eq" => [{"$type" => needle}, "string"]}
          ]},
          yield({"$indexOfCP" => [receiver, needle]}, receiver, needle),
          nil
        ]}
      end

      def ends_with(receiver, needle)
        receiver_length = {"$strLenCP" => receiver}
        needle_length = {"$strLenCP" => needle}
        {"$cond" => {
          "if" => {"$gte" => [receiver_length, needle_length]},
          "then" => {"$eq" => [
            {"$substrCP" => [receiver, {"$subtract" => [receiver_length, needle_length]}, needle_length]},
            needle
          ]},
          "else" => false
        }}
      end

      def build_timestamp(operands, mapper)
        operand = operand_at(operands, 0, "timestamp operator requires an operand")
        if value?(operand)
          instant = Timestamp.parse(operand.value)
          if instant.nil?
            raise InvalidPlanError,
              "timestamp value must be a millisecond-exact RFC 3339 instant in the CEL range"
          end

          return instant
        end
        timestamp_conversion(build(operand, mapper))
      end

      # A field as a CEL timestamp: a stored date as-is, an RFC 3339 string converted, anything
      # else — including an instant outside CEL's range — null.
      def timestamp_conversion(input)
        converted = {"$cond" => {
          "if" => {"$eq" => [{"$type" => input}, "date"]},
          "then" => input,
          "else" => {"$cond" => {
            "if" => {"$cond" => {
              "if" => {"$eq" => [{"$type" => input}, "string"]},
              "then" => {"$regexMatch" => {"input" => input, "regex" => Timestamp::RFC3339_MONGO}},
              "else" => false
            }},
            "then" => {"$convert" => {"input" => input, "to" => "date", "onError" => nil, "onNull" => nil}},
            "else" => nil
          }}
        }}
        {"$let" => {
          "vars" => {"converted" => converted},
          "in" => {"$cond" => {
            "if" => {"$and" => [
              {"$ne" => ["$$converted", nil]},
              {"$gte" => ["$$converted", Timestamp::MIN]},
              {"$lte" => ["$$converted", Timestamp::MAX]}
            ]},
            "then" => "$$converted",
            "else" => nil
          }}
        }}
      end

      # The position of an index expression: a non-negative Integer, or nil for a numeric
      # constant CEL can never index with (negative, or fractional: cel-go accepts a double
      # position only when it is integral), which raises on every document.
      #
      # @return [Array(Plan node, Integer or nil)]
      def constant_index(operands)
        collection, index = operands
        raise InvalidPlanError, "index operator requires two operands" unless collection && index
        unless value?(index) && number?(index.value)
          raise UnsupportedError, "index operator requires a numeric constant position"
        end

        position = index.value
        # No stored array reaches 2^31 elements, and $arrayElemAt takes only an int32 position.
        return [collection, nil] if !integral?(position) || position.negative? || position > 2**31 - 1

        [collection, position.to_i]
      end
    end
  end
end

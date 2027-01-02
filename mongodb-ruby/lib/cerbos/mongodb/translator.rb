# frozen_string_literal: true

require_relative "aggregation"
require_relative "errors"
require_relative "guards"
require_relative "hierarchy"
require_relative "logic"
require_relative "mapper"
require_relative "operands"
require_relative "plan"
require_relative "presence"
require_relative "regex"
require_relative "timestamp"

module Cerbos
  module MongoDB
    # Translates a CONDITIONAL plan's condition into a MongoDB query filter.
    #
    # One instance per call. +scope+ records whether the walk is inside a collection macro's
    # lambda, where only the iteration variable can be expressed per element.
    class Translator
      include Operands

      Scope = Struct.new(:variable) do
        def collection? = !variable.nil?
      end
      ROOT = Scope.new(nil).freeze

      NULL_REPRESENTATIONS = %i[explicit omitted].freeze

      # Operators whose second operand is a lambda that binds an iteration variable.
      LAMBDA_BINDING = Guards::LAMBDA_BINDING

      # The macros that answer a boolean.
      QUANTIFIERS = %w[exists all exists_one].freeze

      # `value OP field` is `field MIRROR(OP) value`.
      MIRRORED = {"eq" => "eq", "ne" => "ne", "lt" => "gt", "le" => "ge", "gt" => "lt", "ge" => "le"}.freeze

      # `$type` matches an array by its elements, so a list holding a boolean needs excluding.
      STORED_BOOLEAN = {"$type" => "bool", "$not" => {"$type" => "array"}}.freeze

      def initialize(mapper:, null_representation:)
        unless NULL_REPRESENTATIONS.include?(null_representation)
          raise ArgumentError, "null_attribute_representation must be :explicit or :omitted, got #{null_representation.inspect}"
        end

        @mapper = mapper
        @null_representation = null_representation
      end

      def translate(condition)
        reject_null_constructor(condition)
        build(fold_constants(condition), @mapper, ROOT)
      end

      private

      # --- the null representation (#302) ---------------------------------------------------

      # Guards every site that would emit a null-selecting predicate from a `null` operand.
      #
      # Under :omitted a NULL field carries no attribute, so CEL raises a missing-attribute
      # error and check() denies; matching null would return exactly the documents the PDP
      # refuses. The rejection is deliberately wider than the over-granting shapes: negation is
      # applied by wrapping the built filter, so a leaf cannot tell whether an enclosing `not`
      # will flip a not-null predicate back into a null-selecting one.
      def assert_null_translatable(context)
        return unless @null_representation == :omitted

        raise FinalUnsupportedError,
          "Cannot translate #{context} under null_attribute_representation :omitted: a NULL field " \
          "sends no attribute, so Cerbos evaluates the comparison as a missing-attribute error " \
          "(deny) while a null-selecting filter would return those documents. Send NULL fields " \
          "as explicit nulls and use :explicit, or keep this shape out of the policy."
      end

      # A null inside a list/struct literal is a NULL value only under the explicit representation.
      def reject_null_constructor(operand, in_constructor = false)
        if value?(operand)
          assert_null_translatable("a null literal in a collection or struct constructor") if in_constructor && carries_null?(operand.value)
        elsif expression?(operand)
          nested = in_constructor || %w[list struct set-field].include?(operand.operator)
          operand.operands.each { |child| reject_null_constructor(child, nested) }
        end
      end

      # A list or map constructor whose every element is a constant, as the constant it builds:
      # `list` becomes an Array and `struct` a Hash. A map with a non-string or repeated key is
      # left as it is (CEL raises on a repeated key, and a document has string keys only), and so
      # is anything that reads a variable.
      def fold_constants(operand)
        return operand unless expression?(operand)

        operands = operand.operands.map { |child| fold_constants(child) }
        case operand.operator
        when "list"
          return Plan::Value.new(operands.map(&:value)) if operands.all? { |child| value?(child) }
        when "struct"
          map = constant_map(operands)
          return map if map
        when "index"
          member = map_member(*operands)
          return member if member
        when "dyn"
          # dyn() only loosens CEL's type check, and a list reads the same with or without it.
          # Around a number it stays refused: the check it loosens is what types a literal
          # beside an int, which the plan does not carry.
          return operands[0] if operands.length == 1 && Aggregation.list_typed?(operands[0])
        when *Aggregation::COMPARISONS.keys
          truncated = sub_millisecond_comparison(operand.operator, operands)
          return truncated if truncated
        end
        Plan::Expression.new(operand.operator, operands)
      end

      # A map constructor whose every key is a distinct string constant and every value a
      # constant, as the constant it builds; nil for any other.
      def constant_map(fields)
        pairs = fields.map { |field|
          next nil unless expression_with?(field, "set-field") && field.operands.length == 2

          key, value = field.operands
          next nil unless value?(key) && string?(key.value) && value?(value)

          [key.value, value.value]
        }
        return nil unless pairs.none?(&:nil?) && pairs.map(&:first).uniq.length == pairs.length

        Plan::Value.new(pairs.to_h)
      end

      # `x["key"]` reads the same map entry as `x.key`, and raises in CEL where the key is missing
      # just as the selection does, so it takes the mapping the mapper declares for `x.key`. Nil
      # unless the mapper declares one, and `x` itself is unmapped or a to-one relation (a map).
      def map_member(container, key)
        return nil unless variable?(container) && value?(key) && string?(key.value)
        return nil if key.value.empty? || key.value.include?(".")

        member = "#{container.name}.#{key.value}"
        return nil if @mapper.resolve_config(member).nil?

        config = @mapper.lookup(container.name)
        return nil unless config.nil? || config.relation&.type == :one

        Plan::Variable.new(member)
      end

      # A timestamp compared with a timestamp literal finer than a millisecond (the planner folds
      # now() to nanoseconds), rewritten to compare with the millisecond below it. The other side
      # is millisecond-exact by construction: a stored date holds milliseconds, a string converts
      # only with at most three fractional digits, and a duration is refused unless it is whole
      # milliseconds. So with t the literal and floor(t) the millisecond below it, f < t and
      # f <= t are f <= floor(t), f > t and f >= t are f > floor(t), f == t is never true and
      # f != t always is, each where f evaluates at all: `==` is spelled
      # (f <= floor(t) && f > floor(t)), which keeps f's errors. Nil for any other shape.
      def sub_millisecond_comparison(operator, operands)
        return nil unless operands.length == 2

        literal_at = operands.index { |op| sub_millisecond_literal?(op) }
        return nil if literal_at.nil?

        other = operands[1 - literal_at]
        return nil unless Aggregation.cel_kind(other, @mapper) == :timestamp && !sub_millisecond_literal?(other)
        return nil if expression_with?(other, "timestamp") && value?(other.operands[0])

        floor = Timestamp.sub_millisecond_floor(operands[literal_at].operands[0].value)
        floor_literal = Plan::Expression.new("timestamp", [Plan::Value.new(floor.iso8601(3))])
        at_most = Plan::Expression.new("le", [other, floor_literal])
        above = Plan::Expression.new("gt", [other, floor_literal])
        case (literal_at == 1) ? operator : MIRRORED.fetch(operator)
        when "lt", "le" then at_most
        when "gt", "ge" then above
        when "eq" then Plan::Expression.new("and", [at_most, above])
        else Plan::Expression.new("or", [at_most, above])
        end
      end

      def sub_millisecond_literal?(operand)
        expression_with?(operand, "timestamp") && value?(operand.operands[0]) &&
          !Timestamp.sub_millisecond_floor(operand.operands[0].value).nil?
      end

      # Inside a collection predicate, only the iteration variable can be expressed per element.
      def assert_scoped(reference, scope)
        return unless scope.collection?
        return if reference == scope.variable || reference.start_with?("#{scope.variable}.")

        raise UnsupportedError, "Outer reference #{reference} inside a collection predicate is unsupported"
      end

      # --- boolean position -----------------------------------------------------------------

      def build(expression, mapper, scope)
        return bare_variable(expression.name, mapper, scope) if variable?(expression)
        raise InvalidPlanError, "Invalid Cerbos expression structure" unless expression?(expression)

        operator = expression.operator
        operands = expression.operands

        # A literal value list arrives as a macro's collection operand when the planner could not
        # unroll it over a known collection (more than 10 elements). None of the relation
        # requirements below can be satisfied by a literal, so it is folded first.
        # Unrolled, a literal-list macro writes its body once per element, so one nested in
        # another is written once per pair, and so on per level. The three-valued evaluation
        # ranges over each list instead and writes every body once, so it is tried first where
        # it can stand.
        if QUANTIFIERS.include?(operator) && nests_literal_macros?(expression) && logic_can_stand?(expression, scope)
          begin
            return {"$expr" => {"$eq" => [Logic.truth(expression, mapper), true]}}
          rescue UnsupportedError
            # No three-valued form: unrolled below.
          end
        end
        if literal_quantifier?(expression)
          return fold_literal_collection(operator, operands[0], operands[1]) { |body| build(body, mapper, scope) }
        end

        case operator
        when "and", "or" then {"$#{operator}" => operands.map { |op| build(op, mapper, scope) }}
        when "not" then translate_not(operands, mapper, scope)
        when *LOGIC_FALLBACK
          with_logic_fallback(expression, mapper, scope, true) { filter_form(expression, mapper, scope) }
        when "matches" then translate_matches(operands, mapper, scope)
        when "has" then translate_has(operands, mapper, scope, negated: false)
        when "contains", "startsWith", "endsWith" then translate_string_predicate(expression, mapper, scope)
        when "filter", "map", "except", "intersect"
          # A list where CEL needs a boolean is a runtime type error, which denies under either
          # polarity: `filter(...)` is not `size(filter(...)) > 0` (cerbos/query-plan-adapters#313).
          three_valued(expression, mapper, scope, "#{operator}() returns a list, not a boolean")
        when "isSubset" then translate_is_subset(expression, mapper, scope)
        when "lambda" then translate_lambda(operands, mapper, scope)
        when "if"
          # A ternary evaluates only the branch its condition selects, and CEL's three-valued
          # logic (Logic) says exactly which document that leaves an error.
          three_valued(expression, mapper, scope, "if aggregation expressions inside collection predicates are unsupported")
        else
          raise UnsupportedError, "Unsupported operator: #{operator}"
        end
      end

      def literal_quantifier?(expression)
        QUANTIFIERS.include?(expression.operator) && expression.operands.length == 2 && value?(expression.operands[0])
      end

      def holds_literal_macro?(operand)
        expression?(operand) && (literal_quantifier?(operand) || operand.operands.any? { |child| holds_literal_macro?(child) })
      end

      # Whether a macro over a literal list holds, in its body, another macro over a literal list.
      def nests_literal_macros?(operand)
        return false unless expression?(operand)
        return holds_literal_macro?(operand.operands[1]) if literal_quantifier?(operand)

        operand.operands.any? { |child| nests_literal_macros?(child) }
      end

      # Whether {$expr: Logic.truth(condition)} can stand where +condition+ does: MongoDB accepts
      # $expr only at the top level, and Logic reads a null literal as the explicit convention
      # does.
      def logic_can_stand?(condition, scope)
        !scope.collection? && !(@null_representation == :omitted && holds_null_literal?(condition))
      end

      # The documents CEL's three-valued logic (Logic) answers true on, which needs $expr.
      def three_valued(expression, mapper, scope, refusal)
        raise UnsupportedError, refusal if scope.collection?

        {"$expr" => {"$eq" => [Logic.truth(expression, mapper), true]}}
      end

      def translate_is_subset(expression, mapper, scope)
        if scope.collection?
          raise UnsupportedError, "isSubset inside a collection predicate needs $expr, which MongoDB accepts only at the top level"
        end

        Guards.with_evaluation({"$expr" => {"$eq" => [Aggregation.build_expression(expression, mapper), true]}}, [expression], mapper)
      end

      # The operators with a query-filter form that, where it refuses, are evaluated in CEL's
      # three-valued logic instead (with_logic_fallback).
      LOGIC_FALLBACK = (Aggregation::COMPARISONS.keys + %w[in hasIntersection ancestorOf descendentOf overlaps] + QUANTIFIERS).freeze

      def filter_form(expression, mapper, scope)
        operator = expression.operator
        operands = expression.operands
        case operator
        when "in" then translate_in(operands, mapper, scope)
        when "hasIntersection" then translate_has_intersection(operands, mapper, scope)
        when "exists", "all" then translate_quantifier(operator, operands, mapper, scope)
        when "exists_one" then translate_exists_one(operands, mapper, scope, negated: false)
        when "ancestorOf", "descendentOf", "overlaps" then Hierarchy.build(operator, operands, mapper)
        else translate_comparison(operator, operands, mapper, scope)
        end
      end

      # Every leaf resolves its field in the active collection scope before emission.
      def leaf(mapper, scope, name, comparison, nullable:, require_exists:, array: nil)
        assert_scoped(name, scope)
        resolved = mapper.resolve_field(name)
        many = resolved.relation&.type == :many
        filter = Guards.guarded_field_filter(many ? resolved.path.drop(1) : resolved.path, comparison, nullable, require_exists, array)
        many ? {resolved.relation.name => {"$elemMatch" => filter}} : filter
      end

      # A field compared with a constant: the field is nullable-guarded, and a null constant (or
      # a null inside a constant list) requires the field to exist and is refused under :omitted.
      def value_comparison(mapper, scope, name, comparison, constant, null_context, array: nil)
        require_exists = carries_null?(constant)
        assert_null_translatable(null_context) if require_exists
        leaf(mapper, scope, name, comparison, nullable: mapper.nullable?(name), require_exists: require_exists, array: array)
      end

      def bare_variable(name, mapper, scope)
        assert_scoped(name, scope)
        resolved = mapper.resolve_field(name)
        # A to-MANY relation in boolean position is a collection, and a collection has no truth
        # value. A to-ONE relation flattens to a single dotted scalar path, so it reads exactly
        # like a plain field; its absent-hop requirement is applied by the enclosing operator
        # (cerbos/query-plan-adapters#375).
        raise UnsupportedError, "Bare collection variables are unsupported" if resolved.relation && resolved.relation.type != :one

        Guards.guarded_field_filter(resolved.path, STORED_BOOLEAN.merge("$eq" => true), mapper.nullable?(name))
      end

      def translate_not(operands, mapper, scope)
        operand = operand_at(operands, 0, "not operator requires at least one operand")

        # De Morgan, pushed down to the leaves. CEL's `&&`/`||` let a decided operand absorb an
        # error in the other, so `!(!aBool && parent.x == "one")` is TRUE on a parentless document
        # whose aBool is true. Guarding the whole negation for every field it reads denies that
        # document; negating each operand instead gives every leaf its own guard. The rewrite is
        # exact under CEL's error semantics: `!(a && b)` and `!a || !b` agree on every
        # combination of true, false and error.
        if expression_with?(operand, "and") || expression_with?(operand, "or")
          dual = (operand.operator == "and") ? "$or" : "$and"
          return {dual => operand.operands.map { |child| translate_not([child], mapper, scope) }}
        end
        # `!!x` is `x`, errors included, and eliminating the pair keeps a leaf that answers an
        # error as `false` from being flipped twice by nested $nors.
        if expression_with?(operand, "not")
          return build(operand_at(operand.operands, 0, "not operator requires at least one operand"), mapper, scope)
        end
        # has() is two-valued but for a missing to-one parent, which Presence keeps outside the
        # $nor. Anywhere deeper (a ternary's condition, say) a nullable guard ANDed outside the
        # $nor would deny a document has() answers false on, so CEL's three-valued logic decides.
        return translate_has(operand.operands, mapper, scope, negated: true) if expression_with?(operand, "has")
        if Presence.within?(operand)
          return with_logic_fallback(operand, mapper, scope, false) {
            raise UnsupportedError, "not over a has() nested in a value cannot preserve Cerbos error semantics"
          }
        end
        # An ordering between a field and a constant negates to its complement, so it keeps the
        # positive leaf's semantics: MongoDB's $lt compares only values of the constant's own
        # BSON type, and a constant CEL cannot order against the field answers false either way.
        # A $nor over the ordering would instead be TRUE for a null, or a value of another type,
        # where CEL raises an error and denies.
        complement = complemented_ordering(operand)
        return build(complement, mapper, scope) if complement
        # exists_one() over a relation is a count, which negates exactly.
        if expression_with?(operand, "exists_one") && !value?(operand.operands[0])
          return translate_exists_one(operand.operands, mapper, scope, negated: true)
        end

        # A list has no negation: `!` over one raises, as a list in boolean position does.
        if (expression?(operand) && QUANTIFIERS.include?(operand.operator)) || Aggregation.list_typed?(operand) ||
            !nullable_guard_exact?(operand, mapper, scope)
          return with_logic_fallback(operand, mapper, scope, false) {
            raise UnsupportedError, "not over nullable fields or collection macros cannot preserve Cerbos error semantics"
          }
        end

        guarded_nor(operand, mapper, scope)
      end

      # The $nor of +operand+'s filter. with_evaluation ANDs its conjuncts OUTSIDE the $nor, which
      # is where the absent-parent requirement has to sit: inside, the negation would flip it
      # with the predicate (#315). A null or absent list is the same kind of error CEL denies, so
      # its array requirement sits there too.
      def guarded_nor(operand, mapper, scope)
        negated = {"$nor" => [build(operand, mapper, scope)]}
        # Inside a collection predicate an element's field is matched by path, as $expr cannot be.
        if scope.collection? && expression_with?(operand, "matches") && variable?(operand.operands[0])
          string = leaf(mapper, scope, operand.operands[0].name, {"$type" => "string"}, nullable: false, require_exists: false)
          return {"$and" => [string, negated]}
        end
        # A bare field in boolean position raises in CEL unless it holds a boolean, so its type is
        # required outside the $nor, which would otherwise match every other value.
        if variable?(operand)
          assert_scoped(operand.name, scope)
          negated = {"$and" => [Guards.field_filter(mapper.resolve_field(operand.name).path, STORED_BOOLEAN), negated]}
        end
        guarded = Guards.with_evaluation(negated, [operand], mapper)
        if scope.collection? && expr_inside?(guarded)
          raise UnsupportedError, "A negation inside a collection predicate needs $expr, which MongoDB accepts only at the top level"
        end
        list_shape = Guards.list_shape_guard(operand, mapper, !scope.collection?)
        list_shape ? {"$and" => [list_shape, guarded]} : guarded
      end

      # The block's filter; where it refuses at the top level, the condition evaluated in CEL's
      # three-valued logic (Logic) instead, kept where it is +polarity+. The block's refusal
      # stands where Logic has no form for the condition either.
      def with_logic_fallback(condition, mapper, scope, polarity)
        yield
      rescue UnsupportedError => refusal
        raise refusal if refusal.is_a?(FinalUnsupportedError) || !logic_can_stand?(condition, scope)

        begin
          {"$expr" => {"$eq" => [Logic.truth(condition, mapper), polarity]}}
        rescue UnsupportedError
          raise refusal
        end
      end

      def holds_null_literal?(operand)
        return carries_null?(operand.value) if value?(operand)

        expression?(operand) && operand.operands.any? { |child| holds_null_literal?(child) }
      end

      # `!(a < b)` is `a >= b` whenever CEL can order `a` and `b` at all.
      COMPLEMENTED_ORDERING = {"lt" => "ge", "le" => "gt", "gt" => "le", "ge" => "lt"}.freeze

      # The complement of an ordering between one field and one constant; nil for anything else.
      def complemented_ordering(operand)
        return nil unless expression?(operand)

        complement = COMPLEMENTED_ORDERING[operand.operator]
        return nil if complement.nil? || operand.operands.length != 2

        left, right = operand.operands
        field_and_constant = (variable?(left) && value?(right)) || (value?(left) && variable?(right))
        return nil unless field_and_constant

        Plan::Expression.new(complement, operand.operands)
      end

      # Whether guarding every nullable field the negated +operand+ reads is exact: it is when
      # CEL is certain to read each of them, so a null one is an error CEL cannot avoid.
      def nullable_guard_exact?(operand, mapper, scope)
        nullable = variable_names(operand).select { |name| mapper.nullable?(name) }
        return true if nullable.empty?

        !scope.collection? &&
          nullable.all? { |name| always_reads?(operand, name) } &&
          nullable.all? { |name| mapper.resolve_field(name).relation&.type != :many }
      end

      # Whether evaluating +operand+ always reads the variable +name+. `&&` and `||` absorb an
      # erroring operand when another decides the result, a ternary reads only the branch its
      # condition selects, and a lambda body is never evaluated over an empty collection: each of
      # those reads +name+ unconditionally only if every path through it does. Every other
      # operator is strict in its operands.
      def always_reads?(operand, name)
        return operand.name == name if variable?(operand)
        return false unless expression?(operand)

        first, *rest = operand.operands
        case operand.operator
        when "and", "or"
          operand.operands.all? { |child| always_reads?(child, name) }
        when "if"
          (!first.nil? && always_reads?(first, name)) || (!rest.empty? && rest.all? { |child| always_reads?(child, name) })
        else
          return !first.nil? && always_reads?(first, name) if LAMBDA_BINDING.include?(operand.operator)

          operand.operands.any? { |child| always_reads?(child, name) }
        end
      end

      # has(x), or its negation, as a filter (see Presence).
      def translate_has(operands, mapper, scope, negated:)
        name = Presence.reference(operands).name
        assert_scoped(name, scope)
        Presence.filter(name, mapper, negated)
      end

      def translate_comparison(operator, operands, mapper, scope)
        left = operand_at(operands, 0, "#{operator} operator requires a left operand")
        right = operand_at(operands, 1, "#{operator} operator requires a right operand")
        both = [left, right]
        Aggregation.assert_exact_int_literals(operator, both)

        return temporal_mismatch(operator, both, mapper, scope) if Aggregation.temporal_mismatch?(left, right, mapper)

        Aggregation.assert_no_bare_date(both, mapper)
        composite = both.find { |op| value?(op) && composite?(op.value) }
        other = composite && both.find { |op| !op.equal?(composite) }
        if composite && %w[eq ne].include?(operator) && !value?(other)
          return translate_composite_equality(operator, other, composite.value, mapper, scope)
        end
        if composite && expression?(other)
          raise UnsupportedError, "An ordering against a list or map constant inside an expression is unsupported"
        end
        # Either operand an expression, or two fields: compare inside $expr.
        if both.any? { |op| expression?(op) } || both.all? { |op| variable?(op) }
          return expression_comparison(operator, both, mapper, scope)
        end

        variable = both.find { |op| variable?(op) }
        value = both.find { |op| value?(op) }
        raise UnsupportedError, "#{operator} requires a field/value pair or aggregation operands" unless variable && value

        assert_scoped(variable.name, scope)
        field_comparison(variable.equal?(left) ? operator : MIRRORED.fetch(operator), variable, value, mapper, scope)
      end

      # `field OP constant` as a query operator on the field.
      def field_comparison(effective, variable, value, mapper, scope)
        whole = relation_against_scalar(variable, effective == "ne", mapper)
        return whole if whole
        # CEL has no ordering between types, so `aNumber < "5"` is an error that denies. A
        # negation reaches here as the complemented ordering (translate_not), so this
        # match-nothing leaf holds under both polarities.
        if !%w[eq ne].include?(effective) && !can_order?(variable.name, value.value, mapper)
          return leaf(mapper, scope, variable.name, {"$in" => []}, nullable: false, require_exists: false)
        end
        # A constant of a different scalar type than the declared field never equals it.
        config = mapper.resolve_config(variable.name)
        if %w[eq ne].include?(effective) && config&.value_type && config.value_type != :date_time &&
            config.value_type != :object_id && !value.value.nil? &&
            !matches_type?(value.value, config.value_type) && config.value_parser.nil?
          return Guards.with_nullable({"$expr" => {"$eq" => [effective == "ne", true]}}, [variable], mapper)
        end

        value_comparison(
          mapper, scope, variable.name,
          {Aggregation::COMPARISONS.fetch(effective) => mapper.apply_value_parser(variable.name, value.value)},
          value.value, "`#{effective}` against a null operand",
          array: array_answer(variable.name, effective == "ne", mapper, scope)
        )
      end

      # A timestamp or duration against a value of another type: no ordering overload, so an
      # error on every document; `==` is false. The guard Aggregation declares for an ordering
      # keeps every document out, outside any $nor a negation wraps this in.
      def temporal_mismatch(operator, both, mapper, scope)
        if scope.collection?
          raise UnsupportedError, "A comparison between CEL types inside a collection predicate needs $expr"
        end

        Guards.with_evaluation({"$expr" => operator == "ne"}, [Plan::Expression.new(operator, both)], mapper)
      end

      # A comparison inside $expr. The comparison itself is guarded too: an ordering between two
      # types CEL cannot order is an error, which the guard keeps out under either polarity.
      def expression_comparison(operator, both, mapper, scope)
        if scope.collection?
          raise UnsupportedError, "#{operator} aggregation expressions inside collection predicates are unsupported"
        end

        expr = Aggregation.compare(operator, *both.map { |op| Aggregation.build(op, mapper) })
        Guards.with_evaluation({"$expr" => expr}, [Plan::Expression.new(operator, both)], mapper)
      end

      def expr_inside?(node)
        case node
        when Hash then node.any? { |key, value| key == "$expr" || expr_inside?(value) }
        when Array then node.any? { |value| expr_inside?(value) }
        else false
        end
      end

      # A relation compared whole with a scalar constant. CEL compares the map or list itself,
      # which never equals a scalar, where a query would read the related document or match any
      # element. A to-one relation is a map that equals no scalar and is unequal to every one
      # where it is present; a to-many relation is refused. nil for any other variable.
      def relation_against_scalar(variable, unequal, mapper)
        relation = mapper.lookup(variable.name)&.relation
        return nil if relation.nil?
        raise UnsupportedError, "A to-many relation compared with a scalar is unsupported" unless relation.type == :one

        Guards.with_evaluation({"$expr" => unequal}, [variable], mapper)
      end

      # What a field compared with a scalar constant answers where it holds an array: MongoDB's
      # query operators match an array by any element, where CEL compares the list whole, which
      # equals no scalar, is unequal to every one, and cannot be ordered. nil for a field that
      # declares a value_type or a value_parser, which is a scalar.
      def array_answer(name, unequal, mapper, scope)
        config = mapper.resolve_config(name)
        return nil if scope.collection?
        # An ObjectId field may hold an array of them, which a query matches by any element.
        return nil if config&.value_type && config.value_type != :object_id
        return nil if config&.value_parser && config.value_type.nil?
        return nil if mapper.resolve_field(name).relation

        unequal
      end

      # `==`/`!=` between a field or a map() projection and a list or map constant.
      #
      # A field that declares a scalar value_type never equals a list or a map, so the answer is
      # settled without a query, as for any constant of another type. Otherwise the list is
      # compared whole inside $expr, where $eq compares two arrays element by element and in
      # order, as CEL's list equality does: numbers by value across int and double, strings byte
      # by byte, null equal to null, and a boolean never equal to a number. Only a list of such
      # scalars is compared this way: MongoDB's NaN equals NaN where CEL's does not, and it
      # compares embedded documents field by field in stored order where CEL's map equality
      # ignores order.
      def translate_composite_equality(operator, other, constant, mapper, scope)
        if scope.collection?
          raise UnsupportedError, "Whole-value comparison inside a collection predicate needs $expr, which MongoDB accepts only at the top level"
        end
        if variable?(other)
          config = mapper.resolve_config(other.name)
          if config&.value_type && config.value_type != :object_id && config.value_parser.nil?
            return Guards.with_nullable({"$expr" => {"$eq" => [operator == "ne", true]}}, [other], mapper)
          end
        end
        unless constant.is_a?(Array) && constant.all? { |element| comparable_scalar?(element) }
          raise UnsupportedError,
            "Whole-value comparison with a map, or with a list holding a list, a map or NaN, is " \
            "unsupported: MongoDB compares embedded documents in stored field order and NaN equal to NaN"
        end
        list, guard = list_expression(other, mapper)
        compared = {"$expr" => {Aggregation::COMPARISONS.fetch(operator) => [list, {"$literal" => constant}]}}
        filter = Guards.with_evaluation(compared, [other], mapper)
        guard ? {"$and" => [guard, filter]} : filter
      end

      # A scalar CEL and MongoDB's $eq agree on: a string, a boolean, null, or a number other
      # than NaN.
      def comparable_scalar?(value)
        value.nil? || string?(value) || boolean?(value) || (number?(value) && !(value.is_a?(Float) && value.nan?))
      end

      # The list +operand+ stands for, as an aggregation expression, and the filter requiring it
      # to be stored as an array (nil for a plain field, whose non-array value simply compares
      # unequal): a plain field as itself, and a to-many relation's projection or a map() over
      # one as a $map over its elements. $map reads a missing element field as null.
      #
      # @return [Array(Object, Hash or nil)]
      def list_expression(operand, mapper)
        return field_list(operand, mapper) if variable?(operand)
        # A list the plan computes (a concatenation, intersect(), except(), a ternary between
        # lists): its value, null where CEL raises, which the caller's evaluation guards keep out.
        if Aggregation.list_typed?(operand) && %w[add intersect except if list].include?(operand.operator)
          return [Aggregation.build(operand, mapper), nil]
        end
        unless expression_with?(operand, "map") && operand.operands.length == 2
          raise UnsupportedError, "Whole-list comparison needs a field, a relation projection or a map() over a relation"
        end

        mapped_list(*operand.operands, mapper)
      end

      def field_list(variable, mapper)
        resolved = mapper.resolve_field(variable.name)
        if resolved.relation.nil?
          list = "$#{resolved.path.join(".")}"
          return [mapper.object_ids?(variable.name) ? Aggregation.object_ids_as_hex(list) : list, nil]
        end

        relation = mapper.lookup(variable.name)&.relation
        unless relation&.type == :many && relation.field && relation.requires_parent.nil?
          raise UnsupportedError, "Whole-list comparison needs a plain field or a to-many relation's projected field"
        end

        projected_list(relation, relation.field, mapper)
      end

      # collection.map(e, e.field) over a to-many relation.
      def mapped_list(collection, lambda, mapper)
        unless variable?(collection) && expression_with?(lambda, "lambda") && variable?(lambda.operands[0]) && variable?(lambda.operands[1])
          raise UnsupportedError, "map() in a whole-list comparison must project one field of each element"
        end

        relation = mapper.lookup(collection.name)&.relation
        raise UnsupportedError, "map() in a whole-list comparison needs a to-many relation" unless relation&.type == :many && relation.requires_parent.nil?

        projection = lambda.operands[0].name
        element = lambda.operands[1].name
        field = if projection == element
          relation.field
        elsif projection.start_with?("#{element}.")
          projection[(element.length + 1)..]
        end
        raise UnsupportedError, "map() in a whole-list comparison must project one field of each element" if field.nil?

        projected_list(relation, field, mapper)
      end

      def projected_list(relation, field, mapper)
        config = relation.fields[field]
        nullable = (config.nil? || config.nullable.nil?) ? mapper.nullable_default : config.nullable
        if nullable
          raise UnsupportedError,
            "Whole-list comparison over a nullable element field: a null element is a missing attribute, which CEL raises on"
        end

        path = config&.field || field
        element = "$$this.#{path}"
        element = Aggregation.object_ids_as_hex(element) if config&.value_type == :object_id
        [{"$map" => {"input" => "$#{relation.name}", "in" => element}}, {relation.name => {"$type" => "array"}}]
      end

      # False when CEL cannot order +reference+ against +constant+: the constant is not a number,
      # a string or a boolean (ordering against null, a list or a map is always an error), or it
      # is a scalar of another type than the one +reference+ declares.
      def can_order?(reference, constant, mapper)
        return false unless number?(constant) || string?(constant) || boolean?(constant)

        declared = mapper.value_type(reference)
        return true if declared.nil? || declared == :date_time
        # A string that is not an ObjectId's hex still orders against one in CEL, by its
        # characters, and no stored ObjectId can be compared with it.
        if declared == :object_id && string?(constant) && !matches_type?(constant, :object_id)
          raise UnsupportedError, "An ordering of the ObjectId field #{reference} against a string that is not an ObjectId's lower-case hex"
        end

        matches_type?(constant, declared)
      end

      def translate_in(operands, mapper, scope)
        left = operand_at(operands, 0, "in requires a left operand")
        right = operand_at(operands, 1, "in requires a right operand")
        Aggregation.assert_exact_int_literals("in", [left, right])

        return field_in_list(left, right, mapper, scope) if variable?(left) && value?(right)
        return translate_composite_membership(left.value, right, mapper, scope) if value?(left) && composite?(left.value)
        return value_in_field(left, right, mapper, scope) if value?(left) && variable?(right)

        raise UnsupportedError, "in supports only field-in-value-list or value-in-mapped-collection shapes"
      end

      def field_in_list(field, list, mapper, scope)
        raise UnsupportedError, "in with a field on the left requires an array value" unless list.value.is_a?(Array)

        elements = list.value
        if elements.any? { |element| composite?(element) }
          # A field that declares a scalar value_type never equals a list or a map element.
          # Undeclared, a query $in against an array field would also match the field's own
          # elements, which CEL does not.
          config = mapper.resolve_config(field.name)
          unless config&.value_type && config.value_parser.nil?
            raise UnsupportedError, "A list or map element in an `in` list needs the field's scalar value_type declared"
          end

          elements = elements.reject { |element| composite?(element) }
        end

        relation_against_scalar(field, false, mapper) || value_comparison(
          mapper, scope, field.name,
          {"$in" => elements.map { |element| mapper.apply_value_parser(field.name, element) }},
          elements, "a null element in an `in` list",
          array: array_answer(field.name, false, mapper, scope)
        )
      end

      def value_in_field(needle, list, mapper, scope)
        if mapper.relation_of(list.name)&.type == :one
          raise UnsupportedError,
            "`in` over a to-one relation tests the related object's keys in CEL, which are the " \
            "fields its subdocument carries, and the adapter has no filter for a subdocument's field names"
        end

        # A stored null list matches {$eq: null}, where `null in list` is an error to CEL.
        comparison = if needle.value.nil? && mapper.resolve_field(list.name).relation.nil?
          {"$elemMatch" => {"$eq" => nil}}
        else
          {"$eq" => mapper.apply_value_parser(list.name, needle.value)}
        end
        value_comparison(mapper, scope, list.name, comparison, needle.value, "a null needle in a mapped-collection `in`")
      end

      # `[..] in list`: a list needle, compared whole with each element inside $expr (see
      # translate_composite_equality for when that agrees with CEL). The aggregation $in raises on
      # a non-array, so the list is required to be an array first: a null or absent list is an
      # error to CEL too.
      def translate_composite_membership(needle, haystack, mapper, scope)
        unless needle.is_a?(Array) && needle.all? { |element| comparable_scalar?(element) }
          raise UnsupportedError,
            "Membership of a map, or of a list holding a list, a map or NaN, is unsupported: MongoDB " \
            "compares embedded documents in stored field order and NaN equal to NaN"
        end
        if scope.collection?
          raise UnsupportedError, "List-element membership inside a collection predicate needs $expr, which MongoDB accepts only at the top level"
        end
        unless variable?(haystack)
          raise UnsupportedError, "List-element membership needs a field or a to-many relation's projected field"
        end

        list, guard = list_expression(haystack, mapper)
        guard ||= {mapper.resolve_field(haystack.name).path.join(".") => {"$type" => "array"}}
        {"$and" => [guard, Guards.with_evaluation({"$expr" => {"$in" => [{"$literal" => needle}, list]}}, [haystack], mapper)]}
      end

      def translate_matches(operands, mapper, scope)
        field = operand_at(operands, 0, "matches operator requires a field operand")
        pattern = operand_at(operands, 1, "matches operator requires a regex pattern value")
        unless variable?(field) && value?(pattern) && string?(pattern.value)
          raise UnsupportedError, "matches operator requires a string regex pattern"
        end

        assert_readable_as_string(field.name, mapper)
        translated = Regex.translate_or_invalid(pattern.value)
        # An invalid RE2 pattern raises in CEL on every document, so it matches none, and the
        # guard below keeps a negation from matching them either.
        return {"$expr" => false} if translated.nil?

        filter = leaf(mapper, scope, field.name, {"$regex" => translated}, nullable: false, require_exists: false)
        return filter if scope.collection?

        # $regex also matches an array holding a matching string, where CEL raises on anything
        # but a string: the input must be one.
        Guards.with_evaluation(filter, [Plan::Expression.new("matches", operands)], mapper)
      end

      # contains/startsWith/endsWith: a $regex on a string field, $expr otherwise.
      def translate_string_predicate(expression, mapper, scope)
        operator = expression.operator
        receiver = operand_at(expression.operands, 0, "#{operator} operator requires a receiver")
        needle = operand_at(expression.operands, 1, "#{operator} operator requires a needle")
        assert_readable_as_string(receiver.name, mapper) if variable?(receiver) && mapper.opaque?(receiver.name)
        unless variable?(receiver) && value?(needle) && string?(needle.value) &&
            [nil, :string].include?(mapper.value_type(receiver.name))
          if scope.collection?
            raise UnsupportedError, "#{operator} aggregation expressions inside collection predicates are unsupported"
          end

          return Guards.with_evaluation({"$expr" => Aggregation.build_expression(expression, mapper)}, [expression], mapper)
        end

        escaped = Regex.escape(needle.value)
        # PCRE2's `$` also matches before a final newline, so "tail\n" would satisfy
        # endsWith("tail") while CEL says false. `\z` is the absolute end of the subject. `^`
        # needs no counterpart: without multiline it only matches at the start.
        pattern = case operator
        when "contains" then escaped
        when "startsWith" then "^#{escaped}"
        else "#{escaped}\\z"
        end
        leaf(mapper, scope, receiver.name, {"$regex" => pattern}, nullable: mapper.nullable?(receiver.name), require_exists: false)
      end

      # A string function's receiver must store what CEL reads: an ObjectId is matched as a
      # stored ObjectId, which no $regex matches, and a value_parser stands for a stored type only
      # the caller knows. A negation would then return every document.
      def assert_readable_as_string(name, mapper)
        return unless mapper.object_ids?(name) || mapper.opaque?(name)

        raise UnsupportedError, "#{name} does not store the string CEL reads, so a string function over it has no query"
      end

      def translate_has_intersection(operands, mapper, scope)
        # A null element lowers to a null-matching disjunct exactly as it does for `in`.
        if operands.any? { |op| value?(op) && carries_null?(op.value) }
          assert_null_translatable("a null element in hasIntersection")
        end
        raise InvalidPlanError, "hasIntersection requires exactly two operands" unless operands.length == 2

        first, second = operands
        # hasIntersection is commutative and the planner preserves source order, so the constant
        # list arrives FIRST when the policy spells it first. The two operands are not
        # interchangeable in the emitted filter, so normalise to collection-first (#387).
        value_first = value?(first) && first.value.is_a?(Array)
        collection, values = value_first ? [second, first] : [first, second]

        return translate_map_intersection(collection, values, mapper) if expression_with?(collection, "map")
        raise UnsupportedError, "Invalid operands for hasIntersection" unless variable?(collection) && value?(values)
        raise UnsupportedError, "hasIntersection requires an array value" unless values.value.is_a?(Array)
        if values.value.any? { |element| composite?(element) }
          raise UnsupportedError, "hasIntersection with a list or map element is unsupported: a query $in reads it against the element's own contents"
        end

        elements = values.value.map { |element| mapper.apply_value_parser(collection.name, element) }
        membership = leaf(mapper, scope, collection.name, {"$in" => elements}, nullable: false, require_exists: values.value.include?(nil))
        resolved = mapper.resolve_field(collection.name)
        return membership if scope.collection? || resolved.relation&.type != :one

        # A field of a to-one subdocument may hold a scalar, which $in matches as it matches an
        # element. hasIntersection has no overload for one, so only an array may match.
        {"$and" => [membership, {"$expr" => {"$isArray" => "$#{resolved.path.join(".")}"}}]}
      end

      # hasIntersection(collection.map(e, e.field), [values]): some element's field is in the list.
      def translate_map_intersection(map, values_operand, mapper)
        collection = operand_at(map.operands, 0, "Expected a variable in map expression")
        lambda = operand_at(map.operands, 1, "Expected a lambda in map expression")
        raise UnsupportedError, "Expected a variable in map expression" unless variable?(collection)
        raise UnsupportedError, "Second operand of map must be a lambda expression" unless expression_with?(lambda, "lambda")

        projection = operand_at(lambda.operands, 0, "Map lambda requires a projection operand")
        variable = operand_at(lambda.operands, 1, "Map lambda requires a variable operand")
        raise UnsupportedError, "Invalid map expression structure" unless variable?(variable)
        unless value?(values_operand) && values_operand.value.is_a?(Array)
          raise UnsupportedError, "hasIntersection requires an array value"
        end

        values = values_operand.value
        relation = mapper.resolve_field(collection.name).relation
        raise UnsupportedError, "map operator requires a relation mapping" if relation.nil?
        raise to_one_macro_refusal("map") unless relation.type == :many
        raise UnsupportedError, "Map projection must be a variable reference" unless variable?(projection)

        scoped = mapper.scoped(collection.name, variable.name)
        element_path = scoped.resolve_field(projection.name).path
        matching = {relation.name => {"$elemMatch" => Guards.guarded_field_filter(element_path, {"$in" => values}, false, values.include?(nil))}}
        return matching unless scoped.nullable?(projection.name)

        # A nullable projection is a missing attribute on any element that stores null, which
        # makes the whole CEL `map` raise: no element may be null.
        {"$and" => [
          {relation.name => {"$not" => {"$elemMatch" => Guards.field_filter(element_path, {"$eq" => nil})}}},
          matching
        ]}
      end

      # exists and all over a mapped to-many relation, as $elemMatch over its elements.
      def translate_quantifier(operator, operands, mapper, scope)
        raise InvalidPlanError, "#{operator} requires exactly two operands" unless operands.length == 2

        collection, lambda = operands
        raise UnsupportedError, "Invalid operands for collection operation" unless variable?(collection) && expression?(lambda)
        raise UnsupportedError, "Second operand must be a lambda expression" unless lambda.operator == "lambda"
        # A two-variable macro binds a position (or a map key) beside each element, which
        # $elemMatch cannot see; the three-valued evaluation (Logic) iterates the positions.
        raise UnsupportedError, "A two-variable #{operator}() has no element-match form" unless lambda.operands.length == 2

        condition = operand_at(lambda.operands, 0, "Lambda operand requires a condition")
        variable = operand_at(lambda.operands, 1, "Lambda operand requires a variable")
        raise UnsupportedError, "Lambda variable must have a name" unless variable?(variable)

        relation = mapper.resolve_field(collection.name).relation
        raise UnsupportedError, "#{operator} operator requires a relation mapping" if relation.nil?
        raise to_one_macro_refusal(operator) unless relation.type == :many
        return constant_quantifier(operator, relation.name, condition.value) if value?(condition)

        element = build(condition, mapper.scoped(collection.name, variable.name), Scope.new(variable.name))
        return {relation.name => {"$elemMatch" => element}} if operator == "exists"

        # "No element fails the condition", on a field that must be an array.
        {relation.name => {"$type" => "array", "$not" => {"$elemMatch" => {"$nor" => [element]}}}}
      end

      # A body the planner folded to a constant (`t.name in []` is false). The list must still be
      # an array: CEL raises on a null or absent one.
      def constant_quantifier(operator, path, body)
        raise UnsupportedError, "A #{operator}() body that is a non-boolean constant is a CEL error" unless [true, false].include?(body)

        case [operator, body]
        when ["exists", true] then {path => {"$type" => "array", "$not" => {"$size" => 0}}}
        when ["exists", false] then {path => {"$in" => []}}
        when ["all", true] then {path => {"$type" => "array"}}
        else {path => {"$size" => 0}}
        end
      end

      # A macro over a reference mapped as a to-one relation. To CEL that attribute is a map, and a
      # macro over a map ranges over its KEYS; the adapter translates a macro only as an element
      # match over a collection relation's subdocuments.
      def to_one_macro_refusal(operator)
        UnsupportedError.new(
          "#{operator}() over a to-one relation ranges over the related object's keys in CEL, and " \
          "a MongoDB filter has no form that iterates a subdocument's field names"
        )
      end

      # exists_one() over a to-many relation: the number of elements whose field compares with a
      # scalar constant, counted with $size of a $filter inside $expr, is (or, negated, is not)
      # one. CEL evaluates the condition on every element and raises if any evaluation does, so
      # the list must be stored as an array and, when the element field is nullable (a null is a
      # missing attribute), no element may hold a null there; both requirements sit outside the
      # count, so they hold under either polarity.
      #
      # Only `field == constant` and `field != constant` are counted: inside $filter, $eq
      # compares numbers by value across int and double, strings byte by byte, and never a
      # boolean equal to a number, as CEL's equality does. A null or NaN constant is refused
      # (the aggregation $eq tells a missing field from null, and NaN equals NaN).
      def translate_exists_one(operands, mapper, scope, negated:)
        raise InvalidPlanError, "exists_one requires exactly two operands" unless operands.length == 2

        collection, lambda = operands
        if scope.collection?
          raise UnsupportedError, "exists_one inside a collection predicate needs $expr, which MongoDB accepts only at the top level"
        end
        unless variable?(collection) && expression_with?(lambda, "lambda") && variable?(lambda.operands[1])
          raise UnsupportedError, "exists_one requires a relation and a single-variable lambda"
        end

        relation = mapper.lookup(collection.name)&.relation
        unless relation&.type == :many && relation.requires_parent.nil?
          raise UnsupportedError, "exists_one requires a to-many relation"
        end

        body = lambda.operands[0]
        variable = lambda.operands[1].name
        field, constant = element_comparison(body, variable)
        if field.nil?
          raise UnsupportedError,
            "exists_one counts only an element field compared with == or != against a string, boolean or number constant"
        end

        scoped = mapper.scoped(collection.name, variable)
        path = scoped.resolve_field(field).path.join(".")
        condition = {Aggregation::COMPARISONS.fetch(body.operator) => ["$$this.#{path}", Aggregation.constant(constant)]}
        count = {"$size" => {"$filter" => {"input" => "$#{relation.name}", "cond" => condition}}}
        # A field read on an element that is not a document is an error to CEL, and a missing
        # value to $filter.
        every_document = {"$cond" => {
          "if" => {"$isArray" => "$#{relation.name}"},
          "then" => {"$allElementsTrue" => [{"$map" => {"input" => "$#{relation.name}", "in" => {"$eq" => [{"$type" => "$$this"}, "object"]}}}]},
          "else" => false
        }}
        guards = [{relation.name => {"$type" => "array"}}, {"$expr" => every_document}]
        guards << {relation.name => {"$not" => {"$elemMatch" => {path => nil}}}} if scoped.nullable?(field)
        {"$and" => guards + [{"$expr" => {(negated ? "$ne" : "$eq") => [count, 1]}}]}
      end

      # [field, constant] for `variable(.field) == constant` or `!=` in either order, else nil.
      def element_comparison(body, variable)
        return nil unless expression?(body) && %w[eq ne].include?(body.operator) && body.operands.length == 2

        reference = body.operands.find { |op| variable?(op) }
        value = body.operands.find { |op| value?(op) }
        return nil unless reference && value
        return nil unless reference.name == variable || reference.name.start_with?("#{variable}.")
        return nil if value.value.nil? || !comparable_scalar?(value.value)

        [reference.name, value.value]
      end

      def translate_lambda(operands, mapper, scope)
        condition = operand_at(operands, 0, "lambda operator requires a condition operand")
        variable = operand_at(operands, 1, "lambda operator requires a variable operand")
        raise UnsupportedError, "Lambda variable must have a name" unless variable?(variable)

        prefix = "#{variable.name}."
        stripping = Mapper.new(->(key) { {field: key.sub(prefix, "")} })
        # A standalone lambda preserves whether its caller entered a collection.
        build(condition, stripping, scope.collection? ? Scope.new(variable.name) : scope)
      end

      # --- a collection macro over a literal list -------------------------------------------

      # The planner emits a literal collection operand when a known-value collection (typically
      # a folded principal attribute) has more than 10 elements — at 10 or fewer it unrolls
      # exists/all into an or/and chain itself. Apply the same fold here, so the filter does not
      # depend on which side of that threshold the collection lands.
      def fold_literal_collection(operator, collection, lambda)
        elements = collection.value
        raise UnsupportedError, "#{operator} over a literal collection requires a list value" unless elements.is_a?(Array)
        raise UnsupportedError, "Second operand of #{operator} must be a lambda expression" unless expression_with?(lambda, "lambda")
        unless lambda.operands.length == 2
          raise UnsupportedError, "#{operator} over a literal collection supports single-variable lambdas only"
        end

        body = lambda.operands[0]
        variable = lambda.operands[1]
        raise UnsupportedError, "Lambda variable must have a name" unless variable?(variable)
        # CEL identity over an empty collection; MongoDB rejects an empty $or/$and.
        return {"$expr" => operator == "all"} if elements.empty?

        bodies = elements.map { |element| substitute(body, variable.name, element) }
        return yield(exactly_one(bodies)) if operator == "exists_one"

        filters = bodies.map { |condition| yield(condition) }
        (operator == "exists") ? {"$or" => filters} : {"$and" => filters}
      end

      # The largest literal collection exists_one() is expanded over: the expansion below grows
      # with the square of its length.
      EXACTLY_ONE_LIMIT = 32

      # "Exactly one of +conditions+ holds", as the plan expression
      # (c1 && !c2 && ... ) || (!c1 && c2 && ...) || ...
      #
      # CEL's exists_one() evaluates every element and raises if any condition raises, where an
      # || of &&s could absorb the error. The expansion does not, because each leaf this
      # translator emits is false where CEL raises, under either polarity: a term needs its own
      # condition true and every other condition false, so a condition that raises falsifies every
      # term. Only the positive expansion has that property, which is why a negated exists_one()
      # is still refused (translate_not).
      def exactly_one(conditions)
        if conditions.length > EXACTLY_ONE_LIMIT
          raise UnsupportedError, "exists_one over a literal collection of more than #{EXACTLY_ONE_LIMIT} elements is unsupported"
        end

        terms = conditions.each_with_index.map { |condition, index|
          others = conditions.each_with_index.reject { |_, other| other == index }.map { |other, _| Plan::Expression.new("not", [other]) }
          Plan::Expression.new("and", [condition] + others)
        }
        Plan::Expression.new("or", terms)
      end

      # Substitutes a lambda variable with a concrete element. A nested macro that rebinds the
      # same name shadows it, so substitution only descends into its collection operand.
      def substitute(operand, name, element)
        if variable?(operand)
          return Plan::Value.new(element) if operand.name == name
          return operand unless operand.name.start_with?("#{name}.")

          current = element
          operand.name[(name.length + 1)..].split(".").each do |segment|
            unless current.is_a?(Hash) && current.key?(segment)
              raise UnsupportedError, "Cannot resolve \"#{operand.name}\": collection element has no field \"#{segment}\""
            end

            current = current[segment]
          end
          return Plan::Value.new(current)
        end
        return operand unless expression?(operand)

        if LAMBDA_BINDING.include?(operand.operator) && operand.operands.length == 2
          nested_collection, nested_lambda = operand.operands
          if expression_with?(nested_lambda, "lambda") && variable?(nested_lambda.operands[1]) &&
              nested_lambda.operands[1].name == name
            return Plan::Expression.new(operand.operator, [substitute(nested_collection, name, element), nested_lambda])
          end
        end
        Plan::Expression.new(operand.operator, operand.operands.map { |child| substitute(child, name, element) })
      end
    end
  end
end

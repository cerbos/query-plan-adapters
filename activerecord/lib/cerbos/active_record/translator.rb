# frozen_string_literal: true

require "arel"

require_relative "arel_support"
require_relative "attribute_mapping"
require_relative "dialect"
require_relative "errors"
require_relative "plan"
require_relative "regex"
require_relative "relations"
require_relative "string_matching"
require_relative "timestamps"
require_relative "values"

require_relative "translator/arithmetic"
require_relative "translator/casts"
require_relative "translator/collections"
require_relative "translator/comparisons"
require_relative "translator/durations"
require_relative "translator/environment"
require_relative "translator/hierarchies"
require_relative "translator/lists"
require_relative "translator/membership"
require_relative "translator/null_conventions"
require_relative "translator/presence"
require_relative "translator/strings"

module Cerbos
  module ActiveRecord
    # Walks a normalised query plan and builds the equivalent Arel predicate.
    #
    # Two rules drive most decisions:
    #
    # * **Operand order is source order.** `1 < R.attr.x` arrives as
    #   `lt(value(1), variable(x))` and becomes `1 < x`. Never swap operands to put the column
    #   first; that flipped comparisons in other adapters (cerbos/query-plan-adapters#257).
    #
    # * **An error is not false.** CEL denies when evaluation errors (missing attribute,
    #   missing field). SQL UNKNOWN behaves the same: excluded by a predicate and by its
    #   negation. So UNKNOWN is kept, not coerced to a boolean, which is why collection macros
    #   become CASE expressions, not just EXISTS.
    #
    # This file holds the plan walk and the operator table. Each operator family is a module
    # in `translator/`.
    #
    # @see Cerbos::ActiveRecord.query_plan_to_relation
    class Translator
      # Operators whose operands must not be resolved first: they bind an iterator variable, must
      # carry UNKNOWN through a branch, or test an attribute's presence rather than its value.
      STRUCTURAL_OPERATORS = %w[and or not if lambda exists all exists_one filter map has].freeze

      # The comparison operators.
      COMPARISONS = %w[eq ne lt gt le ge].freeze

      # The arithmetic operators, except `div`, and their SQL operators.
      ARITHMETIC = {"add" => "+", "sub" => "-", "mult" => "*", "mod" => "%"}.freeze

      # String operators that become `LIKE`, and where each adds a wildcard.
      STRING_MATCHES = {
        "contains" => {prefix: true, suffix: true},
        "startsWith" => {prefix: false, suffix: true},
        "endsWith" => {prefix: true, suffix: false}
      }.freeze

      # The operators whose result CEL holds as a boolean, so `string()` over one spells
      # `"true"`/`"false"` rather than whatever the database renders a predicate as. `if` is
      # boolean only when an arm is: see {#ternary}.
      BOOLEAN_OPERATORS = (
        %w[and or not exists all exists_one has in hasIntersection has_intersection isSubset ancestorOf descendentOf overlaps] +
        COMPARISONS + STRING_MATCHES.keys + %w[matches] + Plan::SET_FUNCTIONS
      ).freeze

      # The values that `null_attribute_representation` accepts. See
      # {AttributeMapping::NULL_REPRESENTATIONS}.
      NULL_REPRESENTATIONS = AttributeMapping::NULL_REPRESENTATIONS

      # Operators CEL evaluates to a definite boolean over null, so the only ones an
      # attribute's declared convention affects. All others use the call's convention.
      EQUALITY_FAMILY = %w[eq ne in].freeze

      # The ActiveRecord column types that hold a CEL string.
      STRING_COLUMN_TYPES = %i[string text].freeze
      # The ActiveRecord column types that hold a whole number.
      INTEGER_COLUMN_TYPES = %i[integer bigint].freeze
      # The ActiveRecord column types that hold a CEL number.
      NUMERIC_COLUMN_TYPES = %i[integer bigint float decimal].freeze
      # The ActiveRecord column types that hold a CEL number exactly, not as a double.
      EXACT_NUMERIC_COLUMN_TYPES = %i[integer bigint decimal].freeze
      # CEL's int range. A wider whole number in a plan can only be a double.
      INT64_RANGE = (-(2**63))..(2**63 - 1)
      # The ActiveRecord column types that hold an instant.
      TEMPORAL_COLUMN_TYPES = %i[datetime timestamp timestamptz time date].freeze
      # The column types CEL cannot read as a condition: such a column in boolean position is a type error.
      NON_BOOLEAN_COLUMN_TYPES = (STRING_COLUMN_TYPES + NUMERIC_COLUMN_TYPES + TEMPORAL_COLUMN_TYPES).freeze

      include Arithmetic
      include Casts
      include Collections
      include Comparisons
      include Durations
      include Hierarchies
      include Lists
      include Membership
      include NullConventions
      include Presence
      include Strings

      # An operator whose operands are resolved first, so an override can replace it.
      # `translation` runs on the translator with the resolved operands.
      #
      # @attr arity [Integer, Range<Integer>, nil] the operand count (`nil` for any).
      # @attr translation [Proc] the translation of the resolved operands.
      Operator = Struct.new(:arity, :translation)

      # Every non-structural operator. To add one, add an entry here and its method.
      #
      # Arity is checked first: silently dropping an extra operand from a malformed plan could
      # widen the filter.
      OPERATORS = {
        **COMPARISONS.to_h { |name|
          [name, Operator.new(2, ->(left, right) { compare(name, left, right) })]
        },
        **ARITHMETIC.keys.to_h { |name|
          [name, Operator.new(2, ->(left, right) { arithmetic(name, left, right) })]
        },
        **STRING_MATCHES.keys.to_h { |name|
          [name, Operator.new(2, ->(receiver, needle) { string_match(name, receiver, needle) })]
        },
        "div" => Operator.new(2, ->(numerator, denominator) { divide(numerator, denominator) }),
        "matches" => Operator.new(2, ->(receiver, pattern) { regex_match(receiver, pattern) }),
        "in" => Operator.new(2, ->(needle, haystack) { membership(needle, haystack) }),
        "hasIntersection" => Operator.new(2, ->(left, right) { has_intersection(left, right) }),
        "has_intersection" => Operator.new(2, ->(left, right) { has_intersection(left, right) }),
        "except" => Operator.new(2, ->(left, right) { except(left, right) }),
        "size" => Operator.new(1, ->(target) { size(target) }),
        "timestamp" => Operator.new(1, ->(value) { timestamp(value) }),
        "string" => Operator.new(1, ->(value) { cast_to_string(value) }),
        "double" => Operator.new(1, ->(value) { cast_to_double(value) }),
        "int" => Operator.new(1, ->(value) { cast_to_int(value) }),
        "list" => Operator.new(nil, ->(*values) { values }),
        "index" => Operator.new(2, ->(container, key) { list_element(container, key) }),
        "set-field" => Operator.new(2, ->(key, value) { map_entry(key, value) }),
        "struct" => Operator.new(nil, ->(*entries) { map_literal(entries) }),
        "hierarchy" => Operator.new(1..2, ->(value, delimiter = nil) { hierarchy(value, delimiter) }),
        "ancestorOf" => Operator.new(2, ->(ancestor, descendent) { ancestor_of(ancestor, descendent) }),
        "descendentOf" => Operator.new(2, ->(descendent, ancestor) { ancestor_of(ancestor, descendent) }),
        "overlaps" => Operator.new(2, ->(left, right) { overlaps(left, right) }),
        "intersect" => Operator.new(2, ->(left, right) { set_operation("intersect", left, right) }),
        "isSubset" => Operator.new(2, ->(left, right) { is_subset(left, right) }),
        **Plan::SET_FUNCTIONS.to_h { |name|
          [name, Operator.new(2, ->(left, right) { set_function(name, left, right) })]
        },
        "upperAscii" => Operator.new(1, ->(value) { ascii_fold("upperAscii", value, [*"a".."z"], [*"A".."Z"]) }),
        "lowerAscii" => Operator.new(1, ->(value) { ascii_fold("lowerAscii", value, [*"A".."Z"], [*"a".."z"]) }),
        "duration" => Operator.new(1, ->(value) { duration(value) }),
        "timeSince" => Operator.new(1, ->(value) { time_since(value) }),
        "getFullYear" => Operator.new(1..2, ->(value, zone = nil) { full_year(value, zone) })
      }.freeze

      # Operand counts from OPERATORS. Kept for compatibility with code that used it before.
      ARITY = OPERATORS.filter_map { |name, operator| [name, operator.arity] if operator.arity }.to_h.freeze

      # Create a translator.
      #
      # @param model [Class] the model to filter.
      # @param attributes [Hash{String, Symbol => AttributeMapping::Field, AttributeMapping::Relation}]
      #   the attribute map.
      # @param operator_overrides [Hash{String, Symbol => #call}] the operator overrides.
      # @param null_attribute_representation [Symbol, String] the fallback NULL convention.
      #
      # @raise [ArgumentError] when `null_attribute_representation` is not in
      #   {NULL_REPRESENTATIONS}, or an override names one of {STRUCTURAL_OPERATORS}.
      #
      # @see Cerbos::ActiveRecord.query_plan_to_relation
      def initialize(model:, attributes:, operator_overrides: {}, null_attribute_representation: :omitted)
        @model = model
        @attributes = attributes.transform_keys(&:to_s)
        @operator_overrides = operator_overrides.transform_keys(&:to_s)
        @null_attribute_representation = null_attribute_representation.to_sym
        @dialect = Dialect.for(model)
        @matcher = StringMatcher.new(@dialect)

        unless NULL_REPRESENTATIONS.include?(@null_attribute_representation)
          raise ArgumentError,
            "null_attribute_representation must be :explicit or :omitted, got " \
            "#{null_attribute_representation.inspect}"
        end

        @operator_overrides.each_key do |operator|
          if STRUCTURAL_OPERATORS.include?(operator)
            raise ArgumentError,
              "Operator #{operator.inspect} cannot be overridden: it binds scopes or " \
              "branches, so its operands are not resolved before it runs"
          end
        end
      end

      attr_reader :model, :attributes, :operator_overrides, :dialect, :matcher,
        :null_attribute_representation

      # @!attribute [r] model
      #   @return [Class] the model to filter.

      # @!attribute [r] attributes
      #   @return [Hash{String => AttributeMapping::Field, AttributeMapping::Relation}] the
      #     attribute map.

      # @!attribute [r] operator_overrides
      #   @return [Hash{String => #call}] the operator overrides.

      # @!attribute [r] null_attribute_representation
      #   @return [:explicit, :omitted] the fallback NULL convention.

      # @!attribute [r] dialect
      #   @private

      # @!attribute [r] matcher
      #   @private

      # Translate a query plan into a relation over {#model}.
      #
      # @param plan [Object] the query plan, in any shape
      #   {Cerbos::ActiveRecord.query_plan_to_relation} accepts.
      #
      # @return [ActiveRecord::Relation] a filtered relation.
      # @return [ActiveRecord::Relation] `model.none` if the plan always denies.
      # @return [ActiveRecord::Relation] `model.all` if the plan always allows.
      #
      # @raise [Error] when the adapter cannot translate the plan correctly.
      def translate(plan)
        normalised = Plan.normalise(plan)
        return model.none if normalised.always_denied?
        return model.all if normalised.always_allowed?

        # Always check: an attribute can declare `:omitted` even when the call is `:explicit`.
        assert_no_null_operands(normalised.condition)

        @aliaser = Relations::Aliaser.new
        # Keyed by identity: each resolved column is a fresh Arel node passed through unchanged.
        @column_types = {}.compare_by_identity
        @timestamp_operands = {}.compare_by_identity
        @cel_types = {}.compare_by_identity
        @null_representations = {}.compare_by_identity
        @omitted_attributes = {}.compare_by_identity
        @now = nil
        @cel_errors = {}.compare_by_identity
        @position_guards = {}.compare_by_identity
        environment = Environment.new(translator: self, bindings: {})
        ArelSupport.with_dialect(dialect, method(:column_type), method(:schema_column)) do
          model.where(predicate(normalised.condition, environment))
        end
      end

      # @private
      attr_reader :aliaser

      # @private
      def register_column_type(node, owner_model, column_name)
        type = ColumnTypes.type(owner_model, column_name)
        @column_types[node] = type if type
        node
      end

      # @private
      def schema_column(attribute)
        table = attribute.relation
        table = table.left if table.is_a?(Arel::Nodes::TableAlias)
        return unless table.is_a?(Arel::Table)

        @model.connection.schema_cache.columns_hash(table.name)[attribute.name.to_s]
      end

      # @private
      def column_type(node)
        @column_types[node]
      end

      # Records an attribute's declared NULL convention against its resolved Arel node, since
      # operators only see resolved values.
      #
      # @private
      def register_null_representation(node, representation)
        # Recorded even when nil, so {#null_convention} can tell an attribute from a computed node.
        @null_representations[node] = representation
        node
      end

      # Records the column a field attribute resolved to when its convention, declared
      # or inherited from the call, is `:omitted`. Only such a column may meet a null constant in
      # `eq` or `ne`; {#assert_no_null_operands} refuses every other null operand under `:omitted`.
      #
      # @private
      def register_attribute_field(node, mapping)
        if mapping.is_a?(AttributeMapping::Field) &&
            (mapping.null_representation || null_attribute_representation) == :omitted
          @omitted_attributes[node] = true
        end
        node
      end

      # A field read through to-one hops is NULL both when its column is NULL and when a hop has
      # no row. The second is CEL's missing-path error, so under `:explicit`, where a NULL is a
      # value, every operator over the field is UNKNOWN on a row with a missing hop.
      #
      # @private
      def register_hop_guard(node, scope, mapping)
        if (mapping.null_representation || null_attribute_representation) == :explicit
          @position_guards[node] = scope.exists
        end
        node
      end

      # True if the node is a field attribute under `:omitted`. See
      # {#register_attribute_field}.
      #
      # @private
      def omitted_attribute?(node)
        @omitted_attributes.key?(node)
      end

      # True if a NULL in the node reaches CEL as a null value, so a comparison with it must be
      # definite. See {#null_convention}.
      #
      # @private
      def explicit_null?(node)
        null_convention(node) == :explicit
      end

      # The convention a NULL in the node reaches CEL under: its attribute's declaration, else
      # the call's (#592). Nil for a computed node: it is NULL only where CEL errors, so it has
      # no convention.
      #
      # @private
      def null_convention(node)
        return nil unless @null_representations.key?(node)

        @null_representations[node] || null_attribute_representation
      end

      # @private
      def root_table
        model.arel_table
      end

      # A field of a constant map bound to a macro's iterator, as `t.name` reads it. A key the map
      # does not hold, or a field read from a value that is not a map, is a CEL error on every
      # row: UNKNOWN.
      #
      # @private
      def constant_field(map, path)
        path.split(".").reduce(map) do |value, key|
          return cel_type_error unless value.is_a?(Hash) && value.key?(key)

          value[key]
        end
      end

      # Resolves an operand to an Arel node, a Ruby constant, or an intermediate {Values} value.
      #
      # @private
      def evaluate(node, environment)
        case node
        when Plan::Value then constant(node.value)
        when Plan::Variable then environment.resolve(node.name)
        when Plan::Expression then evaluate_expression(node, environment)
        else raise InvalidPlanError, "Unrecognised query plan node: #{node.inspect}"
        end
      end

      private

      # A plan number reaches Ruby through JSON, which decodes a whole double such as -1e19 as
      # an Integer. Beyond int64 it can only be a double, and ActiveRecord refuses to bind such
      # an Integer on PostgreSQL (IntegerOutOf64BitRange), so hold it as the Float it is.
      def constant(value)
        case value
        when Integer then INT64_RANGE.cover?(value) ? value : value.to_f
        when Array then value.map { |element| constant(element) }
        else value
        end
      end

      def evaluate_expression(node, environment)
        result = evaluate_operator(node.operator, node.operands, environment)
        BOOLEAN_OPERATORS.include?(node.operator) ? record_boolean(result) : result
      end

      def evaluate_operator(operator, operands, environment)
        case operator
        when "and", "or" then combine(operator, operands, environment)
        when "not" then negate(operands, environment)
        when "if" then ternary(operands, environment)
        when "exists", "all", "exists_one", "filter", "map" then macro(operator, operands, environment)
        when "index" then index_access(operands, environment)
        when "get-field" then field_access(operands, environment)
        when "has" then presence(operands, environment)
        when "lambda"
          raise InvalidPlanError, "lambda outside a collection macro"
        else
          apply(operator, operands.map { |o| evaluate(o, environment) })
        end
      end

      def predicate(node, environment)
        as_predicate(evaluate(node, environment))
      end

      def as_predicate(value)
        if value.is_a?(Values::ConditionalValue)
          return branches(value.condition, as_predicate(value.then_value), as_predicate(value.else_value))
        end
        return cel_type_error if value.is_a?(Values::IEEEConstant)

        # A constant list, map, number or string where a boolean belongs is a CEL error on every
        # row, and none may reach `where`, which reads a Hash or an Array as conditions of its own.
        if value.is_a?(Hash) || value.is_a?(Array) || value.is_a?(Numeric) ||
            (value.is_a?(::String) && !ArelSupport.arel_node?(value))
          return cel_type_error
        end

        # A collection where a boolean belongs (`filter()`, `map()` or a mapped association as a
        # condition, a conjunct or the operand of `!`) is a list to CEL, whose logical operators
        # take only a boolean. That is a no-such-overload error on every row, decided by the type.
        return cel_type_error if collection?(value)

        # So is a string, number or temporal column.
        return cel_type_error if NON_BOOLEAN_COLUMN_TYPES.include?(column_type(value))

        reject_double_text("a condition", value)
        reject_temporal("a condition", [value])

        # A bare boolean column is valid CEL, but `where` rejects a bare column and PostgreSQL
        # wants a boolean expression. `= TRUE` gives the same result, NULL included.
        predicate = (column_type(value) == :boolean) ? ArelSupport.comparison("eq", value, true) : ArelSupport.to_predicate(value)
        guard_positions([value], predicate)
      end

      # --- structural operators -------------------------------------------------------

      # An empty `and` would be TRUE and allow every row. The planner never emits it, but a
      # truncated or mangled plan might, so it is an error.
      def combine(operator, operands, environment)
        if operands.empty?
          raise InvalidPlanError, "#{operator} has no operands"
        end

        predicates = operands.map { |operand| predicate(operand, environment) }
        (operator == "and") ? ArelSupport.and_node(predicates) : ArelSupport.or_node(predicates)
      end

      def negate(operands, environment)
        unless operands.length == 1
          raise InvalidPlanError, "not takes exactly one operand, got #{operands.length}"
        end
        ArelSupport.not_node(predicate(operands.first, environment))
      end

      # `if(condition, then, else)`.
      #
      # No ELSE on purpose. An UNKNOWN condition (NULL column, missing attribute) is a CEL
      # error and a deny. With no matching WHEN the CASE is NULL, so the row is excluded even
      # under NOT. An ELSE would let it in.
      def ternary(operands, environment)
        unless operands.length == 3
          raise InvalidPlanError, "if takes exactly three operands, got #{operands.length}"
        end

        condition = predicate(operands[0], environment)
        then_value = positioned_arm(evaluate(operands[1], environment))
        else_value = positioned_arm(evaluate(operands[2], environment))

        arms = [then_value, else_value]
        arms.each { |arm| reject_double_text("if", arm) }
        reject_temporal("if", arms)
        # The CASE would hide the error from {#apply}: `(c ? size(aNumber) : 1) in [2, null]`
        # would test the CASE with IS NULL, TRUE wherever `c` picks the error arm.
        # A map or collection arm has no SQL value for the CASE to hold. A list arm is held
        # below, for `in`, `==` and `+` to take each arm.
        if arms.any? { |arm| arm.is_a?(Hash) || collection?(arm) }
          raise UnsupportedOperatorError, "A ternary with a map or collection arm is not translated"
        end
        return cel_type_error if cel_error?(condition)
        # An error arm stays an error only on the rows that select it, so the ternary is held
        # for each consumer to take arm by arm, where the error arm is UNKNOWN again.
        if arms.any? { |arm| cel_error?(arm) } || held_arms?(arms)
          return Values::ConditionalValue.new(condition: condition, then_value: then_value, else_value: else_value)
        end

        type = branch_cel_type(*arms)
        arms = arms.map { |arm| int_constant(arm) } if type == :int
        result = branches(condition, *arms)
        return record_boolean(result) if arms.any? { |arm| boolean_arm?(arm) }

        # Arms of one kind that fix no finer CEL type still give the CASE that kind, so an ordering
        # against an operand of another type is answered as one (see {Comparisons#scalar_kind}).
        kinds = arms.map { |arm| scalar_kind(arm) }.uniq
        record_cel_type(result, type || (kinds.first if kinds.one? && %i[string number].include?(kinds.first)))
      end

      # The arms a single CASE cannot hold, so the ternary is deferred to the enclosing operator.
      # A non-finite arm must not reach SQL. Nor may a string arm beside a number arm: CEL
      # compares the operand with one branch and errors on the other, per row, where one CASE
      # would compare both through a single coercion. SQL has no value for a list arm: `in`,
      # `==` and `+` take each arm. And arithmetic over an int arm beside one that is not is a
      # CEL error only on the rows that select the arm of the other type. An arm CEL can hold as
      # null is one more: the CASE is NULL for it and for an error alike.
      def held_arms?(arms)
        kinds = arms.map { |arm| scalar_kind(arm) }
        arms.any? { |arm| deferred_value?(arm) || arm.is_a?(Array) || arm.nil? || null_convention(arm) == :explicit } ||
          (kinds.uniq.length == 2 && kinds.all? { |kind| %i[string number].include?(kind) }) ||
          (arms.any? { |arm| cel_type(arm) == :int } && !arms.all? { |arm| cel_int?(arm) })
      end

      def boolean_arm?(value)
        value == true || value == false || boolean_value?(value)
      end

      # Records that CEL holds a node as a boolean. See {Casts#boolean_value?}.
      def record_boolean(value)
        ArelSupport.arel_node?(value) ? record_cel_type(value, :bool) : value
      end

      # CEL gives both arms of a ternary one type, so an arm whose type is certain fixes the
      # other's. A whole constant on its own is not certain: the plan ships `1000000` and
      # `1000000.0` as the same number, and string() spells them "1000000" and "1e+06".
      def branch_cel_type(*arms)
        return :int if arms.any? { |arm| cel_type(arm) == :int }
        return :double if arms.any? { |arm| arm.is_a?(Float) && arm.finite? && arm != arm.truncate }
        return :ambiguous_number if arms.any? { |arm| ambiguous_number?(arm) }

        nil
      end

      # A whole constant on an arm the other arm types as an int, bound as the Integer CEL holds.
      # Every plan number is a protobuf double, so the Ruby SDK hands `1000000` over as
      # `1000000.0`, which SQL would render, and string() spell, as a double.
      def int_constant(value)
        return value unless value.is_a?(Float) && value.finite? && value == value.truncate

        INT64_RANGE.cover?(value.to_i) ? value.to_i : value
      end

      def ambiguous_number?(value)
        return true if cel_type(value) == :ambiguous_number
        return false unless value.is_a?(Numeric) && value.finite? && value == value.truncate

        value.to_i.to_s != cel_double_spelling(value.to_f)
      end

      # `CASE WHEN c THEN a WHEN NOT c THEN b END`. No ELSE, so UNKNOWN gives NULL. See
      # {#ternary}.
      def branches(condition, then_value, else_value)
        ArelSupport.case_node(
          [[condition, then_value], [ArelSupport.not_node(condition), else_value]]
        )
      end

      # A binary operation taken arm by arm over its first ternary operand: the ternary's
      # condition, and the operation's result on each arm.
      def arm_by_arm(left, right)
        ternary = left.is_a?(Values::ConditionalValue) ? left : right
        then_value, else_value = [ternary.then_value, ternary.else_value].map { |arm|
          ternary.equal?(left) ? yield(arm, right) : yield(left, arm)
        }
        {condition: ternary.condition, then_value: then_value, else_value: else_value}
      end

      # --- operators with resolved operands -------------------------------------------

      def apply(operator, values)
        unless operator_overrides[operator] || OPERATORS[operator]
          raise UnsupportedOperatorError,
            "Unsupported operator: #{operator}. Supply an operator override if the database " \
            "can express it faithfully."
        end
        assert_arity(operator, values)
        # Every operator reaching here is strict in CEL: an error operand makes the result the
        # error, whatever the other operands are. Rendered, `size(aNumber) in [1, null]` would be
        # `NULL IS NULL`, TRUE where CEL denies.
        return cel_type_error if values.any? { |value| cel_error?(value) }

        override = operator_overrides[operator]
        reject_map_literals(operator, values, override)
        # Only the built-in eq and ne can resolve string() of a double.
        values.each { |value| reject_double_text(operator, value) } if override || !%w[eq ne].include?(operator)
        reject_temporal(operator, values) unless override
        plain = override ? override.call(*values) : dispatch(operator, values)

        guard_positions(values, with_null_conventions(operator, values, plain, overridden: !override.nil?))
      end

      # A list element read by position carries a guard: the position is in range, and the hops
      # to the list exist. Out of range is a CEL error, so every operator over the element is
      # UNKNOWN there, as `CASE WHEN <in range> THEN <result> END`, with no ELSE. The guard is
      # applied around the operator, not to the element: a NULL element is a null value that
      # `== null` and `!=` answer definitely, which an unguarded NULL past the end would mimic.
      def guard_positions(values, result)
        guards = values.filter_map { |value| @position_guards[value] if ArelSupport.arel_node?(value) }
        return result if guards.empty? || result.nil? || cel_error?(result)

        unless ArelSupport.arel_node?(result) || result == true || result == false
          raise UnsupportedOperatorError,
            "A list element read by position can only reach an operator with a scalar " \
            "result, got #{describe(result)}"
        end

        carry_types(result, ArelSupport.case_node([[ArelSupport.and_node(guards), result]]))
      end

      # A ternary arm read by position takes its guard here: the branches CASE would hide it.
      # The arm loses the element's null convention, so a NULL element is UNKNOWN there, which
      # denies as the error would, where CEL compares the null value.
      def positioned_arm(value)
        return value unless ArelSupport.arel_node?(value) && @position_guards.key?(value)

        guard_positions([value], value)
      end

      # The types recorded for one node, carried to the node that replaces it. Never a null
      # convention: the replacement is NULL where the original errors.
      def carry_types(from, to)
        @column_types[to] = @column_types[from] if @column_types.key?(from)
        @cel_types[to] = @cel_types[from] if @cel_types.key?(from)
        @timestamp_operands[to] = true if @timestamp_operands.key?(from)
        to
      end

      def dispatch(operator, values)
        translation = OPERATORS[operator]&.translation
        unless translation
          raise UnsupportedOperatorError,
            "Unsupported operator: #{operator}. Supply an operator override if the database " \
            "can express it faithfully."
        end

        instance_exec(*values, &translation)
      end

      def assert_arity(operator, values)
        expected = OPERATORS[operator]&.arity
        return if expected.nil?
        return if expected.is_a?(Range) ? expected.cover?(values.length) : expected == values.length

        raise InvalidPlanError,
          "#{operator} takes #{expected} operands, but the plan gives #{values.length}"
      end

      # --- helpers --------------------------------------------------------------------

      # A map literal's entry. Only constants: a map holding a column would need its equality
      # built element by element, and no shape asks for that.
      def map_entry(key, value)
        unless key.is_a?(::String) && deep_constant?(value)
          raise UnsupportedOperatorError,
            "A map literal is translated only with string keys and constant values, got " \
            "#{describe(key)} => #{describe(value)}"
        end

        Values::MapEntry.new(key: key, value: value)
      end

      def map_literal(entries)
        unless entries.all?(Values::MapEntry)
          raise InvalidPlanError,
            "struct takes set-field operands, got #{entries.map { |entry| describe(entry) }.join(", ")}"
        end

        entries.to_h { |entry| [entry.key, entry.value] }
      end

      # The operators that compare a map literal by CEL equality without binding it into SQL.
      MAP_OPERATORS = %w[eq ne in hasIntersection list struct].freeze

      def reject_map_literals(operator, values, override)
        return unless values.any? { |value| holds_map?(value) }
        return if override.nil? && MAP_OPERATORS.include?(operator)

        raise UnsupportedOperatorError,
          "#{operator} cannot take a map literal#{" under an operator override" if override}: " \
          "only eq, ne, in and hasIntersection compare one, by CEL equality"
      end

      def holds_map?(value)
        case value
        when Hash, Values::MapEntry then true
        when Array then value.any? { |element| holds_map?(element) }
        else false
        end
      end

      # A constant all the way down: a string, number, boolean or null, or a list or map of
      # those. Not a held {Values} struct: a value that may be NaN or Infinity is no constant.
      def deep_constant?(value)
        case value
        when nil, true, false, Numeric then true
        when ::String then !ArelSupport.arel_node?(value)
        when Array then value.all? { |element| deep_constant?(element) }
        when Hash then value.values.all? { |element| deep_constant?(element) }
        else false
        end
      end

      def record_column_type(node, type)
        @column_types[node] = type
        node
      end

      def constant?(value)
        !ArelSupport.arel_node?(value) && !collection?(value) && !value.nil?
      end

      COLLECTIONS = [
        Values::Collection, Values::FilteredCollection, Values::MappedCollection, Values::ConcatenatedList,
        Values::SetOperation, Values::ConstantList, Values::ConstantProjection, Values::IndexedElement
      ].freeze
      private_constant :COLLECTIONS

      def collection?(value)
        COLLECTIONS.any? { |type| value.is_a?(type) }
      end

      # A value that may be NaN or Infinity, kept out of SQL until a comparison resolves it.
      # See {Values::IEEEConstant}.
      def deferred_value?(value)
        value.is_a?(Values::IEEEConstant) || value.is_a?(Values::ConditionalValue)
      end

      # Refuses collections, then possibly non-finite values, for operators that need scalars.
      def require_scalars(operator, *values)
        values.each { |value| reject_collection(operator, value) }
        values.each { |value| reject_deferred(operator, value) }
      end

      def reject_deferred(operator, value)
        return unless deferred_value?(value)

        if list_operand?(value)
          raise UnsupportedOperatorError,
            "#{operator} cannot take a list chosen by a ternary: SQL has no list value, so only " \
            "in, ==, != and + take each branch in turn"
        end

        raise UnsupportedOperatorError,
          "#{operator} cannot take an operand that may be NaN or Infinity: only a comparison " \
          "can resolve those values without binding them into SQL"
      end

      def reject_collection(operator, value)
        return unless collection?(value)

        raise UnmappedAttributeError,
          "#{operator} cannot take a collection operand (#{describe(value)})"
      end

      DESCRIPTIONS = {
        Values::Collection => "a relation",
        Values::FilteredCollection => "a filtered relation",
        Values::MappedCollection => "a projected relation",
        Values::ConstantList => "a filtered list of constants",
        Values::ConstantProjection => "a projected list of constants",
        Values::Hierarchy => "a hierarchy",
        Values::DoubleText => "string() of a double",
        Values::ConcatenatedList => "a concatenation of a relation",
        Values::IndexedElement => "an element of a relation of structs",
        Values::Duration => "a duration",
        Values::TimeSince => "timeSince()",
        Values::TimestampYear => "getFullYear()",
        Values::ShiftedTimestamp => "a timestamp shifted by a duration",
        Values::ConditionalValue => "a ternary"
      }.freeze
      private_constant :DESCRIPTIONS

      def describe(value)
        return "#{value.kind}() of a relation" if value.is_a?(Values::SetOperation)

        DESCRIPTIONS.fetch(value.class) { "#{value.inspect} (#{value.class})" }
      end
    end
  end
end

# frozen_string_literal: true

require_relative "errors"
require_relative "planner_operators"

module Cerbos
  module MongoDB
    # Reads a +PlanResources+ response into one small syntax tree for the translator.
    #
    # A response arrives in more than one shape: an output object of the official Ruby SDK
    # (https://github.com/cerbos/cerbos-sdk-ruby), or the JSON of a REST or gRPC response after a
    # parse, with the plan either at the top level or under +filter+.
    module Plan
      Expression = Struct.new(:operator, :operands)
      Value = Struct.new(:value)
      Variable = Struct.new(:name)

      ALWAYS_ALLOWED = "KIND_ALWAYS_ALLOWED"
      ALWAYS_DENIED = "KIND_ALWAYS_DENIED"
      CONDITIONAL = "KIND_CONDITIONAL"
      KINDS = [ALWAYS_ALLOWED, ALWAYS_DENIED, CONDITIONAL].freeze

      # BSON has no integer wider than 64 bits. The planner's wire value is a protobuf double, so
      # an integral literal outside that range was always a double; a JSON reader that turned it
      # into a Ruby Integer would otherwise make the driver refuse the whole filter.
      INT64_RANGE = (-(2**63)..(2**63 - 1))

      Normalised = Struct.new(:kind, :condition)

      # Operators the adapter translates that no golden holds yet, so the generated set lacks them.
      TRANSLATED_OPERATORS = (PLANNER_OPERATORS | %w[getFullYear lowerAscii]).freeze

      module_function

      # @return [Normalised]
      def normalise(plan)
        kind, condition = extract(plan)
        kind = kind.to_s
        raise InvalidPlanError, "Unrecognised query plan kind: #{kind.inspect}" unless KINDS.include?(kind)
        if kind == CONDITIONAL && condition.nil?
          raise InvalidPlanError, "Conditional query plan has no condition"
        end

        Normalised.new(kind, (kind == CONDITIONAL) ? rewrite_set_functions(assert_planner_operators(node(condition))) : nil)
      end

      # @api private
      def assert_planner_operators(operand)
        return operand unless operand.is_a?(Expression)
        raise UnsupportedError, "Unsupported operator: #{operand.operator}" unless TRANSLATED_OPERATORS.include?(operand.operator)

        operand.operands.each { |child| assert_planner_operators(child) }
        operand
      end

      # @api private
      def extract(plan)
        if plan.is_a?(Hash)
          plan = symbolish(plan)
          return extract(plan[:filter]) if plan[:filter]

          return [plan[:kind], plan[:condition]]
        end
        return extract(plan.filter) if plan.respond_to?(:filter) && !plan.respond_to?(:kind)

        unless plan.respond_to?(:kind) && plan.respond_to?(:condition)
          raise InvalidPlanError,
            "Cannot read a query plan from #{plan.class}: expected a Cerbos::Output::PlanResources, " \
            "a Hash, or an object responding to #kind and #condition"
        end

        [plan.kind, plan.condition]
      end

      # @api private
      def node(operand)
        case operand
        when Expression, Variable then operand
        when Value then Value.new(literal(operand.value))
        when Hash then hash_node(symbolish(operand))
        else object_node(operand)
        end
      end

      # @api private
      def hash_node(operand)
        return node(operand[:expression]) if operand.key?(:expression)
        # `{"value": null}` is a real constant, so the key is tested, not the value.
        return Value.new(literal(operand[:value])) if operand.key?(:value) && !operand.key?(:operator)
        return Variable.new(operand[:variable].to_s) if operand.key?(:variable)
        if operand.key?(:operator)
          return Expression.new(operand[:operator].to_s, Array(operand[:operands]).map { |child| node(child) })
        end

        raise InvalidPlanError, "Unrecognised query plan operand: #{operand.inspect}"
      end

      # @api private
      def object_node(operand)
        if operand.respond_to?(:operator) && operand.respond_to?(:operands)
          return Expression.new(operand.operator.to_s, Array(operand.operands).map { |child| node(child) })
        end
        return Variable.new(operand.name.to_s) if operand.respond_to?(:name)
        return Value.new(literal(operand.value)) if operand.respond_to?(:value)

        raise InvalidPlanError, "Unrecognised query plan operand: #{operand.inspect}"
      end

      # @api private
      def literal(value)
        case value
        when Integer then INT64_RANGE.cover?(value) ? value : value.to_f
        when Array then value.map { |element| literal(element) }
        when Hash then value.to_h { |key, element| [key.to_s, literal(element)] }
        else value
        end
      end

      # @api private
      def symbolish(hash)
        hash.transform_keys { |key| key.respond_to?(:to_sym) ? key.to_sym : key }
      end

      SET_FUNCTIONS = %w[hasAll hasAny hasOnly hasExactly].freeze

      # Rewrites hasAll, hasAny, hasOnly and hasExactly (CEL list extensions, Cerbos 0.58) into
      # hasIntersection and isSubset, bottom-up, and has_intersection, the deprecated spelling
      # the planner passes through, into hasIntersection. Each rewrite is exact in CEL, errors
      # included.
      #
      # @api private
      def rewrite_set_functions(operand)
        return operand unless operand.is_a?(Expression)

        operator = (operand.operator == "has_intersection") ? "hasIntersection" : operand.operator
        rewritten = Expression.new(operator, operand.operands.map { |child| rewrite_set_functions(child) })
        set_function(rewritten) || rewritten
      end

      # @api private
      def set_function(expr)
        return nil unless SET_FUNCTIONS.include?(expr.operator) && expr.operands.length == 2

        literal = ->(operand) { operand.is_a?(Value) && operand.value.is_a?(Array) }
        operator = expr.operator
        first, second = expr.operands
        # A literal list goes second: `a.hasAll(b)` is `b.hasOnly(a)`, and the other two commute.
        if literal.call(first) && !literal.call(second)
          first, second = second, first
          operator = {"hasAll" => "hasOnly", "hasOnly" => "hasAll"}.fetch(operator, operator)
        end
        subset = lambda do |inner, outer|
          (literal.call(inner) && !literal.call(outer)) ? contains_all(outer, inner.value) : Expression.new("isSubset", [inner, outer])
        end
        case operator
        when "hasAny" then Expression.new("hasIntersection", [first, second])
        when "hasAll" then subset.call(second, first)
        when "hasOnly" then subset.call(first, second)
        else Expression.new("and", [subset.call(second, first), subset.call(first, second)])
        end
      end

      # "+list+ contains every one of +values+", one membership test per value, which has a
      # filter form where isSubset needs $expr.
      #
      # @api private
      def contains_all(list, values)
        return Expression.new("not", [Expression.new("hasIntersection", [list, Value.new([])])]) if values.empty?

        tests = values.map { |value| Expression.new("hasIntersection", [list, Value.new([value])]) }
        (tests.length == 1) ? tests.first : Expression.new("and", tests)
      end
    end
  end
end

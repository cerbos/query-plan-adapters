# frozen_string_literal: true

require_relative "aggregation"
require_relative "errors"
require_relative "mapper"
require_relative "operands"
require_relative "presence"

module Cerbos
  module MongoDB
    # CEL's three-valued logic as one aggregation expression: every condition evaluates to
    # true, false, or null for a CEL error. It is what a query filter cannot say. $elemMatch
    # rebases every path onto the array element, and MongoDB accepts $expr only at the top level,
    # so an element compared with the enclosing document, arithmetic or a ternary inside a macro,
    # and a macro nested over the same collection have no filter form; and a filter has no
    # UNKNOWN, so a negated macro would turn an element's error into a match. Evaluated here
    # instead, a condition is kept where it is `true`, and a negated one where it is `false`: an
    # error is neither, so it denies under both polarities, as it does in CEL.
    #
    # Errors follow CEL: `&&` is false if any operand is false, `||` true if any is true, and an
    # error otherwise wins; exists() is true if any element is, all() false if any element is,
    # and exists_one() raises if any element does. A leaf is an error where one of its operands
    # cannot be evaluated: a nullable field that is null or missing, an absent to-one parent, a
    # field read on an element that is not a document, or any guard Aggregation declares.
    module Logic
      extend Operands

      # A macro's elements are bound to `$$cel_<name>`, apart from the internal `$$cerbos_*`.
      BINDING_PREFIX = "cel_"

      module_function

      # @return [Object] an aggregation expression evaluating to true, false or null
      def truth(node, mapper, bound = [])
        return constant_truth(node.value) if value?(node)
        return bare_truth(node, mapper, bound) if variable?(node)
        raise InvalidPlanError, "Invalid Cerbos expression structure" unless expression?(node)

        case node.operator
        when "and" then all_of(node.operands.map { |child| truth(child, mapper, bound) })
        when "or" then any_of(node.operands.map { |child| truth(child, mapper, bound) })
        when "not" then negate(truth(single(node), mapper, bound))
        when "exists", "all", "exists_one" then macro(node, mapper, bound)
        when "if" then ternary(node, mapper, bound)
        when "has" then presence(node, mapper, bound)
        when *Aggregation::COMPARISONS.keys, "matches", "contains", "startsWith", "endsWith", "in",
          "ancestorOf", "descendentOf", "overlaps", "hasIntersection", "isSubset"
          leaf(node, mapper, bound)
        when "filter", "map", "except", "intersect", "list", "struct"
          # A list or map where CEL needs a boolean is a runtime type error.
          nil
        else
          raise UnsupportedError, "#{node.operator} has no three-valued aggregation form"
        end
      end

      def constant_truth(value)
        raise UnsupportedError, "A non-boolean constant in boolean position is an error" unless boolean?(value)

        value
      end

      def single(node)
        operand_at(node.operands, 0, "#{node.operator} requires an operand")
      end

      def all_of(values)
        with_values(values) { |list| {"$cond" => [{"$in" => [false, list]}, false, {"$cond" => [{"$in" => [nil, list]}, nil, true]}]} }
      end

      def any_of(values)
        with_values(values) { |list| {"$cond" => [{"$in" => [true, list]}, true, {"$cond" => [{"$in" => [nil, list]}, nil, false]}]} }
      end

      def negate(value)
        {"$let" => {"vars" => {"cerbos_x" => value}, "in" => {"$cond" => [{"$eq" => ["$$cerbos_x", nil]}, nil, {"$not" => ["$$cerbos_x"]}]}}}
      end

      def with_values(values)
        {"$let" => {"vars" => {"cerbos_values" => values}, "in" => yield("$$cerbos_values")}}
      end

      # A boolean field in boolean position: anything but a boolean is an error.
      def bare_truth(node, mapper, bound)
        value = Aggregation.build(node, mapper)
        guarded(ok(variable_oks([node.name], mapper, bound) + [{"$eq" => [{"$type" => value}, "bool"]}]), value)
      end

      # A comparison or string predicate: its value where every operand evaluates, else null.
      def leaf(node, mapper, bound)
        if Aggregation::COMPARISONS.key?(node.operator) && Aggregation.temporal_mismatch?(*node.operands, mapper)
          # No ordering between the two types (an error on every document); `==` is false.
          return nil if Aggregation::ORDERINGS.include?(node.operator)

          return guarded(evaluates(node, mapper, bound), node.operator == "ne")
        end
        Aggregation.assert_no_bare_date(node.operands, mapper) if Aggregation::COMPARISONS.key?(node.operator)

        guarded_value(node, mapper, bound)
      end

      # Every filter() and map() under +node+ that its scope evaluates: none inside another
      # macro's lambda.
      def list_macros_in(node)
        return [] unless expression?(node)
        return [node] if %w[filter map].include?(node.operator)
        return [] if Aggregation::LAMBDA_OPERATORS.include?(node.operator)

        node.operands.flat_map { |child| list_macros_in(child) }
      end

      # A scope that binds each filter() and map() under +node+ to a variable, which the guard of
      # +node+ and its value then both read, and the variables to bind around what is rendered in
      # it (see bind). Rendered by each reader instead, a macro nested in another is written out
      # again at every level, and the expression doubles per level. A filter() or map() is null
      # where it raises and never aborts the query, so evaluating it ahead of a branch that would
      # have skipped it returns the same value.
      # @return [Array(Mapper, Hash)]
      def sharing(node, mapper, bound)
        macros = list_macros_in(node).reject { |macro| mapper.shared.key?(macro) }
        return [mapper, {}] if macros.empty?

        shared = mapper.shared.dup
        vars = {}
        macros.each do |macro|
          # Numbered past the enclosing scope's, so a nested binding never shadows one still read.
          name = "cerbos_shared#{shared.size}"
          vars[name] = (macro.operator == "filter") ? filter_value(macro, mapper, bound) : map_value(macro, mapper, bound)
          shared[macro] = "$$#{name}"
        end
        [mapper.sharing(shared), vars]
      end

      def bind(vars, rendered) = vars.empty? ? rendered : {"$let" => {"vars" => vars, "in" => rendered}}

      # +node+ where every operand evaluates and null where one raises, each filter() and map()
      # under it read once. The block, if any, wraps the value.
      def guarded_value(node, mapper, bound)
        scope, vars = sharing(node, mapper, bound)
        value = Aggregation.build(node, scope)
        bind(vars, guarded(evaluates(node, scope, bound), block_given? ? yield(value) : value))
      end

      # Whether +node+ evaluates without a CEL error: each operand does, and the node's own guard
      # holds. A ternary evaluates only the branch its condition selects, and only a boolean
      # condition. `||` evaluates where any operand evaluates to true or every operand to a
      # boolean, `&&` likewise with false.
      def evaluates(node, mapper, bound)
        return true if value?(node)
        return ok(variable_oks([node.name], mapper, bound)) if variable?(node)

        if node.operator == "if" && node.operands.length == 3
          condition, then_branch, else_branch = node.operands
          selected = Aggregation.build(condition, mapper)
          return ok([
            evaluates(condition, mapper, bound),
            {"$eq" => [{"$type" => selected}, "bool"]},
            {"$cond" => [selected, evaluates(then_branch, mapper, bound), evaluates(else_branch, mapper, bound)]}
          ])
        end
        if node.operator == "and" || node.operator == "or"
          # Each operand's value where it evaluates and null where it raises, read once: an
          # operand written out per test would double a nested `&&` or `||` at every level.
          operands = node.operands.map { |child| guarded(evaluates(child, mapper, bound), Aggregation.build(child, mapper)) }
          return decided_or_boolean(operands, node.operator == "or")
        end
        return {"$ne" => [filter_value(node, mapper, bound), nil]} if node.operator == "filter"
        return {"$ne" => [map_value(node, mapper, bound), nil]} if node.operator == "map"
        if Aggregation::LAMBDA_OPERATORS.include?(node.operator)
          raise UnsupportedError, "#{node.operator} inside a value has no three-valued form"
        end

        guard = Aggregation.guard_for(node, mapper)
        if guard && !(guard.is_a?(Hash) && guard.keys == ["$expr"])
          raise UnsupportedError, "A guard with no aggregation form"
        end

        ok(node.operands.map { |child| evaluates(child, mapper, bound) } + (guard ? [guard["$expr"]] : []))
      end

      # has(x): whether the path is stored (and, where a stored null is a missing attribute, not
      # null), or null, an error, where the selection reads through a missing to-one parent or a
      # macro element that is not a document (see Presence).
      def presence(node, mapper, bound)
        operand = Presence.reference(node.operands)
        subject = Presence.subject(operand.name, mapper)
        absent = subject.not_null ? %w[missing null] : %w[missing]
        present = {"$not" => [{"$in" => [{"$type" => Aggregation.build(operand, mapper)}, absent]}]}
        receivers = []
        element = bound.find { |variable| operand.name.start_with?("#{variable}.") }
        receivers << {"$eq" => [{"$type" => "$$#{BINDING_PREFIX}#{element}"}, "object"]} if element
        receivers << {"$eq" => [{"$type" => "$#{subject.receiver}"}, "object"]} if subject.receiver
        receivers.empty? ? present : guarded(ok(receivers), present)
      end

      def ternary(node, mapper, bound)
        condition, then_branch, else_branch = node.operands
        raise InvalidPlanError, "if requires three operands" unless condition && then_branch && else_branch

        {"$let" => {
          "vars" => {"cerbos_condition" => truth(condition, mapper, bound)},
          "in" => {"$switch" => {
            "branches" => [
              {"case" => {"$eq" => ["$$cerbos_condition", true]}, "then" => truth(then_branch, mapper, bound)},
              {"case" => {"$eq" => ["$$cerbos_condition", false]}, "then" => truth(else_branch, mapper, bound)}
            ],
            "default" => nil
          }}
        }}
      end

      # Whether one of +operands+ is +decisive+ or every one is a boolean: what lets `&&` and
      # `||` evaluate. Each operand is null where it raises.
      def decided_or_boolean(operands, decisive)
        booleans = {"$map" => {"input" => "$$cerbos_operands", "in" => {"$eq" => [{"$type" => "$$this"}, "bool"]}}}
        {"$let" => {
          "vars" => {"cerbos_operands" => operands},
          "in" => {"$or" => [{"$in" => [decisive, "$$cerbos_operands"]}, {"$allElementsTrue" => [booleans]}]}
        }}
      end

      def ok(conditions) = conditions.empty? || {"$and" => conditions.uniq}

      def guarded(ok, value) = {"$cond" => [ok, value, nil]}

      # What must hold for each variable to be readable: a nullable one is neither null nor
      # missing, a to-one parent is a document, and a macro element read through a field is a
      # document.
      def variable_oks(names, mapper, bound)
        names.uniq.flat_map { |name|
          element = bound.find { |variable| name.start_with?("#{variable}.") }
          if element
            [{"$eq" => [{"$type" => "$$#{BINDING_PREFIX}#{element}"}, "object"]}] + nullable_ok(name, mapper)
          elsif bound.include?(name)
            # A relation's element read as its projected field is read through a document.
            projected = Aggregation.build(Plan::Variable.new(name), mapper).include?(".")
            (projected ? [{"$eq" => [{"$type" => "$$#{BINDING_PREFIX}#{name}"}, "object"]}] : []) + nullable_ok(name, mapper)
          else
            relation = mapper.relation_of(name)
            parent = if relation&.type == :one
              [{"$eq" => [{"$type" => "$#{relation.name}"}, "object"]}]
            elsif relation&.requires_parent
              # The to-one parent, stored as an array, is stored at all.
              [{"$ne" => [Aggregation.build(Plan::Variable.new(name), mapper), nil]}]
            else
              []
            end
            parent + nullable_ok(name, mapper)
          end
        }
      end

      def nullable_ok(name, mapper)
        return [] unless mapper.nullable?(name)

        [{"$not" => [{"$in" => [{"$type" => Aggregation.build(Plan::Variable.new(name), mapper)}, %w[missing null]]}]}]
      end

      # exists(), all() and exists_one() over a list: the elements' truths, folded as CEL folds
      # them, where the list is an array; an error otherwise.
      def macro(node, mapper, bound)
        collection, lambda = node.operands
        unless collection && expression_with?(lambda, "lambda") && variable?(lambda.operands[1])
          raise UnsupportedError, "#{node.operator} requires a collection and a single-variable lambda"
        end

        return two_variable_macro(node, mapper, bound) if lambda.operands.length == 3

        variable = lambda.operands[1].name
        input, list_ok, scoped, vars = element_scope(collection, variable, mapper, bound)
        values = {"$map" => {
          "input" => input,
          "as" => "#{BINDING_PREFIX}#{variable}",
          "in" => truth(lambda.operands[0], scoped, bound + [variable])
        }}
        bind_all(vars, guarded(list_ok, fold_macro(node.operator, values)))
      end

      # exists(i, e, ...), all(i, e, ...) and exists_one(i, e, ...) over a list: CEL binds the
      # first variable to each position and the second to the element there. Over a map CEL binds
      # a key and its value instead, and the keys of a to-one relation are attribute names the
      # stored subdocument does not carry (see element_scope), so only a reference the mapper
      # declares as a list, or a list the plan builds, is iterated.
      def two_variable_macro(node, mapper, bound)
        collection, lambda = node.operands
        body, index_variable, element_variable = lambda.operands
        raise UnsupportedError, "#{node.operator} requires named iteration variables" unless variable?(element_variable)
        if variable?(collection) && mapper.lookup(collection.name).nil? && mapper.relation_of(collection.name).nil?
          raise UnsupportedError,
            "A two-variable #{node.operator}() over #{collection.name}, which the mapper declares neither " \
            "a field nor a relation: over a map CEL ranges over its keys and values, which a stored " \
            "document does not carry as the application sends them"
        end

        index = index_variable.name
        element = element_variable.name
        input, list_ok, scoped, vars = element_scope(collection, element, mapper, bound)
        scoped = element_mapper(scoped, index, "$#{BINDING_PREFIX}#{index}", nil)
        values = {"$map" => {
          "input" => {"$range" => [0, {"$size" => [input]}]},
          "as" => "#{BINDING_PREFIX}#{index}",
          "in" => {"$let" => {
            "vars" => {"#{BINDING_PREFIX}#{element}" => {"$arrayElemAt" => [input, "$$#{BINDING_PREFIX}#{index}"]}},
            "in" => truth(body, scoped, bound + [element, index])
          }}
        }}
        bind_all(vars, guarded(list_ok, fold_macro(node.operator, values)))
      end

      # The elements' truths, folded as CEL folds them for +operator+.
      def fold_macro(operator, values)
        case operator
        when "exists" then any_of(values)
        when "all" then all_of(values)
        else
          with_values(values) { |list|
            {"$cond" => [{"$in" => [nil, list]}, nil, {"$eq" => [{"$size" => {"$filter" => {"input" => list, "cond" => {"$eq" => ["$$this", true]}}}}, 1]}]}
          }
        end
      end

      # filter(): the elements whose condition is true, or null (a CEL error) where the list is
      # not an array or any element's condition raises. A relation's projection yields the
      # projected field of each kept element.
      def filter_value(node, mapper, bound = mapper.bound)
        return mapper.shared[node] if mapper.shared.key?(node)

        collection, lambda = node.operands
        unless collection && expression_with?(lambda, "lambda") && variable?(lambda.operands[1])
          raise UnsupportedError, "filter requires a collection and a single-variable lambda"
        end

        variable = lambda.operands[1].name
        binding = "#{BINDING_PREFIX}#{variable}"
        input, list_ok, scoped, vars = element_scope(collection, variable, mapper, bound)
        truths = {"$map" => {"input" => input, "as" => binding, "in" => truth(lambda.operands[0], scoped, bound + [variable])}}
        # Each element beside its truth, so the condition is written once for both the error
        # test and the selection.
        kept = {"$map" => {
          "input" => {"$filter" => {
            "input" => {"$zip" => {"inputs" => [input, "$$cerbos_truths"]}},
            "as" => "cerbos_pair",
            "cond" => {"$arrayElemAt" => ["$$cerbos_pair", 1]}
          }},
          "as" => "cerbos_pair",
          "in" => {"$arrayElemAt" => ["$$cerbos_pair", 0]}
        }}
        relation = variable?(collection) ? mapper.lookup(collection.name)&.relation : nil
        if relation&.field
          field = relation.fields[relation.field]&.field || relation.field
          kept = {"$map" => {"input" => kept, "as" => binding, "in" => "$$#{binding}.#{field}"}}
        end
        selected = {"$cond" => [{"$in" => [nil, "$$cerbos_truths"]}, nil, kept]}
        bind_all(vars, guarded(list_ok, {"$let" => {"vars" => {"cerbos_truths" => truths}, "in" => selected}}))
      end

      # map(): each element's projection, or null (a CEL error) where the list is not an array or
      # any projection raises.
      def map_value(node, mapper, bound = mapper.bound)
        return mapper.shared[node] if mapper.shared.key?(node)

        collection, lambda = node.operands
        unless collection && expression_with?(lambda, "lambda") && variable?(lambda.operands[1]) && lambda.operands.length == 2
          raise UnsupportedError, "map requires a collection and a single-variable lambda"
        end

        variable = lambda.operands[1].name
        binding = "#{BINDING_PREFIX}#{variable}"
        input, list_ok, scoped, vars = element_scope(collection, variable, mapper, bound)
        # Each projection in a one-element list where it evaluates, and null where it raises:
        # one pass that writes the projection's guard and its value once each.
        projections = {"$map" => {
          "input" => input,
          "as" => binding,
          "in" => guarded_value(lambda.operands[0], scoped, bound + [variable]) { |value| [value] }
        }}
        projected = {"$map" => {"input" => "$$cerbos_projections", "in" => {"$arrayElemAt" => ["$$this", 0]}}}
        selected = {"$cond" => [{"$in" => [nil, "$$cerbos_projections"]}, nil, projected]}
        bind_all(vars, guarded(list_ok, {"$let" => {"vars" => {"cerbos_projections" => projections}, "in" => selected}}))
      end

      # A macro reads its list several times over: to test it is one, to range over it, and to
      # pick from it. Anything but a path is bound to +$$cerbos_list+ and read through that, or a
      # macro over the result of another would write the inner one out at each read.
      # @return [Array(Object, Hash)] what to read the list through, and the variables to bind
      def list_once(list)
        list.is_a?(String) ? [list, {}] : ["$$cerbos_list", {"cerbos_list" => list}]
      end

      # +macro+ inside one $let per group of +groups+, outermost first.
      def bind_all(groups, macro)
        groups.reverse.reduce(macro) { |rendered, vars| bind(vars, rendered) }
      end

      # The array a macro ranges over, what must hold for it to be one, the mapper its body
      # reads the element with, and the groups of variables to bind around the whole macro
      # (bind_all).
      def element_scope(collection, variable, mapper, bound)
        binding = "$#{BINDING_PREFIX}#{variable}"
        if value?(collection)
          raise UnsupportedError, "A macro over a constant that is not a list" unless collection.value.is_a?(Array)

          input, list = list_once(Aggregation.constant(collection.value))
          return [input, true, element_mapper(mapper, variable, binding, nil), [list]]
        end
        # A list the plan builds from attributes (`[R.attr.a, R.attr.b].exists(...)`, a
        # concatenation): it errors where any part of it does.
        if expression?(collection) && Aggregation.list_typed?(collection)
          scope, shared = sharing(collection, mapper, bound)
          input, list = list_once(Aggregation.build(collection, scope))
          list_ok = ok([evaluates(collection, scope, bound), {"$isArray" => [input]}])
          return [input, list_ok, element_mapper(scope, variable, binding, nil), [shared, list]]
        end
        raise UnsupportedError, "A macro's collection must be a field or a list" unless variable?(collection)

        relation = mapper.lookup(collection.name)&.relation
        if relation && relation.type != :many
          raise UnsupportedError, "A macro over a to-one relation ranges over its keys, which have no three-valued form"
        end

        elements = if relation&.requires_parent
          Aggregation.relation_elements(relation, nil)
        elsif relation
          "$#{relation.name}"
        else
          Aggregation.build(collection, mapper)
        end
        input, list = list_once(elements)
        list_ok = ok(variable_oks([collection.name], mapper, bound) + [{"$isArray" => [input]}])
        [input, list_ok, element_mapper(mapper, variable, binding, relation), [list]]
      end

      # The mapper a macro's body reads with: the element as `$$cel_<variable>` (its projected
      # field for a relation that names one), each element field under it, and every other key
      # as the enclosing mapper reads it.
      def element_mapper(outer, variable, binding, relation)
        prefix = binding
        Mapper.new(lambda { |key|
          next outer.lookup(key) unless key == variable || key.start_with?("#{variable}.")

          field = (key == variable) ? relation&.field : key[(variable.length + 1)..]
          next Mapper::Config.new(prefix, false, nil, nil, nil) if field.nil?

          config = relation&.fields&.[](field)
          path = "#{prefix}.#{config&.field || field}"
          nested = config&.relation && Mapper::Relation.new(
            "#{prefix}.#{config.relation.name}", config.relation.type, config.relation.field, config.relation.requires_parent, config.relation.fields
          )
          Mapper::Config.new(path, config&.nullable, config&.value_parser, config&.value_type, nested)
        }, nullable_default: outer.nullable_default, bound: outer.bound + [variable], shared: outer.shared)
      end
    end
  end
end

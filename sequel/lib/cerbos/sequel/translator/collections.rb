# frozen_string_literal: true

module Cerbos
  module Sequel
    class Translator
      # The collection macros (+exists+, +all+, +exists_one+, +filter+, +map+) and +size()+.
      module Collections
        private

        def macro(operator, operands, environment)
          unless operands.length == 2
            raise InvalidPlanError, "#{operator} takes a collection and a lambda"
          end
          collection = evaluate(operands[0], environment)
          if collection.is_a?(Array)
            return value_list_macro(operator, collection, operands[1], environment)
          end

          scope = require_collection(operator, collection)
          body_node, iterator, position = lambda_parts(operands[1])
          inner = environment.bind(iterator, scope)
          inner = inner.bind(position, element_position(operator, scope)) if position

          case operator
          when "map"
            projection = positioned_arm(evaluate(body_node, inner))
            reject_double_text("map", projection)
            Values::MappedCollection.new(scope: scope, projection: projection)
          when "filter"
            Values::FilteredCollection.new(scope: scope, body: predicate(body_node, inner))
          else
            quantifier(operator, scope, predicate(body_node, inner))
          end
        end

        # The three CEL quantifiers are different in one important way. Each one has different
        # behaviour for an element whose body made an error. Thus each one gets its own guard
        # for that error, and they do not share one guard:
        #
        # * +exists+ ignores the errors if one element gives true;
        # * +all+ ignores the errors if one element gives false;
        # * +exists_one+ never ignores them, because it must count all the elements.
        #
        # A body that can be UNKNOWN needs more than one answer from each element. How the SQL
        # gets them without writing a nested macro once per answer:
        #
        # * a body built with facets ({Truth}) gives each witness the one facet it reads;
        # * any other body that holds a macro, such as a ternary or a comparison over one, is
        #   written once and its value read by aggregates ({#single_pass_quantifier});
        # * a body with no macro in it is small, and each witness tests it as it is.
        def quantifier(operator, scope, body)
          quantified =
            if never_null?(body) then total_quantifier(operator, scope, body)
            elsif readable?(body) then three_valued_quantifier(operator, scope, body)
            else single_pass_quantifier(operator, scope, body)
            end

          # A chain must require its parent hops. Without that, `all` over an absent parent is
          # vacuously TRUE and gives back a row that the PDP denies. See {Relations::Scope#guarded}.
          require_parent(scope, quantified)
        end

        # One subquery that holds the body once, as the value of each element, and aggregates
        # over those values. Two EXISTS would each embed the body, and with it every macro in it.
        def single_pass_quantifier(operator, scope, body)
          over_elements(scope, body) do |trues, falses, unknown|
            case operator
            when "exists"
              SqlSupport.case_node([[SqlSupport.comparison("gt", trues, 0), true], [unknown, nil]], else_value: false)
            when "all"
              SqlSupport.case_node([[SqlSupport.comparison("gt", falses, 0), false], [unknown, nil]], else_value: true)
            when "exists_one"
              SqlSupport.case_node([[unknown, nil]], else_value: SqlSupport.comparison("eq", trues, 1))
            else
              raise UnsupportedOperatorError, "Unsupported collection macro: #{operator}"
            end
          end
        end

        # Yields, over the elements of a scope: how many the body is TRUE for, how many it is
        # FALSE for, and whether it is UNKNOWN for any.
        def over_elements(scope, body)
          scope.aggregate(body, aliaser.next_alias(:elements)) do |value|
            count_where = ->(condition) { SqlSupport.function(:count, [SqlSupport.case_node([[condition, 1]])]) }
            unknown = SqlSupport.comparison(
              "gt", ::Sequel.function(:count).*, SqlSupport.function(:count, [value])
            )
            yield count_where.call(value), count_where.call(SqlSupport.not_node(value)), unknown
          end
        end

        # Each witness reads one facet of the body ({Truth}), so a macro in the body is not
        # embedded once per question asked of it. The CASE asks a body with no facets of its own
        # whether it IS NULL, which is the same rows after the first WHEN and the plainer SQL.
        def three_valued_quantifier(operator, scope, body)
          of = facets_of(body)
          built = facets?(body)

          case operator
          when "exists"
            some_true = witness(scope, of.is_true)
            some_not_false = witness(scope, of.not_false)
            unknown = built ? some_not_false : witness(scope, SqlSupport.is_null(body))
            with_facets(
              SqlSupport.case_node([[some_true, true], [unknown, nil]], else_value: false),
              Truth::Facets.new(some_true, SqlSupport.not_node(some_not_false), SqlSupport.not_node(some_true), some_not_false)
            )
          when "all"
            some_false = witness(scope, of.is_false)
            some_not_true = witness(scope, of.not_true)
            unknown = built ? some_not_true : witness(scope, SqlSupport.is_null(body))
            with_facets(
              SqlSupport.case_node([[some_false, false], [unknown, nil]], else_value: true),
              Truth::Facets.new(SqlSupport.not_node(some_not_true), some_false, some_not_true, SqlSupport.not_node(some_false))
            )
          when "exists_one"
            SqlSupport.case_node(
              [[witness(scope, unknown_of(body)), nil]],
              else_value: SqlSupport.comparison("eq", scope.count(of.is_true), 1)
            )
          else
            raise UnsupportedOperatorError, "Unsupported collection macro: #{operator}"
          end
        end

        # A body that is never NULL has no erroring element, so each quantifier is one subquery.
        def total_quantifier(operator, scope, body)
          case operator
          when "exists" then witness(scope, body)
          when "all" then SqlSupport.not_node(witness(scope, SqlSupport.not_node(body)))
          when "exists_one" then two_valued(SqlSupport.comparison("eq", scope.count(body), 1))
          else raise UnsupportedOperatorError, "Unsupported collection macro: #{operator}"
          end
        end

        # +EXISTS+ over the elements a condition holds for, which is never NULL.
        #
        # On MySQL a condition that holds a subquery is written as the value of a CASE. MySQL
        # turns an EXISTS that stands as a condition of another subquery into a semi join, and
        # for nested ones it materialises the product of every level's table before it applies
        # the correlation: five levels over an 18-row table took 1 s and six took 77 s. As a
        # value, each level stays a subquery MySQL runs for the row and stops at the first match.
        def witness(scope, condition)
          condition = SqlSupport.case_node([[condition, true]], else_value: false) if dialect.mysql? && holds_subquery?(condition)
          two_valued(scope.exists(condition))
        end

        def holds_subquery?(node)
          case node
          when ::Sequel::Dataset then true
          when ::Sequel::SQL::ComplexExpression then node.args.any? { |arg| holds_subquery?(arg) }
          when ::Sequel::SQL::PlaceholderLiteralString then node.args.is_a?(Array) && node.args.any? { |arg| holds_subquery?(arg) }
          else false
          end
        end

        # Holds exactly where a condition is UNKNOWN.
        def unknown_of(condition)
          return SqlSupport.is_null(condition) unless facets?(condition)

          of = facets_of(condition)
          SqlSupport.and_node([of.not_true, of.not_false])
        end

        def require_parent(scope, condition)
          present = scope.parent_present
          present ? only_where(two_valued(present), condition) : condition
        end

        COMPARISONS = %i[= != < > <= >=].freeze

        # True when a predicate is proven never to be NULL: comparisons and IN between NOT NULL
        # columns and constants, IS [NOT] NULL, and AND, OR and NOT of those. A conjunct after
        # `column IS NOT NULL` may read that column. An unrecognised node proves nothing.
        def never_null?(node, known = [])
          return true if @two_valued.key?(node)

          case node
          when true, false then true
          when SqlSupport::BooleanExpression then boolean_never_null?(node, known)
          when ::Sequel::SQL::PlaceholderLiteralString
            node.str == ["(NOT ", ")"] && never_null?(node.args.first, known)
          else false
          end
        end

        def boolean_never_null?(node, known)
          args = node.args
          case node.op
          when :AND
            known = known.dup
            args.all? do |arg|
              never_null?(arg, known).tap { known << arg.args.first if null_test?(arg) && arg.op == :"IS NOT" }
            end
          when :OR then args.all? { |arg| never_null?(arg, known) }
          when :NOT then never_null?(args.first, known)
          when :IS, :"IS NOT" then args.last.nil?
          when :IN
            args.last.is_a?(Array) && !args.last.empty? && [args.first, *args.last].all? { |arg| value_never_null?(arg, known) }
          else COMPARISONS.include?(node.op) && args.all? { |arg| value_never_null?(arg, known) }
          end
        end

        def null_test?(node)
          node.is_a?(SqlSupport::BooleanExpression) && [:IS, :"IS NOT"].include?(node.op) && node.args.last.nil?
        end

        def value_never_null?(value, known)
          case value
          when ::Sequel::LiteralString then false
          when ::String, true, false, ::Integer then true
          when ::Float then value.finite?
          when ::Sequel::SQL::PlaceholderLiteralString
            wrapper = value.is_a?(SqlSupport::Collated) || value.str == "CONVERT(? USING utf8mb4)"
            wrapper && value.args.size == 1 && value_never_null?(value.args.first, known)
          else @not_null_columns.key?(value) || known.any? { |column| column.equal?(value) || column == value }
          end
        end

        # A macro over a list of constants. The planner sends the list itself when the collection
        # is a principal attribute, because it knows those values when it makes the plan.
        #
        # The elements are known here, so the translator evaluates the body one time for each
        # element and joins the results. SQL gives the correct answer without more work: OR and
        # AND obey the same three-valued logic as the CEL quantifiers. OR is TRUE if one element
        # is true, UNKNOWN if no element is true and one is unknown, and FALSE if all are false.
        # That is exactly `exists`. AND is the same for `all`.
        def value_list_macro(operator, values, lambda_node, environment)
          body_node, iterator, position = lambda_parts(lambda_node)
          bind = ->(value, index) {
            bound = environment.bind(iterator, value)
            position ? bound.bind(position, index) : bound
          }
          bodies = values.each_with_index.map { |value, index| predicate(body_node, bind.call(value, index)) }

          quantified =
            case operator
            when "exists" then disjunction(bodies)
            when "all" then conjunction(bodies)
            when "exists_one" then exactly_one_of(bodies)
            when "filter" then return Values::ConstantList.new(elements: values, keeps: bodies)
            when "map"
              projections = values.each_with_index.map { |value, index| positioned_arm(evaluate(body_node, bind.call(value, index))) }
              projections.each do |projection|
                reject_double_text("map", projection)
                reject_collection("map", projection)
                reject_deferred("map", projection)
              end
              return Values::ConstantProjection.new(projections: projections)
            else
              raise UnsupportedOperatorError, "Unsupported collection macro: #{operator}"
            end

          # A list built from attributes, `[R.attr.a, R.attr.b]`, errors as a whole when an
          # element is missing, before the macro sees any element: an OR of the bodies would
          # let a true body for the other element grant the row.
          missing = values.select { |value| SqlSupport.sql_node?(value) && null_convention(value) != :explicit }
          unknown_if_any(missing.map { |value| SqlSupport.is_null(value) }, quantified)
        end

        # CEL's two-variable comprehensions bind an element's position (over a list) or a key
        # (over a map) beside its value. An association gives a row its position only through
        # an `order_field`; a row's columns are not a map whose keys SQL can enumerate.
        def element_position(operator, scope)
          unless scope.ordered?
            raise UnsupportedOperatorError,
              "#{operator} with two variables binds each element's list position or map key: an " \
              "association's rows have no position without order_field on the mapping, and SQL " \
              "cannot enumerate a row's columns as map keys"
          end

          record_cel_type(scope.rank, :int)
        end

        # `left.except(right)`: the elements of `left` that no element of `right` equals, by CEL
        # equality, duplicates kept (Cerbos's `exceptList`). An error in either list — a missing
        # attribute inside `right`, say — is an error of the whole call.
        def except(left, right)
          unless right.is_a?(Array) && right.none? { |element| collection?(element) }
            raise UnsupportedOperatorError,
              "except is translated only with a list literal on its right, got #{describe(right)}"
          end

          case left
          when Values::Collection then except_from_association(left.scope, right)
          when Array then except_from_constants(left, right)
          else
            raise UnsupportedOperatorError,
              "except needs a list on its left, got #{describe(left)}"
          end
        end

        # An association's members that equal no constant on the right, as the body of a
        # filtered association that `size()` counts. A member is a stored scalar list element,
        # which holds null values: `null` equals only a null constant, and a constant of another
        # kind (or a list or map) equals no member at all.
        def except_from_association(scope, right)
          kind = member_kind(scope)
          unless kind && right.all? { |element| deep_constant?(element) }
            raise UnsupportedOperatorError,
              "except over an association is translated only for a member column of a known " \
              "type against a list of constants"
          end

          member = scope.member_column
          candidates = right.reject { |element| composite?(element) || cross_type_literal?(element, kind) }
          present = candidates.compact
          removes_null = candidates.include?(nil)
          body =
            if present.empty?
              removes_null ? SqlSupport.comparison("ne", member, nil) : true
            else
              outside = SqlSupport.not_node(SqlSupport.in_list(member, present))
              if removes_null
                SqlSupport.and_node([SqlSupport.comparison("ne", member, nil), outside])
              else
                SqlSupport.or_node([SqlSupport.comparison("eq", member, nil), outside])
              end
            end
          Values::FilteredCollection.new(scope: scope, body: body)
        end

        # Constants on the left, and on the right constants or columns. A column that does not
        # declare `:explicit` is a missing attribute when NULL, which makes the list, and so the
        # call, an error: every keep is UNKNOWN there. Otherwise an element stays unless it
        # equals some right element, a null only equalling an explicit null.
        def except_from_constants(left, right)
          unless left.all? { |element| deep_constant?(element) }
            raise UnsupportedOperatorError, "except is translated only over a list of constants"
          end

          missing = right.filter_map { |element|
            SqlSupport.is_null(element) if SqlSupport.sql_node?(element) && null_convention(element) != :explicit
          }
          keeps = left.map do |element|
            equal = SqlSupport.or_node(right.map { |other| as_predicate(member_equality(element, other)) })
            kept = (equal == true || equal == false) ? !equal : SqlSupport.not_node(equal)
            unknown_if_any(missing, kept)
          end
          Values::ConstantList.new(elements: left, keeps: keeps)
        end

        # `exists_one` never ignores an element that made an error, so the guard for the error
        # comes first. After that it is an exact count of the elements that are true.
        # How many keeps are TRUE, or UNKNOWN when one is: `filter()` never ignores an element's
        # error, and an error in `except()` is an error of the whole list.
        def count_constant_list(keeps)
          return keeps.count(true) if keeps.all? { |keep| keep == true || keep == false }

          total = keeps
            .map { |keep| SqlSupport.case_node([[keep, 1]], else_value: 0) }
            .reduce { |left, right| SqlSupport.infix("+", left, right) }
          SqlSupport.case_node(
            [[SqlSupport.or_node(keeps.map { |keep| SqlSupport.is_null(keep) }), nil]],
            else_value: total
          )
        end

        def exactly_one_of(bodies)
          matches = bodies
            .map { |body| SqlSupport.case_node([[body, 1]], else_value: 0) }
            .reduce { |left, right| SqlSupport.infix("+", left, right) }

          SqlSupport.case_node(
            [[SqlSupport.or_node(bodies.map { |body| SqlSupport.is_null(body) }), nil]],
            else_value: SqlSupport.comparison("eq", matches, 1)
          )
        end

        def lambda_parts(node)
          unless node.is_a?(Plan::Expression) && node.operator == "lambda" && (2..3).cover?(node.operands.length)
            raise InvalidPlanError, "Expected a lambda operand, got #{node.inspect}"
          end

          body, *variables = node.operands
          unless variables.all?(Plan::Variable)
            raise InvalidPlanError, "Lambda iterator must be a variable, got #{variables.inspect}"
          end

          [body, variables.last.name, (variables.length == 2) ? variables.first.name : nil]
        end

        def require_collection(operator, value)
          return value.scope if value.is_a?(Values::Collection)

          raise UnmappedAttributeError,
            "#{operator} needs a collection, but its operand resolved to #{describe(value)}; " \
            "map that attribute with Cerbos::Sequel.association"
        end

        def filtered_count(scope, body)
          unless readable?(body)
            return over_elements(scope, body) { |trues, _, unknown| SqlSupport.case_node([[unknown, nil]], else_value: trues) }
          end

          SqlSupport.case_node(
            [[scope.exists(unknown_of(body)), nil]], else_value: scope.count(facets_of(body).is_true)
          )
        end

        # CEL's size() is an int, so the count can take `%`.
        def size(target)
          count = count_of(target)
          SqlSupport.sql_node?(count) ? record_cel_type(count, :int) : count
        end

        def count_of(target)
          case target
          when Values::ConstantList
            count_constant_list(target.keeps)
          when Values::Collection
            # size() counts the elements and does not evaluate them. Thus it also counts a
            # member column that is NULL, and no element can make an error. The hop guard is
            # still necessary: over an absent parent the count is 0, and `== 0`, `>= 0` and
            # `!(> 0)` each give back a row that the PDP denies (#309, #316).
            target.scope.guarded(target.scope.count)
          when Values::FilteredCollection
            # filter() is different from exists(). It never ignores an element that made an
            # error. Thus one body with an UNKNOWN result makes the full count unknown.
            target.scope.guarded(filtered_count(target.scope, target.body))
          when Values::SetOperation
            set_operation_size(target)
          when ::String
            target.length
          else
            return cel_type_error if known_non_string?(target)

            require_string_operand("size", target)
            dialect.char_length(target)
          end
        end
      end
    end
  end
end

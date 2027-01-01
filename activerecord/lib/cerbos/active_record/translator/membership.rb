# frozen_string_literal: true

module Cerbos
  module ActiveRecord
    class Translator
      # `in` and `hasIntersection` against a constant list, a list holding a column, or a
      # mapped relation.
      #
      # @private
      module Membership
        private

        def membership(needle, haystack)
          return cel_type_error if cel_error?(needle) || cel_error?(haystack)
          # `x in map` tests the map's keys in CEL. The planner folds a literal map to `==`, but a
          # map can still arrive as a value; answering FALSE would grant its negation.
          haystack = haystack.keys if haystack.is_a?(Hash)
          return composite_membership(needle, haystack) if composite?(needle)
          return relation_membership(haystack.scope, needle) if haystack.is_a?(Values::Collection)
          return projection_membership(needle, haystack.projections) if haystack.is_a?(Values::ConstantProjection)
          return relation_membership(needle.scope, haystack) if needle.is_a?(Values::Collection)

          case haystack
          when Values::ConditionalValue
            # A list chosen by a ternary: test each branch. The CASE has no ELSE, so an UNKNOWN
            # condition stays UNKNOWN.
            return branches(haystack.condition, membership(needle, haystack.then_value), membership(needle, haystack.else_value))
          when Values::ConcatenatedList then return concatenated_membership(needle, haystack)
          when Values::FilteredCollection then return filtered_membership(needle, haystack)
          when Values::MappedCollection then return mapped_membership(needle, haystack)
          end
          # Any other filtered or projected relation, or a filtered list, has no membership
          # translation.
          reject_collection("in", needle)
          reject_collection("in", haystack)
          # `in` over a scalar is a CEL no-overload error.
          return cel_type_error unless haystack.is_a?(Array)

          scalar_membership(needle, haystack)
        end

        # `needle in list.map(t, ...)` over a list of constants. `map()` never ignores an element's
        # error, so a NULL projection (a computed error) makes the list, and the lookup, UNKNOWN.
        # A needle that is not `:explicit` is a missing attribute when NULL, UNKNOWN too.
        # Otherwise it is an ordinary lookup in the projected values.
        def projection_membership(needle, projections)
          errors = projections.filter_map { |projection| ArelSupport.is_null(projection) if ArelSupport.arel_node?(projection) }
          errors << ArelSupport.is_null(needle) if ArelSupport.arel_node?(needle) && null_convention(needle) != :explicit
          unknown_if_any(errors, as_predicate(scalar_membership(needle, projections)))
        end

        # A list or map literal.
        def composite?(value)
          value.is_a?(Array) || value.is_a?(Hash)
        end

        # A list or map needle. A relation's members are scalars, which a list or map never
        # equals, so the answer is FALSE (the chain guard keeps an absent parent UNKNOWN). Against
        # a list of constants it is folded with CEL equality.
        def composite_membership(needle, haystack)
          unless deep_constant?(needle)
            raise UnsupportedOperatorError, "in with a list or map needle holding a column is not translated"
          end
          return haystack.scope.guarded(haystack.scope.exists(false)) if haystack.is_a?(Values::Collection)
          return haystack.any? { |member| member == needle } if haystack.is_a?(Array) && deep_constant?(haystack)

          raise UnsupportedOperatorError,
            "in with a list or map needle is translated only against a relation or a list of constants"
        end

        # `value in R.attr.<relation>`, as an EXISTS over the related rows.
        def relation_membership(scope, value)
          # Without the guard, `!("x" in chain)` over a missing parent is TRUE and returns a
          # denied row (#315). The guard makes it NULL.
          needle_guard(value, scope.guarded(scope.exists(member_equals(scope, value))))
        end

        # A relation's member equal to the needle, as CEL's `in` compares them.
        def member_equals(scope, value)
          member = scope.member_column
          if explicit_null?(value)
            explicit_null_equality(member, value)
          elsif cross_type_literal?(value, member_kind(scope))
            # `"2" in [2]` is false in CEL. SQLite would coerce '2' to 2 (and true to 1).
            false
          else
            ArelSupport.comparison("eq", member, value)
          end
        end

        # A missing needle is an error whatever the list holds, so the membership is UNKNOWN.
        def needle_guard(needle, result)
          return result unless ArelSupport.arel_node?(needle) && !explicit_null?(needle)

          unknown_if_any([ArelSupport.is_null(needle)], result)
        end

        # `value in relation + [constants]`: in some part. A missing parent errors the whole
        # list, so each relation's hop guard wraps the whole test, not just its own part.
        def concatenated_membership(needle, list)
          tests = list.parts.map { |part|
            next relation_membership(part.scope, needle) if part.is_a?(Values::Collection)

            test = membership(needle, part)
            explicit_null?(needle) ? in_with_present_guard(needle, part, test) : test
          }
          list.parts.grep(Values::Collection).reduce(ArelSupport.or_node(tests)) { |result, part| part.scope.guarded(result) }
        end

        # `value in relation.filter(x, body)`. filter() never ignores an element's error, so
        # one UNKNOWN body makes the whole membership UNKNOWN, before any match counts.
        def filtered_membership(needle, filtered)
          scope = filtered.scope
          unless scope.mapping&.member_field
            raise UnsupportedOperatorError,
              "in over a filtered relation of structs: only a relation of scalar members " \
              "(a member_field relation) has elements a value can equal"
          end

          result = scope.guarded(
            ArelSupport.case_node(
              [
                [scope.exists(ArelSupport.is_null(filtered.body)), nil],
                [scope.exists(ArelSupport.and_node([filtered.body, member_equals(scope, needle)])), true]
              ],
              else_value: false
            )
          )
          needle_guard(needle, result)
        end

        # `value in relation.map(x, projection)`: {#intersects_list} with a one-element list.
        def mapped_membership(needle, mapped)
          unless ArelSupport.arel_node?(mapped.projection)
            raise UnsupportedOperatorError,
              "in over a map() whose projection is #{describe(mapped.projection)}: only a " \
              "projection to a scalar value is translated"
          end

          needle_guard(needle, intersects_list(mapped, [needle]))
        end

        def scalar_membership(needle, values)
          members = values.is_a?(Array) ? values : [values]
          # A ternary's empty arm reaches here unfolded.
          return no_member(needle) if members.empty?

          if ArelSupport.arel_node?(needle)
            # A list or map element never equals a scalar column, so it cannot match. A constant
            # needle is folded against it like any other element, below.
            members = members.reject { |member| composite?(member) }
            return no_member(needle) if members.empty?
            # Common case: a column against constants, as an IN clause.
            return constant_membership(needle, members) if members.none? { |member| ArelSupport.arel_node?(member) }
          end

          # A column in the list, or a constant needle: one comparison per element, each as `==`
          # would compare it (#574), under mixed conventions too (#592). E.g. `null in [R.attr.x]`
          # is true when the column is null.
          columns = [needle, *members].select { |operand| ArelSupport.arel_node?(operand) }
          result = ArelSupport.or_node(members.map { |member| member_equality(needle, member) })
          # CEL builds the list before it compares, so a missing attribute or a computed error
          # anywhere errors the whole membership, whatever the other elements say. Under `not` too.
          missing = columns.reject { |column| null_convention(column) == :explicit }
          unknown_if_any(missing.uniq.map { |column| ArelSupport.is_null(column) }, result)
        end

        # No element can match. A missing attribute is still an error, so `!(x in ["5"])` must
        # not grant it.
        def no_member(needle)
          return false if !ArelSupport.arel_node?(needle) || explicit_null?(needle)

          unknown_if_any([ArelSupport.is_null(needle)], false)
        end

        # A column against constants.
        def constant_membership(needle, members)
          # Drop constants of another type: `aNumber in ["5"]` is false in CEL, but SQLite
          # reads '5' as 5 inside IN.
          kind = scalar_kind(needle)
          members = members.reject { |member| cross_type_literal?(member, kind) || (dialect.postgres? && nul_string?(member)) }
          return no_member(needle) if members.empty?

          present = members.compact
          predicates = []
          unless present.empty?
            predicates << ArelSupport.indexable(Arel::Nodes::In.new(
              ArelSupport.operand(needle), present.map { |value| ArelSupport.quote(value) }
            ))
          end
          return ArelSupport.or_node(predicates) if present.length == members.length
          # A computed needle is never null in CEL; NULL is its error, which errors the whole
          # membership. See {Comparisons#computed_node?}.
          return unknown_if_any([ArelSupport.is_null(needle)], ArelSupport.or_node(predicates)) if computed_node?(needle)

          # A null element matches a null attribute (a null value, not a missing one).
          ArelSupport.or_node(predicates << ArelSupport.comparison("eq", needle, nil))
        end

        # CEL equality for one element. A NULL column under `:explicit` is a null value, so a
        # comparison against it must be definite: two nulls are equal, a null and a value are
        # not. A NULL column under `:omitted` is left UNKNOWN; {#scalar_membership} guards it.
        def member_equality(needle, member)
          needle_is_node = ArelSupport.arel_node?(needle)
          member_is_node = ArelSupport.arel_node?(member)

          return ArelSupport.comparison("eq", member, nil) if needle.nil? && member_is_node
          return ArelSupport.comparison("eq", needle, nil) if member.nil? && needle_is_node

          return needle.nil? == member.nil? if needle.nil? || member.nil?

          needle_explicit = needle_is_node && null_convention(needle) == :explicit
          member_explicit = member_is_node && null_convention(member) == :explicit
          definite = (needle_explicit || member_explicit) &&
            [needle, member].all? { |operand| ArelSupport.arel_node?(operand) || constant?(operand) }
          if definite
            return definite_equality("eq", needle, member, needle_explicit, member_explicit)
          end

          ArelSupport.to_predicate(compare("eq", needle, member))
        end

        # The CEL kind of a `member_field` relation's values, from its column type. Nil if the
        # type is not classified.
        def member_kind(scope)
          kind_of_column_type(ColumnTypes.type(scope.model, scope.mapping.member_field))
        end

        # A constant whose CEL kind differs from the elements' can never equal one of them.
        def cross_type_literal?(value, kind)
          return false if kind.nil? || !constant?(value)

          literal_kind = scalar_kind(value)
          !literal_kind.nil? && literal_kind != kind
        end

        def scalar_column?(value)
          ArelSupport.arel_node?(value) &&
            (!scalar_kind(value).nil? || TEMPORAL_COLUMN_TYPES.include?(column_type(value)))
        end

        def has_intersection(left, right)
          # hasIntersection is symmetric and the planner keeps source order, so the literal list
          # can be on either side.
          left, right = right, left if left.is_a?(Array) && !right.is_a?(Array)
          unless right.is_a?(Array)
            # hasIntersection takes two lists: a map or a scalar is CEL's no-overload error. A
            # column might hold an array the adapter cannot see, so it is refused.
            return cel_type_error if right.nil? || right.is_a?(Hash) || constant?(right)

            # Two relations: `hasAny`, member by member.
            return set_function("hasIntersection", left, right)
          end
          # So are two list literals.
          return set_function("hasIntersection", left, right) if left.is_a?(Array)
          # CEL builds the list before it compares, so a missing attribute in it is the error.
          if left.is_a?(Values::Collection) || left.is_a?(Values::MappedCollection)
            return unknown_if_any(missing_members(right), intersects_list(left, right))
          end
          # A scalar is CEL's no-overload error, whatever the list holds.
          return cel_type_error if constant?(left) || scalar_column?(left)

          raise UnmappedAttributeError, "hasIntersection needs a collection, got #{describe(left)}"
        end

        # A relation or a projection against a list literal.
        def intersects_list(left, values)
          case left
          when Values::Collection
            # Nothing intersects an empty list, whatever the relation's members are.
            return left.scope.guarded(ArelSupport::FALSE_SQL) if values.empty?

            # Guarded as in membership (#315). Literals of another type never intersect.
            kind = member_kind(left.scope)
            values = values.reject { |value| cross_type_literal?(value, kind) }
            # A scalar list holds null values, as {Environment#element} registers it, so a null
            # literal matches a NULL element rather than reading as a computed error.
            member = register_null_representation(left.scope.member_column, :explicit)
            left.scope.guarded(left.scope.exists(scalar_membership(member, values)))
          when Values::MappedCollection
            # map() never ignores an element's error, so check for errors before matches.
            left.scope.guarded(
              ArelSupport.case_node(
                [
                  [left.scope.exists(ArelSupport.is_null(left.projection)), nil],
                  [left.scope.exists(scalar_membership(left.projection, values)), true]
                ],
                else_value: false
              )
            )
          end
        end
      end
    end
  end
end

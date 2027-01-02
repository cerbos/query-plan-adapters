// Copyright 2021-2026 Zenauth Ltd.
// SPDX-License-Identifier: Apache-2.0

using System.Linq.Expressions;
using System.Reflection;
using Microsoft.EntityFrameworkCore;

namespace Cerbos.QueryPlan.EntityFrameworkCore;

/// <summary>
/// A translated plan node. A boolean is a pair of two-valued predicates, one selecting the rows where
/// CEL says true and one where it says false; a row in neither is a CEL error, which Cerbos denies under
/// both polarities. Negation swaps the pair, so no SQL NOT ever meets a NULL, and the predicate means the
/// same under EF's C# null semantics and under <c>UseRelationalNulls</c>.
/// </summary>
internal abstract record Term;

internal sealed record BoolTerm(Expression True, Expression False) : Term
{
    public static readonly BoolTerm Error = new(Ex.False, Ex.False);

    private readonly Expression? _decided;

    private BoolTerm(Expression @true, Expression @false, Expression? decided) : this(@true, @false) => _decided = decided;

    /// <summary>
    /// A two-valued predicate selecting the rows where the boolean is no error: those of <see cref="True"/>
    /// and <see cref="False"/> together. A term that knows a smaller predicate for them states it, so a
    /// reader that asks only whether the boolean is decided does not embed both polarities.
    /// </summary>
    public Expression Decided
    {
        get => _decided ?? Ex.Or(True, False);
        init => _decided = value;
    }

    /// <summary>Whether <see cref="Decided"/> is a predicate of its own rather than both polarities together.</summary>
    public bool StatesDecided => _decided is not null;

    public BoolTerm Negate() => new(False, True, _decided);

    /// <summary>True where any term is, false where every term is.</summary>
    public static BoolTerm AnyOf(IEnumerable<BoolTerm> terms)
    {
        var list = terms.ToList();
        var any = new BoolTerm(Ex.Or([.. list.Select(t => t.True)]), Ex.And([.. list.Select(t => t.False)]));
        if (list.All(t => t._decided is null)) return any;
        // Decided where some term is true, and otherwise only where every term is decided. A lone term
        // that can be an error is true only where it is decided, so its True adds nothing.
        var open = list.Where(t => !Ex.IsTrue(t.Decided)).ToList();
        var trues = open is [{ _decided: not null } only] ? list.Where(t => !ReferenceEquals(t, only)) : list;
        return any with { Decided = Ex.Or([.. trues.Select(t => t.True), Ex.And([.. open.Select(t => t._decided ?? t.False)])]) };
    }

    /// <summary>True where every term is, false where any term is.</summary>
    public static BoolTerm AllOf(IEnumerable<BoolTerm> terms) => AnyOf(terms.Select(t => t.Negate())).Negate();

    /// <summary>The same boolean, an error wherever <paramref name="defined"/> does not hold.</summary>
    public BoolTerm When(Expression defined) =>
        new(Ex.And(defined, True), Ex.And(defined, False), _decided is null ? null : Ex.And(defined, _decided));
}

/// <summary>A plan constant: string, double, bool, <see cref="CelNull"/>, list, map, timestamp or duration.</summary>
internal sealed record ConstTerm(object Value) : Term;

/// <summary>
/// A scalar read from the store. <see cref="Value"/> means something only where <see cref="Defined"/>
/// holds. Where <see cref="Nullable"/> is false, <see cref="Defined"/> already excludes a null value.
/// </summary>
internal sealed record ScalarTerm(Expression Value, Expression Defined, ScalarKind Kind, bool Nullable) : Term
{
    /// <summary>The same value, with a null counted as an error, as every operator but equality does.</summary>
    public ScalarTerm Strict() => Nullable ? this with { Defined = Ex.And(Defined, Ex.NotNull(Value)), Nullable = false } : this;
}

/// <summary>A value every row errors on.</summary>
internal sealed record ErrorTerm : Term
{
    public static readonly ErrorTerm Instance = new();
}

/// <summary>
/// A list held as related rows. <see cref="Element"/> builds the term for one element row, and
/// <see cref="Position"/>, when the mapping declares one, reads the row's index in the list.
/// </summary>
internal sealed record ListTerm(Expression Source, Type ElementType, Func<Expression, Term> Element, Expression Defined, LambdaExpression? Position = null) : Term;

/// <summary>An element of a list of objects, inside a lambda body.</summary>
internal sealed record ObjectTerm(Expression Target, IReadOnlyDictionary<string, Mapping> Fields) : Term;

/// <summary>The value of <c>hierarchy(path, delimiter)</c>: the path is a string, or a list of segments.</summary>
internal sealed record HierarchyTerm(Term Path, string Delimiter) : Term;

/// <summary>
/// A value that is one of several terms, chosen by mutually exclusive two-valued guards; a row no guard
/// selects is a CEL error. Every operator distributes over the arms, so a ternary with branches of
/// different types, a division that can be NaN or a map literal indexed by a column keep their exact
/// per-row meaning.
/// </summary>
internal sealed record CaseTerm(IReadOnlyList<(Expression When, Term Then)> Arms) : Term;

/// <summary><c>string()</c> of a number read from the store, compared only against literals.</summary>
internal sealed record NumberTextTerm(ScalarTerm Number) : Term;

/// <summary>A timestamp read from the store, shifted by a constant duration.</summary>
internal sealed record ShiftedTimestampTerm(ScalarTerm Timestamp, System.Numerics.BigInteger Nanos) : Term;

/// <summary><c>timeSince()</c> of a timestamp read from the store: the clock minus the column.</summary>
internal sealed record SinceTerm(ScalarTerm Timestamp) : Term;

/// <summary><c>getFullYear()</c> of a timestamp read from the store, compared only against number literals.</summary>
internal sealed record YearTerm(ScalarTerm Timestamp) : Term;

/// <summary>A list literal whose items each remain only where <c>Keep</c> holds: a filter, except or intersect over a literal.</summary>
internal sealed record GuardedList(IReadOnlyList<(Expression Keep, Term Item)> Items, Expression Defined) : Term;

/// <summary>A list known only by its size and whether it is empty: intersect() over related rows.</summary>
internal sealed record CountedList(Expression Count, Expression Defined, BoolTerm Empty) : Term;

/// <summary>Lists concatenated with <c>+</c>, at least one of them read from the store.</summary>
internal sealed record ConcatList(IReadOnlyList<Term> Parts) : Term;

/// <summary>A list literal with members read from the store. A member that errors makes the whole list an error.</summary>
internal sealed record TermList(IReadOnlyList<Term> Items) : Term
{
    public Expression Defined { get; } = Ex.And([.. Items.Select(DefinedOf)]);

    public static Expression DefinedOf(Term t) => t switch
    {
        ScalarTerm s => s.Defined,
        BoolTerm b => b.Decided,
        ErrorTerm => Ex.False,
        ListTerm l => l.Defined,
        TermList l => l.Defined,
        GuardedList g => g.Defined,
        CountedList c => c.Defined,
        ConcatList c => Ex.And([.. c.Parts.Select(DefinedOf)]),
        CaseTerm c => Ex.Or([.. c.Arms.Select(a => a.When)]),
        NumberTextTerm n => n.Number.Defined,
        ShiftedTimestampTerm s => s.Timestamp.Defined,
        SinceTerm s => s.Timestamp.Defined,
        YearTerm y => y.Timestamp.Defined,
        HierarchyTerm h => DefinedOf(h.Path),
        _ => Ex.True,
    };
}

/// <summary>Expression-tree helpers that fold constants, so a translated plan stays as small as the plan.</summary>
internal static class Ex
{
    public static readonly ConstantExpression True = Expression.Constant(true);
    public static readonly ConstantExpression False = Expression.Constant(false);

    public static bool IsTrue(Expression e) => e is ConstantExpression { Value: true };

    public static bool IsFalse(Expression e) => e is ConstantExpression { Value: false };

    public static Expression And(params Expression[] items)
    {
        Expression result = True;
        foreach (var item in items)
        {
            if (IsFalse(item)) return False;
            if (IsTrue(item)) continue;
            result = IsTrue(result) ? item : Expression.AndAlso(result, item);
        }
        return result;
    }

    public static Expression Or(params Expression[] items)
    {
        Expression result = False;
        foreach (var item in items)
        {
            if (IsTrue(item)) return True;
            if (IsFalse(item)) continue;
            result = IsFalse(result) ? item : Expression.OrElse(result, item);
        }
        return result;
    }

    /// <summary>Negates a predicate. Only ever applied to a two-valued predicate.</summary>
    public static Expression Not(Expression e) => e switch
    {
        ConstantExpression { Value: true } => False,
        ConstantExpression { Value: false } => True,
        UnaryExpression { NodeType: ExpressionType.Not } u => u.Operand,
        _ => Expression.Not(e),
    };

    public static Expression NotNull(Expression e) =>
        CanBeNull(e.Type) ? Expression.NotEqual(e, Expression.Constant(null, e.Type)) : True;

    public static Expression IsNull(Expression e) =>
        CanBeNull(e.Type) ? Expression.Equal(e, Expression.Constant(null, e.Type)) : False;

    public static bool CanBeNull(Type t) => !t.IsValueType || System.Nullable.GetUnderlyingType(t) != null;

    /// <summary>
    /// A constant EF sends as a query parameter rather than inlining, so one compiled query serves every
    /// value.
    /// </summary>
    public static Expression Parameter(object? value, Type type)
    {
        var holder = typeof(Holder<>).MakeGenericType(type).GetConstructors()[0].Invoke([value]);
        return Expression.Property(Expression.Constant(holder), "Value");
    }

    private sealed class Holder<T>(T value)
    {
        public T Value { get; } = value;
    }

    private static readonly MethodInfo LikeMethod = typeof(DbFunctionsExtensions).GetMethod(
        nameof(DbFunctionsExtensions.Like), [typeof(DbFunctions), typeof(string), typeof(string), typeof(string)])!;

    private static readonly Expression Functions = Expression.Property(null, typeof(EF), nameof(EF.Functions));

    public static Expression Like(Expression value, string pattern) => Like(value, Parameter(pattern, typeof(string)));

    public static Expression Like(Expression value, Expression pattern) =>
        Expression.Call(LikeMethod, Functions, value, pattern, Expression.Constant(Cel.LikeEscape));

    private static readonly MethodInfo CollateMethod = typeof(RelationalDbFunctionsExtensions)
        .GetMethod(nameof(RelationalDbFunctionsExtensions.Collate))!.MakeGenericMethod(typeof(string));

    public static Expression Collate(Expression value, string collation) =>
        Expression.Call(CollateMethod, Functions, value, Expression.Constant(collation));

    private static readonly MethodInfo ConcatMethod = typeof(string).GetMethod(nameof(string.Concat), [typeof(string), typeof(string)])!;

    public static Expression Concat(Expression a, Expression b) => Expression.Add(a, b, ConcatMethod);

    private static readonly MethodInfo CompareMethod = typeof(string).GetMethod(nameof(string.Compare), [typeof(string), typeof(string)])!;

    public static Expression CompareStrings(Expression a, Expression b) => Expression.Call(CompareMethod, a, b);

    public static Expression Call(string method, Type elementType, params Expression[] args) =>
        Expression.Call(typeof(Enumerable), method, [elementType], args);

    public static Expression Lambda(Expression body, ParameterExpression parameter) =>
        Expression.Lambda(typeof(Func<,>).MakeGenericType(parameter.Type, typeof(bool)), body, parameter);

    /// <summary>Replaces a mapping lambda's parameter with <paramref name="target"/>.</summary>
    public static Expression Rebind(LambdaExpression path, Expression target) =>
        new Rebinder(path.Parameters[0], target).Visit(path.Body);

    private sealed class Rebinder(ParameterExpression from, Expression to) : ExpressionVisitor
    {
        protected override Expression VisitParameter(ParameterExpression node) => node == from ? to : base.VisitParameter(node);
    }

    /// <summary>
    /// Every to-one navigation a member chain passes through must be present: a null navigation is a
    /// missing attribute, not a null value.
    /// </summary>
    public static Expression HopsPresent(Expression body)
    {
        var checks = new List<Expression>();
        var current = Unwrap(body);
        while (current is MemberExpression { Expression: { } inner })
        {
            inner = Unwrap(inner);
            if (inner is not ParameterExpression && !inner.Type.IsValueType && inner.Type != typeof(string))
            {
                checks.Add(Expression.NotEqual(inner, Expression.Constant(null, inner.Type)));
            }
            current = inner;
        }
        checks.Reverse();
        return And([.. checks]);
    }

    /// <summary>The owner of a member chain's last member is present: every navigation up to and including it.</summary>
    public static Expression OwnerPresent(Expression body)
    {
        if (Unwrap(body) is not MemberExpression { Expression: { } inner }) return True;
        inner = Unwrap(inner);
        Expression present = inner is ParameterExpression || inner.Type.IsValueType ? True : Expression.NotEqual(inner, Expression.Constant(null, inner.Type));
        return And(HopsPresent(inner), present);
    }

    public static Expression Unwrap(Expression e) =>
        e is UnaryExpression { NodeType: ExpressionType.Convert or ExpressionType.ConvertChecked } u ? Unwrap(u.Operand) : e;

    /// <summary>A column type the application sends <c>check()</c> as text: a Guid or a DateOnly.</summary>
    public static bool ReadAsText(Type type) => (System.Nullable.GetUnderlyingType(type) ?? type) is var t && (t == typeof(Guid) || t == typeof(DateOnly));

    /// <summary>Normalises a column to the nullable type its kind compares in.</summary>
    public static Expression Normalise(Expression value, ScalarKind kind)
    {
        var target = kind switch
        {
            ScalarKind.String => typeof(string),
            ScalarKind.Double => typeof(double?),
            ScalarKind.Bool => typeof(bool?),
            _ => System.Nullable.GetUnderlyingType(value.Type) is { } u ? typeof(System.Nullable<>).MakeGenericType(u)
                : value.Type.IsValueType ? typeof(System.Nullable<>).MakeGenericType(value.Type) : value.Type,
        };
        return value.Type == target ? value : Expression.Convert(value, target);
    }
}

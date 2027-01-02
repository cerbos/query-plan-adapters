// Copyright 2021-2026 Zenauth Ltd.
// SPDX-License-Identifier: Apache-2.0

using System.Collections.Immutable;
using System.Linq.Expressions;
using System.Numerics;
using System.Reflection;
using Cerbos.Api.V1.Engine;
using Operand = Cerbos.Api.V1.Engine.PlanResourcesFilter.Types.Expression.Types.Operand;
using PlanExpression = Cerbos.Api.V1.Engine.PlanResourcesFilter.Types.Expression;

namespace Cerbos.QueryPlan.EntityFrameworkCore;

internal sealed partial class Translator
{
    private const int MaxUnrolledElements = 64;

    /// <summary>CEL's int range as doubles: int() of a double at or beyond either bound is an error.</summary>
    private const double IntUpper = 9223372036854775808.0;
    private const double IntLower = -9223372036854775808.0;

    /// <summary>
    /// A bound on an int sum, difference or product computed in double space that proves the exact
    /// result fits an int64: the largest double below 2^63 is 2^63 - 1024, and the rounding of the
    /// double-space result stays within that margin.
    /// </summary>
    private const double IntOverflowMargin = 9223372036854773760.0;

    private readonly DatabaseProvider _provider;
    private readonly NullConvention _defaultNulls;
    private readonly ParameterExpression _root;
    private readonly IReadOnlyDictionary<string, Mapping> _rootMap;
    private readonly CelTimestamp _now;
    private readonly Microsoft.EntityFrameworkCore.Metadata.IModel _model;

    public Translator(DatabaseProvider provider, Microsoft.EntityFrameworkCore.Metadata.IModel model, NullConvention defaultNulls, ParameterExpression root, IReadOnlyDictionary<string, Mapping> rootMap, DateTimeOffset now)
    {
        _provider = provider;
        _model = model;
        _defaultNulls = defaultNulls;
        _root = root;
        _rootMap = rootMap;
        _now = CelTimestamp.FromDateTimeOffset(now);
    }

    public Expression TranslateCondition(Operand condition) =>
        AsBool(Translate(condition, ImmutableDictionary<string, Term>.Empty)).True;

    private Term Translate(Operand operand, ImmutableDictionary<string, Term> scope, bool singleAdmitted = false) => operand.NodeCase switch
    {
        Operand.NodeOneofCase.Value => new ConstTerm(Cel.FromProto(operand.Value)),
        Operand.NodeOneofCase.Variable => Resolve(operand.Variable, scope, singleAdmitted),
        Operand.NodeOneofCase.Expression => TranslateExpression(operand.Expression, scope),
        _ => throw new QueryPlanRefusedException($"The plan holds an empty operand ({operand.NodeCase})."),
    };

    private Term TranslateExpression(PlanExpression e, ImmutableDictionary<string, Term> scope)
    {
        var ops = e.Operands;
        var op = e.Operator;
        Term Arg(int i) => Translate(ops[i], scope);
        IList<Operand> Arity(int n) => ops.Count == n
            ? ops
            : throw new QueryPlanRefusedException($"Operator '{op}' takes {n} operands, and the plan gives it {ops.Count}.");
        Term Only() => Translate(Arity(1)[0], scope);
        Term Unary(Func<Term, Term> f) => Over(Only(), f);
        Term Binary(Func<Term, Term, Term> f) => Over(Translate(Arity(2)[0], scope), Arg(1), f);
        Term Comparison(Func<Term, Term, Term> f, bool symmetric) => Over(
            Translate(Arity(2)[0], scope, SingleAdmitted(ops[0], ops[1])),
            Translate(ops[1], scope, symmetric && SingleAdmitted(ops[1], ops[0])),
            f);
        return op switch
        {
            "and" => BoolTerm.AllOf(ops.Select(o => AsBool(Translate(o, scope)))),
            "or" => BoolTerm.AnyOf(ops.Select(o => AsBool(Translate(o, scope)))),
            "not" => AsBool(Only()).Negate(),
            "if" => Ternary(AsBool(Translate(Arity(3)[0], scope)), Arg(1), Arg(2)),
            "eq" or "ne" or "lt" or "le" or "gt" or "ge" => Comparison((a, b) => Compare(op, a, b), symmetric: true),
            "in" => Comparison(In, symmetric: false),
            "startsWith" or "endsWith" or "contains" => Binary((a, b) => StringMatch(op, a, b)),
            "matches" => Binary(Matches),
            "size" => Unary(Size),
            "has" => Has(Arity(1)[0], scope),
            "mod" => Over(SizeAsInt(Arity(2)[0], scope), SizeAsInt(ops[1], scope), (a, b) => Arithmetic(op, a, b)),
            // Compare operands in the same scope, before parameterization hides their literal
            // values. For a conditional operand each arm divides only by itself.
            "div" when ops.Count == 2 && ops[0].Equals(ops[1]) => Over(Arg(0), term => Arithmetic("div", term, term)),
            "add" or "sub" or "mult" or "div" => Binary((a, b) => Arithmetic(op, a, b)),
            "exists" or "all" or "exists_one" or "filter" or "map" => Macro(op, ops, scope),
            "hasIntersection" or "has_intersection" => Binary(HasIntersection),
            "except" or "intersect" or "isSubset" => Binary((a, b) => ListFunction(op, a, b)),
            "list" => ListOf([.. ops.Select(o => Translate(o, scope))]),
            "struct" => Struct(ops, scope),
            "timestamp" => Unary(Timestamp),
            "timeSince" => Unary(TimeSince),
            "getFullYear" => Unary(FullYear),
            "duration" => Duration(Only()),
            "string" => Unary(ToText),
            "double" => Unary(ToDouble),
            "int" => Unary(ToInt),
            "upperAscii" or "lowerAscii" => Unary(t => AsciiCase(op == "upperAscii", t)),
            "get-field" => GetField(Arity(2), scope),
            "index" => IndexOf(Arity(2), scope),
            "hierarchy" => HierarchyOf(ops.Select(o => Translate(o, scope)).ToList()),
            "ancestorOf" or "descendentOf" or "overlaps" => Binary((a, b) => HierarchyRelation(op, a, b)),
            "immediateChildOf" or "immediateParentOf" or "siblingOf" or "commonAncestors" =>
                throw Refuse($"The hierarchy function {op}() has no translation in this adapter."),
            "lambda" => throw Refuse("A lambda appears outside a macro."),
            _ => throw Refuse($"Operator '{op}' has no translation."),
        };
    }

    /// <summary>size() is a CEL int, which % requires.</summary>
    private Term SizeAsInt(Operand operand, ImmutableDictionary<string, Term> scope)
    {
        var term = Translate(operand, scope);
        if (operand.Expression?.Operator != "size") return term;
        return term switch
        {
            ScalarTerm { Kind: ScalarKind.Double } s => s with { Value = Expression.Convert(s.Value, typeof(long?)), Kind = ScalarKind.Int },
            ConstTerm { Value: double d } when Cel.IsIntLiteral(d, out var n) => new ConstTerm(n),
            _ => term,
        };
    }

    private static Term ListOf(IReadOnlyList<Term> items) =>
        items.All(i => i is ConstTerm) ? new ConstTerm(items.Select(i => ((ConstTerm)i).Value).ToList()) : new TermList(items);

    private static Term Duration(Term term) => term is ConstTerm { Value: string s }
        ? Cel.ParseDuration(s) is { } d ? new ConstTerm(d) : ErrorTerm.Instance
        : throw Refuse("duration() over a value read from the store has no translation; only a literal duration is supported.");

    private static Term ToDouble(Term term) => term switch
    {
        ConstTerm { Value: double } c => c,
        ConstTerm { Value: long l } => new ConstTerm((double)l),
        ScalarTerm { Kind: ScalarKind.Double } num => num.Strict(),
        ScalarTerm { Kind: ScalarKind.Int } i => new ScalarTerm(Expression.Convert(i.Strict().Value, typeof(double?)), i.Strict().Defined, ScalarKind.Double, false),
        _ => throw Refuse("double() is translated only over a number: a SQL CAST of a string accepts spellings CEL rejects as malformed."),
    };

    private Term GetField(IList<Operand> ops, ImmutableDictionary<string, Term> scope)
    {
        if (ops[1].NodeCase != Operand.NodeOneofCase.Variable)
        {
            throw Refuse("get-field() names its field with something other than an identifier.");
        }
        if (ops[0].NodeCase == Operand.NodeOneofCase.Variable && Compound(ops[0].Variable, ops[1].Variable, scope) is { } field)
        {
            return field;
        }
        return Over(Translate(ops[0], scope), t => Member(t, ops[1].Variable, ops[1].Variable));
    }

    private Term IndexOf(IList<Operand> ops, ImmutableDictionary<string, Term> scope)
    {
        if (ops[0].NodeCase == Operand.NodeOneofCase.Variable && ops[1].NodeCase == Operand.NodeOneofCase.Value
            && ops[1].Value.KindCase == Google.Protobuf.WellKnownTypes.Value.KindOneofCase.StringValue
            && Compound(ops[0].Variable, ops[1].Value.StringValue, scope) is { } member)
        {
            return member;
        }
        return Over(Translate(ops[0], scope), Translate(ops[1], scope), Index);
    }

    private static QueryPlanRefusedException Refuse(string message) => new(message);

    private static QueryPlanRefusedException NumberTextRefusal() => Refuse("string() of a number is translated only against a literal: CEL's rendering of a number has no SQL spelling that agrees with it on every provider.");

    // -- conditional values ---------------------------------------------------------------------

    /// <summary>Applies <paramref name="f"/> under the arms of a conditional value.</summary>
    private static Term Over(Term t, Func<Term, Term> f) =>
        t is CaseTerm c ? Cases(c.Arms.Select(a => (a.When, f(a.Then)))) : f(t);

    private static Term Over(Term a, Term b, Func<Term, Term, Term> f) =>
        a is CaseTerm ? Over(a, x => Over(b, y => f(x, y))) : Over(b, y => f(a, y));

    /// <summary>
    /// A conditional value from its arms: nested arms flatten, error arms vanish, and arms that are all
    /// booleans become one boolean, since a boolean already carries a predicate per polarity.
    /// </summary>
    private static Term Cases(IEnumerable<(Expression When, Term Then)> arms)
    {
        var flat = new List<(Expression When, Term Then)>();
        foreach (var (when, then) in arms)
        {
            if (Ex.IsFalse(when)) continue;
            switch (then)
            {
                case ErrorTerm:
                    continue;
                case CaseTerm inner:
                    flat.AddRange(inner.Arms.Select(a => (Ex.And(when, a.When), a.Then)).Where(a => !Ex.IsFalse(a.Item1)));
                    continue;
                default:
                    flat.Add((when, then));
                    continue;
            }
        }
        if (flat.Count == 0) return ErrorTerm.Instance;
        if (flat.Count == 1 && Ex.IsTrue(flat[0].When)) return flat[0].Then;
        if (flat.All(a => IsBoolean(a.Then)))
        {
            var bools = flat.Select(a => (a.When, Bool: AsBool(a.Then))).ToList();
            return new BoolTerm(
                Ex.Or([.. bools.Select(a => Ex.And(a.When, a.Bool.True))]),
                Ex.Or([.. bools.Select(a => Ex.And(a.When, a.Bool.False))]))
            {
                Decided = Ex.Or([.. bools.Select(a => Ex.And(a.When, a.Bool.Decided))]),
            };
        }
        return new CaseTerm(flat);
    }

    // -- variables ------------------------------------------------------------------------------

    /// <summary>
    /// CEL reads a single-precision column as the double its shortest spelling names (0.1f is 0.1), where
    /// the store widens it (0.100000001490116). The two agree only against a constant a float holds
    /// exactly and spells as that same double.
    /// </summary>
    private static bool SingleAdmitted(Operand variable, Operand value) =>
        variable.NodeCase == Operand.NodeOneofCase.Variable && value.NodeCase == Operand.NodeOneofCase.Value
        && SingleExact(Cel.FromProto(value.Value));

    private static bool SingleExact(object value) => value switch
    {
        double d => !double.IsFinite(d) || ((double)(float)d == d && double.Parse(((float)d).ToString(System.Globalization.CultureInfo.InvariantCulture), System.Globalization.CultureInfo.InvariantCulture) == d),
        List<object> items => items.All(SingleExact),
        Dictionary<string, object> => false,
        _ => true,
    };

    private bool IsSingle(LambdaExpression path) =>
        (Nullable.GetUnderlyingType(path.Body.Type) ?? path.Body.Type) == typeof(float)
        || (_provider != DatabaseProvider.Sqlite && StoreTypes(path).Any(t => SingleStoreType().IsMatch(t)));

    /// <summary>The store types of the column a mapped path reads, from every entity type its declaring CLR type maps to.</summary>
    private IEnumerable<string> StoreTypes(LambdaExpression path) =>
        Properties(path).Select(p => Microsoft.EntityFrameworkCore.RelationalPropertyExtensions.GetColumnType(p).Trim().ToLowerInvariant());

    private IEnumerable<Microsoft.EntityFrameworkCore.Metadata.IProperty> Properties(LambdaExpression path)
    {
        if (Ex.Unwrap(path.Body) is not MemberExpression { Expression: { } owner } member) return [];
        return _model.GetEntityTypes()
            .Where(et => et.ClrType == owner.Type)
            .Select(et => et.FindProperty(member.Member.Name))
            .OfType<Microsoft.EntityFrameworkCore.Metadata.IProperty>();
    }

    /// <summary>
    /// PostgreSQL ignores a <c>character(n)</c> value's padding when it compares, measures or casts it,
    /// and <c>citext</c> ignores case, where CEL reads the padded, cased text the application does.
    /// </summary>
    private void RefuseStoreType(LambdaExpression path, string name)
    {
        if (_provider != DatabaseProvider.PostgreSql) return;
        if (StoreTypes(path).FirstOrDefault(t => PostgresInexactText().IsMatch(t)) is { } type)
        {
            throw new UnmappedAttributeException($"'{name}' is a PostgreSQL {type} column, which compares differently from the text CEL reads: character(n) ignores its padding and citext ignores case. Map it onto a text or varchar column.");
        }
    }

    [System.Text.RegularExpressions.GeneratedRegex(@"^(real|float4|float\s*\(\s*([1-9]|1\d|2[0-4])\s*\))$")]
    private static partial System.Text.RegularExpressions.Regex SingleStoreType();

    [System.Text.RegularExpressions.GeneratedRegex(@"^(character|char|bpchar)(\s*\(\s*\d+\s*\))?$|^citext$")]
    private static partial System.Text.RegularExpressions.Regex PostgresInexactText();

    private static QueryPlanRefusedException SingleRefusal(string name) => new UnmappedAttributeException(
        $"'{name}' is a single-precision column, which CEL reads as the double its shortest spelling names (0.1f is 0.1) and the database widens (0.100000001490116). It is compared only with ==, !=, an ordering or in against constants a float holds exactly, such as 0.5; map it onto a double column for anything else.");

    private Term Resolve(string name, ImmutableDictionary<string, Term> scope, bool singleAdmitted = false)
    {
        if (!name.StartsWith("request.", StringComparison.Ordinal))
        {
            var parts = name.Split('.');
            if (!scope.TryGetValue(parts[0], out var bound))
            {
                throw new UnmappedAttributeException($"The plan reads '{name}', which is no lambda variable in scope.");
            }
            foreach (var part in parts.Skip(1))
            {
                bound = Over(bound, t => Member(t, part, name, singleAdmitted));
            }
            return bound;
        }
        if (_rootMap.TryGetValue(name, out var mapping))
        {
            return FromMapping(mapping, _root, name, singleAdmitted);
        }
        // A field selected from a list outside a macro: CEL errors on every row.
        if (_rootMap.Any(m => m.Value is ListMapping && name.StartsWith(m.Key + ".", StringComparison.Ordinal)))
        {
            return ErrorTerm.Instance;
        }
        throw new UnmappedAttributeException($"The plan reads '{name}', which the attribute map does not map.");
    }

    /// <summary>
    /// <c>R.attr.obj["inner"]</c> and <c>R.attr.obj.inner</c> read the same attribute: when the map
    /// does not map the object but maps the member, the member is the value.
    /// </summary>
    private Term? Compound(string variable, string field, ImmutableDictionary<string, Term> scope)
    {
        if (!variable.StartsWith("request.", StringComparison.Ordinal) || _rootMap.ContainsKey(variable)) return null;
        var name = variable + "." + field;
        return _rootMap.ContainsKey(name) ? Resolve(name, scope) : null;
    }

    private Term Member(Term target, string field, string variable, bool singleAdmitted = false) => target switch
    {
        ObjectTerm o when o.Fields.TryGetValue(field, out var m) => FromMapping(m, o.Target, variable, singleAdmitted),
        ObjectTerm => throw new UnmappedAttributeException($"The plan reads '{variable}', and the element mapping has no field '{field}'."),
        ConstTerm { Value: Dictionary<string, object> map } => map.TryGetValue(field, out var v) ? new ConstTerm(v) : ErrorTerm.Instance,
        ConstTerm or ErrorTerm => ErrorTerm.Instance,
        _ => throw new UnmappedAttributeException($"The plan reads '{variable}', a field of a value that is not an object."),
    };

    private Term FromMapping(Mapping mapping, Expression target, string name, bool singleAdmitted)
    {
        var body = Ex.Rebind(mapping.Path, target);
        var hops = Ex.HopsPresent(body);
        switch (mapping)
        {
            case FieldMapping { EnumTexts: { } texts } f:
                {
                    // An enum is one of a few known texts: a constant per value, and every operator folds over them.
                    var arms = texts.Select(t => (Ex.And(hops, Expression.Equal(body, Expression.Constant(t.Value, body.Type))), (Term)new ConstTerm(t.Text)));
                    return (f.Nulls ?? _defaultNulls) == NullConvention.Omitted
                        ? Cases(arms)
                        : Cases(arms.Append((Ex.And(hops, Ex.IsNull(body)), new ConstTerm(CelNull.Instance))));
                }
            case FieldMapping f:
                {
                    RefuseStoreType(f.Path, name);
                    if (IsSingle(f.Path) && !singleAdmitted) throw SingleRefusal(name);
                    var nulls = f.Nulls ?? _defaultNulls;
                    var value = ColumnValue(f, body, name, nulls);
                    return nulls == NullConvention.Omitted
                        ? new ScalarTerm(value, Ex.And(hops, Ex.NotNull(Ex.ReadAsText(body.Type) ? body : value)), f.Kind, false)
                        : new ScalarTerm(value, hops, f.Kind, Ex.CanBeNull(value.Type));
                }
            case ListMapping l:
                if (l.Element is ScalarElement e)
                {
                    if (IsSingle(e.Value)) throw SingleRefusal(name);
                    RefuseStoreType(e.Value, name);
                }
                return new ListTerm(body, l.ElementType, ElementFactory(l.Element), hops, l.Position);
            default:
                throw new InvalidOperationException($"Unknown mapping for '{name}'.");
        }
    }

    private static readonly MethodInfo GuidToString = typeof(Guid).GetMethod(nameof(Guid.ToString), Type.EmptyTypes)!;
    private static readonly MethodInfo IntToString = typeof(int).GetMethod(nameof(int.ToString), Type.EmptyTypes)!;
    private static readonly MethodInfo StringToLower = typeof(string).GetMethod(nameof(string.ToLower), Type.EmptyTypes)!;

    /// <summary>
    /// A mapped column in the type its kind compares in. A Guid or a DateOnly is the text CEL reads,
    /// built from the provider's native type: anything else the model stores it as is refused.
    /// </summary>
    private Expression ColumnValue(FieldMapping f, Expression body, string name, NullConvention nulls)
    {
        if (!Ex.ReadAsText(body.Type)) return Ex.Normalise(body, f.Kind);
        var guid = (Nullable.GetUnderlyingType(body.Type) ?? body.Type) == typeof(Guid);
        var native = _provider switch
        {
            DatabaseProvider.Sqlite => "text",
            DatabaseProvider.PostgreSql => guid ? "uuid" : "date",
            _ => guid ? "uniqueidentifier" : "date",
        };
        var properties = Properties(f.Path).ToList();
        if (properties.Count == 0 || properties.Any(p => p.GetValueConverter() is not null
            || !Microsoft.EntityFrameworkCore.RelationalPropertyExtensions.GetColumnType(p).Trim().Equals(native, StringComparison.OrdinalIgnoreCase)))
        {
            throw new UnmappedAttributeException($"'{name}' is a {(guid ? "Guid" : "DateOnly")} the model does not store as {native}, so the database cannot rebuild the text CEL reads. Map the text into a string column.");
        }
        var text = guid
            ? Expression.Call(Expression.Call(Expression.Convert(body, typeof(Guid)), GuidToString), StringToLower)
            : DateText(Expression.Convert(body, typeof(DateOnly)), _provider == DatabaseProvider.PostgreSql);
        // SQL Server compares the computed text under the database's collation, which may fold case or width.
        if (_provider == DatabaseProvider.SqlServer) text = Ex.Collate(text, "Latin1_General_100_BIN2_UTF8");
        // EF Core translates ToString() of a NULL as the empty string: an explicit null must stay NULL.
        return nulls == NullConvention.Explicit && Ex.CanBeNull(body.Type)
            ? Expression.Condition(Ex.IsNull(body), Expression.Constant(null, typeof(string)), text)
            : text;
    }

    /// <summary>YYYY-MM-DD from the date's parts, since a provider's own cast follows session settings: the digits of 1YYYYMMDD, cut up.</summary>
    private static Expression DateText(Expression date, bool infinities)
    {
        // Npgsql stores DateOnly.MaxValue and MinValue as infinity and -infinity, which have no parts to read.
        if (infinities)
        {
            Expression Bound(DateOnly bound, string text, Expression otherwise) =>
                Expression.Condition(Expression.Equal(date, Expression.Constant(bound)), Expression.Constant(text), otherwise);
            return Bound(DateOnly.MaxValue, "9999-12-31", Bound(DateOnly.MinValue, "0001-01-01", DateText(date, false)));
        }
        Expression Part(string name, int scale) => Expression.Multiply(Expression.Property(date, name), Expression.Constant(scale));
        var number = Expression.Add(Expression.Add(Expression.Add(Expression.Constant(100000000), Part(nameof(DateOnly.Year), 10000)), Part(nameof(DateOnly.Month), 100)), Part(nameof(DateOnly.Day), 1));
        var digits = Expression.Call(number, IntToString);
        Expression Cut(int start, int length) => Substring(digits, Expression.Constant(start), Expression.Constant(length));
        return Ex.Concat(Ex.Concat(Ex.Concat(Ex.Concat(Cut(1, 4), Expression.Constant("-")), Cut(5, 2)), Expression.Constant("-")), Cut(7, 2));
    }

    private static Func<Expression, Term> ElementFactory(ElementMapping element) => element switch
    {
        ScalarElement s => e =>
        {
            var value = Ex.Normalise(Ex.Rebind(s.Value, e), s.Kind);
            return new ScalarTerm(value, Ex.True, s.Kind, Ex.CanBeNull(value.Type));
        }
        ,
        ObjectElement o => e => new ObjectTerm(e, o.Fields),
        _ => throw new InvalidOperationException("Unknown element mapping."),
    };

    // -- booleans -------------------------------------------------------------------------------

    private static BoolTerm AsBool(Term term) => term switch
    {
        BoolTerm b => b,
        ConstTerm { Value: bool v } => v ? new BoolTerm(Ex.True, Ex.False) : new BoolTerm(Ex.False, Ex.True),
        ScalarTerm { Kind: ScalarKind.Bool } s => new BoolTerm(
            Ex.And(s.Defined, Expression.Equal(s.Value, Expression.Constant(true, typeof(bool?)))),
            Ex.And(s.Defined, Expression.Equal(s.Value, Expression.Constant(false, typeof(bool?)))))
        {
            Decided = s.Strict().Defined,
        },
        CaseTerm c => Cases(c.Arms.Select(a => (a.When, (Term)AsBool(a.Then)))) is BoolTerm b ? b : BoolTerm.Error,
        _ => BoolTerm.Error,
    };

    /// <summary>A boolean in value position, such as an operand of <c>==</c>.</summary>
    private static Term AsValue(Term term) => term is BoolTerm b
        ? new ScalarTerm(Expression.Convert(b.True, typeof(bool?)), b.Decided, ScalarKind.Bool, false)
        : term;

    private Term Ternary(BoolTerm condition, Term then, Term otherwise)
    {
        if (Ex.IsTrue(condition.True) && Ex.IsFalse(condition.False)) return then;
        if (Ex.IsFalse(condition.True) && Ex.IsTrue(condition.False)) return otherwise;
        if (IsBoolean(then) && IsBoolean(otherwise))
        {
            var a = AsBool(then);
            var b = AsBool(otherwise);
            return new BoolTerm(
                Ex.Or(Ex.And(condition.True, a.True), Ex.And(condition.False, b.True)),
                Ex.Or(Ex.And(condition.True, a.False), Ex.And(condition.False, b.False)))
            {
                Decided = Ex.Or(Ex.And(condition.True, a.Decided), Ex.And(condition.False, b.Decided)),
            };
        }
        // CEL types both branches alike, so a whole-number literal beside an int branch is an int.
        (then, otherwise) = (IntLiteralBeside(then, otherwise), IntLiteralBeside(otherwise, then));
        var (x, y) = (AsScalar(then, otherwise), AsScalar(otherwise, then));
        if (x is not null && y is not null && x.Kind == y.Kind)
        {
            return new ScalarTerm(
                Expression.Condition(condition.True, x.Value, y.Value),
                Ex.Or(Ex.And(condition.True, x.Defined), Ex.And(condition.False, y.Defined)),
                x.Kind,
                x.Nullable || y.Nullable);
        }
        return Cases([(condition.True, then), (condition.False, otherwise)]);
    }

    /// <summary>
    /// A plan number read as an int. The plan carries every number as a double, so an int at or past
    /// 2^53 may have lost its exact value on the wire: such a literal is refused.
    /// </summary>
    private static bool IntLiteral(double d, out long value)
    {
        if (!Cel.IsIntLiteral(d, out value)) return false;
        if (Math.Abs(d) >= 9007199254740992.0)
        {
            throw Refuse("An int literal at or past 2^53 has no translation: the plan carries it as a double, which may not hold its exact value.");
        }
        return true;
    }

    private static Term IntLiteralBeside(Term term, Term other) =>
        term is ConstTerm { Value: double d } && KindOf(other) == ScalarKind.Int && IntLiteral(d, out var i) ? new ConstTerm(i) : term;

    private static bool IsBoolean(Term t) => t is BoolTerm or ConstTerm { Value: bool } or ScalarTerm { Kind: ScalarKind.Bool };

    /// <summary>A branch as a scalar, a constant taking the type of the other branch.</summary>
    private ScalarTerm? AsScalar(Term term, Term other) => term switch
    {
        ScalarTerm s => s,
        ErrorTerm when other is ScalarTerm o => new ScalarTerm(Expression.Default(o.Value.Type), Ex.False, o.Kind, false),
        ConstTerm c when other is ScalarTerm o && ConstKind(c.Value) == o.Kind && IsFinite(c.Value) =>
            new ScalarTerm(ConstExpression(c.Value, o.Value.Type), Ex.True, o.Kind, false),
        // Two number literals stay literals: whether CEL typed them as ints or doubles decides their spelling.
        ConstTerm c when other is ConstTerm && ConstKind(c.Value) is { } k and not (ScalarKind.Timestamp or ScalarKind.Double) =>
            new ScalarTerm(ConstExpression(c.Value, ClrType(k)), Ex.True, k, false),
        _ => null,
    };

    private static bool IsFinite(object value) => value is not double d || double.IsFinite(d);

    private static bool IsNaN(Term t) => t is ConstTerm { Value: double d } && double.IsNaN(d);

    private static Type ClrType(ScalarKind kind) => kind switch
    {
        ScalarKind.String => typeof(string),
        ScalarKind.Double => typeof(double?),
        ScalarKind.Bool => typeof(bool?),
        ScalarKind.Int => typeof(long?),
        _ => throw new InvalidOperationException(),
    };

    // -- comparison -----------------------------------------------------------------------------

    private static ScalarKind? ConstKind(object value) => value switch
    {
        string => ScalarKind.String,
        double => ScalarKind.Double,
        long => ScalarKind.Int,
        bool => ScalarKind.Bool,
        CelTimestamp => ScalarKind.Timestamp,
        _ => null,
    };

    private Expression ConstExpression(object value, Type type) => value switch
    {
        double d when !double.IsFinite(d) => throw Refuse("NaN and infinities have no translation: SQL Server stores neither, and no provider compares NaN as CEL does."),
        bool b => Expression.Constant(b, type),
        CelTimestamp t => TimestampExpression(t.ToDateTime(TicksPerUnit).Value, type),
        _ => Ex.Parameter(value, type),
    };

    private static Expression TimestampExpression(DateTime value, Type type)
    {
        var underlying = Nullable.GetUnderlyingType(type) ?? type;
        var v = underlying == typeof(DateTimeOffset) ? (object)new DateTimeOffset(value, TimeSpan.Zero) : value;
        return Ex.Parameter(v, type);
    }

    /// <summary>The finest instant a provider's timestamp column holds, in ticks.</summary>
    private long TicksPerUnit => _provider == DatabaseProvider.PostgreSql ? 10 : 1;

    private static string Flip(string op) => op switch
    {
        "lt" => "gt",
        "le" => "ge",
        "gt" => "lt",
        "ge" => "le",
        _ => op,
    };

    private static string Negated(string op) => op switch
    {
        "lt" => "ge",
        "le" => "gt",
        "gt" => "le",
        "ge" => "lt",
        "eq" => "ne",
        _ => "eq",
    };

    private static BoolTerm Decided(bool holds) => Settled(holds, Ex.True);

    /// <summary>The same answer on every row where <paramref name="defined"/> holds.</summary>
    private static BoolTerm Settled(bool holds, Expression defined) => holds ? new BoolTerm(defined, Ex.False) : new BoolTerm(Ex.False, defined);

    /// <summary>A comparison whose left side lies wholly below, or wholly above, its right side.</summary>
    private static BoolTerm Apart(string op, bool below, Expression defined) =>
        Settled(op switch { "lt" or "le" => below, "gt" or "ge" => !below, "ne" => true, _ => false }, defined);

    private BoolTerm Compare(string op, Term left, Term right)
    {
        if (left is CaseTerm || right is CaseTerm) return AsBool(Over(left, right, (x, y) => Compare(op, x, y)));
        if (op is "eq" or "ne" && AgainstLiteral(left, right) is var (flag, literal))
        {
            // Against true a boolean is itself and against false its negation: no second copy of it.
            return literal == (op == "eq") ? flag : flag.Negate();
        }
        if (op is "eq" or "ne" && ByPolarity(left, right) is { } same) return op == "eq" ? same : same.Negate();
        var a = AsValue(left);
        var b = AsValue(right);
        if (a is ErrorTerm || b is ErrorTerm) return BoolTerm.Error;
        if (a is NumberTextTerm or ShiftedTimestampTerm or SinceTerm or YearTerm || b is NumberTextTerm or ShiftedTimestampTerm or SinceTerm or YearTerm)
        {
            return CompareDerived(op, a, b);
        }
        if (IsList(a) || IsList(b) || a is ObjectTerm || b is ObjectTerm)
        {
            return CompareLists(op, a, b);
        }
        if (a is ConstTerm ca && b is ConstTerm cb) return FoldCompare(op, ca.Value, cb.Value);
        if (a is ConstTerm)
        {
            (a, b) = (b, a);
            op = Flip(op);
        }
        var s = (ScalarTerm)a;
        if (b is ConstTerm c && NumericLiteral(op, s, c) is { } settled) return settled;
        return op switch
        {
            "eq" => Equality(s, b),
            "ne" => Equality(s, b).Negate(),
            _ => Ordering(op, s, b),
        };
    }

    private static (BoolTerm Flag, bool Literal)? AgainstLiteral(Term left, Term right) => (left, right) switch
    {
        (BoolTerm flag, ConstTerm { Value: bool literal }) => (flag, literal),
        (ConstTerm { Value: bool literal }, BoolTerm flag) => (flag, literal),
        _ => null,
    };

    /// <summary>
    /// Two booleans are equal where both are true or both are false. A boolean that states no predicate
    /// for its decided rows is compared this way: as a value it would be read once to be decided, which
    /// is both polarities, and once more to be true.
    /// </summary>
    private static BoolTerm? ByPolarity(Term left, Term right)
    {
        static bool Plain(Term t) => t is BoolTerm or ScalarTerm { Kind: ScalarKind.Bool, Nullable: false };
        if (!Plain(left) || !Plain(right)) return null;
        var (a, b) = (AsBool(left), AsBool(right));
        if (a.StatesDecided && b.StatesDecided) return null;
        return new BoolTerm(
            Ex.Or(Ex.And(a.True, b.True), Ex.And(a.False, b.False)),
            Ex.Or(Ex.And(a.True, b.False), Ex.And(a.False, b.True)))
        {
            Decided = Ex.And(a.Decided, b.Decided),
        };
    }

    private static List<Term> Constants(IEnumerable<object> items) => [.. items.Select(i => (Term)new ConstTerm(i))];

    private static bool NotAList(Term t) => t is ScalarTerm or BoolTerm or ErrorTerm || (t is ConstTerm && !IsList(t));

    private static bool IsList(Term t) => t is ListTerm or TermList or GuardedList or CountedList or ConcatList or ConstTerm { Value: List<object> };

    /// <summary>
    /// An int column against a double literal, or a double column against an int literal, compared
    /// exactly: the literal is moved to the column's kind where that loses nothing, and otherwise the
    /// comparison is settled or shifted to the nearest value the column can hold.
    /// </summary>
    private BoolTerm? NumericLiteral(string op, ScalarTerm s, ConstTerm c)
    {
        switch (s.Kind, c.Value)
        {
            case (ScalarKind.Int, double d):
                {
                    var strict = s.Strict();
                    if (double.IsNaN(d)) return Settled(op == "ne", strict.Defined);
                    if (IntLiteral(d, out var exact)) return Compare(op, s, new ConstTerm(exact));
                    if (d >= IntUpper || d < IntLower) return Apart(op, d >= IntUpper, strict.Defined);
                    // A fraction: the column is below it exactly when at most its floor, above when at least its ceiling.
                    return op switch
                    {
                        "eq" or "ne" => Settled(op == "ne", strict.Defined),
                        "lt" or "le" => Compare("le", s, new ConstTerm((long)Math.Floor(d))),
                        _ => Compare("ge", s, new ConstTerm((long)Math.Ceiling(d))),
                    };
                }
            case (ScalarKind.Double, long l):
                {
                    var strict = s.Strict();
                    var nearest = (double)l;
                    if (Cel.CompareIntDouble(l, nearest) == 0) return Compare(op, s, new ConstTerm(nearest));
                    // The int sits between two doubles: the column compares with the rounded one, shifted past it.
                    var roundedDown = Cel.CompareIntDouble(l, nearest) > 0;
                    return op switch
                    {
                        "eq" or "ne" => Settled(op == "ne", strict.Defined),
                        "lt" or "le" => Compare(roundedDown ? "le" : "lt", s, new ConstTerm(nearest)),
                        _ => Compare(roundedDown ? "gt" : "ge", s, new ConstTerm(nearest)),
                    };
                }
            default:
                return null;
        }
    }

    private static BoolTerm FoldCompare(string op, object a, object b)
    {
        if (op is "lt" or "le" or "gt" or "ge" && (a is double da && double.IsNaN(da) || b is double db && double.IsNaN(db))) return Decided(false);
        bool? result = op switch
        {
            "eq" => Cel.Equal(a, b),
            "ne" => !Cel.Equal(a, b),
            _ => Cel.Compare(a, b) is { } c ? op switch
            {
                "lt" => c < 0,
                "le" => c <= 0,
                "gt" => c > 0,
                _ => c >= 0,
            } : null,
        };
        return result is { } holds ? Decided(holds) : BoolTerm.Error;
    }

    private BoolTerm Equality(ScalarTerm s, Term other)
    {
        if (other is ConstTerm { Value: CelNull })
        {
            return s.Nullable
                ? new BoolTerm(Ex.And(s.Defined, Ex.IsNull(s.Value)), Ex.And(s.Defined, Ex.NotNull(s.Value))) { Decided = s.Defined }
                : Settled(false, s.Defined);
        }
        if (other is ConstTerm c)
        {
            var kind = ConstKind(c.Value);
            RefuseTextualTimestamp(s.Kind, kind);
            // A value of another type, or one the store cannot hold: PostgreSQL text holds no NUL.
            if (kind != s.Kind || (c.Value is double d && !double.IsFinite(d)) || (c.Value is CelTimestamp ts && ts.ToDateTime(TicksPerUnit).Truncated)
                || (_provider == DatabaseProvider.PostgreSql && c.Value is string text && text.Contains('\0', StringComparison.Ordinal)))
            {
                return Settled(false, s.Defined);
            }
            var equal = ValueEquals(s, ConstExpression(c.Value, s.Value.Type));
            return new BoolTerm(
                Ex.And(s.Defined, Ex.NotNull(s.Value), equal),
                Ex.And(s.Defined, s.Nullable ? Ex.Or(Ex.IsNull(s.Value), Ex.And(Ex.NotNull(s.Value), Ex.Not(equal))) : Ex.Not(equal)))
            {
                Decided = s.Defined,
            };
        }
        var t = (ScalarTerm)other;
        RefuseTextualTimestamp(s.Kind, t.Kind);
        if (s.Kind != t.Kind && s.Kind is ScalarKind.Int or ScalarKind.Double && t.Kind is ScalarKind.Int or ScalarKind.Double)
        {
            throw Refuse("Comparing an int() with a number read from the store has no translation: SQL compares them after rounding the int to a double, which CEL does not.");
        }
        var defined = Ex.And(s.Defined, t.Defined);
        var bothNull = s.Nullable && t.Nullable ? Ex.And(Ex.IsNull(s.Value), Ex.IsNull(t.Value)) : Ex.False;
        if (s.Kind != t.Kind) return Test(defined, bothNull);
        var eq = ValueEquals(s, t.Value);
        var present = Ex.And(Ex.NotNull(s.Value), Ex.NotNull(t.Value));
        var oneNull = Ex.Or(
            s.Nullable ? Ex.And(Ex.IsNull(s.Value), Ex.NotNull(t.Value)) : Ex.False,
            t.Nullable ? Ex.And(Ex.NotNull(s.Value), Ex.IsNull(t.Value)) : Ex.False);
        return new BoolTerm(
            Ex.And(defined, Ex.Or(Ex.And(present, eq), bothNull)),
            Ex.And(defined, Ex.Or(Ex.And(present, Ex.Not(eq)), oneNull)))
        {
            Decided = defined,
        };
    }

    private static void RefuseTextualTimestamp(ScalarKind a, ScalarKind? b)
    {
        if ((a == ScalarKind.TimestampString && b is ScalarKind.String or ScalarKind.TimestampString)
            || (b == ScalarKind.TimestampString && a is ScalarKind.String))
        {
            throw TextualTimestampRefusal();
        }
    }

    private static QueryPlanRefusedException TextualTimestampRefusal() =>
        Refuse("A timestamp column reaches CEL as an RFC 3339 string whose exact spelling the store does not keep, so comparing it as a string has no translation. Wrap it in timestamp().");

    /// <summary>Equality of two present values of one kind, as CEL means it.</summary>
    private Expression ValueEquals(ScalarTerm s, Expression other)
    {
        var eq = Expression.Equal(s.Value, other);
        if (s.Kind != ScalarKind.String || _provider != DatabaseProvider.SqlServer) return eq;
        // SQL Server's = pads the shorter string with spaces, which a sentinel after each side cannot reach.
        return Ex.And(eq, Expression.Equal(Sentinel(s.Value), Sentinel(other)));
    }

    private BoolTerm Ordering(string op, ScalarTerm s, Term other)
    {
        ScalarKind? kind = other switch
        {
            ConstTerm c => ConstKind(c.Value),
            ScalarTerm t => t.Kind,
            _ => null,
        };
        RefuseTextualTimestamp(s.Kind, kind);
        if (IsNaN(other))
        {
            // CEL orders nothing against NaN, whatever the other side: false, not an error.
            return new BoolTerm(Ex.False, s.Strict().Defined);
        }
        if (kind != s.Kind)
        {
            if (s.Kind is ScalarKind.Int or ScalarKind.Double && kind is ScalarKind.Int or ScalarKind.Double)
            {
                throw Refuse("Comparing an int() with a number read from the store has no translation: SQL compares them after rounding the int to a double, which CEL does not.");
            }
            return BoolTerm.Error;
        }
        if (other is ConstTerm { Value: double special } && !double.IsFinite(special))
        {
            // A column holds only finite numbers: every one is below +Infinity and above -Infinity.
            return Settled(op is "lt" or "le" ? special > 0 : special < 0, s.Strict().Defined);
        }
        var strict = s.Strict();
        Expression otherValue;
        var defined = strict.Defined;
        if (other is ConstTerm c2)
        {
            if (c2.Value is CelTimestamp ts)
            {
                var (value, truncated) = ts.ToDateTime(TicksPerUnit);
                otherValue = TimestampExpression(value, s.Value.Type);
                if (truncated)
                {
                    // The column holds no instant between the truncated literal and the literal itself.
                    op = op is "lt" or "le" ? "le" : "gt";
                }
            }
            else
            {
                otherValue = ConstExpression(c2.Value, s.Value.Type);
            }
        }
        else
        {
            var t = ((ScalarTerm)other).Strict();
            otherValue = t.Value;
            defined = Ex.And(defined, t.Defined);
        }
        var negated = Negated(op);
        if (kind == ScalarKind.String && _provider == DatabaseProvider.SqlServer)
        {
            return new BoolTerm(
                Ex.And(defined, PaddedOrder(op, strict.Value, otherValue)),
                Ex.And(defined, PaddedOrder(negated, strict.Value, otherValue)))
            {
                Decided = defined,
            };
        }
        return new BoolTerm(
            Ex.And(defined, CompareValues(op, strict.Value, otherValue, kind.Value)),
            Ex.And(defined, CompareValues(negated, strict.Value, otherValue, kind.Value)))
        {
            Decided = defined,
        };
    }

    /// <summary>
    /// CEL's string order on SQL Server, whose comparison pads the shorter string with spaces. Padding
    /// only decides a comparison where one string is a prefix of the other, and there CEL puts the
    /// shorter first; everywhere else the first differing character decides, as it does in SQL.
    /// </summary>
    private Expression PaddedOrder(string op, Expression a, Expression b)
    {
        var aPrefixOfB = Match("startsWith", b, a, null);
        var bPrefixOfA = Match("startsWith", a, b, null);
        var neither = Ex.And(Ex.Not(aPrefixOfB), Ex.Not(bPrefixOfA));
        var equal = Ex.And(aPrefixOfB, bPrefixOfA);
        var sql = CompareValues(op, a, b, ScalarKind.String);
        return op switch
        {
            "lt" => Ex.Or(Ex.And(aPrefixOfB, Ex.Not(equal)), Ex.And(neither, sql)),
            "le" => Ex.Or(aPrefixOfB, Ex.And(neither, sql)),
            "gt" => Ex.Or(Ex.And(bPrefixOfA, Ex.Not(equal)), Ex.And(neither, sql)),
            _ => Ex.Or(bPrefixOfA, Ex.And(neither, sql)),
        };
    }

    private Expression CompareValues(string op, Expression a, Expression b, ScalarKind kind)
    {
        if (kind == ScalarKind.Bool)
        {
            // CEL orders false before true; SQL Server has no ordering over bit values.
            Expression Is(Expression v, bool value) => Expression.Equal(v, Expression.Constant(value, typeof(bool?)));
            return op switch
            {
                "lt" => Ex.And(Is(a, false), Is(b, true)),
                "le" => Ex.Or(Is(a, false), Is(b, true)),
                "gt" => Ex.And(Is(a, true), Is(b, false)),
                _ => Ex.Or(Is(a, true), Is(b, false)),
            };
        }
        if (kind == ScalarKind.String)
        {
            // A linguistic PostgreSQL collation does not order by code point, as CEL does.
            if (_provider == DatabaseProvider.PostgreSql) a = Ex.Collate(a, "C");
            a = Ex.CompareStrings(a, b);
            b = Expression.Constant(0);
        }
        return op switch
        {
            "lt" => Expression.LessThan(a, b),
            "le" => Expression.LessThanOrEqual(a, b),
            "gt" => Expression.GreaterThan(a, b),
            _ => Expression.GreaterThanOrEqual(a, b),
        };
    }

    /// <summary>Comparisons over string(), timestamp shifts and timeSince(), each solved against a literal.</summary>
    private BoolTerm CompareDerived(string op, Term a, Term b)
    {
        if (a is ConstTerm)
        {
            (a, b) = (b, a);
            op = Flip(op);
        }
        switch (a, b)
        {
            case (NumberTextTerm text, ConstTerm { Value: string literal }):
                if (op is not ("eq" or "ne")) throw Refuse("Ordering string() of a number has no translation: CEL orders its rendering by code point, which no provider's number formatting reproduces.");
                return op == "eq" ? TextEquals(text, literal) : TextEquals(text, literal).Negate();
            case (NumberTextTerm text, ConstTerm):
                return Unequal(op, text.Number.Strict().Defined);
            case (NumberTextTerm, _):
                throw NumberTextRefusal();
            case (ShiftedTimestampTerm shifted, ConstTerm { Value: CelTimestamp t }):
                {
                    // x + d CMP t holds exactly when x CMP t - d, where x + d stays inside CEL's range.
                    var ts = shifted.Timestamp.Strict();
                    var bound = t + new CelDuration(-shifted.Nanos);
                    var inRange = shifted.Nanos > 0
                        ? Compare("le", ts, new ConstTerm(CelTimestamp.Max + new CelDuration(-shifted.Nanos))).True
                        : Compare("ge", ts, new ConstTerm(CelTimestamp.Min + new CelDuration(-shifted.Nanos))).True;
                    if (bound.CompareTo(CelTimestamp.Max) > 0 || bound.CompareTo(CelTimestamp.Min) < 0)
                    {
                        // The solved bound lies outside the range a column can hold, so every row falls on one side of it.
                        return Apart(op, bound.CompareTo(CelTimestamp.Max) > 0, inRange);
                    }
                    var solved = Compare(op, ts, new ConstTerm(bound));
                    return solved.When(inRange);
                }
            case (ShiftedTimestampTerm shifted, ConstTerm):
                return Unequal(op, shifted.Timestamp.Strict().Defined);
            case (ShiftedTimestampTerm, _):
                throw Refuse("A shifted timestamp is compared only against a timestamp literal.");
            case (YearTerm year, ConstTerm { Value: double or long } number):
                return CompareYear(op, year.Timestamp, Convert.ToDouble(number.Value, System.Globalization.CultureInfo.InvariantCulture));
            case (YearTerm year, ConstTerm):
                return Unequal(op, year.Timestamp.Defined);
            case (YearTerm, _):
                throw Refuse("getFullYear() is compared only against a number literal.");
            case (SinceTerm since, ConstTerm { Value: CelDuration d }):
                // now - x CMP d holds exactly when x mirror(CMP) now - d.
                return Compare(Flip(op), since.Timestamp.Strict(), new ConstTerm(_now + new CelDuration(-d.Nanos)));
            case (SinceTerm since, ConstTerm):
                return Unequal(op, since.Timestamp.Strict().Defined);
            default:
                throw Refuse("timeSince() is compared only against a duration literal.");
        }
    }

    /// <summary>
    /// The UTC year of a timestamp against a number, as bounds on the timestamp itself: the year is at
    /// least y exactly when the instant is at or after the first instant of year y.
    /// </summary>
    private BoolTerm CompareYear(string op, ScalarTerm timestamp, double number)
    {
        var defined = timestamp.Defined;
        if (double.IsNaN(number)) return Settled(op == "ne", defined);
        BoolTerm AtLeast(double year) => year is <= 1 or > 9999
            ? Settled(year <= 1, defined)
            : Compare("ge", timestamp, new ConstTerm(CelTimestamp.Parse($"{(int)year:D4}-01-01T00:00:00Z")!.Value));
        var (floor, ceiling) = (Math.Floor(number), Math.Ceiling(number));
        switch (op)
        {
            case "ge":
                return AtLeast(ceiling);
            case "gt":
                return AtLeast(floor + 1);
            case "lt":
                return AtLeast(ceiling).Negate();
            case "le":
                return AtLeast(floor + 1).Negate();
            default:
                {
                    var (from, next) = (AtLeast(number), AtLeast(number + 1));
                    var equal = floor == number ? BoolTerm.AllOf([from, next.Negate()]) : Settled(false, defined);
                    return op == "eq" ? equal : equal.Negate();
                }
        }
    }

    /// <summary>A value of one type beside a literal of another: unequal where defined, and unordered.</summary>
    private static BoolTerm Unequal(string op, Expression defined) => op is "eq" or "ne" ? Settled(op == "ne", defined) : BoolTerm.Error;

    /// <summary>
    /// <c>string(number) == literal</c> holds exactly when the literal is CEL's spelling of a value and
    /// the number is that value: every other literal matches no spelling.
    /// </summary>
    private BoolTerm TextEquals(NumberTextTerm text, string literal)
    {
        var number = text.Number.Strict();
        if (number.Kind == ScalarKind.Int)
        {
            return Cel.IsIntSpelling(literal, out var i) ? Compare("eq", number, new ConstTerm(i)) : new BoolTerm(Ex.False, number.Defined);
        }
        if (literal is "0" or "-0")
        {
            throw Refuse("string() of a number compared with \"0\" or \"-0\" has no translation: CEL spells -0.0 as \"-0\", and SQL cannot read the sign of a stored zero.");
        }
        var d = Cel.ParseDoubleSpelling(literal);
        return d is { } value && double.IsFinite(value) ? Compare("eq", number, new ConstTerm(value)) : new BoolTerm(Ex.False, number.Defined);
    }

    // -- lists compared whole -------------------------------------------------------------------

    private BoolTerm CompareLists(string op, Term a, Term b)
    {
        if (op is not ("eq" or "ne")) return BoolTerm.Error;
        if (a is ConstTerm ca && b is ConstTerm cb) return FoldCompare(op, ca.Value, cb.Value);
        if (!IsList(a) && a is not ObjectTerm) (a, b) = (b, a);
        if (!IsList(b) && b is not ObjectTerm)
        {
            // A list or object beside a scalar: unequal, never an error.
            return Unequal(op, Ex.And(DefinedOf(a), DefinedOf(b)));
        }
        BoolTerm equal;
        switch (a, b)
        {
            case (ListTerm l, ConstTerm { Value: List<object> { Count: 0 } }):
                equal = Test(l.Defined, Ex.Not(Ex.Call(nameof(Enumerable.Any), l.ElementType, l.Source)));
                break;
            case (ListTerm { Position: { } } l, ConstTerm { Value: List<object> items }):
                equal = ListEquals(l, Constants(items));
                break;
            case (ListTerm, ConstTerm { Value: List<object> }):
                throw Refuse("Comparing a whole list read from the store needs the position of each element: declare a position column in the attribute map, and compare the list itself, since a list filtered by except() or filter() keeps no positions.");
            case (TermList list, ConstTerm { Value: List<object> items }):
                equal = ItemsEqual(list.Items, Constants(items), list.Defined);
                break;
            case (GuardedList g, ConstTerm { Value: List<object> { Count: 0 } }):
                equal = Test(g.Defined, Ex.Not(Ex.Or([.. g.Items.Select(i => i.Keep)])));
                break;
            case (CountedList counted, ConstTerm { Value: List<object> { Count: 0 } }):
                equal = counted.Empty;
                break;
            case (ObjectTerm, _) or (_, ObjectTerm):
                throw Refuse("Comparing a whole object read from the store has no translation.");
            default:
                throw Refuse("Comparing a whole list or object read from the store has no translation: related rows have no order or multiplicity a single comparison can read.");
        }
        return op == "eq" ? equal : equal.Negate();
    }

    private static Expression DefinedOf(Term t) => TermList.DefinedOf(t);

    /// <summary>Ordered, exact equality of related rows with a literal, read through the position column.</summary>
    private BoolTerm ListEquals(ListTerm l, IReadOnlyList<Term> items)
    {
        var count = Expression.Equal(Ex.Call(nameof(Enumerable.Count), l.ElementType, l.Source), Expression.Constant(items.Count));
        var holds = new List<Expression> { count };
        for (var k = 0; k < items.Count; k++)
        {
            var e = Expression.Parameter(l.ElementType, "e");
            var at = Expression.Equal(Ex.Rebind(l.Position!, e), Expression.Constant(k));
            var eq = Compare("eq", l.Element(e), items[k]);
            holds.Add(Any(l, e, Ex.And(at, eq.True)));
        }
        return Test(l.Defined, Ex.And([.. holds]));
    }

    private BoolTerm ItemsEqual(IReadOnlyList<Term> left, IReadOnlyList<Term> right, Expression defined)
    {
        if (left.Count != right.Count) return new BoolTerm(Ex.False, defined);
        return Every(defined, left.Zip(right).Select(p => Compare("eq", p.First, p.Second)));
    }

    /// <summary>Every term holds, where <paramref name="defined"/> does.</summary>
    private static BoolTerm Every(Expression defined, IEnumerable<BoolTerm> terms)
    {
        var list = terms.ToList();
        return new BoolTerm(Ex.And([defined, .. list.Select(t => t.True)]), Ex.And(defined, Ex.Or([.. list.Select(t => t.False)])));
    }

    // -- membership -----------------------------------------------------------------------------

    private BoolTerm In(Term needle, Term haystack)
    {
        if (needle is CaseTerm || haystack is CaseTerm) return AsBool(Over(needle, haystack, In));
        needle = AsValue(needle);
        var needleDefined = DefinedOf(needle);
        switch (haystack)
        {
            case ConstTerm { Value: List<object> items }:
                return InItems(needle, needleDefined, Constants(items));
            case TermList list:
                return InItems(needle, needleDefined, list.Items).When(list.Defined);
            case GuardedList g:
                {
                    var hits = g.Items.Select(i => (i.Keep, Hit: Compare("eq", needle, i.Item))).ToList();
                    return new BoolTerm(
                        Ex.And(g.Defined, Ex.Or([.. hits.Select(h => Ex.And(h.Keep, h.Hit.True))])),
                        Ex.And([g.Defined, needleDefined, .. hits.Select(h => Ex.Or(Ex.Not(h.Keep), h.Hit.False))]));
                }
            case ConcatList c:
                {
                    // A concatenation errors when any part does, so a hit in one part needs every part defined.
                    var parts = c.Parts.Select(p => In(needle, p)).ToList();
                    var defined = Ex.And([.. c.Parts.Select(TermList.DefinedOf)]);
                    return new BoolTerm(Ex.And(defined, Ex.Or([.. parts.Select(p => p.True)])), Ex.And([defined, .. parts.Select(p => p.False)]));
                }
            case ListTerm l:
                {
                    if (needle is ListTerm or TermList or GuardedList or CountedList or ConcatList or ObjectTerm)
                    {
                        throw Refuse("Membership of a list read from the store in another list has no translation.");
                    }
                    var e = Expression.Parameter(l.ElementType, "e");
                    var eq = Compare("eq", l.Element(e), needle);
                    return Exists(l, e, eq, Ex.And(l.Defined, needleDefined));
                }
            case CountedList:
                throw Refuse("Membership in an intersect() over related rows has no translation.");
            case ConstTerm:
            case ScalarTerm:
            case ErrorTerm:
                return BoolTerm.Error;
            default:
                throw Refuse("Membership in a map or object has no translation.");
        }
    }

    private BoolTerm InItems(Term needle, Expression needleDefined, IEnumerable<Term> items)
    {
        var trues = new List<Expression>();
        var falses = new List<Expression> { needleDefined };
        foreach (var item in items)
        {
            var eq = Compare("eq", needle, item);
            trues.Add(eq.True);
            falses.Add(eq.False);
        }
        return new BoolTerm(Ex.Or([.. trues]), Ex.And([.. falses]));
    }

    private static Expression Any(ListTerm l, ParameterExpression e, Expression body)
    {
        if (Ex.IsFalse(body)) return Ex.False;
        return Ex.Call(nameof(Enumerable.Any), l.ElementType, l.Source, Ex.Lambda(body, e));
    }

    private static Expression All(ListTerm l, ParameterExpression e, Expression body)
    {
        if (Ex.IsTrue(body)) return Ex.True;
        return Ex.Call(nameof(Enumerable.All), l.ElementType, l.Source, Ex.Lambda(body, e));
    }

    /// <summary>Some row satisfies <paramref name="p"/>, or none can: an error where <paramref name="defined"/> does not hold.</summary>
    private static BoolTerm Exists(ListTerm l, ParameterExpression e, BoolTerm p, Expression defined)
    {
        var exists = new BoolTerm(Ex.And(defined, Any(l, e, p.True)), Ex.And(defined, All(l, e, p.False)));
        // Over a body that is never an error, some row satisfies it or none does.
        return Ex.IsTrue(p.Decided) ? exists with { Decided = defined } : exists;
    }

    private static Expression Count(ListTerm l, ParameterExpression e, Expression body) =>
        Ex.IsFalse(body) ? Expression.Constant(0) : Ex.Call(nameof(Enumerable.Count), l.ElementType, l.Source, Ex.Lambda(body, e));

    private BoolTerm HasIntersection(Term a, Term b)
    {
        if (a is CaseTerm || b is CaseTerm) return AsBool(Over(a, b, HasIntersection));
        if (a is ConstTerm { Value: List<object> x } && b is ConstTerm { Value: List<object> y })
        {
            return Decided(x.Any(i => y.Any(j => Cel.Equal(i, j))));
        }
        // An operand that is no list has no hasIntersection overload: a CEL error on every row.
        if (NotAList(a) || NotAList(b)) return BoolTerm.Error;
        // Related rows first, then a list literal with columns in it, then a literal.
        if ((b is ListTerm && a is not ListTerm) || (b is TermList && a is ConstTerm)) (a, b) = (b, a);
        switch (a, b)
        {
            case (ListTerm l, ListTerm or TermList or ConstTerm):
                {
                    // The other list is read on every row, matched or not: where it cannot be read
                    // (an absent to-one hop, a missing element) the call is an error.
                    var e = Expression.Parameter(l.ElementType, "e");
                    return Exists(l, e, In(l.Element(e), b), Ex.And(l.Defined, DefinedOf(b)));
                }
            case (TermList list, TermList or ConstTerm):
                return BoolTerm.AnyOf(list.Items.Select(i => In(i, b))).When(Ex.And(list.Defined, DefinedOf(b)));
            default:
                return IsList(a) || IsList(b)
                    ? throw Refuse("hasIntersection() over a list built by except(), intersect(), filter() or + has no translation.")
                    : BoolTerm.Error;
        }
    }

    // -- list functions -------------------------------------------------------------------------

    /// <summary>
    /// Cerbos's except(), intersect() and isSubset(). Over related rows and a literal they are a filter
    /// or a count; a difference whose order matters, or two lists both read from the store, is refused.
    /// </summary>
    private Term ListFunction(string op, Term a, Term b)
    {
        if (a is CaseTerm || b is CaseTerm) return Over(a, b, (x, y) => ListFunction(op, x, y));
        if (a is ErrorTerm || b is ErrorTerm) return ErrorTerm.Instance;
        if (!IsList(a) || !IsList(b))
        {
            return IsList(a) || IsList(b) || a is ScalarTerm or ConstTerm && b is ScalarTerm or ConstTerm
                ? ErrorTerm.Instance
                : throw Refuse($"{op}() over an object has no translation.");
        }
        if (a is ConstTerm { Value: List<object> x } && b is ConstTerm { Value: List<object> y })
        {
            return FoldListFunction(op, x, y);
        }
        return op switch
        {
            "except" => Except(a, b),
            "intersect" => (a, b) switch
            {
                (ListTerm l, ConstTerm { Value: List<object> items }) => Intersect(l, items, rowsFirst: true),
                (ConstTerm { Value: List<object> items }, ListTerm l) => Intersect(l, items, rowsFirst: false),
                _ => throw Refuse("intersect() is translated between related rows and a literal."),
            },
            _ => IsSubset(a, b),
        };
    }

    private Term Except(Term a, Term b)
    {
        switch (a, b)
        {
            case (ListTerm l, ConstTerm or TermList or ListTerm):
                {
                    var e = Expression.Parameter(l.ElementType, "e");
                    var keep = In(l.Element(e), b).False;
                    return new ListTerm(Ex.Call(nameof(Enumerable.Where), l.ElementType, l.Source, Ex.Lambda(keep, e)), l.ElementType, l.Element, Ex.And(l.Defined, DefinedOf(b)));
                }
            case (ConstTerm { Value: List<object> items }, ListTerm or TermList):
                return new GuardedList([.. Constants(items).Select(i => (In(i, b).False, i))], DefinedOf(b));
            default:
                throw Refuse("except() is translated from related rows, or from a literal less a list read from the store.");
        }
    }

    private BoolTerm IsSubset(Term a, Term b)
    {
        if (b is not (ConstTerm or TermList or ListTerm)) throw Refuse("isSubset() of a list built by except(), intersect(), filter() or + has no translation.");
        var defined = Ex.And(DefinedOf(a), DefinedOf(b));
        switch (a)
        {
            case ListTerm l:
                {
                    var e = Expression.Parameter(l.ElementType, "e");
                    return Exists(l, e, In(l.Element(e), b).Negate(), defined).Negate();
                }
            case TermList list:
                return Every(defined, list.Items.Select(i => In(i, b)));
            case ConstTerm { Value: List<object> items }:
                return Every(defined, Constants(items).Select(i => In(i, b)));
            default:
                throw Refuse("isSubset() over a list built by except(), intersect(), filter() or + has no translation.");
        }
    }

    private static Term FoldListFunction(string op, List<object> x, List<object> y) => op switch
    {
        "except" => new ConstTerm(x.Where(i => !y.Any(j => Cel.Equal(i, j))).ToList()),
        "intersect" => x.Count > y.Count
            ? new ConstTerm(y.Where(i => x.Any(j => Cel.Equal(i, j))).ToList())
            : new ConstTerm(x.Where(i => y.Any(j => Cel.Equal(i, j))).ToList()),
        _ => Decided(x.All(i => y.Any(j => Cel.Equal(i, j)))),
    };

    /// <summary>
    /// Cerbos's intersect() walks the shorter list and keeps each of its elements found in the other,
    /// duplicates included, so the size depends on which list is shorter; whether it is empty does not.
    /// </summary>
    private CountedList Intersect(ListTerm l, List<object> items, bool rowsFirst)
    {
        var literal = new ConstTerm(items);
        var e = Expression.Parameter(l.ElementType, "e");
        var hit = In(l.Element(e), literal);
        var rowsIn = Count(l, e, hit.True);
        Expression literalIn = Expression.Constant(0);
        foreach (var item in items)
        {
            literalIn = Expression.Add(literalIn, Expression.Condition(In(new ConstTerm(item), l).True, Expression.Constant(1), Expression.Constant(0)));
        }
        var rows = Ex.Call(nameof(Enumerable.Count), l.ElementType, l.Source);
        var rowsShorter = rowsFirst
            ? Expression.LessThanOrEqual(rows, Expression.Constant(items.Count))
            : Expression.LessThan(rows, Expression.Constant(items.Count));
        var count = Expression.Condition(rowsShorter, rowsIn, literalIn);
        var empty = new BoolTerm(Ex.And(l.Defined, All(l, e, hit.False)), Ex.And(l.Defined, Any(l, e, hit.True)));
        return new CountedList(count, l.Defined, empty);
    }

    // -- strings --------------------------------------------------------------------------------

    private BoolTerm StringMatch(string op, Term receiver, Term argument)
    {
        if (receiver is CaseTerm || argument is CaseTerm) return AsBool(Over(receiver, argument, (x, y) => StringMatch(op, x, y)));
        if (receiver is ErrorTerm || argument is ErrorTerm) return BoolTerm.Error;
        if (receiver is ScalarTerm { Kind: ScalarKind.TimestampString } || argument is ScalarTerm { Kind: ScalarKind.TimestampString })
        {
            throw TextualTimestampRefusal();
        }
        if (receiver is ConstTerm { Value: string r } && argument is ConstTerm { Value: string n })
        {
            return Decided(op switch
            {
                "startsWith" => r.StartsWith(n, StringComparison.Ordinal),
                "endsWith" => r.EndsWith(n, StringComparison.Ordinal),
                _ => r.Contains(n, StringComparison.Ordinal),
            });
        }
        if (receiver is NumberTextTerm || argument is NumberTextTerm)
        {
            throw NumberTextRefusal();
        }
        if ((NotAString(receiver, $"{op}() over a list or object has no translation.")
            ?? NotAString(argument, $"{op}() with a list or object argument has no translation.")) is { } error)
        {
            return error;
        }
        var (value, valueDefined) = StringOperand(receiver);
        var (needle, needleDefined) = StringOperand(argument);
        return Test(Ex.And(valueDefined, needleDefined), Match(op, value, needle, (argument as ConstTerm)?.Value as string));
    }

    /// <summary>Null for a string; for any other scalar the CEL error a string function makes of it.</summary>
    private static BoolTerm? NotAString(Term t, string refusal) => t switch
    {
        ScalarTerm { Kind: ScalarKind.String } or ConstTerm { Value: string } => null,
        ScalarTerm or ConstTerm => BoolTerm.Error,
        _ => throw Refuse(refusal),
    };

    /// <summary>A two-valued predicate, an error where <paramref name="defined"/> does not hold.</summary>
    private static BoolTerm Test(Expression defined, Expression predicate) =>
        new(Ex.And(defined, predicate), Ex.And(defined, Ex.Not(predicate))) { Decided = defined };

    private static (Expression Value, Expression Defined) StringOperand(Term t) => t switch
    {
        ScalarTerm s => (s.Strict().Value, s.Strict().Defined),
        ConstTerm { Value: string c } => (Ex.Parameter(c, typeof(string)), Ex.True),
        _ => throw new InvalidOperationException(),
    };

    private static readonly MethodInfo StringStartsWith = typeof(string).GetMethod(nameof(string.StartsWith), [typeof(string)])!;
    private static readonly MethodInfo StringEndsWith = typeof(string).GetMethod(nameof(string.EndsWith), [typeof(string)])!;
    private static readonly MethodInfo StringContains = typeof(string).GetMethod(nameof(string.Contains), [typeof(string)])!;
    private static readonly MethodInfo StringReplace = typeof(string).GetMethod(nameof(string.Replace), [typeof(string), typeof(string)])!;
    private static readonly MethodInfo MathTruncate = typeof(Math).GetMethod(nameof(Math.Truncate), [typeof(double)])!;

    /// <summary>
    /// <paramref name="value"/> starts with, ends with or contains <paramref name="needle"/>, by code point and
    /// case-sensitively. <paramref name="literal"/> is the needle when it is a plan constant.
    /// </summary>
    private Expression Match(string op, Expression value, Expression needle, string? literal)
    {
        if (literal is not null && literal.Contains('\0'))
            throw Refuse($"{op}() with a needle holding a NUL character: PostgreSQL text cannot hold one.");
        switch (_provider)
        {
            case DatabaseProvider.SqlServer:
                {
                    // LIKE on varchar ignores the value's trailing spaces, so match against value + "." and
                    // make the pattern end before that sentinel.
                    var (prefix, suffix) = op switch
                    {
                        "startsWith" => ("", "%_"),
                        "endsWith" => ("%", "."),
                        _ => ("%", "%_"),
                    };
                    var pattern = literal is not null
                        ? Ex.Parameter(prefix + Cel.EscapeLike(literal, escapeBracket: true) + suffix, typeof(string))
                        : Ex.Concat(prefix.Length == 0 ? EscapeLikeInQuery(needle) : Ex.Concat(Expression.Constant(prefix), EscapeLikeInQuery(needle)), Expression.Constant(suffix));
                    return Ex.Like(Sentinel(value), pattern);
                }
            case DatabaseProvider.Sqlite when literal is not null:
                {
                    // SQLite's LIKE folds ASCII case unless a connection pragma says otherwise: match by substring.
                    var length = Cel.CodePointLength(literal);
                    return op switch
                    {
                        "startsWith" => Expression.Equal(Substring(value, Expression.Constant(0), Expression.Constant(length)), needle),
                        "endsWith" => Ex.And(
                            Expression.GreaterThanOrEqual(Length(value), Expression.Constant(length)),
                            Expression.Equal(Substring(value, Expression.Subtract(Length(value), Expression.Constant(length)), null), needle)),
                        _ => Expression.Call(value, StringContains, needle),
                    };
                }
            case DatabaseProvider.PostgreSql when literal is not null:
                {
                    var escaped = Cel.EscapeLike(literal, escapeBracket: false);
                    return Ex.Like(value, op switch
                    {
                        "startsWith" => escaped + "%",
                        "endsWith" => "%" + escaped,
                        _ => "%" + escaped + "%",
                    });
                }
            default:
                // PostgreSQL's left/right/strpos and SQLite's substr/instr, which compare exactly.
                return Expression.Call(value, op switch
                {
                    "startsWith" => StringStartsWith,
                    "endsWith" => StringEndsWith,
                    _ => StringContains,
                }, needle);
        }
    }

    /// <summary>Escapes LIKE's metacharacters in a string the query reads, with SQL REPLACE.</summary>
    private static Expression EscapeLikeInQuery(Expression s)
    {
        foreach (var c in new[] { Cel.LikeEscape, "%", "_", "[" })
        {
            s = Expression.Call(s, StringReplace, Expression.Constant(c), Expression.Constant(Cel.LikeEscape + c));
        }
        return s;
    }

    /// <summary>The value with a "." appended, which SQL Server's padding and trimming rules cannot reach past.</summary>
    private static Expression Sentinel(Expression value) => Ex.Concat(value, Expression.Constant("."));

    /// <summary>
    /// The length in code points, as CEL's size() counts it. On SQL Server the sentinel is nvarchar,
    /// so LEN counts UTF-16 units unless a supplementary-character collation is applied.
    /// </summary>
    private Expression StringLength(Expression value) => _provider == DatabaseProvider.SqlServer
        ? Expression.Subtract(Length(Ex.Collate(Sentinel(value), "Latin1_General_100_CI_AS_SC")), Expression.Constant(1))
        : Length(value);

    private static Expression Length(Expression value) => Expression.Property(value, nameof(string.Length));

    private static Expression Substring(Expression value, Expression start, Expression? length) => length is null
        ? Expression.Call(value, typeof(string).GetMethod(nameof(string.Substring), [typeof(int)])!, start)
        : Expression.Call(value, typeof(string).GetMethod(nameof(string.Substring), [typeof(int), typeof(int)])!, start, length);

    private Term Size(Term term)
    {
        static ScalarTerm Number(Expression count, Expression defined) => new(Expression.Convert(count, typeof(double?)), defined, ScalarKind.Double, false);
        switch (term)
        {
            case CaseTerm:
                return Over(term, Size);
            case ConstTerm { Value: string s }:
                return new ConstTerm((double)Cel.CodePointLength(s));
            case ConstTerm { Value: List<object> l }:
                return new ConstTerm((double)l.Count);
            case ConstTerm { Value: Dictionary<string, object> m }:
                return new ConstTerm((double)m.Count);
            case ScalarTerm { Kind: ScalarKind.String } s:
                return Number(StringLength(s.Strict().Value), s.Strict().Defined);
            case ScalarTerm { Kind: ScalarKind.TimestampString }:
                throw TextualTimestampRefusal();
            case ListTerm l:
                return Number(Ex.Call(nameof(Enumerable.Count), l.ElementType, l.Source), l.Defined);
            case TermList t:
                return new ScalarTerm(Ex.Parameter((double?)t.Items.Count, typeof(double?)), t.Defined, ScalarKind.Double, false);
            case GuardedList g:
                return Number(g.Items.Aggregate((Expression)Expression.Constant(0), (count, i) =>
                    Expression.Add(count, Expression.Condition(i.Keep, Expression.Constant(1), Expression.Constant(0)))), g.Defined);
            case CountedList c:
                return Number(c.Count, c.Defined);
            case ConcatList c:
                return ConcatSize(c);
            case NumberTextTerm:
                throw Refuse("size() of string() of a number has no translation: CEL's rendering of a number has no SQL spelling that agrees with it on every provider.");
            case ScalarTerm or ConstTerm or ErrorTerm or BoolTerm or ShiftedTimestampTerm or SinceTerm:
                return ErrorTerm.Instance;
            default:
                throw Refuse("size() of an object has no translation.");
        }
    }

    private Term ConcatSize(ConcatList c)
    {
        var parts = c.Parts.Select(Size).ToList();
        if (parts.Any(p => p is ErrorTerm)) return ErrorTerm.Instance;
        var sizes = parts.Select(p => p switch
        {
            ScalarTerm s => s,
            ConstTerm { Value: double n } => new ScalarTerm(Expression.Constant((double?)n, typeof(double?)), Ex.True, ScalarKind.Double, false),
            _ => throw Refuse("size() of a concatenation of conditional lists has no translation."),
        }).ToList();
        return new ScalarTerm(
            sizes.Skip(1).Aggregate(sizes[0].Value, (sum, s) => Expression.Add(sum, s.Value)),
            Ex.And([.. sizes.Select(s => s.Defined)]), ScalarKind.Double, false);
    }

    /// <summary>
    /// <c>upperAscii()</c> and <c>lowerAscii()</c> fold only the 26 ASCII letters, where SQL's UPPER and LOWER
    /// fold every letter: each ASCII letter is replaced on its own, which is exact under a binary collation.
    /// </summary>
    private static Term AsciiCase(bool upper, Term term)
    {
        if (term is CaseTerm) return Over(term, t => AsciiCase(upper, t));
        switch (term)
        {
            case ConstTerm { Value: string s }:
                return new ConstTerm(string.Concat(s.Select(c => c is >= 'a' and <= 'z' && upper ? (char)(c - 32) : c is >= 'A' and <= 'Z' && !upper ? (char)(c + 32) : c)));
            case ScalarTerm { Kind: ScalarKind.String } s:
                {
                    var strict = s.Strict();
                    var value = strict.Value;
                    for (var c = 'a'; c <= 'z'; c++)
                    {
                        var (from, to) = upper ? (c, (char)(c - 32)) : ((char)(c - 32), c);
                        value = Expression.Call(value, StringReplace, Expression.Constant(from.ToString()), Expression.Constant(to.ToString()));
                    }
                    return new ScalarTerm(value, strict.Defined, ScalarKind.String, false);
                }
            case ScalarTerm { Kind: ScalarKind.TimestampString }:
                throw TextualTimestampRefusal();
            case ScalarTerm or ConstTerm or ErrorTerm or BoolTerm:
                return ErrorTerm.Instance;
            default:
                throw Refuse($"{(upper ? "upperAscii" : "lowerAscii")}() over a list or object has no translation.");
        }
    }

    // -- regular expressions --------------------------------------------------------------------

    /// <summary>
    /// <c>matches()</c>, lowered through <see cref="RegexLowering"/> into the adapter's exact string
    /// predicates, never into a provider's own regex dialect, none of which is RE2.
    /// </summary>
    private BoolTerm Matches(Term receiver, Term pattern)
    {
        if (receiver is CaseTerm || pattern is CaseTerm) return AsBool(Over(receiver, pattern, Matches));
        if (receiver is ErrorTerm || pattern is ErrorTerm) return BoolTerm.Error;
        if (pattern is not ConstTerm { Value: string p })
        {
            return pattern is ConstTerm ? BoolTerm.Error : throw Refuse("matches() with a pattern read from the store has no translation: the pattern is lowered when the plan is translated.");
        }
        if (receiver is ScalarTerm { Kind: ScalarKind.TimestampString }) throw TextualTimestampRefusal();
        if (receiver is NumberTextTerm) throw NumberTextRefusal();
        if (NotAString(receiver, "matches() over a list or object has no translation.") is { } error) return error;
        var plans = RegexLowering.Compile(p);
        if (plans is null) return BoolTerm.Error;
        if (receiver is ConstTerm { Value: string value })
        {
            return Decided(plans.Any(plan => RegexLowering.Holds(plan, value)));
        }
        var strict = ((ScalarTerm)receiver).Strict();
        var conditions = plans.Select(plan => LowerRegex(plan, strict)).ToList();
        return new BoolTerm(
            Ex.And(strict.Defined, Ex.Or([.. conditions.Select(c => c.True)])),
            Ex.And([strict.Defined, .. conditions.Select(c => c.False)]));
    }

    private BoolTerm LowerRegex(RegexLowering.Plan plan, ScalarTerm value)
    {
        BoolTerm AllOf(params BoolTerm[] terms) => BoolTerm.AllOf(terms);
        BoolTerm AtLeast(int characters) => characters > 0 ? Compare("ge", Size(value), new ConstTerm((double)characters)) : Decided(true);
        BoolTerm NoNewline() => StringMatch("contains", value, new ConstTerm("\n")).Negate();
        switch (plan)
        {
            case RegexLowering.OneOf e:
                return In(value, new ConstTerm(e.Literals.Cast<object>().ToList()));
            case RegexLowering.Matches m:
                return BoolTerm.AnyOf(m.Literals.Select(l => StringMatch(m.Operator, value, new ConstTerm(l))));
            case RegexLowering.AllCharactersIn a:
                {
                    // Remove every allowed character; nothing may be left.
                    var rest = a.Characters.Aggregate(value.Value, (current, c) => Expression.Call(current, StringReplace, Expression.Constant(c), Expression.Constant("")));
                    var remainder = new ScalarTerm(rest, value.Defined, ScalarKind.String, false);
                    return AllOf(Compare("eq", Size(remainder), new ConstTerm(0.0)), AtLeast(a.Min));
                }
            case RegexLowering.NoNewline n:
                return AllOf(NoNewline(), AtLeast(n.Min));
            case RegexLowering.PrefixSuffix p:
                return AllOf(
                    BoolTerm.AnyOf(p.Pairs.Select(pair => AllOf(
                        StringMatch("startsWith", value, new ConstTerm(pair.Prefix)),
                        StringMatch("endsWith", value, new ConstTerm(pair.Suffix)),
                        AtLeast(Cel.CodePointLength(pair.Prefix) + p.Min + Cel.CodePointLength(pair.Suffix))))),
                    NoNewline());
            default:
                throw new InvalidOperationException();
        }
    }

    // -- presence -------------------------------------------------------------------------------

    private BoolTerm Has(Operand operand, ImmutableDictionary<string, Term> scope)
    {
        if (operand.NodeCase != Operand.NodeOneofCase.Variable)
        {
            throw Refuse("has() over anything but an attribute has no translation.");
        }
        var name = operand.Variable;
        Mapping? mapping;
        Expression target;
        if (name.StartsWith("request.", StringComparison.Ordinal))
        {
            if (!_rootMap.TryGetValue(name, out mapping))
            {
                return HasPrefix(name) ?? throw new UnmappedAttributeException($"The plan tests has({name}), which the attribute map does not map.");
            }
            target = _root;
        }
        else
        {
            var dot = name.LastIndexOf('.');
            if (dot < 0) throw Refuse($"has({name}) does not select a field.");
            var owner = Resolve(name[..dot], scope);
            var field = name[(dot + 1)..];
            switch (owner)
            {
                case ConstTerm { Value: Dictionary<string, object> map }:
                    return Decided(map.ContainsKey(field));
                case ObjectTerm o when o.Fields.TryGetValue(field, out mapping):
                    target = o.Target;
                    break;
                case ObjectTerm:
                    throw new UnmappedAttributeException($"The plan tests has({name}), and the element mapping has no field '{field}'.");
                default:
                    return BoolTerm.Error;
            }
        }
        var body = Ex.Rebind(mapping.Path, target);
        var hops = Ex.HopsPresent(body);
        if (mapping is FieldMapping f && (f.Nulls ?? _defaultNulls) == NullConvention.Omitted)
        {
            // A column of a type CEL reads as text (an enum, a Guid, a DateOnly) is present exactly when it is not NULL.
            var value = f.EnumTexts is null && f.Kind != ScalarKind.String ? Ex.Normalise(body, f.Kind) : body;
            return new BoolTerm(Ex.And(hops, Ex.NotNull(value)), Ex.And(hops, Ex.IsNull(value)));
        }
        return new BoolTerm(hops, Ex.False);
    }

    /// <summary>
    /// <c>has(R.attr.parent)</c> over an attribute the map holds only members of: the object is present
    /// exactly when the navigations its members pass through are, so the test is the presence of the
    /// owner of any member.
    /// </summary>
    private BoolTerm? HasPrefix(string name)
    {
        var prefix = name + ".";
        var owners = new List<Expression>();
        foreach (var (member, mapping) in _rootMap)
        {
            if (!member.StartsWith(prefix, StringComparison.Ordinal) || member.IndexOf('.', prefix.Length) >= 0) continue;
            var body = Ex.Rebind(mapping.Path, _root);
            owners.Add(Ex.OwnerPresent(body));
        }
        if (owners.Count == 0) return null;
        var present = Ex.Or([.. owners]);
        // CEL's has() errors when the object holding the tested field is itself absent.
        var enclosing = name[..name.LastIndexOf('.')];
        var defined = enclosing.Count(c => c == '.') < 2 ? Ex.True : HasPrefix(enclosing)?.True ?? Ex.True;
        return Test(defined, present);
    }

    // -- arithmetic -----------------------------------------------------------------------------

    private Term Arithmetic(string op, Term left, Term right)
    {
        if (left is CaseTerm || right is CaseTerm) return Over(left, right, (x, y) => Arithmetic(op, x, y));
        if (left is ConstTerm { Value: var a } && right is ConstTerm { Value: var b }) return FoldArithmetic(op, a, b);
        if (left is ErrorTerm || right is ErrorTerm) return ErrorTerm.Instance;
        if (IsList(left) || IsList(right) || left is ObjectTerm || right is ObjectTerm) return ListArithmetic(op, left, right);
        if (Shifted(op, left, right) is { } shifted) return shifted;
        if (left is not (ScalarTerm or ConstTerm) || right is not (ScalarTerm or ConstTerm))
        {
            throw Refuse("Arithmetic over string() of a number, a shifted timestamp or timeSince() has no translation.");
        }
        // A whole-number literal beside an int is an int: CEL has no int + double overload, so the policy compiled with an int literal.
        (left, right) = (CountAsInt(left), CountAsInt(right));
        (left, right) = (IntLiteralBeside(left, right), IntLiteralBeside(right, left));
        var (kind, other) = (KindOf(left), KindOf(right));
        if (kind != other || kind is null) return MixedArithmetic(left, right, kind, other);
        return kind switch
        {
            ScalarKind.String => op == "add" ? Concatenate(left, right) : ErrorTerm.Instance,
            ScalarKind.Int => IntArithmetic(op, left, right),
            ScalarKind.Double => DoubleArithmetic(op, left, right),
            ScalarKind.Bool => ErrorTerm.Instance,
            _ => throw Refuse("Timestamp arithmetic over a column has no translation."),
        };
    }

    private static Term ListArithmetic(string op, Term left, Term right)
    {
        if (IsList(left) && IsList(right)) return op == "add" ? Concat(left, right) : ErrorTerm.Instance;
        return left is ListTerm or TermList or ConstTerm or ScalarTerm && right is ListTerm or TermList or ConstTerm or ScalarTerm
            ? ErrorTerm.Instance
            : throw Refuse($"Arithmetic over a list built by except(), intersect(), filter() or + has no translation.");
    }

    /// <summary>A timestamp read from the store plus or minus a literal duration, or null for any other operands.</summary>
    private static Term? Shifted(string op, Term left, Term right) => (left, right) switch
    {
        (ScalarTerm { Kind: ScalarKind.Timestamp } or ShiftedTimestampTerm, ConstTerm { Value: CelDuration d }) when op is "add" or "sub" =>
            Shift(left, op == "add" ? d.Nanos : -d.Nanos),
        (ConstTerm { Value: CelDuration d }, ScalarTerm { Kind: ScalarKind.Timestamp } or ShiftedTimestampTerm) when op == "add" => Shift(right, d.Nanos),
        _ => null,
    };

    /// <summary>Operands of two CEL types: no overload, so an error, unless a timestamp the store would have to compute is involved.</summary>
    private static Term MixedArithmetic(Term left, Term right, ScalarKind? kind, ScalarKind? other)
    {
        static bool Plain(ScalarKind? k) => k is ScalarKind.Double or ScalarKind.Int or ScalarKind.Bool;
        static bool Timed(ScalarKind? k, Term t) => k is ScalarKind.Timestamp or ScalarKind.TimestampString || t is ConstTerm { Value: CelDuration };
        // A timestamp column read bare is a string to CEL, which no number or boolean adds to.
        if ((kind == ScalarKind.TimestampString && Plain(other)) || (other == ScalarKind.TimestampString && Plain(kind))) return ErrorTerm.Instance;
        return Timed(kind, left) || Timed(other, right) ? throw Refuse("Timestamp arithmetic over a column has no translation.") : ErrorTerm.Instance;
    }

    private Term DoubleArithmetic(string op, Term left, Term right)
    {
        if (op == "mod") return ErrorTerm.Instance;
        if (left is ConstTerm { Value: double x } && !double.IsFinite(x)) return NonFinite(op, x, (ScalarTerm)right, constantFirst: true);
        if (right is ConstTerm { Value: double y } && !double.IsFinite(y)) return NonFinite(op, y, (ScalarTerm)left, constantFirst: false);
        if (op == "div" && right is ConstTerm { Value: 0.0 } or ScalarTerm) return Divide(left, right);
        var (l, ld) = Leaf(left, typeof(double?));
        var (r, rd) = Leaf(right, typeof(double?));
        var value = Operation(op, l, r);
        var fits = _provider == DatabaseProvider.Sqlite ? null : FitsInDouble(op, l, r, right);
        if (fits is null) return new ScalarTerm(value, Ex.And(ld, rd), ScalarKind.Double, false);
        return new ScalarTerm(Expression.Condition(fits, value, Expression.Constant(null, typeof(double?))), Ex.And(ld, rd, fits), ScalarKind.Double, false);
    }

    private static Expression Operation(string op, Expression l, Expression r) => op switch
    {
        "add" => Expression.Add(l, r),
        "sub" => Expression.Subtract(l, r),
        "mult" => Expression.Multiply(l, r),
        "div" => Expression.Divide(l, r),
        _ => Expression.Modulo(l, r),
    };

    /// <summary>
    /// PostgreSQL and SQL Server fail the whole query on a double that overflows, where CEL yields an
    /// infinity: an operation whose operands could overflow is left unknown instead.
    /// </summary>
    private static Expression? FitsInDouble(string op, Expression l, Expression r, Term right)
    {
        Expression Within(Expression x, double bound) =>
            Expression.LessThanOrEqual(Expression.Call(typeof(Math).GetMethod(nameof(Math.Abs), [typeof(double)])!, Expression.Convert(x, typeof(double))), Expression.Constant(bound));
        return op switch
        {
            "add" or "sub" => Ex.And(Within(l, 8e307), Within(r, 8e307)),
            "mult" => Ex.Or(Within(l, 1), Within(r, 1), Ex.And(Within(l, 1e154), Within(r, 1e154))),
            _ => right is ConstTerm { Value: double c } && Math.Abs(c) < 1 ? Within(l, 1.7e308 * Math.Abs(c)) : null,
        };
    }

    private Term Concatenate(Term left, Term right)
    {
        var (l, ld) = Leaf(left, typeof(string));
        var (r, rd) = Leaf(right, typeof(string));
        return new ScalarTerm(Ex.Concat(l, r), Ex.And(ld, rd), ScalarKind.String, false);
    }

    private (Expression, Expression) Leaf(Term t, Type type) => t switch
    {
        ScalarTerm s => (s.Strict().Value, s.Strict().Defined),
        ConstTerm c => (ConstExpression(c.Value, type), Ex.True),
        _ => throw new InvalidOperationException(),
    };

    /// <summary>
    /// A NaN or infinity beside a column: NaN absorbs every operation, an infinity survives a sum or a
    /// difference, and a product or quotient would take the sign of the column, which is refused.
    /// </summary>
    private static Term NonFinite(string op, double constant, ScalarTerm column, bool constantFirst)
    {
        var defined = column.Strict().Defined;
        if (double.IsNaN(constant) || op is "add" or "sub")
        {
            var result = double.IsNaN(constant) ? double.NaN : op == "sub" && !constantFirst ? -constant : constant;
            return Cases([(defined, new ConstTerm(result))]);
        }
        throw Refuse("Multiplying or dividing an infinity by a value read from the store has no translation: the sign of the result is the sign of the column, which includes the sign of a stored zero that SQL cannot read.");
    }

    /// <summary>
    /// Division whose divisor can be zero. CEL divides by zero into NaN or an infinity of the zero's
    /// sign, and SQL raises or yields NULL, so each row is routed by its divisor: a constant zero has a
    /// known sign, and a column equal to the dividend makes only NaN. Any other column divisor is
    /// refused, since SQL cannot read the sign of a stored zero.
    /// </summary>
    private Term Divide(Term dividend, Term divisor)
    {
        if (divisor is ConstTerm { Value: double zero })
        {
            var n = ((ScalarTerm)dividend).Strict();
            var negative = double.IsNegative(zero);
            Expression Sign(string op) => Compare(op, n, new ConstTerm(0.0)).True;
            return Cases([
                (Sign("eq"), new ConstTerm(double.NaN)),
                (Sign("gt"), new ConstTerm(negative ? double.NegativeInfinity : double.PositiveInfinity)),
                (Sign("lt"), new ConstTerm(negative ? double.PositiveInfinity : double.NegativeInfinity)),
            ]);
        }
        if (!ReferenceEquals(dividend, divisor))
        {
            throw Refuse("Division by a value read from the store has no translation unless it is the dividend itself: CEL divides by zero into an infinity of the zero's sign, which SQL cannot read from a stored zero, and the comparison depends on it.");
        }
        var d = ((ScalarTerm)divisor).Strict();
        var zeroDivisor = Compare("eq", d, new ConstTerm(0.0));
        var quotient = Expression.Condition(zeroDivisor.False, Expression.Divide(d.Value, d.Value), Expression.Constant(null, typeof(double?)));
        return Cases([
            (zeroDivisor.True, new ConstTerm(double.NaN)),
            (zeroDivisor.False, new ScalarTerm(quotient, zeroDivisor.False, ScalarKind.Double, false)),
        ]);
    }

    /// <summary>
    /// Int arithmetic, in bigint: + - * are checked against overflow through their double-space value,
    /// and / and % truncate toward zero as CEL does, with a zero divisor and MinInt64 / -1 as errors.
    /// </summary>
    private Term IntArithmetic(string op, Term left, Term right)
    {
        var (l, ld) = Leaf(left, typeof(long?));
        var (r, rd) = Leaf(right, typeof(long?));
        var defined = Ex.And(ld, rd);
        if (op is "div" or "mod")
        {
            var zero = Expression.Equal(r, Expression.Constant(0L, typeof(long?)));
            var overflow = Ex.And(Expression.Equal(l, Expression.Constant(long.MinValue, typeof(long?))), Expression.Equal(r, Expression.Constant(-1L, typeof(long?))));
            var legal = Ex.And(Ex.Not(zero), Ex.Not(overflow));
            return new ScalarTerm(Expression.Condition(legal, Operation(op, l, r), Expression.Constant(null, typeof(long?))), Ex.And(defined, legal), ScalarKind.Int, false);
        }
        var value = Operation(op, l, r);
        var approximate = Operation(op, Expression.Convert(l, typeof(double?)), Expression.Convert(r, typeof(double?)));
        var fits = Ex.And(
            Expression.GreaterThanOrEqual(approximate, Expression.Constant(-IntOverflowMargin, typeof(double?))),
            Expression.LessThanOrEqual(approximate, Expression.Constant(IntOverflowMargin, typeof(double?))));
        // A CASE, so a store that evaluates every conjunct never computes the overflowing product.
        return new ScalarTerm(Expression.Condition(fits, value, Expression.Constant(null, typeof(long?))), Ex.And(defined, fits), ScalarKind.Int, false);
    }

    private static Term Concat(Term left, Term right)
    {
        if (left is ConstTerm { Value: List<object> x } && right is ConstTerm { Value: List<object> y }) return new ConstTerm(x.Concat(y).ToList());
        var parts = new List<Term>();
        foreach (var side in new[] { left, right })
        {
            if (side is ConcatList c) parts.AddRange(c.Parts);
            else parts.Add(side);
        }
        return new ConcatList(parts);
    }

    private static Term Shift(Term timestamp, BigInteger nanos) => timestamp switch
    {
        ShiftedTimestampTerm s => new ShiftedTimestampTerm(s.Timestamp, s.Nanos + nanos),
        ScalarTerm s => new ShiftedTimestampTerm(s.Strict(), nanos),
        _ => throw new InvalidOperationException(),
    };

    /// <summary>A size() is a CEL int, carried as a double: arithmetic reads it as an int again.</summary>
    private static Term CountAsInt(Term t) =>
        t is ScalarTerm { Kind: ScalarKind.Double, Value: UnaryExpression { NodeType: ExpressionType.Convert, Operand: var count } } s
            && count.Type == typeof(int)
            ? s with { Value = Expression.Convert(count, typeof(long?)), Kind = ScalarKind.Int }
            : t;

    private static ScalarKind? KindOf(Term t) => t switch
    {
        ScalarTerm s => s.Kind,
        ConstTerm c => ConstKind(c.Value),
        _ => null,
    };

    private static Term FoldArithmetic(string op, object a, object b)
    {
        switch (a, b)
        {
            case (double x, double y):
                return op == "mod" ? ErrorTerm.Instance : new ConstTerm(op switch
                {
                    "add" => x + y,
                    "sub" => x - y,
                    "mult" => x * y,
                    _ => x / y,
                });
            case (long x, long y):
                return FoldInt(op, x, y);
            case (long x, double y) when IntLiteral(y, out var yi):
                return FoldInt(op, x, yi);
            case (double x, long y) when IntLiteral(x, out var xi):
                return FoldInt(op, xi, y);
            case (string x, string y) when op == "add":
                return new ConstTerm(x + y);
            case (List<object> x, List<object> y) when op == "add":
                return new ConstTerm(x.Concat(y).ToList());
            case (CelTimestamp t, CelDuration d) when op is "add" or "sub":
                return new ConstTerm(t + new CelDuration(op == "add" ? d.Nanos : -d.Nanos));
            case (CelDuration d, CelTimestamp t) when op is "add":
                return new ConstTerm(t + d);
            case (CelDuration x, CelDuration y) when op is "add" or "sub":
                return new ConstTerm(new CelDuration(op == "add" ? x.Nanos + y.Nanos : x.Nanos - y.Nanos));
            default:
                return ErrorTerm.Instance;
        }
    }

    private static Term FoldInt(string op, long x, long y)
    {
        try
        {
            return new ConstTerm(op switch
            {
                "add" => checked(x + y),
                "sub" => checked(x - y),
                "mult" => checked(x * y),
                "div" => y == 0 ? throw new DivideByZeroException() : checked(x / y),
                _ => y == 0 ? throw new DivideByZeroException() : y == -1 && x == long.MinValue ? throw new OverflowException() : x % y,
            });
        }
        catch (ArithmeticException)
        {
            return ErrorTerm.Instance;
        }
    }

    // -- conversions ----------------------------------------------------------------------------

    private Term ToText(Term term) => term switch
    {
        CaseTerm => Over(term, ToText),
        ConstTerm { Value: string } c => c,
        ConstTerm { Value: bool b } => new ConstTerm(b ? "true" : "false"),
        ConstTerm { Value: long l } => new ConstTerm(l.ToString(System.Globalization.CultureInfo.InvariantCulture)),
        ScalarTerm { Kind: ScalarKind.String } str => str.Strict(),
        ScalarTerm { Kind: ScalarKind.Bool } flag => new ScalarTerm(
            Expression.Condition(Expression.Equal(flag.Value, Expression.Constant(true, typeof(bool?))), Expression.Constant("true"), Expression.Constant("false")),
            flag.Strict().Defined, ScalarKind.String, false),
        BoolTerm flag => new ScalarTerm(
            Expression.Condition(flag.True, Expression.Constant("true"), Expression.Constant("false")),
            flag.Decided, ScalarKind.String, false),
        ScalarTerm { Kind: ScalarKind.Double or ScalarKind.Int } number => new NumberTextTerm(number.Strict()),
        _ when IsList(term) => ErrorTerm.Instance,
        ConstTerm { Value: double } => throw Refuse("string() of a number literal has no translation: the plan does not say whether CEL typed it as an int, spelled \"1000000\", or a double, spelled \"1e+06\"."),
        _ => throw Refuse("string() is translated only over a string, a boolean or a number: CEL's rendering of a timestamp has no SQL spelling that agrees with it on every provider."),
    };

    /// <summary>
    /// <c>int()</c> of a number read from the store: truncated toward zero, an error outside the int64
    /// range. Over a string column it is refused: a SQL CAST reads a numeric prefix where CEL requires the
    /// whole string.
    /// </summary>
    private Term ToInt(Term term) => term switch
    {
        CaseTerm => Over(term, ToInt),
        ConstTerm { Value: long } c => c,
        ConstTerm { Value: double d } => double.IsFinite(d) && d > IntLower && d < IntUpper ? new ConstTerm((long)Math.Truncate(d)) : ErrorTerm.Instance,
        ConstTerm { Value: string s } => Cel.ParseGoInt(s) is { } parsed ? new ConstTerm(parsed) : ErrorTerm.Instance,
        ScalarTerm { Kind: ScalarKind.Int } i => i.Strict(),
        ScalarTerm { Kind: ScalarKind.Double } n => Truncated(n.Strict()),
        ScalarTerm { Kind: ScalarKind.String } => throw Refuse("int() over a string column has no translation: a SQL CAST reads a numeric prefix where CEL requires the whole string."),
        ScalarTerm { Kind: ScalarKind.TimestampString } => throw TextualTimestampRefusal(),
        ScalarTerm { Kind: ScalarKind.Timestamp } or ConstTerm { Value: CelTimestamp } => throw Refuse("int() of a timestamp has no translation."),
        ScalarTerm or ConstTerm or ErrorTerm or BoolTerm => ErrorTerm.Instance,
        _ => throw Refuse("int() over a list or object has no translation."),
    };

    private ScalarTerm Truncated(ScalarTerm strict)
    {
        var inRange = Ex.And(
            Expression.GreaterThan(strict.Value, Expression.Constant(IntLower, typeof(double?))),
            Expression.LessThan(strict.Value, Expression.Constant(IntUpper, typeof(double?))));
        // SQLite's CAST truncates toward zero; SQL Server and PostgreSQL round, so they truncate first.
        var truncated = _provider == DatabaseProvider.Sqlite
            ? strict.Value
            : Expression.Convert(Expression.Call(MathTruncate, Expression.Convert(strict.Value, typeof(double))), typeof(double?));
        // SQL Server may run the CAST before a sibling guard and abort the query.
        Expression value = Expression.Convert(truncated, typeof(long?));
        if (_provider != DatabaseProvider.Sqlite)
            value = Expression.Condition(inRange, value, Expression.Constant(null, typeof(long?)));
        return new ScalarTerm(value, Ex.And(strict.Defined, inRange), ScalarKind.Int, false);
    }

    // -- timestamps -----------------------------------------------------------------------------

    private static Term Timestamp(Term term) => term switch
    {
        CaseTerm => Over(term, Timestamp),
        ConstTerm { Value: string s } => CelTimestamp.Parse(s) is { } t ? new ConstTerm(t) : ErrorTerm.Instance,
        ConstTerm { Value: CelTimestamp } c => c,
        ScalarTerm { Kind: ScalarKind.TimestampString } s => s with { Kind = ScalarKind.Timestamp },
        ScalarTerm { Kind: ScalarKind.Timestamp } s => s,
        ScalarTerm { Kind: ScalarKind.String } => throw Refuse("timestamp() over a string column has no translation: a malformed string must stay a CEL error, which no provider's cast reproduces. Map the column as a DateTime."),
        ConstTerm { Value: double } => throw Refuse("timestamp() of a number has no translation."),
        ErrorTerm or ConstTerm or ScalarTerm => ErrorTerm.Instance,
        _ => throw Refuse("timestamp() over a list or object has no translation."),
    };

    private static Term FullYear(Term term) => term switch
    {
        CaseTerm => Over(term, FullYear),
        ConstTerm { Value: CelTimestamp t } => new ConstTerm((long)t.ToDateTime(1).Value.Year),
        ScalarTerm { Kind: ScalarKind.Timestamp } s => new YearTerm(s.Strict()),
        ErrorTerm or ConstTerm or ScalarTerm => ErrorTerm.Instance,
        _ => throw Refuse("getFullYear() over anything but a timestamp has no translation."),
    };

    private Term TimeSince(Term term) => term switch
    {
        CaseTerm => Over(term, TimeSince),
        ConstTerm { Value: CelTimestamp t } => new ConstTerm(_now - t),
        ScalarTerm { Kind: ScalarKind.Timestamp } s => new SinceTerm(s.Strict()),
        ErrorTerm or ConstTerm or ScalarTerm => ErrorTerm.Instance,
        _ => throw Refuse("timeSince() over anything but a timestamp has no translation."),
    };

    // -- hierarchies ----------------------------------------------------------------------------

    private static Term HierarchyOf(List<Term> args)
    {
        if (args.Count is < 1 or > 2) throw Refuse("hierarchy() takes a path and an optional delimiter.");
        var delimiter = ".";
        if (args.Count == 2)
        {
            delimiter = args[1] is ConstTerm { Value: string d } ? d : throw Refuse("hierarchy() with a delimiter read from the store has no translation.");
        }
        return args[0] switch
        {
            ConstTerm { Value: string } => new HierarchyTerm(args[0], delimiter),
            ScalarTerm { Kind: ScalarKind.String } s => new HierarchyTerm(s.Strict(), delimiter),
            ConstTerm { Value: List<object> } or TermList => new HierarchyTerm(args[0], delimiter),
            ScalarTerm { Kind: ScalarKind.TimestampString } => throw Refuse("hierarchy() over a timestamp column has no translation."),
            NumberTextTerm => throw Refuse("hierarchy() over string() of a number has no translation: CEL's rendering of a number has no SQL spelling that agrees with it on every provider."),
            CaseTerm c => Cases(c.Arms.Select(a => (a.When, HierarchyOf([a.Then, .. args.Skip(1)])))),
            _ => ErrorTerm.Instance,
        };
    }

    /// <summary>Go's strings.Split, which Cerbos splits a hierarchy with: an empty delimiter splits into code points.</summary>
    private static List<string> Segments(string path, string delimiter) => delimiter.Length == 0
        ? [.. path.EnumerateRunes().Select(r => r.ToString())]
        : [.. path.Split(delimiter)];

    /// <summary>The segments of a hierarchy as terms, or null for a path read from the store as one string.</summary>
    private static List<Term>? SegmentTerms(HierarchyTerm h) => h.Path switch
    {
        ConstTerm { Value: string s } => Segments(s, h.Delimiter).Select(x => (Term)new ConstTerm(x)).ToList(),
        ConstTerm { Value: List<object> items } => Constants(items),
        TermList list => [.. list.Items],
        _ => null,
    };

    private BoolTerm HierarchyRelation(string op, Term left, Term right)
    {
        if (left is CaseTerm || right is CaseTerm) return AsBool(Over(left, right, (x, y) => HierarchyRelation(op, x, y)));
        if (left is ErrorTerm || right is ErrorTerm) return BoolTerm.Error;
        if (left is not HierarchyTerm a || right is not HierarchyTerm b)
        {
            return left is HierarchyTerm or ConstTerm or ScalarTerm && right is HierarchyTerm or ConstTerm or ScalarTerm
                ? BoolTerm.Error
                : throw Refuse($"{op}() over a value that is not a hierarchy has no translation.");
        }
        var (sa, sb) = (SegmentTerms(a), SegmentTerms(b));
        if (sa is not null && sb is not null)
        {
            return SegmentRelation(op, sa, sb);
        }
        if (a.Path is ScalarTerm && b.Path is ScalarTerm)
        {
            throw Refuse($"{op}() between two hierarchies read from the store has no translation.");
        }
        var (column, delimiter, literalSegments, relation) = a.Path is ScalarTerm
            ? (a.Path, a.Delimiter, sb!, op)
            : (b.Path, b.Delimiter, sa!, op switch { "ancestorOf" => "descendentOf", "descendentOf" => "ancestorOf", _ => op });
        if (literalSegments.Any(s => s is not ConstTerm { Value: string }))
        {
            throw Refuse($"{op}() between a path read from the store as a string and one built from segments read from the store has no translation.");
        }
        var segments = literalSegments.Select(s => (string)((ConstTerm)s).Value).ToList();
        // The column splits on its delimiter, so a literal segment holding it would split too.
        if (segments.Any(seg => delimiter.Length == 0 ? Cel.CodePointLength(seg) != 1 : seg.Contains(delimiter, StringComparison.Ordinal)))
        {
            throw Refuse($"{op}() against a segment that holds the column's delimiter has no translation.");
        }
        // From the column's side: "ancestor" means the column is an ancestor of the literal.
        var literal = string.Join(delimiter, segments);
        // Every strict ancestor of the literal, as a string; with an empty delimiter that includes "".
        var first = delimiter.Length == 0 ? 0 : 1;
        var ancestors = Enumerable.Range(first, Math.Max(0, segments.Count - first))
            .Select(k => (object)string.Join(delimiter, segments.Take(k))).ToList();
        var isAncestor = In(column, new ConstTerm(ancestors));
        var descendantPrefix = delimiter.Length == 0 ? literal : literal + delimiter;
        var startsWith = StringMatch("startsWith", column, new ConstTerm(descendantPrefix));
        var equal = Compare("eq", column, new ConstTerm(literal));
        var isDescendant = delimiter.Length == 0 ? BoolTerm.AllOf([startsWith, equal.Negate()]) : startsWith;
        return relation switch
        {
            "ancestorOf" => isAncestor,
            "descendentOf" => isDescendant,
            _ => BoolTerm.AnyOf([equal, isAncestor, isDescendant]),
        };
    }

    /// <summary>A relation between two hierarchies whose segments are each a literal or a column, compared segment by segment.</summary>
    private BoolTerm SegmentRelation(string op, List<Term> a, List<Term> b)
    {
        foreach (var segment in a.Concat(b))
        {
            if (segment is not (ConstTerm { Value: string } or ScalarTerm { Kind: ScalarKind.String }))
            {
                return segment is ConstTerm or ScalarTerm or ErrorTerm ? BoolTerm.Error : throw Refuse("A hierarchy segment that is not a string has no translation.");
            }
        }
        var defined = Ex.And([.. a.Concat(b).Select(TermList.DefinedOf)]);
        BoolTerm Prefix(List<Term> p, List<Term> q, bool strict) => p.Count > q.Count || (strict && p.Count == q.Count)
            ? new BoolTerm(Ex.False, defined)
            : ItemsEqual(p, [.. q.Take(p.Count)], defined);
        return op switch
        {
            "ancestorOf" => Prefix(a, b, strict: true),
            "descendentOf" => Prefix(b, a, strict: true),
            _ => BoolTerm.AnyOf([Prefix(a, b, strict: false), Prefix(b, a, strict: false)]),
        };
    }

    // -- literals -------------------------------------------------------------------------------

    private Term Struct(IEnumerable<Operand> ops, ImmutableDictionary<string, Term> scope)
    {
        var map = new Dictionary<string, object>(StringComparer.Ordinal);
        foreach (var op in ops)
        {
            if (op.NodeCase != Operand.NodeOneofCase.Expression || op.Expression.Operator != "set-field" || op.Expression.Operands.Count != 2)
            {
                throw Refuse("A map literal holds an entry the adapter cannot read.");
            }
            var key = Translate(op.Expression.Operands[0], scope);
            var value = Translate(op.Expression.Operands[1], scope);
            if (key is not ConstTerm { Value: string k } || value is not ConstTerm { Value: var v })
            {
                throw Refuse("A map literal with an entry read from the store has no translation.");
            }
            map[k] = v;
        }
        return new ConstTerm(map);
    }

    private Term Index(Term target, Term index)
    {
        if (target is CaseTerm || index is CaseTerm) return Over(target, index, Index);
        switch (target, index)
        {
            case (ListTerm { Position: { } position } l, ConstTerm { Value: double or long } c):
                {
                    var i = Convert.ToDouble(c.Value, System.Globalization.CultureInfo.InvariantCulture);
                    if (i < 0 || i != Math.Floor(i) || i > int.MaxValue) return ErrorTerm.Instance;
                    var e = Expression.Parameter(l.ElementType, "e");
                    var at = Ex.Lambda(Expression.Equal(Ex.Rebind(position, e), Expression.Constant((int)i)), e);
                    var row = Ex.Call(nameof(Enumerable.FirstOrDefault), l.ElementType, Ex.Call(nameof(Enumerable.Where), l.ElementType, l.Source, at));
                    // Past the last position is a CEL error, which a missing row is here.
                    var present = Ex.And(l.Defined, Ex.Call(nameof(Enumerable.Any), l.ElementType, l.Source, at));
                    return l.Element(row) switch
                    {
                        ScalarTerm s => s with { Defined = Ex.And(present, s.Defined) },
                        BoolTerm b => b.When(present),
                        var other => other,
                    };
                }
            case (ListTerm, ConstTerm { Value: double or long }):
                throw Refuse("Indexing a list read from the store needs its position column: declare one in the attribute map, since a related table has no row order to read a position from.");
            case (ConstTerm { Value: List<object> list }, ConstTerm { Value: double or long } c):
                {
                    var i = Convert.ToDouble(c.Value, System.Globalization.CultureInfo.InvariantCulture);
                    return i >= 0 && i < list.Count && i == Math.Floor(i) ? new ConstTerm(list[(int)i]) : ErrorTerm.Instance;
                }
            case (ConstTerm { Value: Dictionary<string, object> map }, ConstTerm { Value: var key }):
                return key is string k && map.TryGetValue(k, out var v) ? new ConstTerm(v) : ErrorTerm.Instance;
            case (ConstTerm { Value: Dictionary<string, object> map }, ScalarTerm key):
                // A lookup by a column: one arm per key, and a key the map lacks is an error.
                return Cases(map.Select(entry => (Compare("eq", key, new ConstTerm(entry.Key)).True, (Term)new ConstTerm(entry.Value))));
            case (ConstTerm { Value: List<object> list }, ScalarTerm { Kind: ScalarKind.Int or ScalarKind.Double } position):
                return Cases(list.Select((item, k) => (Compare("eq", position, new ConstTerm((long)k)).True, (Term)new ConstTerm(item))));
            case (ListTerm, _):
                throw Refuse("Indexing a list read from the store has no translation: a related table has no row order to read a position from.");
            case (ErrorTerm, _) or (_, ErrorTerm) or (ConstTerm, ConstTerm) or (ConstTerm, ScalarTerm):
                return ErrorTerm.Instance;
            default:
                throw Refuse("Indexing by a value read from the store has no translation.");
        }
    }

    // -- macros ---------------------------------------------------------------------------------

    private Term Macro(string op, IList<Operand> ops, ImmutableDictionary<string, Term> scope)
    {
        if (ops.Count != 2 || ops[1].NodeCase != Operand.NodeOneofCase.Expression || ops[1].Expression.Operator != "lambda")
        {
            throw Refuse($"{op}() in this form has no translation.");
        }
        var lambda = ops[1].Expression;
        if (lambda.Operands.Count is not (2 or 3) || lambda.Operands.Skip(1).Any(o => o.NodeCase != Operand.NodeOneofCase.Variable))
        {
            throw Refuse($"{op}() in this form has no translation.");
        }
        var body = lambda.Operands[0];
        // With two variables the first is the index (or a map's key) and the second the element.
        var index = lambda.Operands.Count == 3 ? lambda.Operands[1].Variable : null;
        var variable = lambda.Operands[^1].Variable;
        return Over(Translate(ops[0], scope), range => MacroOver(op, range, index, variable, body, scope));
    }

    private Term MacroOver(string op, Term range, string? index, string variable, Operand body, ImmutableDictionary<string, Term> scope)
    {
        switch (range)
        {
            case ListTerm l:
                if (index is not null && l.Position is null)
                {
                    throw Refuse($"A two-variable {op}() over a list read from the store needs its position column: declare one in the attribute map, since a related table has no row order to bind an index to.");
                }
                return MacroOverRows(op, l, index, variable, body, scope);
            case ConstTerm { Value: List<object> items }:
                if (items.Count > MaxUnrolledElements)
                {
                    throw Refuse($"{op}() over a literal list of more than {MaxUnrolledElements} elements is refused, to keep the predicate small.");
                }
                return MacroOverItems(op, Constants(items), index, variable, body, scope);
            case TermList list:
                return MacroOverItems(op, list.Items, index, variable, body, scope, list.Defined);
            case ConstTerm { Value: Dictionary<string, object> }:
                throw Refuse($"{op}() over a map has no translation.");
            case ErrorTerm or ConstTerm or ScalarTerm or BoolTerm:
                return op is "filter" or "map" ? ErrorTerm.Instance : BoolTerm.Error;
            case GuardedList or CountedList or ConcatList:
                throw Refuse($"{op}() over a list built by except(), intersect(), filter() or + has no translation.");
            default:
                throw Refuse($"{op}() over an object has no translation: a macro over a map ranges over its keys, which SQL has no form for.");
        }
    }

    private Term MacroOverRows(string op, ListTerm l, string? index, string variable, Operand body, ImmutableDictionary<string, Term> scope)
    {
        var e = Expression.Parameter(l.ElementType, variable);
        ImmutableDictionary<string, Term> Scope(Expression row)
        {
            var inner = scope.SetItem(variable, l.Element(row));
            return index is null ? inner : inner.SetItem(index, new ScalarTerm(Expression.Convert(Ex.Rebind(l.Position!, row), typeof(long?)), Ex.True, ScalarKind.Int, false));
        }
        var inner = Scope(e);
        switch (op)
        {
            case "exists":
                return Exists(l, e, AsBool(Translate(body, inner)), l.Defined);
            case "all":
                return Exists(l, e, AsBool(Translate(body, inner)).Negate(), l.Defined).Negate();
            case "exists_one":
                {
                    var p = AsBool(Translate(body, inner));
                    var decided = Ex.And(l.Defined, All(l, e, p.Decided));
                    return Test(decided, Expression.Equal(Count(l, e, p.True), Expression.Constant(1)));
                }
            case "filter":
                {
                    var p = AsBool(Translate(body, inner));
                    var source = Ex.Call(nameof(Enumerable.Where), l.ElementType, l.Source, Ex.Lambda(p.True, e));
                    return new ListTerm(source, l.ElementType, l.Element, Ex.And(l.Defined, All(l, e, p.Decided)));
                }
            default:
                {
                    var mapped = Translate(body, inner);
                    var defined = mapped switch
                    {
                        BoolTerm b => b.Decided,
                        ScalarTerm s => s.Defined,
                        ErrorTerm => Ex.False,
                        ConstTerm => Ex.True,
                        CaseTerm c => Ex.Or([.. c.Arms.Select(a => a.When)]),
                        _ => throw Refuse("map() producing lists or objects has no translation."),
                    };
                    // The list is defined only where every element is, so under it a boolean element is always decided.
                    Term Element(Expression x) => Translate(body, Scope(x)) switch
                    {
                        BoolTerm b => b with { Decided = Ex.True },
                        var element => element,
                    };
                    return new ListTerm(l.Source, l.ElementType, Element, Ex.And(l.Defined, All(l, e, defined)), l.Position);
                }
        }
    }

    /// <summary>One of the predicates holds and no other: each is read once, where a disjunction of "this one and no other" reads it once per predicate.</summary>
    private static Expression ExactlyOne(IReadOnlyList<Expression> predicates)
    {
        var certain = predicates.Count(Ex.IsTrue);
        var open = predicates.Where(p => !Ex.IsTrue(p) && !Ex.IsFalse(p)).ToList();
        if (certain > 1) return Ex.False;
        if (certain == 1) return Ex.Not(Ex.Or([.. open]));
        if (open.Count <= 1) return Ex.Or([.. open]);
        var count = open.Select(p => (Expression)Expression.Condition(p, Expression.Constant(1), Expression.Constant(0))).Aggregate(Expression.Add);
        return Expression.Equal(count, Expression.Constant(1));
    }

    private Term MacroOverItems(string op, IReadOnlyList<Term> items, string? index, string variable, Operand body, ImmutableDictionary<string, Term> scope, Expression? listDefined = null)
    {
        var defined = listDefined ?? Ex.True;
        ImmutableDictionary<string, Term> Scope(int k)
        {
            var inner = scope.SetItem(variable, items[k]);
            return index is null ? inner : inner.SetItem(index, new ConstTerm((long)k));
        }
        if (op == "map")
        {
            var mapped = items.Select((_, k) => Translate(body, Scope(k))).ToList();
            if (mapped.Any(m => IsList(m) || m is ObjectTerm)) throw Refuse("map() producing lists or objects has no translation.");
            if (mapped.All(m => m is ConstTerm) && Ex.IsTrue(defined)) return new ConstTerm(mapped.Select(m => ((ConstTerm)m).Value).ToList());
            var list = new TermList(mapped);
            return Ex.IsTrue(defined) ? list : new GuardedList([.. mapped.Select(m => (Ex.True, m))], Ex.And(defined, list.Defined));
        }
        var results = items.Select((_, k) => AsBool(Translate(body, Scope(k)))).ToList();
        if (op == "filter")
        {
            var decided = Ex.And([defined, .. results.Select(r => r.Decided)]);
            return new GuardedList([.. results.Select((r, k) => (r.True, items[k]))], decided);
        }
        if (op == "exists") return BoolTerm.AnyOf(results).When(defined);
        if (op == "all") return BoolTerm.AllOf(results).When(defined);
        return Test(Ex.And([defined, .. results.Select(r => r.Decided)]), ExactlyOne([.. results.Select(r => r.True)]));
    }
}

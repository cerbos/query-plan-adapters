// Copyright 2021-2026 Zenauth Ltd.
// SPDX-License-Identifier: Apache-2.0

using System.Linq.Expressions;
using Cerbos.Api.V1.Engine;

namespace Cerbos.QueryPlan.EntityFrameworkCore;

/// <summary>Translates a Cerbos <c>PlanResources</c> filter into an EF Core predicate.</summary>
public static class QueryPlanAdapter
{
    /// <summary>Translates the filter of an SDK <c>PlanResources</c> response.</summary>
    /// <exception cref="QueryPlanRefusedException">The plan holds a shape the adapter cannot translate faithfully.</exception>
    public static QueryPlanFilter<TEntity> ToFilter<TEntity>(Cerbos.Sdk.Response.PlanResourcesResponse response, QueryPlanOptions<TEntity> options)
    {
        ArgumentNullException.ThrowIfNull(response);
        return ToFilter(response.Filter, options);
    }

    /// <summary>Translates a <c>PlanResources</c> filter.</summary>
    /// <exception cref="QueryPlanRefusedException">The plan holds a shape the adapter cannot translate faithfully.</exception>
    public static QueryPlanFilter<TEntity> ToFilter<TEntity>(PlanResourcesFilter filter, QueryPlanOptions<TEntity> options)
    {
        ArgumentNullException.ThrowIfNull(filter);
        ArgumentNullException.ThrowIfNull(options);
        var root = Expression.Parameter(typeof(TEntity), "r");
        switch (filter.Kind)
        {
            case PlanResourcesFilter.Types.Kind.AlwaysAllowed:
                return new QueryPlanFilter<TEntity>(FilterKind.AlwaysAllowed, Expression.Lambda<Func<TEntity, bool>>(Ex.True, root));
            case PlanResourcesFilter.Types.Kind.AlwaysDenied:
                return new QueryPlanFilter<TEntity>(FilterKind.AlwaysDenied, Expression.Lambda<Func<TEntity, bool>>(Ex.False, root));
            case PlanResourcesFilter.Types.Kind.Conditional:
                if (filter.Condition is null)
                {
                    throw new QueryPlanRefusedException("A conditional plan carries no condition.");
                }
                var translator = new Translator(options.Provider, options.Model, options.Nulls, root, options.Attributes.Entries, options.Now ?? DateTimeOffset.UtcNow);
                var body = translator.TranslateCondition(SetFunctions.Rewrite(filter.Condition));
                if (options.Provider == DatabaseProvider.PostgreSql && NulFinder.Holds(body))
                {
                    throw new QueryPlanRefusedException("A string holding a NUL character has no translation on PostgreSQL: text cannot hold one, so the query would fail.");
                }
                return new QueryPlanFilter<TEntity>(FilterKind.Conditional, Expression.Lambda<Func<TEntity, bool>>(body, root));
            default:
                throw new QueryPlanRefusedException($"The plan has kind {filter.Kind}, which the adapter does not know.");
        }
    }
}

internal sealed class NulFinder : ExpressionVisitor
{
    private bool _found;

    public static bool Holds(Expression e)
    {
        var finder = new NulFinder();
        finder.Visit(e);
        return finder._found;
    }

    protected override Expression VisitConstant(ConstantExpression node)
    {
        _found |= HasNul(node.Value);
        return node;
    }

    protected override Expression VisitMember(MemberExpression node)
    {
        if (node.Expression is ConstantExpression { Value: { } holder } && node.Member is System.Reflection.PropertyInfo p)
        {
            _found |= HasNul(p.GetValue(holder));
        }
        return base.VisitMember(node);
    }

    private static bool HasNul(object? value) => value switch
    {
        IQueryable => false,
        string s => s.Contains('\0', StringComparison.Ordinal),
        System.Collections.IEnumerable items => items.Cast<object?>().Any(HasNul),
        _ => false,
    };
}

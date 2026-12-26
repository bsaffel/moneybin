"""The join that finds which MoneyBin account a source row belongs to."""

from sqlglot import exp
from sqlmesh import (  # type: ignore[import-untyped] — sqlmesh has no type stubs
    macro,
)
from sqlmesh.core.macros import (  # type: ignore[import-untyped] — sqlmesh has no type stubs
    MacroEvaluator,
)


@macro()
def accepted_account_link(
    evaluator: MacroEvaluator,
    links: exp.Expr,
    source_type: exp.Expr,
    source_origin: exp.Expr,
    source_account_key: exp.Expr,
) -> exp.Expr:
    """Join condition from a source row to its accepted ``app.account_links`` row.

    ``links`` is the model's alias for ``app.account_links``; the rest name the
    source row's own values. Every argument is required because leaving one out
    of the condition puts rows in another account.
    """
    alias = links.name
    return exp.and_(
        exp.column("status", alias).eq("accepted"),
        exp.column("ref_kind", alias).eq("source_native"),
        exp.column("source_type", alias).eq(source_type),
        exp.column("source_origin", alias).eq(source_origin),
        exp.column("ref_value", alias).eq(source_account_key),
    )

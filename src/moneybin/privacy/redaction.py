"""Per-class field redaction for surface-crossing payloads.

The redactor walks a typed payload, inspects each field's
``Annotated[..., DataClass.X]`` metadata, and applies the per-class
transform. The output is structurally identical to the input — same
dataclass shape, same nesting — with values replaced where the class
demands it.

PR 2 scope: CRITICAL-tier classes (ACCOUNT_IDENTIFIER, ROUTING_NUMBER,
INSTITUTION_ACCOUNT_NUMBER) are always masked. HIGH / MEDIUM / LOW tiers
pass through. PR 3 will add consent-gated transforms (bucketing for
amounts, hash placeholders for free text, date-shifting for txn_date)
that consult the ``ConsentSet`` argument.

The signature accepts ``consent: ConsentSet | None`` even in PR 2 so
the PR-3 changes are call-site updates only — the redactor's shape
doesn't change between PRs.

This module is the single bottleneck for "what gets masked." Future
classes added to ``DataClass`` MUST have an entry in
``_TRANSFORMS`` — the unit tests will fail otherwise.

Because ``_TRANSFORMS`` is that bottleneck, it is also the only honest source
for how *strongly* a class masks. ``mask_strength`` measures each entry rather
than restating the answer in a second list, so guards that compare two classes
(declared vs. derived report classification, for one) cannot be weakened by
adding a ``DataClass`` and forgetting to update a list somewhere else.
"""

from __future__ import annotations

import functools
import logging
import re
import types
import typing
from collections.abc import Mapping
from dataclasses import dataclass, fields, is_dataclass, replace
from enum import IntEnum
from typing import Annotated, Any, cast, get_args, get_origin, get_type_hints

from pydantic import BaseModel

from moneybin.log_sanitizer import mask_pii_shaped
from moneybin.privacy.taxonomy import CLASSIFICATION, MONEY_CLASSES, DataClass, Tier

logger = logging.getLogger(__name__)


@functools.cache
def _cached_type_hints(cls: type) -> dict[str, Any]:
    """Return ``get_type_hints(cls, include_extras=True)``, cached per-class.

    ``redact_typed`` walks every dataclass / TypedDict / annotated class on
    every call. ``get_type_hints`` is not cheap — it resolves forward
    references, walks ``__annotations__``, and unwraps ``Annotated``. For
    a 100-row list payload the same class is hit 100 times. Caching
    collapses that to one call per unique class for the process lifetime.
    Type annotations on a class do not change at runtime, so the cache is
    safe across the entire test suite.
    """
    return get_type_hints(cls, include_extras=True)


@dataclass(frozen=True)
class ConsentSet:
    """Active consent grants for the current call.

    PR 2 placeholder — no fields. PR 3 fills this in (e.g.
    ``mcp_data_sharing: bool``, ``ai_external_calls: bool``,
    ``granted_at: datetime``). Defined now so per-class transforms
    have a stable signature.
    """


def _mask_account_identifier(value: Any, _consent: ConsentSet | None) -> Any:
    """ACCOUNT_IDENTIFIER → ``"****" + value[-4:]`` (or ``"****"`` if shorter).

    A non-string value masks whole. This is the only transform that *measures*
    its input, so the only one that can fail on a value's shape — and lineage
    hands a class down through an expression without its type. ``length(last_four)``
    keeps ``INSTITUTION_ACCOUNT_NUMBER`` and arrives here as an ``int``, where
    ``len()`` raised ``TypeError`` out of ``redact_records``: ``sql_query``
    answered ``infra_unclassified_error`` ("This is a MoneyBin bug") and a saved
    report could be created and then never run on any surface. A non-``str``
    ``Sized`` was worse than the crash — a 2-tuple measured shorter than four and
    masked to ``"****"``, a partial mask's output for a value it never partially
    masked.

    Whole-masking is the fail-closed answer, and it is strictly stronger than the
    partial it replaces: the last four digits are the only thing the partial
    preserves, and there are none to preserve in a value that is not text.
    ``mask_strength`` probes with strings, so this class still measures PARTIAL —
    the branch cannot quietly promote it past a genuinely whole-masked class at
    the same tier.
    """
    if value is None:
        return None
    if not isinstance(value, str):
        return _mask_unresolved(value, _consent)
    return "****" + value[-4:] if len(value) >= 4 else "****"


def _mask_to_constant(value: Any) -> Any:
    """Shared body for classes that mask WHOLE to ``"*****"`` (or ``None``).

    ROUTING_NUMBER, COMPOSITE_IDENTIFIER, and UNRESOLVED all destroy the value
    identically — the class distinction is *why* each is masked WHOLE, not
    *how*. Kept as one body so the constant can't drift between the three call
    sites; each keeps its own function name and docstring for that reason.
    """
    if value is None:
        return None
    return "*****"


def _mask_routing_number(value: str | None, _consent: ConsentSet | None) -> str | None:
    """ROUTING_NUMBER → constant ``"*****"`` (or ``None`` for nullable)."""
    return _mask_to_constant(value)


def _mask_composite_identifier(value: Any, _consent: ConsentSet | None) -> Any:
    """COMPOSITE_IDENTIFIER → constant ``"*****"`` (or ``None`` for nullable).

    Whole, not the partial mask ACCOUNT_IDENTIFIER takes: this class covers
    serialized/composite values (JSON, a packed multi-field string) where an
    identifier fragment can land anywhere, so ``"****" + value[-4:]`` would
    keep the tail of the serialization rather than the tail of any single
    value inside it. See the class's ``taxonomy.py`` comment.
    """
    return _mask_to_constant(value)


def _mask_unresolved(value: Any, _consent: ConsentSet | None) -> Any:
    """UNRESOLVED → constant ``"*****"`` (or ``None`` for nullable).

    Deliberately typed ``Any``, not ``str | None``: this is the only transform
    reached by a column whose TYPE lineage never established either. The dynamic
    SQL surface routes DuckDB values of any shape here — a ``BIGINT`` from
    ``SUMMARIZE``, a whole-row ``STRUCT`` from ``SELECT dim_accounts FROM
    core.dim_accounts`` — and a mask that indexed or measured the value (as
    ``_mask_account_identifier`` does) would raise ``TypeError`` on those and
    fail the query OPEN through the caller's error path.
    """
    return _mask_to_constant(value)


def _passthrough(value: Any, _consent: ConsentSet | None) -> Any:
    return value


def _mask_floored(value: Any, _consent: ConsentSet | None) -> Any:
    """FLOORED → pass through, masking only account/routing/SSN shapes.

    Typed ``Any`` for the same reason as ``_mask_unresolved``: an undeclared
    raw/prep column's TYPE is unknown too, and this transform must not raise on
    a STRUCT or a BIGINT and fail the query OPEN through the caller's handler.

    The net covers ``str`` and ``int`` only — ``float``, ``Decimal``, and
    ``bytes`` pass through untouched, deliberately. prep amounts are DECIMAL
    written without thousands separators, so netting them would mask most
    large amounts, the same un-comma'd-amount hole
    ``test_mask_pii_shaped_mangles_an_uncommad_large_amount`` already pins.
    The resulting asymmetry is real and accepted: a BIGINT amount-in-cents IS
    masked here while a DECIMAL account number is not.
    """
    if value is None:
        return None
    if isinstance(value, str):
        masked, _ = mask_pii_shaped(value)
        return masked
    # bool subclasses int, so this branch is inert today: str(bool) is never a
    # digit run, so the int branch below already returns a bool unchanged.
    # Kept explicit so a future change to the int branch can't start masking a
    # bool without a test noticing.
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        masked, did_mask = mask_pii_shaped(str(value))
        return masked if did_mask else value
    if isinstance(value, dict):
        # Keys are floored too. A DuckDB MAP takes its keys from row data
        # (`map([account_number], [1])`), so a key is as much a value as the
        # thing it points at; only a STRUCT's field names are query-authored,
        # and flooring those costs nothing. Two keys that mask alike collapse
        # into one entry — accepted, and pinned by
        # `test_floored_collapses_keys_that_mask_alike`: losing a row from an
        # already-masked result beats publishing the number that keyed it.
        return {
            _mask_floored(key, _consent): _mask_floored(item, _consent)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_mask_floored(item, _consent) for item in value]
    if isinstance(value, tuple):
        return tuple(_mask_floored(item, _consent) for item in value)
    return value


def _literal_values(declared_type: Any) -> tuple[Any, ...] | None:
    """Return a field's literal values after unwrapping ``Annotated``."""
    if get_origin(declared_type) is Annotated:
        declared_type = get_args(declared_type)[0]
    if get_origin(declared_type) is typing.Literal:
        return get_args(declared_type)
    return None


def _typed_dict_matches(value: dict[object, object], declared_type: type) -> bool:
    """Match required keys and literal discriminators for one TypedDict arm."""
    try:
        hints = _cached_type_hints(declared_type)
    except (NameError, TypeError):
        return False
    required_keys = set(getattr(declared_type, "__required_keys__", ()))
    if not required_keys.issubset(value):
        return False
    for key, field_type in hints.items():
        literals = _literal_values(field_type)
        if literals is not None and key in value and value[key] not in literals:
            return False
    return True


def _mask_unknown_shape(value: Any, consent: ConsentSet | None) -> Any:
    """Fail closed while preserving an ambiguous union's container shape."""
    if value is None:
        return None
    if isinstance(value, dict):
        return {key: _mask_unknown_shape(item, consent) for key, item in value.items()}
    if isinstance(value, list):
        return [_mask_unknown_shape(item, consent) for item in value]
    if isinstance(value, tuple):
        return tuple(_mask_unknown_shape(item, consent) for item in value)
    if isinstance(value, set):
        return {_mask_unknown_shape(item, consent) for item in value}
    if isinstance(value, frozenset):
        return frozenset(_mask_unknown_shape(item, consent) for item in value)
    return _mask_unresolved(value, consent)


_TRANSFORMS: dict[DataClass, Any] = {
    DataClass.ACCOUNT_IDENTIFIER: _mask_account_identifier,
    DataClass.INSTITUTION_ACCOUNT_NUMBER: _mask_account_identifier,
    DataClass.ROUTING_NUMBER: _mask_routing_number,
    DataClass.COMPOSITE_IDENTIFIER: _mask_composite_identifier,
    DataClass.UNRESOLVED: _mask_unresolved,
    # HIGH-tier — pass through in PR 2 (PR 3 adds bucketing).
    DataClass.BALANCE: _passthrough,
    DataClass.TXN_AMOUNT: _passthrough,
    DataClass.INCOME_AMOUNT: _passthrough,
    # MEDIUM-tier — pass through in PR 2 (PR 3 adds hash placeholders / date shift).
    DataClass.MERCHANT_NAME: _passthrough,
    DataClass.DESCRIPTION: _passthrough,
    DataClass.USER_NOTE: _passthrough,
    DataClass.TXN_DATE: _passthrough,
    # LOW-tier — always pass through.
    DataClass.CATEGORY: _passthrough,
    DataClass.INSTITUTION: _passthrough,
    DataClass.CURRENCY: _passthrough,
    DataClass.TXN_TYPE: _passthrough,
    DataClass.AGGREGATE: _passthrough,
    DataClass.RECORD_ID: _passthrough,
    DataClass.TIMESTAMP_OBSERVABILITY: _passthrough,
    # LOW-tier, but not passthrough: an undeclared raw/prep column's content
    # net, masking only account/routing/SSN shapes (see FLOORED's docstring).
    DataClass.FLOORED: _mask_floored,
}


# Column names critical anywhere in the registry. An audit context, or an image
# from a table with no registry entry, has no per-column class to consult.
_AUDIT_CRITICAL_KEYS = frozenset(
    column
    for columns in CLASSIFICATION.values()
    for column, data_class in columns.items()
    if data_class.tier is Tier.CRITICAL
)


# CURRENCY includes FX rates, whose ten decimals read as an account number.
_AMOUNT_CLASSES = MONEY_CLASSES | {DataClass.CURRENCY}

# Column names registered only as amounts, for rows nested under a key with no
# class of its own (``lot_selections`` records ``selections: [{quantity}]``).
_AUDIT_AMOUNT_KEYS = frozenset(
    column for columns in CLASSIFICATION.values() for column in columns
) - frozenset(
    column
    for columns in CLASSIFICATION.values()
    for column, data_class in columns.items()
    if data_class not in _AMOUNT_CLASSES
)
_NUMBER = re.compile(r"-?\d+(\.\d+)?([eE][+-]?\d+)?")


def _is_amount(key: Any, value: Any, data_class: DataClass | None) -> bool:
    """Whether an amount column holds a plain number.

    The class alone is not enough: ``import_previews.snapshot_json`` is declared
    TXN_AMOUNT and holds account keys.
    """
    if data_class is None:
        if key not in _AUDIT_AMOUNT_KEYS:
            return False
    elif data_class not in _AMOUNT_CLASSES:
        return False
    if isinstance(value, str):
        return _NUMBER.fullmatch(value) is not None
    return isinstance(value, int | float)


# Tables whose audit target id is, or contains, an ``account_id``. Pinned to the
# schema's primary keys by ``test_account_keyed_targets_match_the_schema``.
ACCOUNT_KEYED_AUDIT_TARGETS = frozenset({
    ("app", "account_settings"),
    ("app", "balance_assertions"),
})

# Audit targets with no registry entry whose id MoneyBin mints.
_MINTED_AUDIT_TARGETS = frozenset({
    ("export", "run"),
    ("raw", "manual_investment_transactions"),
    ("raw", "manual_transactions"),
})


def _is_minted_column(column: str) -> bool:
    """Whether a column's name says it holds a MoneyBin id or digest.

    The digit floor must skip these: a random hex id holds an 8-digit run often
    enough to come back masked, and a masked id cannot be looked up again. The
    class alone cannot decide it, because RECORD_ID also covers file paths,
    source-native transaction ids, and the source-native account ids older rows
    hold. A bare ``target_id`` can itself name an account.
    """
    return (
        column.endswith(("_id", "_ids", "_sha256", "_digest", "_fingerprint"))
        and "account" not in column
        and "source_" not in column
        and column != "target_id"
    )


_MINTED_COLUMNS = frozenset(
    column
    for columns in CLASSIFICATION.values()
    for column, data_class in columns.items()
    if data_class is DataClass.RECORD_ID and _is_minted_column(column)
)

# Audit context keys that hold lists of minted ids and match no column name.
_MINTED_CONTEXT_KEYS = frozenset({
    "new_membership_ids",
    "new_resolution_ids",
    "prior_membership_ids",
    "prior_resolution_ids",
    "sample_ids",
    "supersedes_decision_ids",
})


def _is_minted_key(key: Any, data_class: DataClass | None) -> bool:
    """Whether an image or context key is declared to hold minted ids.

    A name alone never passes: ``pdf_formats.layout_fingerprint`` is descriptive
    text. CATEGORY is allowed for ``category_overrides.category_id``.
    """
    if data_class is None:
        return key in _MINTED_COLUMNS or key in _MINTED_CONTEXT_KEYS
    return key in _MINTED_COLUMNS and data_class in (
        DataClass.RECORD_ID,
        DataClass.CATEGORY,
    )


def _is_flat(value: Any) -> bool:
    """Whether a value is a scalar or a list of scalars."""
    items = cast(list[Any], value) if isinstance(value, list) else [value]
    return not any(isinstance(item, dict | list) for item in items)


def _redact_audit_value(value: Any, declared: Mapping[str, DataClass]) -> Any:
    """Apply column classes to one image, flooring everything they leave readable."""
    if isinstance(value, dict):
        redacted: dict[Any, Any] = {}
        for key, item in cast(dict[Any, Any], value).items():
            data_class = declared.get(key)
            if _is_amount(key, item, data_class):
                masked_item = item
            elif data_class is not None and data_class.tier is Tier.CRITICAL:
                masked_item = _TRANSFORMS[data_class](item, None)
            elif data_class is None and key in _AUDIT_CRITICAL_KEYS:
                masked_item = _mask_unresolved(item, None)
            elif _is_minted_key(key, data_class) and _is_flat(item):
                masked_item = item
            else:
                masked_item = _redact_audit_value(item, {})
            redacted[_mask_floored(key, None)] = masked_item
        return redacted
    if isinstance(value, list):
        return [_redact_audit_value(item, {}) for item in cast(list[Any], value)]
    return _mask_floored(value, None)


def redact_audit_image[T: Mapping[str, Any]](
    schema: str | None, table: str | None, image: T | None
) -> T | None:
    """Mask one audit row image by its target table's classes; ``None`` stays ``None``.

    A stored image keeps the full row because undo replays it, and its column
    may hold anything the target table holds. So a surface masks per column here
    rather than treating the JSON as one value. ``account_id`` is RECORD_ID, but
    a row written before staging required an account link can hold the
    source-native key there, hence the floor.
    """
    if image is None:
        return None
    declared = CLASSIFICATION.get((schema or "", table or ""), {})
    return _redact_audit_value(image, declared)


def mask_audit_identifier(
    schema: str | None, table: str | None, target_id: str | None
) -> str | None:
    """Floor a target id that may hold a source-native key; pass a minted one.

    Only an account-keyed or unknown table can carry an account number here, and
    masking any other id breaks reading it back through ``--target-id``.
    """
    target = (schema or "", table or "")
    known = target in _MINTED_AUDIT_TARGETS or target in CLASSIFICATION
    if known and target not in ACCOUNT_KEYED_AUDIT_TARGETS:
        return target_id
    return _mask_floored(target_id, None)


class MaskStrength(IntEnum):
    """How much of a value a class's transform destroys. Ordered weakest-first.

    Tier says how *sensitive* a class is; strength says how *hard* its transform
    hides the value. The two are independent, and conflating them leaks: all
    five CRITICAL classes share ``Tier.CRITICAL``, but ROUTING_NUMBER,
    UNRESOLVED, and COMPOSITE_IDENTIFIER mask WHOLE while ACCOUNT_IDENTIFIER
    and INSTITUTION_ACCOUNT_NUMBER mask PARTIAL (``"****" + value[-4:]``).
    Standing a PARTIAL class in for a WHOLE one at the same tier publishes the
    last four characters of a value the declaration does not describe — the
    same order-dependence ``sql_lineage._combined_class`` collapses to
    ``FAIL_CLOSED_CLASS``, reached through the declaration path instead.
    """

    PASSTHROUGH = 0
    PARTIAL = 1
    WHOLE = 2


# Two probes of equal length sharing no character in any position, so no
# partial mask can map both to one output and be misread as WHOLE.
_STRENGTH_PROBES = ("1234567890AB", "ZYXWVUTSRQPO")


def mask_strength(data_class: DataClass) -> MaskStrength:
    """Return how strongly ``data_class``'s transform masks, measured from it.

    Strength is *observed* by running the class's own ``_TRANSFORMS`` entry over
    two disjoint probes — never read off a hand-maintained list of "which
    classes mask wholly." A second list would be a copy of ``_TRANSFORMS`` that
    nothing forces anyone to update: adding a ``DataClass`` whose transform
    masks partially would leave it absent from the list, silently ranked as
    strong as a whole mask, and every guard built on this ordering would weaken
    without a single test turning red. Measuring means a new class gets a real
    answer the moment its transform lands.

    A transform whose output is independent of its input destroys the value
    entirely (WHOLE); one that echoes the input destroys nothing (PASSTHROUGH);
    anything in between retains some of it (PARTIAL). A future
    information-destroying-but-input-dependent transform (a hash, say) measures
    PARTIAL, which is the conservative direction — it makes this ordering
    stricter than reality and fails a guard loudly rather than passing one
    quietly.

    Raises ``KeyError`` for a class with no ``_TRANSFORMS`` entry rather than
    defaulting: an unmappable class has no knowable strength, and defaulting one
    is precisely how the guard would weaken in silence. ``test_redaction.py``'s
    completeness test keeps the mapping total.
    """
    transform = _TRANSFORMS.get(data_class)
    if transform is None:
        raise KeyError(
            f"{data_class.name} has no _TRANSFORMS entry, so its mask strength "
            "is unknowable. Add the transform — never default it."
        )
    outputs = [transform(probe, None) for probe in _STRENGTH_PROBES]
    if outputs == list(_STRENGTH_PROBES):
        return MaskStrength.PASSTHROUGH
    if outputs[0] == outputs[1]:
        return MaskStrength.WHOLE
    return MaskStrength.PARTIAL


def is_safe_to_publish_verbatim(data_class: DataClass) -> bool:
    """True when a value of ``data_class`` may appear unmasked and unexecuted.

    The shared gate for surfaces that publish a *stored or bound* value outside
    the redaction path — a parameter default copied into the catalog entry, a
    binding spliced into rendered SQL. None of them run ``redact_records``, so
    the class is all they have to go on.

    **Both halves are load-bearing, and neither alone is correct.**

    The tier half is the original rule: a class above ``Tier.LOW`` is too
    sensitive to publish. Keeping it is what stops this from being a widening —
    several classes above LOW still ``_passthrough`` today (PR 3 wires their
    bucketing), so a mask-strength-only rule would start allowing stored
    defaults on every one of them.
    ``test_verbatim_gate_adds_exactly_floored_to_the_old_tier_rule`` derives that
    set from the registry and asserts the gate's exact shape; listing the names
    here would restate its contents and go false the moment PR 3 lands one of
    those transforms, with nothing turning red.

    The strength half is the addition. ``FLOORED`` is ``Tier.LOW`` because of
    what its transform does — re-scanning each value at execution — not because
    its values are insensitive, and the tier test read a tier as a claim about
    content. Any predicate that asks "is this tier high?" before publishing a
    value verbatim has the same bug; ask this instead.

    Measured from ``mask_strength``, never from a list of "classes that mask",
    for the reason that function's own docstring gives.
    """
    return data_class.tier <= Tier.LOW and mask_strength(data_class) is (
        MaskStrength.PASSTHROUGH
    )


def has_active_transform(payload_type: Any) -> bool:
    """Return True if redact_typed would actually change a value in ``payload_type``.

    True when any field's DataClass maps to a non-passthrough transform.
    The decorator/CLI use this to skip the redaction walk for payloads that
    would pass through unchanged. Deriving from ``_TRANSFORMS`` (not from
    ``tier == CRITICAL``) keeps the gate correct automatically when PR3 wires
    real HIGH/MEDIUM transforms: the moment a class stops being ``_passthrough``,
    every payload carrying it starts being walked. Avoids the documented trap
    where a CRITICAL-only gate silently skips newly-maskable HIGH/MEDIUM tools.
    """
    from moneybin.privacy.introspection import (
        extract_data_classes,
    )

    return any(
        _TRANSFORMS.get(dc, _passthrough) is not _passthrough
        for dc in extract_data_classes(payload_type)
    )


def redact_typed(
    obj: Any, consent: ConsentSet | None, declared_type: Any = None
) -> Any:
    """Walk ``obj`` recursively and return a redacted copy.

    The structure is preserved (dataclasses → dataclasses with the
    same shape, lists → lists, etc.). Only field values where the
    field's ``Annotated`` metadata includes a ``DataClass`` are
    transformed; everything else is copied through.

    ``declared_type`` names the type to walk when ``obj`` cannot report its own.
    A TypedDict instance is a bare ``dict`` at runtime, so ``type(obj)`` loses
    every annotation and the walk masks nothing — pass the TypedDict explicitly
    to redact one that is not reached through a typed parent. Dataclass and
    Pydantic payloads carry their annotations on the instance and need it only
    when the declared type is narrower than the runtime one.
    """
    return _redact(obj, consent, type(obj) if declared_type is None else declared_type)


def _redact(value: Any, consent: ConsentSet | None, declared_type: Any) -> Any:
    """Internal recursion: ``declared_type`` carries Annotated metadata."""
    if value is None:
        return None
    origin = get_origin(declared_type)
    # Annotated[T, DataClass.X, ...] — apply the first DataClass transform we find.
    if origin is Annotated:
        args = get_args(declared_type)
        for meta in args[1:]:
            if isinstance(meta, DataClass):
                fn = _TRANSFORMS.get(meta, _passthrough)
                return fn(value, consent)
        # No DataClass metadata — recurse into the underlying type.
        return _redact(value, consent, args[0])
    # Fixed-length heterogeneous tuple[A, B, ...] — redact each position with its
    # own declared type. tuple[T, ...] (homogeneous, Ellipsis) and the other
    # sequence origins fall through to the single-element-type branch below.
    if origin is tuple:
        targs = get_args(declared_type)
        is_variadic = len(targs) == 2 and targs[1] is Ellipsis
        if targs and not is_variadic:
            return tuple(
                _redact(v, consent, t) for v, t in zip(value, targs, strict=False)
            )
    # list[T] / set[T] / frozenset[T] / tuple[T, ...] — recurse per-element.
    # Must mirror introspection._walk, which classifies all four origins; if
    # _redact handled fewer, a CRITICAL field inside a set/frozenset would be
    # flagged has_critical by the walk but never actually masked here.
    if origin in (list, set, frozenset, tuple):
        elem_type = get_args(declared_type)[0] if get_args(declared_type) else Any
        redacted = [_redact(v, consent, elem_type) for v in value]
        # Reconstruct the original container type (list→list, set→set, etc.).
        return redacted if origin is list else type(value)(redacted)
    # dict[K, V] / Mapping[K, V] — recurse per-value (keys are not redacted).
    # Mapping included to mirror introspection._walk's (dict, Mapping) origins.
    if origin in (dict, Mapping):
        args = get_args(declared_type)
        val_type = args[1] if len(args) >= 2 else Any
        return {k: _redact(v, consent, val_type) for k, v in value.items()}
    # Union / Optional — pick the arm matching the runtime type.
    # PEP 604 unions (X | None) use types.UnionType; typing.Union uses typing.Union.
    if origin is typing.Union or isinstance(declared_type, types.UnionType):
        arms = get_args(declared_type)
        typed_dict_arms = [
            arm for arm in arms if isinstance(arm, type) and typing.is_typeddict(arm)
        ]
        if typed_dict_arms and isinstance(value, dict):
            matches = [
                arm
                for arm in typed_dict_arms
                if _typed_dict_matches(cast(dict[object, object], value), arm)
            ]
            if len(matches) == 1:
                return _redact(value, consent, matches[0])
            logger.warning(
                "redact_typed: TypedDict union did not resolve to exactly one "
                "runtime shape; masking all values"
            )
            return _mask_unknown_shape(value, consent)
        for arm in arms:
            if arm is type(None):
                if value is None:
                    return None
                continue
            if isinstance(arm, type) and typing.is_typeddict(arm):
                continue
            # Outer-Optional Annotated arm, e.g. Optional[Annotated[str,
            # DataClass.ROUTING_NUMBER]]. get_origin(arm) is typing.Annotated,
            # which isinstance() rejects — so without this branch the arm is
            # skipped and a CRITICAL value falls through UNREDACTED. Match the
            # underlying type, then recurse with the full Annotated alias so its
            # DataClass still drives masking.
            if get_origin(arm) is Annotated:
                underlying = get_args(arm)[0]
                underlying_check = get_origin(underlying) or underlying
                try:
                    if isinstance(value, underlying_check):
                        return _redact(value, consent, arm)
                except TypeError:
                    pass
                continue
            # Parameterized generic aliases (list[X], dict[K, V]) raise on
            # isinstance — match against the origin, then recurse with the full
            # alias so element/value types are still redacted. Without this the
            # arm is silently skipped and the value falls through unredacted.
            arm_check = get_origin(arm) or arm
            try:
                if isinstance(value, arm_check):
                    return _redact(value, consent, arm)
            except TypeError:
                continue
        return value
    # Dataclass — rebuild with redacted fields.
    if is_dataclass(value) and isinstance(value, type) is False:
        # cast: is_dataclass(x) with isinstance(x, type) is False guarantees
        # x is a dataclass instance, but pyright can't narrow through is_dataclass().
        dc_instance = cast(Any, value)
        # pyright: ignore[reportUnknownArgumentType] — dc_instance is Any by cast design.
        hints = _cached_type_hints(type(dc_instance))  # pyright: ignore[reportUnknownArgumentType]
        kwargs: dict[str, Any] = {}
        for f in fields(dc_instance):
            field_value = getattr(dc_instance, f.name)
            field_type = hints.get(f.name, Any)
            kwargs[f.name] = _redact(field_value, consent, field_type)
        return replace(dc_instance, **kwargs)
    # Pydantic BaseModel — rebuild with redacted fields. build_envelope and
    # _count_pydantic_payload accept BaseModel payloads, so redaction must
    # traverse them too; otherwise a Pydantic payload with CRITICAL Annotated
    # fields leaks raw values. isinstance(BaseModel) — not a duck-type check —
    # to avoid the MagicMock-chain trap (see _PayloadEncoder).
    if isinstance(value, BaseModel):
        model_hints = _cached_type_hints(type(value))
        updates: dict[str, Any] = {}
        for name in type(value).model_fields:
            field_value = getattr(value, name)
            field_type = model_hints.get(name, Any)
            updates[name] = _redact(field_value, consent, field_type)
        # model_copy(update=...) substitutes same-typed redacted values without
        # re-validating — the shape is unchanged, only leaf values are masked.
        return value.model_copy(update=updates)
    # TypedDict instance (which is just a dict at runtime).
    if isinstance(value, dict) and isinstance(declared_type, type):
        try:
            hints: dict[str, Any] = _cached_type_hints(declared_type)
        except (NameError, TypeError):
            # Unresolved hints → we can't tell which fields are CRITICAL. Falling
            # through silently would return the dict unredacted with no signal
            # (the plain-class branch below only warns for non-dataclasses with
            # resolvable hints). Warn here so a misconfigured TypedDict payload
            # surfaces instead of leaking.
            logger.warning(
                f"redact_typed: could not resolve type hints for TypedDict "
                f"{declared_type.__name__}; passing through unredacted"
            )
            hints = {}
        if hints:
            return {
                k: _redact(v, consent, hints.get(str(k), Any))  # pyright: ignore[reportUnknownArgumentType]
                for k, v in value.items()
            }
    # Plain class with annotations — try the same dataclass-style rebuild.
    if isinstance(declared_type, type) and hasattr(declared_type, "__annotations__"):
        try:
            hints = _cached_type_hints(declared_type)
        except (NameError, TypeError):
            hints = {}
        if hints and not is_dataclass(value):  # pyright: ignore[reportUnknownArgumentType]
            # Without dataclass support we can't safely rebuild — warn and pass through.
            logger.warning(
                f"redact_typed: cannot rebuild {declared_type.__name__} "
                "(not a dataclass / TypedDict); passing through unredacted"
            )
            return value
    # Primitive / unhandled — pass through.
    return value


def redact_records(
    records: list[dict[str, Any]],
    output_classes: Mapping[str, DataClass],
    consent: ConsentSet | None = None,
) -> list[dict[str, Any]]:
    """Mask dynamic SQL rows by column name using the shared ``_TRANSFORMS``.

    The dynamic-SQL counterpart to ``redact_typed``: that walks static
    ``Annotated[T, DataClass]`` metadata; this takes an explicit
    column→class map from sqlglot lineage. Both share ``_TRANSFORMS`` so
    masking behavior is identical across the typed and dynamic surfaces —
    today CRITICAL is masked and everything else passes through; when
    HIGH/MEDIUM transforms are wired later, both surfaces gain them at once.

    Columns absent from ``output_classes`` pass through unchanged; the
    lineage resolver is expected to classify every output column (with a
    conservative fallback), so an unmapped column means the caller chose
    not to classify it.
    """
    if not records:
        return records
    transforms = {
        col: _TRANSFORMS.get(dc, _passthrough) for col, dc in output_classes.items()
    }
    return [
        {
            k: (transforms[k](v, consent) if k in transforms else v)
            for k, v in row.items()
        }
        for row in records
    ]

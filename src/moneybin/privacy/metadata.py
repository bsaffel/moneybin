"""Value-bound provenance for metadata assembled by reviewed typed builders."""

from __future__ import annotations

import json
import types
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, fields, is_dataclass
from string import Formatter
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    Literal,
    LiteralString,
    Union,
    cast,
    get_args,
    get_origin,
    get_type_hints,
)

from pydantic import BaseModel, JsonValue, TypeAdapter, ValidationError
from typing_extensions import is_typeddict

from moneybin.privacy.introspection import PrivacyContractError, extract_data_classes
from moneybin.privacy.redaction import redact_typed
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.envelope import PayloadEncoder, serialize_payload

if TYPE_CHECKING:
    from moneybin.errors import NextStep


def _refuse() -> PrivacyContractError:
    return PrivacyContractError(
        "Metadata requires complete value-bound classification."
    )


def _canonical(value: object) -> bytes:
    return json.dumps(
        serialize_payload(value),
        cls=PayloadEncoder,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode()


@dataclass(frozen=True, slots=True, init=False)
class ClassifiedValue:
    """Immutable provenance; value access returns independent JSON containers."""

    _encoded: bytes = field(repr=False)
    classes: frozenset[DataClass]

    def __init__(self) -> None:
        """Require construction through the typed provenance builders."""
        raise TypeError("Use metadata provenance builders")

    @property
    def value(self) -> JsonValue:
        """A fresh copy of the exact serialized redacted value."""
        return cast(JsonValue, json.loads(self._encoded))

    def matches(self, actual: object) -> bool:
        """Compare canonical financial wire values without trusting object identity."""
        try:
            return _canonical(actual) == self._encoded
        except (TypeError, ValueError, RecursionError):
            return False


def _bound(value: object, classes: frozenset[DataClass]) -> ClassifiedValue:
    try:
        encoded = _canonical(value)
    except (TypeError, ValueError, RecursionError):
        raise _refuse() from None
    result = object.__new__(ClassifiedValue)
    object.__setattr__(result, "_encoded", encoded)
    object.__setattr__(result, "classes", classes)
    return result


def _check_source(value: Any, contract: Any, *, populated: bool = True) -> None:
    """Reject uncovered leaves and shapes the shared redactor cannot rebuild."""
    source: Any = value
    origin, arguments = get_origin(contract), get_args(contract)
    if origin is Annotated:
        if (
            len([item for item in arguments[1:] if isinstance(item, DataClass)]) != 1
            or len(extract_data_classes(contract)) != 1
        ):
            raise _refuse()
        if populated:
            TypeAdapter(contract).validate_python(value, strict=True)
        return
    if origin in (Union, types.UnionType):
        arms = [arm for arm in arguments if arm is not type(None)]
        if len(arms) != 1:
            raise _refuse()
        _check_source(value, arms[0], populated=populated and value is not None)
        return
    if origin in (list, tuple):
        if not arguments or (populated and not isinstance(value, origin)):
            raise _refuse()
        repeated = origin is list or (len(arguments) == 2 and arguments[1] is Ellipsis)
        contracts = arguments[:1] if repeated else arguments
        for item in contracts:
            _check_source(None, item, populated=False)
        if populated:
            if not repeated and len(source) != len(contracts):
                raise _refuse()
            for index, item in enumerate(source):
                _check_source(item, contracts[0] if repeated else contracts[index])
        return
    if not isinstance(contract, type):
        raise _refuse()
    hints = get_type_hints(contract, include_extras=True)
    if is_typeddict(contract):
        names = tuple(hints)
        required = cast(frozenset[str], getattr(contract, "__required_keys__", ()))
        if populated and (
            not isinstance(value, dict)
            or set(source) - set(names)
            or not required <= set(source)
        ):
            raise _refuse()
    elif is_dataclass(contract):
        names = tuple(item.name for item in fields(contract))
        if populated and type(value) is not contract:
            raise _refuse()
    elif issubclass(contract, BaseModel):
        names = tuple(contract.model_fields)
        if contract.model_computed_fields or (
            populated and (type(value) is not contract or value.model_extra)
        ):
            raise _refuse()
    else:
        raise _refuse()
    if not names:
        raise _refuse()
    for name in names:
        _check_source(None, hints.get(name), populated=False)
        if populated:
            if isinstance(value, dict):
                if name in source:
                    _check_source(source[name], hints[name])
            else:
                _check_source(getattr(value, name), hints[name])


def public_literal(value: LiteralString) -> ClassifiedValue:
    """Bind reviewed literal text; LiteralString requires call-site review."""
    return _bound(_literal(value), frozenset())


def classified_value(value: object, *, contract_type: Any) -> ClassifiedValue:
    """Redact a fully classified typed source before recording its provenance."""
    try:
        _check_source(value, contract_type)
        classes = extract_data_classes(contract_type)
        if not classes:
            raise _refuse()
        redacted = redact_typed(value, None, declared_type=contract_type)
    except (ValidationError, TypeError, ValueError, NameError):
        raise _refuse() from None
    return _bound(redacted, classes)


def classified_text(value: str | None, source_contract: Any) -> ClassifiedValue:
    """Retain the source class when metadata represents a typed field as text."""
    classes = extract_data_classes(source_contract)
    if len(classes) != 1:
        raise PrivacyContractError("Text source must declare exactly one data class.")
    return classified_value(
        value, contract_type=Annotated[str | None, next(iter(classes))]
    )


def _literal(value: object) -> str:
    if not isinstance(value, str):
        raise _refuse()
    return value


def _proven(value: object) -> ClassifiedValue:
    if not isinstance(value, ClassifiedValue):
        raise _refuse()
    return value


def mapping_value(values: Mapping[LiteralString, ClassifiedValue]) -> ClassifiedValue:
    """Compose reviewed literal keys with only proven component values."""
    facts = {_literal(key): _proven(item) for key, item in values.items()}
    return _bound(
        {key: item.value for key, item in facts.items()},
        frozenset[DataClass]().union(*(item.classes for item in facts.values())),
    )


def sequence_value(values: Sequence[ClassifiedValue]) -> ClassifiedValue:
    """Compose a sequence while retaining every component's declared classes."""
    facts = [_proven(item) for item in values]
    return _bound(
        [item.value for item in facts],
        frozenset[DataClass]().union(*(item.classes for item in facts)),
    )


def formatted_text(
    template: LiteralString, **components: ClassifiedValue
) -> ClassifiedValue:
    """Format only named proven components after their Critical redaction."""
    facts = {name: _proven(item) for name, item in components.items()}
    try:
        names: set[str] = set()
        for _, name, spec, conversion in Formatter().parse(template):
            if name is not None:
                if not name.isidentifier() or spec or conversion:
                    raise _refuse()
                names.add(name)
        if names != set(facts):
            raise _refuse()
        rendered = template.format_map({
            name: item.value for name, item in facts.items()
        })
    except (KeyError, ValueError, TypeError):
        raise _refuse() from None
    return _bound(
        rendered,
        frozenset[DataClass]().union(*(item.classes for item in facts.values())),
    )


def encoded_value(
    rendered: str, source: ClassifiedValue, encoder: Callable[[JsonValue], str]
) -> ClassifiedValue:
    """Prove unchanged encoding from a redacted source; never rewrite a cursor."""
    _proven(source)
    if _literal(rendered) != encoder(source.value):
        raise _refuse()
    return _bound(rendered, source.classes)


def classified_next_step(
    *,
    reason: ClassifiedValue,
    mcp: ClassifiedValue,
    cli: tuple[str, ...],
    verb: LiteralString = "Run",
    required: bool = False,
    when: Literal["always", "rows", "empty"] = "always",
) -> NextStep:
    """Build a next step and its MCP evidence from the same proven components."""
    from moneybin.errors import NextStep

    reason_text = _literal(_proven(reason).value)
    mcp_text = _literal(_proven(mcp).value)
    evidence = formatted_text(
        "{verb} {mcp} for {reason}",
        verb=public_literal(verb),
        mcp=mcp,
        reason=reason,
    )
    return NextStep(
        reason=reason_text,
        cli=cli,
        mcp=mcp_text,
        verb=verb,
        required=required,
        when=when,
        mcp_disclosure=evidence,
    )

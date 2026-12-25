"""Classify a contract type: its declared data classes, and their max tier.

The ``@mcp_tool`` decorator classifies and masks every MCP payload, so a tool
needs ``classify`` only when its payload's own type would overstate the
response: a coarse read holding just the sections a caller asked for. The CLI
uses it for the tier and classes it logs.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal, cast

from moneybin.privacy.introspection import PrivacyContractError, extract_data_classes
from moneybin.privacy.taxonomy import DataClass, Tier

type SensitivityLiteral = Literal["low", "medium", "high", "critical"]


def tier_sensitivity(tier: Tier) -> SensitivityLiteral:
    """Return the envelope's ``sensitivity`` string for ``tier``.

    Duplicates ``privacy.sensitivity.tier_to_sensitivity``, which lived under
    ``moneybin.mcp`` when this was written — spelling it here was how
    ``moneybin.privacy`` stayed free of an import edge into the transport
    package. That edge is gone; a test still pins the two together.
    """
    return cast(SensitivityLiteral, tier.name.lower())


@dataclass(frozen=True, slots=True)
class Classification:
    """The data classes one or more contract types declare, and their tier."""

    classes: frozenset[DataClass]
    contract_types: tuple[Any, ...] = ()

    @property
    def classes_returned(self) -> list[str]:
        """Sorted class values for the envelope and the privacy audit row.

        Never raises. Reporting "declares no classes" is honest for a payload
        that declares none — an audit row saying ``[]`` is more useful than no
        row. ``tier`` is where an unclassified payload fails, because that is
        the value a caller would otherwise act on.
        """
        return sorted(data_class.value for data_class in self.classes)

    @property
    def tier(self) -> Tier:
        """The max tier across the classes. Fails closed when empty."""
        if not self.classes:
            named = (
                ", ".join(getattr(t, "__name__", repr(t)) for t in self.contract_types)
                or "the given contract"
            )
            raise PrivacyContractError(
                f"{named} has no Annotated[T, DataClass] metadata; every "
                "surface-crossing return type must classify every field."
            )
        return max(data_class.tier for data_class in self.classes)

    @property
    def sensitivity(self) -> SensitivityLiteral:
        """The envelope ``sensitivity`` string for the derived tier."""
        return tier_sensitivity(self.tier)


def classify(*contract_types: Any) -> Classification:
    """Return the union of every data class ``contract_types`` declare.

    Several types union rather than compete: a coarse tool that can return
    any of three views declares the classes of all three, because the
    declaration is what an agent trusts before the payload arrives.
    """
    classes = frozenset[DataClass]().union(
        *(extract_data_classes(contract_type) for contract_type in contract_types)
    )
    return Classification(classes=classes, contract_types=tuple(contract_types))

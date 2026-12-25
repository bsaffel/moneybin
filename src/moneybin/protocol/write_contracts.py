"""Strict request contracts for the standard coarse writes."""

from __future__ import annotations

from decimal import Decimal
from typing import Annotated, Literal, Self

from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    JsonValue,
    StrictBool,
    model_validator,
)

from moneybin.limits import (
    ACCOUNT_REFERENCE_MAX_LEN,
    CATEGORY_NAME_MAX_LEN,
    DESCRIPTION_MAX_LEN,
    IDENTIFIER_MAX_LEN,
    MERCHANT_NAME_MAX_LEN,
    MERCHANT_PATTERN_MAX_LEN,
    NOTE_MAX_LEN,
    RULE_PRIORITY_MAX,
    RULE_PRIORITY_MIN,
    SLUG_MAX_LEN,
)
from moneybin.vocabulary import CategorizationMatchType, ConsentFeatureCategory


def _reject_whitespace_only(value: str) -> str:
    if not value.strip():
        raise ValueError("String must not be whitespace-only")
    return value


def _coerce_finite_json_number(value: object) -> Decimal:
    if isinstance(value, Decimal):
        number = value
    elif isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("Value must be a finite JSON number or Decimal")
    else:
        number = Decimal(str(value))
    if not number.is_finite():
        raise ValueError("Value must be a finite JSON number or Decimal")
    return number


def _reject_zero(value: Decimal) -> Decimal:
    if value == 0:
        raise ValueError("Amount must be non-zero")
    return value


def _conditional_schema_branch(
    field: str,
    value: str,
    *,
    required: tuple[str, ...] = (),
    forbidden: tuple[str, ...] = (),
    properties: dict[str, JsonValue] | None = None,
) -> dict[str, JsonValue]:
    then: dict[str, JsonValue] = {}
    conditional_properties = dict(properties or {})
    if required:
        then["required"] = list(required)
        conditional_properties.update({
            name: {"not": {"type": "null"}} for name in required
        })
    if forbidden:
        then["not"] = {
            "anyOf": [{"required": [name]} for name in forbidden],
        }
    if conditional_properties:
        then["properties"] = conditional_properties
    return {
        "if": {
            "properties": {field: {"const": value}},
            "required": [field],
        },
        "then": then,
    }


def _conditional_schema_extra(
    *branches: dict[str, JsonValue],
) -> dict[str, JsonValue]:
    return {"allOf": list(branches)}


IdentifierString = Annotated[
    str,
    Field(min_length=1, max_length=IDENTIFIER_MAX_LEN),
    AfterValidator(_reject_whitespace_only),
]
AccountReference = Annotated[
    str,
    Field(min_length=1, max_length=ACCOUNT_REFERENCE_MAX_LEN),
    AfterValidator(_reject_whitespace_only),
]
CategoryName = Annotated[
    str,
    Field(min_length=1, max_length=CATEGORY_NAME_MAX_LEN),
    AfterValidator(_reject_whitespace_only),
]
MerchantName = Annotated[
    str,
    Field(min_length=1, max_length=MERCHANT_NAME_MAX_LEN),
    AfterValidator(_reject_whitespace_only),
]
MerchantPattern = Annotated[
    str,
    Field(min_length=1, max_length=MERCHANT_PATTERN_MAX_LEN),
    AfterValidator(_reject_whitespace_only),
]
SlugString = Annotated[
    str,
    Field(min_length=1, max_length=SLUG_MAX_LEN),
    AfterValidator(_reject_whitespace_only),
]
DescriptionText = Annotated[str, Field(max_length=DESCRIPTION_MAX_LEN)]
NoteText = Annotated[str, Field(max_length=NOTE_MAX_LEN)]
FiniteDecimal = Annotated[
    Decimal,
    BeforeValidator(
        _coerce_finite_json_number,
        json_schema_input_type=int | float,
    ),
    Field(allow_inf_nan=False),
]
NonZeroFiniteDecimal = Annotated[
    FiniteDecimal,
    AfterValidator(_reject_zero),
]
SplitAmount = Annotated[
    NonZeroFiniteDecimal,
    Field(
        ge=Decimal("-9999999999999999.99"),
        le=Decimal("9999999999999999.99"),
        max_digits=18,
        decimal_places=2,
    ),
]
MatchType = CategorizationMatchType
FeatureCategory = ConsentFeatureCategory


class _StrictRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class SplitTarget(_StrictRequest):
    """One complete transaction split target."""

    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        json_schema_extra={
            "allOf": [
                {
                    "if": {
                        "properties": {
                            "subcategory": {"not": {"type": "null"}},
                        },
                        "required": ["subcategory"],
                    },
                    "then": {
                        "properties": {
                            "category": {"not": {"type": "null"}},
                        },
                        "required": ["category"],
                    },
                }
            ]
        },
    )

    amount: SplitAmount
    category: CategoryName | None = None
    subcategory: CategoryName | None = None
    note: NoteText | None = None

    @model_validator(mode="after")
    def _validate_category_hierarchy(self) -> Self:
        if self.subcategory is not None and self.category is None:
            raise ValueError("Split subcategory requires category")
        return self


class NoteAdd(_StrictRequest):
    """Append one independently addressable note to a transaction."""

    kind: Literal["note_add"]
    transaction_id: IdentifierString
    text: NoteText


class NoteEdit(_StrictRequest):
    """Replace the text of one note without changing its identity."""

    kind: Literal["note_edit"]
    note_id: IdentifierString
    text: NoteText


class NoteDelete(_StrictRequest):
    """Delete one note by its stable identity."""

    kind: Literal["note_delete"]
    note_id: IdentifierString


class TagsSet(_StrictRequest):
    """Replace the complete tag collection on one transaction."""

    kind: Literal["tags_set"]
    transaction_id: IdentifierString
    tags: list[SlugString]


class SplitsSet(_StrictRequest):
    """Replace the complete split collection on one transaction."""

    kind: Literal["splits_set"]
    transaction_id: IdentifierString
    splits: list[SplitTarget]


class TagRename(_StrictRequest):
    """Rename one tag everywhere."""

    kind: Literal["tag_rename"]
    old_name: SlugString
    new_name: SlugString


AnnotationRequest = Annotated[
    NoteAdd | NoteEdit | NoteDelete | TagsSet | SplitsSet | TagRename,
    Field(discriminator="kind"),
]


class CategorizationDecisionRequest(_StrictRequest):
    """Accept or reject one categorization proposal."""

    model_config = ConfigDict(
        json_schema_extra=_conditional_schema_extra(
            _conditional_schema_branch(
                "decision",
                "accept",
                required=("category",),
            ),
            _conditional_schema_branch(
                "decision",
                "reject",
                forbidden=(
                    "category",
                    "subcategory",
                    "canonical_merchant_name",
                ),
            ),
        )
    )

    kind: Literal["categorization"]
    decision_id: IdentifierString
    decision: Literal["accept", "reject"]
    category: CategoryName | None = None
    subcategory: CategoryName | None = None
    canonical_merchant_name: MerchantName | None = None

    @model_validator(mode="after")
    def _validate_decision(self) -> Self:
        result_fields = {
            "category",
            "subcategory",
            "canonical_merchant_name",
        }
        if self.decision == "accept" and self.category is None:
            raise ValueError("Accept requires category")
        if self.decision == "reject" and self.model_fields_set & result_fields:
            raise ValueError("Reject forbids categorization result fields")
        return self


class MatchDecisionRequest(_StrictRequest):
    """Accept or reject one transaction-match proposal."""

    kind: Literal["match"]
    decision_id: IdentifierString
    decision: Literal["accept", "reject"]


class InvestmentFieldChoiceRequest(_StrictRequest):
    """Select an observed value issued by the current Proposal."""

    conflict_id: IdentifierString
    choice_id: IdentifierString


class InvestmentMatchDecisionRequest(_StrictRequest):
    """Decide one whole investment Proposal with an exact choice set."""

    model_config = ConfigDict(
        json_schema_extra=_conditional_schema_extra(
            _conditional_schema_branch(
                "decision", "reject", forbidden=("field_choices",)
            )
        )
    )

    kind: Literal["investment_match"]
    decision_id: IdentifierString
    decision: Literal["accept", "reject"]
    field_choices: list[InvestmentFieldChoiceRequest] = Field(default_factory=list)

    @model_validator(mode="after")
    def _validate_decision(self) -> Self:
        if self.decision == "reject" and "field_choices" in self.model_fields_set:
            raise ValueError("Reject forbids field choices")
        ids = [choice.conflict_id for choice in self.field_choices]
        if len(ids) != len(set(ids)):
            raise ValueError("Each conflict requires exactly one choice")
        return self


class AutoRuleDecisionRequest(_StrictRequest):
    """Accept or reject one auto-generated categorization-rule proposal."""

    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        json_schema_extra=_conditional_schema_extra(
            _conditional_schema_branch(
                "decision",
                "reject",
                properties={"allow_broad": {"const": False}},
            )
        ),
    )

    kind: Literal["auto_rule"]
    decision_id: IdentifierString
    decision: Literal["accept", "reject"]
    allow_broad: StrictBool = False

    @model_validator(mode="after")
    def _validate_decision(self) -> Self:
        if self.decision == "reject" and self.allow_broad:
            raise ValueError("Reject forbids allow_broad")
        return self


class RuleConflictDecisionRequest(_StrictRequest):
    """Resolve one categorization-rule conflict.

    Not an accept/reject axis: two active rules claim the same matcher, so the
    caller says which one survives. ``replace`` supersedes the existing rule
    with the proposal, ``reprioritize`` activates the proposal beside it at an
    explicit priority, ``cancel`` leaves live state alone.
    """

    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        json_schema_extra=_conditional_schema_extra(
            _conditional_schema_branch(
                "decision",
                "reprioritize",
                required=("priority",),
            ),
            _conditional_schema_branch(
                "decision",
                "replace",
                forbidden=("priority",),
            ),
            _conditional_schema_branch(
                "decision",
                "cancel",
                forbidden=("priority",),
            ),
        ),
    )

    kind: Literal["rule_conflict"]
    decision_id: IdentifierString
    decision: Literal["replace", "reprioritize", "cancel"]
    priority: (
        Annotated[int, Field(strict=True, ge=RULE_PRIORITY_MIN, le=RULE_PRIORITY_MAX)]
        | None
    ) = None

    @model_validator(mode="after")
    def _validate_decision(self) -> Self:
        if self.decision == "reprioritize" and self.priority is None:
            raise ValueError("Reprioritize requires priority")
        if self.decision != "reprioritize" and self.priority is not None:
            raise ValueError("Only reprioritize accepts priority")
        return self


OrdinaryReviewDecisionRequest = (
    CategorizationDecisionRequest
    | MatchDecisionRequest
    | InvestmentMatchDecisionRequest
)


ReviewDecisionRequest = Annotated[
    OrdinaryReviewDecisionRequest
    | AutoRuleDecisionRequest
    | RuleConflictDecisionRequest,
    Field(discriminator="kind"),
]


class _IdentityDecisionRequest(_StrictRequest):
    model_config = ConfigDict(
        json_schema_extra=_conditional_schema_extra(
            _conditional_schema_branch(
                "decision",
                "accept",
                required=("target_id",),
            ),
            _conditional_schema_branch(
                "decision",
                "reject",
                forbidden=("target_id",),
            ),
        )
    )

    decision_id: IdentifierString
    decision: Literal["accept", "reject"]
    target_id: IdentifierString | None = None

    @model_validator(mode="after")
    def _validate_decision(self) -> Self:
        if self.decision == "accept" and self.target_id is None:
            raise ValueError("Accept requires target_id")
        if self.decision == "reject" and "target_id" in self.model_fields_set:
            raise ValueError("Reject forbids target_id")
        return self


class AccountLinkDecisionRequest(_IdentityDecisionRequest):
    """Accept or reject one account-link proposal."""

    kind: Literal["account_link"]
    keep_name: Literal["survivor", "absorbed"] = "survivor"
    """Whose current name the merged account goes by; the other still finds it."""


class MerchantLinkDecisionRequest(_IdentityDecisionRequest):
    """Accept or reject one merchant-link proposal."""

    kind: Literal["merchant_link"]


class SecurityLinkDecisionRequest(_IdentityDecisionRequest):
    """Accept or reject one security-link proposal."""

    kind: Literal["security_link"]


IdentityDecisionRequest = Annotated[
    AccountLinkDecisionRequest
    | MerchantLinkDecisionRequest
    | SecurityLinkDecisionRequest,
    Field(discriminator="kind"),
]


class CategoryStateRequest(_StrictRequest):
    """Declare one category's target state."""

    model_config = ConfigDict(
        json_schema_extra=_conditional_schema_extra(
            _conditional_schema_branch(
                "state",
                "present",
                required=("category",),
                properties={"force": {"const": False}},
            ),
            _conditional_schema_branch(
                "state",
                "inactive",
                required=("category_id",),
                forbidden=("category", "subcategory", "description"),
                properties={"force": {"const": False}},
            ),
            _conditional_schema_branch(
                "state",
                "absent",
                required=("category_id",),
                forbidden=("category", "subcategory", "description"),
            ),
        )
    )

    kind: Literal["category"]
    state: Literal["present", "inactive", "absent"]
    category_id: IdentifierString | None = None
    category: CategoryName | None = None
    subcategory: CategoryName | None = None
    description: DescriptionText | None = None
    force: StrictBool = False

    @model_validator(mode="after")
    def _validate_state(self) -> Self:
        replacement_fields = {"category", "subcategory", "description"}
        if self.state == "present":
            if self.category is None:
                raise ValueError("Present requires category")
            if self.force:
                raise ValueError("Only absent accepts force=True")
            return self
        if self.category_id is None:
            raise ValueError(f"{self.state.capitalize()} requires category_id")
        if self.model_fields_set & replacement_fields:
            raise ValueError(f"{self.state.capitalize()} forbids replacement fields")
        if self.state == "inactive" and self.force:
            raise ValueError("Only absent accepts force=True")
        return self


class MerchantStateRequest(_StrictRequest):
    """Declare one merchant mapping's target state."""

    model_config = ConfigDict(
        json_schema_extra=_conditional_schema_extra(
            _conditional_schema_branch(
                "state",
                "present",
                required=("raw_pattern", "canonical_name"),
            ),
            _conditional_schema_branch(
                "state",
                "absent",
                required=("merchant_id",),
                forbidden=(
                    "raw_pattern",
                    "canonical_name",
                    "match_type",
                    "category",
                    "subcategory",
                ),
            ),
            # The same conditional SplitTarget advertises, on the same pair,
            # spelled the same way. `_conditional_schema_branch` keys its `if`
            # on one field equalling a constant, and this one keys on a field
            # being present and non-null, so it is written out.
            #
            # It does not also test `state`, because the `absent` branch above
            # already forbids `subcategory` outright: under `absent` a document
            # carrying the key is invalid whether or not this branch fires, so
            # naming `state` here would narrow the `if` without narrowing what
            # validates. It would also cost the reference renderer, which
            # documents a variant conditional only when its `if` tests a single
            # property.
            {
                "if": {
                    "properties": {"subcategory": {"not": {"type": "null"}}},
                    "required": ["subcategory"],
                },
                "then": {
                    "properties": {"category": {"not": {"type": "null"}}},
                    "required": ["category"],
                },
            },
        )
    )

    kind: Literal["merchant"]
    state: Literal["present", "absent"]
    merchant_id: IdentifierString | None = None
    raw_pattern: MerchantPattern | None = None
    canonical_name: MerchantName | None = None
    match_type: MatchType | None = None
    category: CategoryName | None = None
    subcategory: CategoryName | None = None

    @model_validator(mode="after")
    def _validate_state(self) -> Self:
        replacement_fields = {
            "raw_pattern",
            "canonical_name",
            "match_type",
            "category",
            "subcategory",
        }
        if self.state == "present":
            if self.raw_pattern is None or self.canonical_name is None:
                raise ValueError("Present requires raw_pattern and canonical_name")
            # A merchant's default mapping is the same (category, subcategory)
            # pair a split carries, so it takes the same rule SplitTarget
            # enforces above. The service refuses it too; this puts the
            # refusal at the boundary, where the agent can read which field
            # is wrong before a write is attempted.
            if self.subcategory is not None and self.category is None:
                raise ValueError("Merchant subcategory requires category")
            return self
        if self.merchant_id is None:
            raise ValueError("Absent requires merchant_id")
        if self.model_fields_set & replacement_fields:
            raise ValueError("Absent forbids replacement fields")
        return self


# No length cap: imports bound none of a term's parts, and the service accepts
# only a term an imported row carries or one already mapped.
SourceTermText = Annotated[
    str,
    Field(min_length=1),
    AfterValidator(_reject_whitespace_only),
]


class SourceCategoryStateRequest(_StrictRequest):
    """Declare one imported category term's mapping state."""

    model_config = ConfigDict(
        json_schema_extra=_conditional_schema_extra(
            _conditional_schema_branch(
                "state",
                "ignored",
                forbidden=("category_id", "category", "subcategory"),
            ),
            _conditional_schema_branch(
                "state",
                "absent",
                forbidden=("category_id", "category", "subcategory"),
            ),
        )
    )

    kind: Literal["source_category"]
    state: Literal["present", "ignored", "absent"]
    source_type: SlugString | None = None
    # Blank is a real origin: an import whose account label slugs to nothing.
    source_origin: str
    source_category_code: SourceTermText
    source_subcategory_code: SourceTermText | None = None
    category_id: IdentifierString | None = None
    category: CategoryName | None = None
    subcategory: CategoryName | None = None

    @model_validator(mode="after")
    def _validate_state(self) -> Self:
        target_fields = {"category_id", "category", "subcategory"}
        if self.state != "present":
            if self.model_fields_set & target_fields:
                raise ValueError(f"{self.state.capitalize()} forbids a target category")
            return self
        if (self.category_id is None) == (self.category is None):
            raise ValueError("Present requires exactly one of category_id or category")
        if self.subcategory is not None and self.category is None:
            raise ValueError("Source category subcategory requires category")
        return self


TaxonomyStateRequest = Annotated[
    CategoryStateRequest | MerchantStateRequest | SourceCategoryStateRequest,
    Field(discriminator="kind"),
]


class ConsentStateRequest(_StrictRequest):
    """Declare consent for one feature category."""

    model_config = ConfigDict(
        json_schema_extra=_conditional_schema_extra(
            _conditional_schema_branch("state", "granted"),
            _conditional_schema_branch(
                "state",
                "revoked",
                forbidden=("mode",),
            ),
        )
    )

    kind: Literal["consent"]
    category: FeatureCategory
    state: Literal["granted", "revoked"]
    backend: IdentifierString | None = None
    mode: Literal["persistent", "one-time"] | None = None

    @model_validator(mode="after")
    def _validate_state(self) -> Self:
        if self.state == "revoked" and "mode" in self.model_fields_set:
            raise ValueError("Revoked consent forbids mode")
        return self


class CategorizationRuleMatch(_StrictRequest):
    """Strict matching target for one categorization rule."""

    type: MatchType
    value: MerchantPattern
    min_amount: FiniteDecimal | None = None
    max_amount: FiniteDecimal | None = None
    account: AccountReference | None = None

    @model_validator(mode="after")
    def _validate_amount_bounds(self) -> Self:
        if (
            self.min_amount is not None
            and self.max_amount is not None
            and self.min_amount > self.max_amount
        ):
            raise ValueError("min_amount must be less than or equal to max_amount")
        return self


class CategorizationRuleTarget(_StrictRequest):
    """Declare one categorization rule's target state.

    The Task 4 adapter derives a deterministic name from the target fields;
    callers cannot provide a separate service-layer rule name.
    """

    model_config = ConfigDict(
        json_schema_extra=_conditional_schema_extra(
            _conditional_schema_branch(
                "state",
                "present",
                required=("matcher", "category", "priority"),
            ),
            _conditional_schema_branch(
                "state",
                "inactive",
                required=("rule_id",),
                forbidden=(
                    "matcher",
                    "category",
                    "subcategory",
                    "priority",
                ),
            ),
            _conditional_schema_branch(
                "state",
                "absent",
                required=("rule_id",),
                forbidden=(
                    "matcher",
                    "category",
                    "subcategory",
                    "priority",
                ),
            ),
        )
    )

    kind: Literal["rule"]
    rule_id: IdentifierString | None = None
    state: Literal["present", "inactive", "absent"]
    matcher: CategorizationRuleMatch | None = None
    category: CategoryName | None = None
    subcategory: CategoryName | None = None
    priority: int | None = Field(
        default=None, ge=RULE_PRIORITY_MIN, le=RULE_PRIORITY_MAX
    )

    @model_validator(mode="after")
    def _validate_state(self) -> Self:
        replacement_fields = {"matcher", "category", "subcategory", "priority"}
        if self.state == "present":
            if self.matcher is None or self.category is None or self.priority is None:
                raise ValueError("Present requires matcher, category, and priority")
            return self
        if self.rule_id is None:
            raise ValueError(f"{self.state.capitalize()} requires rule_id")
        if self.model_fields_set & replacement_fields:
            raise ValueError(f"{self.state.capitalize()} forbids replacement fields")
        return self

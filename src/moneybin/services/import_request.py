"""What one import was asked to do, carried through every layer as one value."""

from __future__ import annotations

from dataclasses import dataclass, fields
from pathlib import Path

from moneybin.services.import_confirmation import TabularReadOptions

_PROPOSAL_REF_PREFIX = "@"


def proposal_ref(index: int) -> str:
    """Positional referent for the ``index``-th source account in a file.

    Every channel derives ``source_account_key`` from file content — an OFX
    ``<ACCTID>``, a PDF document digest, or a tabular account-name column — and
    that key is an ACCOUNT_IDENTIFIER, so a masking surface may hide it. A
    caller reading the gate through one of those surfaces can see the proposal
    but cannot reliably reproduce the key needed to answer it.

    This names the account by position instead, which discloses nothing and is
    reproducible from the same bytes on the answering call. It is a referent for
    one exchange, not an identifier: MoneyBin already knows which account is
    which, so the caller only has to point at one of the ones it just listed.

    ``@`` rather than ``#`` because a binding is typed at a shell prompt —
    ``--account-binding #0=new`` starts a comment and drops the rest of the
    line.
    """
    return f"{_PROPOSAL_REF_PREFIX}{index}"


def is_proposal_ref(key: str) -> bool:
    """Whether a caller's binding/metadata key is a positional ref, not a raw key.

    One definition, because two callers ask for opposite reasons and a
    disagreement between them is a leak either way: ``_resolve_binding_targets``
    asks so it can resolve refs against positions, and ``ImportRequest`` asks so
    it can print refs and drop raw keys — a sign recovery has no proposals to
    re-key from, and a raw ``source_account_key`` in ``actions[]`` sits outside
    the redaction walk.
    """
    return key.startswith(_PROPOSAL_REF_PREFIX)


@dataclass(frozen=True)
class ProposalBindings:
    """Path-keyed answers can name only positions, even if a source key looks like one."""

    by_ref: dict[str, str]


type AccountBindings = dict[str, str] | ProposalBindings


@dataclass(frozen=True, slots=True, kw_only=True)
class ImportRequest(TabularReadOptions):
    """Everything a caller asked of one import, plus the answers given so far.

    Read-only: answering a confirmation makes a copy with ``dataclasses.replace``.
    How the import runs (who is asking, transactions, metrics, pinned bytes) is
    not part of the request and stays on the service methods.

    A new option is one field here, and ``cli_args`` or ``answer_args`` if a
    printed command must repeat it; the service layers carry it unnamed. Each
    command or tool that offers it still declares its own flag or parameter.
    """

    institution: str | None = None
    """Institution override, consulted only for OFX files that name none."""
    account: str | None = None
    """Existing account a single-account file belongs to: name, handle or id."""
    new_account: str | None = None
    """Name for the new account a single-account tabular file belongs to.
    Refused when it already means an account."""
    account_label: str | None = None
    """What the file's surroundings call its account, such as its inbox folder.
    Unlike ``new_account``, it may be the label an existing account was imported
    under."""
    overrides: dict[str, str] | None = None
    """Destination field to source column, for a tabular file."""
    omitted_fields: frozenset[str] = frozenset()
    """Optional destination fields a tabular import leaves out."""
    sign: str | None = None
    """Sign convention override. On a PDF it overrules the credit-card detector."""
    save_format: bool = True
    """Save the detected format for future imports."""
    confirm: bool = False
    """Accept the detected column mapping (tabular) or sign inversion (PDF)."""
    human_sign_confirmation: bool = False
    """A person approved an inferred tabular sign inversion; never inferred from
    ``confirm``."""
    account_bindings: AccountBindings | None = None
    """Proposal ref ("@0") or source account key -> existing account, or "new"."""
    account_metadata: dict[str, dict[str, str]] | None = None
    """Name and settings for accounts this import creates, keyed like
    ``account_bindings``."""

    @property
    def read_options(self) -> TabularReadOptions:
        """Only the options that shape how the file is read."""
        return TabularReadOptions(**{
            f.name: getattr(self, f.name) for f in fields(TabularReadOptions)
        })

    @property
    def bindings_by_key(self) -> dict[str, str]:
        """The account bindings as a plain mapping, empty when none were given."""
        bindings = self.account_bindings
        if isinstance(bindings, ProposalBindings):
            return bindings.by_ref
        return bindings or {}

    def answer_args(self) -> list[str]:
        """The repeatable mapping and account answers, as CLI flags."""
        args: list[str] = []
        for name in sorted(self.omitted_fields):
            args.extend(("--omit-field", name))
        for name, source in (self.overrides or {}).items():
            args.extend(("--mapping", f"{name}={source}"))
        for key, account in self.bindings_by_key.items():
            args.extend(("--account-binding", f"{key}={account}"))
        for key, metadata in (self.account_metadata or {}).items():
            for name, value in metadata.items():
                args.extend(("--account-meta", f"{key}:{name}={value}"))
        return args

    def _account_args(self) -> list[str]:
        args: list[str] = []
        if self.institution is not None:
            args.extend(("--institution", self.institution))
        if self.account is not None:
            args.extend(("--account", self.account))
        if self.new_account is not None:
            args.extend(("--new-account", self.new_account))
        return args

    def confirm_command_args(
        self, file_path: str, *, bridge_response: Path | None = None
    ) -> list[str]:
        """This request as ``import confirm`` arguments, losslessly.

        Every channel's account and sign recoveries route through here, so the
        command MoneyBin prints is always the command it would accept back.

        ``institution`` is here because a file can need it to reach the gate at
        all: ``resolve_institution`` raises earlier in the import, so an OFX
        whose issuer is underivable arrives at an account confirmation only on a
        re-run that already carries the override.

        ``bridge_response`` is the same argument one step further: the bridge
        raises the account gate like every other channel, but its recipe is
        agent-authored and lives only in that file. The bridge takes
        ``--confirm``, not ``--accept``, so the two are mutually exclusive.

        The read options shape how the file is read at all — dropping them
        re-runs header/date detection blind on a retry, which for a headerless
        file whose dates fall outside the built-in formats re-eats row 0 as a
        header again.
        """
        args = ["import", "confirm", file_path]
        if bridge_response is not None:
            args.extend(("--bridge-response", str(bridge_response), "--confirm"))
        elif self.confirm:
            args.append("--accept")
        if self.human_sign_confirmation:
            args.append("--confirm-sign")
        if self.sign is not None:
            args.extend(("--sign", self.sign))
        args.extend(self.cli_args())
        args.extend(self._account_args())
        args.extend(self.answer_args())
        if not self.save_format:
            args.append("--no-save-format")
        return args

    def files_account_fragment(self) -> str:
        """The account options for an ``import files`` recovery, or ``""``.

        The sign recoveries re-run ``import files``, and on PDF the sign gate
        fires BEFORE the account gate, so this is routinely the command a caller
        re-runs while still holding an account pin they must not lose.

        Ref-keyed answers only. The account-gate recoveries re-key to @N off the
        gate's own proposals, but here there are none to re-key from — and
        passing the caller's key through would put a raw source_account_key (an
        OFX <ACCTID>, or an opaque PDF document digest) into ``actions[]``,
        which sits outside the redaction walk. ``dropped_answers_note`` tells
        the caller what to re-supply rather than letting the pin vanish.

        Leading-space-prefixed, so callers can splice it into a sentence without
        emitting a double space when nothing is set.
        """
        import shlex

        # No mapping: an override is tabular-only, and this serves the channels
        # that have none.
        by_ref = ImportRequest(
            account_bindings={
                k: v for k, v in self.bindings_by_key.items() if is_proposal_ref(k)
            },
            account_metadata={
                k: v
                for k, v in (self.account_metadata or {}).items()
                if is_proposal_ref(k)
            },
        )
        args = self._account_args() + by_ref.answer_args()
        return f" {shlex.join(args)}" if args else ""

    def dropped_answers_note(self) -> str:
        """Tell the caller about any answer ``files_account_fragment`` left out.

        Silence here would be the failure this gate exists to prevent: the caller
        pastes a command that looks complete, the raw-keyed pin is gone, and the
        import binds whatever matching infers.
        """
        dropped = sum(
            not is_proposal_ref(k)
            for k in (*self.bindings_by_key, *(self.account_metadata or {}))
        )
        if not dropped:
            return ""
        return (
            f" (re-supply your {dropped} source-key-keyed account answer(s) — they "
            "are omitted here because this surface masks source keys; @N refs carry "
            "through)"
        )

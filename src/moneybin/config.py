"""Centralized configuration management for MoneyBin application.

This module provides a modern Pydantic Settings-based configuration system
that consolidates all application settings with environment variable integration,
type validation, and clear error handling.
"""

import math
import os
from collections.abc import Callable
from contextvars import ContextVar
from copy import deepcopy
from pathlib import Path
from typing import Any, Literal, cast, get_args

import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    HttpUrl,
    SecretStr,
    ValidationError,
    ValidationInfo,
    field_validator,
    model_validator,
)
from pydantic_settings import (
    BaseSettings,
    DotEnvSettingsSource,
    EnvSettingsSource,
    SettingsConfigDict,
)

from moneybin.crypto_constants import (
    ARGON2_HASH_LEN,
    ARGON2_MEMORY_COST,
    ARGON2_PARALLELISM,
    ARGON2_TIME_COST,
)

# Direct-path imports of provider configs. We import from the concrete
# config modules (not the package ``__init__``) to avoid triggering
# tabular/__init__.py's lazy ``__getattr__``, which gates polars and is
# load-bearing for the CLI cold-start path.
from moneybin.extractors.ofx.config import OFXProviderConfig
from moneybin.extractors.plaid.config import PlaidProviderConfig
from moneybin.extractors.tabular.config import TabularProviderConfig

# The current distribution name plus the pre-rename one, so a checkout of an
# older branch (or a worktree still on one) keeps resolving its own data home.
_CHECKOUT_PROJECT_NAMES = ("moneybin-finance", "moneybin")


def _is_moneybin_repo(path: Path) -> bool:
    """Check if path is a moneybin repo checkout.

    Detects the moneybin repository by checking for .git directory and
    a pyproject.toml declaring one of `_CHECKOUT_PROJECT_NAMES`.

    Args:
        path: Directory to check.

    Returns:
        True if path appears to be a moneybin repo checkout.
    """
    if not (path / ".git").exists():
        return False
    try:
        content = (path / "pyproject.toml").read_text()
        return any(f'\nname = "{name}"' in content for name in _CHECKOUT_PROJECT_NAMES)
    except OSError:
        return False


def canonical_checkout_root(path: Path) -> Path:
    """The main working tree's root when ``path`` is a linked git worktree.

    A worktree is a second checkout of one repository, not a second
    installation, so it must resolve the repository's one data home. Without
    this, a command run from a worktree reads an empty database and reports
    zeros — indistinguishable from a clean result.

    Returns ``path`` unchanged for anything that is not unambiguously a linked
    worktree of a MoneyBin checkout, so every non-worktree caller keeps its
    existing behaviour. Reads the ``.git`` file directly rather than shelling
    out to ``git``, because this runs during settings init on every command.

    Args:
        path: A directory already believed to be a MoneyBin checkout root.

    Returns:
        Path: The main working tree's root, or ``path`` unchanged.
    """
    git = path / ".git"
    try:
        if not git.is_file():
            return path
        pointer = git.read_text().strip()
    except OSError:
        return path
    if not pointer.startswith("gitdir:"):
        return path
    gitdir = Path(pointer.removeprefix("gitdir:").strip())
    if not gitdir.is_absolute():
        gitdir = (path / gitdir).resolve()
    # <main>/.git/worktrees/<name>. The `worktrees` segment is what separates a
    # worktree from a submodule, whose pointer ends `.git/modules/<name>`.
    if gitdir.parent.name != "worktrees" or gitdir.parent.parent.name != ".git":
        return path
    main_root = gitdir.parent.parent.parent
    return main_root if _is_moneybin_repo(main_root) else path


def find_repo_root() -> Path | None:
    """Return the moneybin repo root if CWD *is* the repo root, else None.

    Only the exact CWD is checked — no parent traversal. Calling from a
    subdirectory of the repo (e.g. ``src/``) returns None. Mirrors the
    contract used by ``get_base_dir()``'s repo-detection branch.
    """
    cwd = Path.cwd()
    if _is_moneybin_repo(cwd):
        return cwd.resolve()
    return None


def running_checkout_root() -> Path | None:
    """Return the checkout this ``moneybin`` package was loaded from, else None.

    Answers how the package is installed, not where the command runs: a source
    tree (``<root>/src/moneybin/config.py``) gives its root, while an installed
    wheel sits under ``site-packages``, which is never a MoneyBin checkout.
    """
    root = Path(__file__).resolve().parents[2]
    return root if _is_moneybin_repo(root) else None


def _find_moneybin_repo_ancestor(path: Path) -> Path | None:
    """Return the nearest MoneyBin checkout containing ``path``."""
    for candidate in (path, *path.parents):
        if _is_moneybin_repo(candidate):
            return candidate
    return None


def get_base_dir() -> Path:
    """Determine the base directory for MoneyBin data and configuration.

    Resolution order:
        1. MONEYBIN_HOME env var (explicit override, always wins)
        2. MONEYBIN_ENVIRONMENT=development: <repo-root>/.moneybin when in a
           checkout, otherwise <cwd>/.moneybin
        3. Repo checkout detection (.git + pyproject.toml name=moneybin): <cwd>/.moneybin
        4. Default: ~/.moneybin/

    Branches 2 and 3 resolve a linked git worktree to its main checkout, so
    every worktree of one repository shares that repository's single data home.

    Returns:
        Path: Absolute base directory for the application.
    """
    # os.getenv used intentionally: this runs during MoneyBinSettings.__init__
    # to resolve paths, so get_settings() is not yet available.
    moneybin_home = os.getenv("MONEYBIN_HOME")
    if moneybin_home:
        return Path(moneybin_home).expanduser().resolve()

    environment = os.getenv("MONEYBIN_ENVIRONMENT")
    if environment == "development":
        repo_root = _find_moneybin_repo_ancestor(Path.cwd())
        base = canonical_checkout_root(repo_root) if repo_root else Path.cwd()
        return (base / ".moneybin").resolve()

    if _is_moneybin_repo(Path.cwd()):
        return (canonical_checkout_root(Path.cwd()) / ".moneybin").resolve()

    return (Path.home() / ".moneybin").resolve()


# Retired tabular env-var namespace. ``MoneyBinSettings.__init__`` errors out
# if any key with this prefix appears in ``os.environ`` or the active dotenv
# file — the knobs moved to ``MONEYBIN_PROVIDERS__TABULAR__*`` in Plan 1 of
# the extension-contracts implementation and pydantic-settings would
# otherwise silently ignore the old names (``extra="ignore"``).
_LEGACY_TABULAR_PREFIX = "MONEYBIN_DATA__TABULAR__"


class DatabaseConfig(BaseModel):
    """Database configuration settings."""

    model_config = ConfigDict(frozen=True)

    path: Path = Field(
        default=Path("data/default/moneybin.duckdb"),
        description="Path to DuckDB database file",
    )
    backup_path: Path | None = Field(
        default=None, description="Path to database backup directory"
    )
    encryption_key_mode: Literal["auto", "passphrase"] = Field(
        default="auto",
        description="How the encryption key is managed: auto-generated or user passphrase",
    )
    temp_directory: Path | None = Field(
        default=None,
        description="DuckDB temp spill directory. Defaults to data/<profile>/temp/",
    )
    # Argon2id parameters for passphrase-based key derivation.
    # WARNING: changing these after a database is created locks you out —
    # the derived key will differ and the database will be unreadable.
    argon2_time_cost: int = Field(
        default=ARGON2_TIME_COST, ge=1, description="Argon2id time cost (iterations)"
    )
    argon2_memory_cost: int = Field(
        default=ARGON2_MEMORY_COST, ge=8192, description="Argon2id memory cost in KiB"
    )
    argon2_parallelism: int = Field(
        default=ARGON2_PARALLELISM, ge=1, description="Argon2id degree of parallelism"
    )
    argon2_hash_len: int = Field(
        default=ARGON2_HASH_LEN,
        ge=16,
        description="Argon2id output hash length in bytes",
    )
    no_auto_upgrade: bool = Field(
        default=False,
        description="Skip versioned migrations and SQLMesh migrate on startup. "
        "Encryption and schema init still run.",
    )

    @field_validator("path")
    @classmethod
    def validate_database_path(cls, v: Path) -> Path:
        """Ensure database path has correct extension."""
        if not str(v).endswith((".db", ".duckdb")):
            raise ValueError("Database path must end with .db or .duckdb")
        return v


class DataConfig(BaseModel):
    """Data processing and storage configuration."""

    model_config = ConfigDict(frozen=True)

    raw_data_path: Path = Field(
        default=Path("data/raw"), description="Path to raw data directory"
    )
    temp_data_path: Path = Field(
        default=Path("data/temp"), description="Path to temporary data directory"
    )
    incremental_loading: bool = Field(
        default=True, description="Use incremental loading by default"
    )


class ProvidersSettings(BaseModel):
    """Per-provider configuration nested under MoneyBinSettings.providers.<name>.

    Each provider declares a ProviderConfig subclass in its package
    (``extractors/<name>/config.py``); the framework merges them here.
    Env-var override follows the standard nested-delimiter shape, e.g.
    ``MONEYBIN_PROVIDERS__TABULAR__TEXT_SIZE_LIMIT_MB=20``.
    """

    model_config = ConfigDict(frozen=True)

    ofx: OFXProviderConfig = Field(default_factory=OFXProviderConfig)
    plaid: PlaidProviderConfig = Field(default_factory=PlaidProviderConfig)
    tabular: TabularProviderConfig = Field(default_factory=TabularProviderConfig)


class LoggingConfig(BaseModel):
    """Logging configuration settings."""

    model_config = ConfigDict(frozen=True)

    level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = Field(
        default="INFO", description="Logging level"
    )
    log_to_file: bool = Field(default=True, description="Enable file logging")
    log_file_path: Path = Field(
        default=Path("logs/default/moneybin.log"), description="Path to log file"
    )
    format: Literal["human", "json"] = Field(
        default="human", description="Log output format: human-readable or JSON"
    )
    # PII sanitization (SanitizedLogFormatter) is always on and cannot be
    # disabled — it's a security invariant, not a tunable preference.

    @field_validator("level", mode="before")
    @classmethod
    def _uppercase_level(cls, value: object) -> object:
        """Accept ``info`` for ``INFO`` from every source.

        A profile config.yaml written before `profile set` validated its values
        can hold the lowercase form; refusing it here would fail every command
        with no way back short of editing the file by hand.
        """
        return value.upper() if isinstance(value, str) else value


class MetricsConfig(BaseModel):
    """Metrics collection and persistence configuration."""

    model_config = ConfigDict(frozen=True)


# Default seconds get_database() blocks for the per-profile write lock before
# raising DatabaseLockError. Lives here (not database.py) so MCPConfig's
# tool-timeout validator can reference it without an import cycle — database
# imports config, never the reverse. get_database's max_wait default imports
# this value back. See database-writer-coordination.md.
DEFAULT_WRITE_LOCK_MAX_WAIT_SECONDS: float = 10.0
MIN_CONFIRMATION_TTL_SECONDS: int = 30
DEFAULT_CONFIRMATION_TTL_SECONDS: int = 300
MAX_CONFIRMATION_TTL_SECONDS: int = 900
DEFAULT_ELICITATION_WAIT_SECONDS: float = 120.0
DEFAULT_MCP_TOOL_TIMEOUT_SECONDS: float = 30.0
MAX_REMOTE_UNLOCK_LEASE_SECONDS: int = 28800
MAX_REMOTE_GRANT_SECONDS: int = 604800


def validate_remote_url(value: str, *, issuer: bool = False) -> str:
    """Reject ambiguous spellings while preserving the exact configured URL."""
    from urllib.parse import urlsplit

    parsed = HttpUrl(value)
    canonical = str(parsed)
    if not urlsplit(value).path:
        canonical = canonical.removesuffix("/")
    if (
        parsed.scheme != "https"
        or parsed.username is not None
        or parsed.password is not None
        or "?" in value
        or "#" in value
        or value != canonical
        or (issuer and parsed.path not in (None, "/"))
        or (not issuer and parsed.path != "/mcp")
    ):
        raise ValueError("Remote endpoint must be an exact canonical HTTPS URL")
    return value


class RemoteMCPConfig(BaseModel):
    """Opt-in profile deployment and finite remote authority limits."""

    model_config = ConfigDict(
        frozen=True, extra="forbid", allow_inf_nan=False, hide_input_in_errors=True
    )

    enabled: bool = Field(
        default=False,
        description="Explicit opt-in to this profile's remote MCP deployment.",
    )
    resource_url: str | None = Field(
        default=None,
        description="Exact canonical public HTTPS MCP resource URL ending in /mcp.",
    )
    identity_issuer: str | None = Field(
        default=None,
        description="Pinned canonical HTTPS identity issuer on a distinct origin.",
    )
    upstream_client_id: str | None = Field(
        default=None,
        min_length=1,
        max_length=2048,
        description="Provisioned Pocket ID application ID; distinct from the downstream MCP client.",
    )
    owner_subject: str | None = Field(
        default=None,
        min_length=1,
        max_length=1024,
        description="Verified owner subject pinned within the configured identity issuer.",
    )
    state_dir: Path | None = Field(
        default=None,
        description="Absolute profile-owned directory for encrypted remote authentication state.",
    )
    unlock_lease_seconds: int = Field(
        default=3600,
        gt=0,
        le=MAX_REMOTE_UNLOCK_LEASE_SECONDS,
        description="Locally approved unlock lease duration in seconds; never renewed automatically.",
    )
    grant_seconds: int = Field(
        default=86400,
        gt=0,
        le=MAX_REMOTE_GRANT_SECONDS,
        description="Connection and disclosure approval duration in seconds.",
    )
    access_token_seconds: int = Field(
        default=300,
        gt=0,
        le=300,
        description="Downstream access token lifetime in seconds; cannot extend grant authority.",
    )
    authorization_seconds: int = Field(
        default=300,
        gt=0,
        le=300,
        description="Pending browser authorization transaction lifetime in seconds.",
    )
    max_pending_authorizations: int = Field(
        default=100,
        gt=0,
        le=100,
        description="Maximum simultaneous pending authorization transactions per profile.",
    )
    max_request_bytes: int = Field(
        default=1048576,
        gt=0,
        le=1048576,
        description="Maximum remote request body size in bytes.",
    )
    request_body_timeout_seconds: float = Field(
        default=5,
        gt=0,
        le=5,
        description="Deadline in seconds for a complete remote HTTP request body.",
    )
    max_result_bytes: int = Field(
        default=4194304,
        gt=0,
        le=4194304,
        description="Maximum complete serialized result size in bytes before release.",
    )
    protected_requests_per_minute: int = Field(
        default=60,
        gt=0,
        le=60,
        description="Protected operation rate limit per minute per connection grant.",
    )
    protected_burst: int = Field(
        default=10,
        gt=0,
        le=10,
        description="Maximum protected operation burst per connection grant.",
    )
    max_http_concurrency: int = Field(
        default=8,
        gt=0,
        le=8,
        description="Maximum admitted HTTP requests, including body parsing and authentication, held through final send; not a cap on pre-header connections.",
    )
    max_concurrent_operations: int = Field(
        default=4,
        gt=0,
        le=4,
        description="Maximum concurrent protected operations per profile.",
    )
    anonymous_requests_per_minute: int = Field(
        default=20,
        gt=0,
        le=20,
        description="Anonymous authentication and registration rate limit per minute per profile.",
    )
    anonymous_burst: int = Field(
        default=5,
        gt=0,
        le=5,
        description="Maximum anonymous authentication and registration burst per profile.",
    )
    send_timeout_seconds: float = Field(
        default=5,
        gt=0,
        le=5,
        description="Deadline in seconds for a protected or refused HTTP send to complete.",
    )
    heartbeat_seconds: float = Field(
        default=1,
        gt=0,
        le=1,
        description="Session owner heartbeat interval in seconds.",
    )
    heartbeat_max_age_seconds: float = Field(
        default=3,
        gt=0,
        le=3,
        description="Maximum heartbeat age in seconds before remote authority is denied.",
    )
    stop_grace_seconds: float = Field(
        default=5,
        gt=0,
        le=5,
        description="Owned companion shutdown grace in seconds before forced termination.",
    )
    metadata_timeout_seconds: float = Field(
        default=5,
        gt=0,
        le=5,
        description="OIDC and admitted client metadata request deadline in seconds.",
    )
    max_metadata_bytes: int = Field(
        default=262144,
        gt=0,
        le=262144,
        description="Maximum OIDC or admitted client metadata response size in bytes.",
    )
    max_auth_storage_bytes: int = Field(
        default=67108864,
        gt=0,
        le=67108864,
        description="Maximum encrypted remote authentication storage size in bytes per profile.",
    )

    @field_validator("resource_url", "identity_issuer")
    @classmethod
    def _canonical_url(cls, value: str | None, info: ValidationInfo) -> str | None:
        if value is None:
            return None
        return validate_remote_url(value, issuer=info.field_name == "identity_issuer")

    @field_validator("owner_subject", "upstream_client_id")
    @classmethod
    def _nonblank_owner(cls, value: str | None) -> str | None:
        if value is not None and not value.strip():
            raise ValueError("Remote identity configuration must not be blank")
        return value

    @field_validator("state_dir")
    @classmethod
    def _absolute_state_dir(cls, value: Path | None) -> Path | None:
        if value is not None and (not value.is_absolute() or ".." in value.parts):
            raise ValueError("Remote state directory must be absolute")
        return value

    @model_validator(mode="after")
    def _deployment_is_complete(self) -> "RemoteMCPConfig":
        from urllib.parse import urlsplit

        if self.enabled and any(
            value is None
            for value in (
                self.resource_url,
                self.identity_issuer,
                self.owner_subject,
                self.state_dir,
            )
        ):
            raise ValueError("Enabled remote access requires a complete deployment")
        if self.resource_url and self.identity_issuer:
            if (
                urlsplit(self.resource_url).netloc
                == urlsplit(self.identity_issuer).netloc
            ):
                raise ValueError(
                    "Remote resource and identity require distinct origins"
                )
        if self.heartbeat_seconds >= self.heartbeat_max_age_seconds:
            raise ValueError("Heartbeat interval must be below its maximum age")
        return self


class MCPConfig(BaseModel):
    """MCP server runtime configuration."""

    model_config = ConfigDict(frozen=True)

    remote: RemoteMCPConfig = Field(
        default_factory=RemoteMCPConfig,
        description="Optional profile-scoped authenticated remote MCP deployment settings.",
    )

    max_rows: int = Field(
        default=1000, ge=1, description="Maximum rows returned by any MCP query tool"
    )
    max_chars: int = Field(
        default=50000,
        ge=1,
        deprecated="Accepted for compatibility but no longer enforced.",
        description="Deprecated compatibility setting. Accepted but inert.",
    )
    allowed_tables: list[str] | None = Field(
        default=None,
        deprecated="Accepted for compatibility but no longer enforced.",
        description=(
            "Deprecated compatibility setting. Accepted but inert; it does not "
            "restrict query access."
        ),
    )
    max_items: int = Field(
        default=500,
        ge=1,
        description=(
            "Maximum length of any list-typed parameter accepted by an MCP tool. "
            "Validated at the decorator level for any tool whose signature includes "
            "list[X] / Sequence[X] / tuple[X, ...]. Exceeding returns a "
            "ResponseEnvelope.error with code='too_many_items'. Parallels max_rows "
            "for read responses. See docs/specs/moneybin-mcp.md §Collection size cap."
        ),
    )
    elicitation_wait_seconds: float = Field(
        default=DEFAULT_ELICITATION_WAIT_SECONDS,
        gt=0.0,
        description=(
            "How long a destructive-operation confirmation prompt waits for a "
            "human before degrading to the opaque-token path. Excluded from "
            "tool_timeout_seconds, which bounds machine work only — no DuckDB "
            "connection is held across the prompt."
        ),
    )
    confirmation_ttl_seconds: int = Field(
        default=DEFAULT_CONFIRMATION_TTL_SECONDS,
        ge=MIN_CONFIRMATION_TTL_SECONDS,
        le=MAX_CONFIRMATION_TTL_SECONDS,
        description=(
            "Lifetime of process-local destructive-mutation confirmation tokens."
        ),
    )
    tool_timeout_seconds: float = Field(
        default=DEFAULT_MCP_TOOL_TIMEOUT_SECONDS,
        gt=0.0,
        description=(
            "Hard wall-clock cap for any single MCP tool dispatch. On timeout, "
            "the active DuckDB statement is interrupted and the connection is "
            "reset so subsequent calls aren't wedged behind a stale write lock. "
            "Must be >= the write-lock wait so a timed-out write tool's worker "
            "can never acquire the lock and commit after the caller gave up."
        ),
    )

    @field_validator("tool_timeout_seconds")
    @classmethod
    def _timeout_covers_write_lock_wait(cls, v: float) -> float:
        # A sync write tool runs in an uncancellable thread-pool worker. If the
        # tool timeout is shorter than the write-lock wait, the caller can time
        # out while the worker is still queued at the lock; the worker may then
        # acquire and commit after the timeout envelope was already returned.
        # Requiring timeout >= the wait guarantees the worker has stopped
        # queuing (acquired or errored) by the time the caller gives up.
        if v < DEFAULT_WRITE_LOCK_MAX_WAIT_SECONDS:
            raise ValueError(
                f"tool_timeout_seconds ({v}s) must be >= the write-lock wait "
                f"({DEFAULT_WRITE_LOCK_MAX_WAIT_SECONDS}s); a shorter cap lets a "
                f"timed-out write tool's worker commit after the caller gave up."
            )
        return v

    @model_validator(mode="after")
    def _remote_tool_deadline_is_bounded(self) -> "MCPConfig":
        if self.remote.enabled and (
            not math.isfinite(self.tool_timeout_seconds)
            or self.tool_timeout_seconds > DEFAULT_MCP_TOOL_TIMEOUT_SECONDS
        ):
            raise ValueError("Remote tool deadline must be finite and bounded")
        return self


class AIConfig(BaseModel):
    """AI backend and consent configuration.

    Minimal surface for the consent ledger. ``default_backend`` is the
    assumed consumer recorded on consent grants (the MCP/CLI surfaces
    cannot reliably introspect which AI host consumes their output —
    see privacy-and-ai-trust.md). ``consent_policy`` is recorded and
    surfaced today; its enforcement (re-prompt on every call) lands with
    the deferred consent-enforcement gate. (Distinct from a grant's
    per-grant ``consent_mode`` of persistent/one-time.) The per-provider
    API-key tree (Anthropic/OpenAI/Ollama configs) is deferred until an AI
    backend client exists.
    """

    model_config = ConfigDict(frozen=True)

    default_backend: str | None = Field(
        default=None,
        description="Default AI backend (e.g. anthropic, openai, ollama). "
        "None = no assumed backend; consent grants must name --backend explicitly.",
    )
    # Default is "standard" (non-disruptive). The field is inert until the
    # enforcement gate ships, so the default only takes effect then — at which
    # point the enforcement PR MUST make the secure-vs-ergonomic posture an
    # explicit decision rather than silently inheriting "standard". Tracked
    # with the deferred consent-enforcement gate (privacy-and-ai-trust.md).
    consent_policy: Literal["standard", "strict"] = Field(
        default="standard",
        description="standard: persistent consent grants persist. strict: "
        "(future) all AI calls re-prompt; recorded now, enforced with the consent gate.",
    )


class SyncConfig(BaseModel):
    """Configuration for MoneyBin Sync service (optional paid tier).

    The sync service provides automatic bank data synchronization through
    hosted connectors (Plaid, Yodlee, etc.) with E2E encryption.

    Security Model:
    - All bank access tokens stored server-side only
    - Client authenticates via OAuth2/Auth0 (future)
    - Client never handles or sees Plaid access tokens
    - All bank API communication happens server-side
    """

    model_config = ConfigDict(frozen=True)

    server_url: str | None = Field(
        default=None,
        description="MoneyBin Sync server URL (e.g., https://sync.moneybin.app)",
    )
    api_key: SecretStr | None = Field(
        default=None,
        description="API key for MoneyBin Sync service (legacy - prefer OAuth)",
    )

    # OAuth/Auth0 configuration (future)
    oauth_client_id: str | None = Field(
        default=None,
        description="OAuth2 client ID (for Auth0 integration)",
    )
    oauth_client_secret: SecretStr | None = Field(
        default=None,
        description="OAuth2 client secret (for Auth0 integration)",
    )
    oauth_domain: str | None = Field(
        default=None,
        description="OAuth2/Auth0 domain (e.g., moneybin.auth0.com)",
    )
    oauth_audience: str | None = Field(
        default=None,
        description="OAuth2 API audience/identifier",
    )


# Public installed-app OAuth client. A native app cannot keep a shipped
# credential confidential (RFC 8252), so hiding this buys nothing and it lives
# in source — a wheel contains no dotenv to read it from. That is not the same
# as needing no secret: Google's Desktop clients still require one in the
# code->token exchange, which oauth_client_secret below supplies.
# connect-gsheet.md "Design rationale"; a wrong-field copy would land in
# SyncConfig.oauth_client_id, which is the unrelated Auth0 client.
# Must stay in MoneyBin's own Google Cloud project — the consent screen shows
# that project's app name, so a borrowed client asks users to trust a stranger.
GSHEET_PUBLIC_OAUTH_CLIENT_ID = (
    "756678783976-ld203ch19knsc2th5b6sc7mm5tq3dtpd.apps.googleusercontent.com"
)

# The secret Google issued for the client ID above, shipped for the same reason
# the ID is: a wheel carries no dotenv, so a user-supplied secret means every
# `pip install` must first register a Desktop client — the 15 minutes of Cloud
# Console setup this connector chose OAuth to avoid. Impersonation is bounded
# mostly by Google: a Desktop client may register only a loopback redirect, so a
# phished consent delivers the code to the victim's own machine. The bound we
# own is scope — this client declares `spreadsheets.readonly` alone and
# _oauth_client_credentials() refuses write with it, which is what keeps
# Google's unverified-app warning meaningful. The real ceiling is
# the shared 300 req/min project quota; anyone throttled sets their own pair via
# MONEYBIN_GSHEET__OAUTH_CLIENT_ID / __OAUTH_CLIENT_SECRET, which stay the
# documented remedy. See docs/specs/connect-gsheet.md, "Embedded credential:
# what it costs".
GSHEET_PUBLIC_OAUTH_CLIENT_SECRET = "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"  # noqa: S105  # public installed-app credential, not confidential (RFC 8252 §8.5)


class GSheetSettings(BaseModel):
    """Configuration for the Google Sheets connector."""

    model_config = ConfigDict(frozen=True)

    oauth_client_id: str = Field(
        default=GSHEET_PUBLIC_OAUTH_CLIENT_ID,
        description=(
            "OAuth 2.0 client ID for the installed-app Google OAuth flow. "
            "Defaults to MoneyBin's public client; override with "
            "MONEYBIN_GSHEET__OAUTH_CLIENT_ID to use your own Google Cloud "
            "project. Empty disables the connector."
        ),
    )
    oauth_client_secret: SecretStr | None = Field(
        default=SecretStr(GSHEET_PUBLIC_OAUTH_CLIENT_SECRET),
        description=(
            "OAuth 2.0 client secret for the installed-app Google OAuth flow. "
            "Google's Desktop clients require it in the code->token exchange "
            "even under PKCE; RFC 8252 §8.5 says a secret shipped to every "
            "user is not confidential. Defaults to MoneyBin's public client "
            "secret; override with MONEYBIN_GSHEET__OAUTH_CLIENT_SECRET "
            "alongside your own MONEYBIN_GSHEET__OAUTH_CLIENT_ID. Empty "
            "disables the connector."
        ),
    )
    api_timeout_seconds: float = Field(
        default=30.0,
        gt=0.0,
        description="HTTP timeout for Google Sheets API + token endpoint calls.",
    )


class ConfidenceBands(BaseModel):
    """Score thresholds used to band a detection into high/medium/low.

    Bands are calibration-tunable (see smart-import-confirmation.md Req 12);
    defaults match the brainstorm proposal (T_high 0.90 / T_med 0.70). PDF's
    inherited 0.70 reconciliation threshold maps to T_med.
    """

    model_config = ConfigDict(frozen=True)

    t_high: float = Field(
        default=0.90,
        ge=0.0,
        le=1.0,
        description="Score at or above which a detection is banded high.",
    )
    t_med: float = Field(
        default=0.70,
        ge=0.0,
        le=1.0,
        description="Score at or above which a detection is banded medium; "
        "below it, low.",
    )

    @model_validator(mode="after")
    def _check_ordering(self) -> "ConfidenceBands":
        if self.t_high < self.t_med:
            raise ValueError(
                f"t_high must be >= t_med (got t_high={self.t_high}, t_med={self.t_med})"
            )
        return self


class ImportSettings(BaseModel):
    """File-import related settings (inbox layout + confirmation gate)."""

    model_config = ConfigDict(frozen=True)

    pdf_preview_size_limit_mb: int = Field(
        default=100,
        ge=1,
        description=(
            "Maximum PDF size in MB that import_preview may materialize and "
            "persist as an immutable confirmation snapshot. Override with "
            "MONEYBIN_IMPORT___PDF_PREVIEW_SIZE_LIMIT_MB."
        ),
    )

    inbox_root: Path = Field(
        default_factory=lambda: Path.home() / "Documents" / "MoneyBin",
        description=(
            "Parent directory for the user-facing import workspace. "
            "Per-profile subdirs "
            "(<inbox_root>/<profile>/{inbox,processed,failed,pending}/) "
            "are created on first use. Defaults to ~/Documents/MoneyBin."
        ),
    )

    confidence: ConfidenceBands = Field(default_factory=ConfidenceBands)

    self_accept_high: bool = Field(
        default=False,
        description=(
            "When True, MCP-driven imports auto-accept a `high`-tier first "
            "encounter. Gated off until the calibration corpus proves the "
            "`high` band clears the precision bar (smart-import-confirmation.md "
            "Req 12). The CLI human path always prompts regardless."
        ),
    )


class DoctorSettings(BaseModel):
    """`moneybin system doctor` integrity-check configuration.

    Tunes the per-table `app.*` audit-coverage invariants added by the
    repository layer (see `docs/specs/app-integrity-invariant.md` Req 9).
    """

    model_config = ConfigDict(frozen=True)

    audit_coverage_lookback_days: int = Field(
        default=7,
        ge=1,
        description=(
            "Audit-coverage checks only inspect protected app.* rows mutated "
            "within this many days. Bounds the cost on large profiles and lets "
            "users suppress pre-migration noise by lowering it after rollout."
        ),
    )
    audit_coverage_sample_cap: int = Field(
        default=1000,
        ge=1,
        description=(
            "Maximum rows sampled per table for the audit-coverage check. "
            "`moneybin system doctor --full` bypasses the cap and scans every row."
        ),
    )
    duplicate_account_overlap_ratio: float = Field(
        default=0.5,
        gt=0.0,
        le=1.0,
        description=(
            "duplicate_account_overlap warns when this fraction of one "
            "account's transactions have a same-amount counterpart within the "
            "matcher's date window on a sibling account at the same "
            "institution. Below it, the shared rows read as coincidence."
        ),
    )
    duplicate_account_min_distinct_amounts: int = Field(
        default=10,
        ge=1,
        description=(
            "Minimum distinct amounts among the mirrored rows before "
            "duplicate_account_overlap will judge a pair. Two savings accounts "
            "posting the same interest every month mirror each other perfectly "
            "on one amount; a duplicated account mirrors many."
        ),
    )
    balance_staleness_threshold_days: int = Field(
        default=30,
        ge=1,
        description=(
            "net_worth_stale_balance warns when an account's latest observed "
            "balance is more than this many days before today. 30 absorbs a "
            "monthly statement cycle."
        ),
    )


class MatchingSettings(BaseModel):
    """Transaction matching and dedup configuration."""

    model_config = ConfigDict(frozen=True)

    high_confidence_threshold: float = Field(
        default=0.95,
        ge=0.0,
        le=1.0,
        description=(
            "Auto-merge score floor. Necessary but not sufficient: a pair must "
            "also have agreeing descriptions before it merges without review."
        ),
    )
    review_threshold: float = Field(
        default=0.70,
        ge=0.0,
        le=1.0,
        description=(
            "Dedup review floor. No longer admits or discards a duplicate "
            "candidate — every cross-source pair that survives assignment is "
            "reviewable, and the within-source tier has no review queue. It "
            "still bounds the scoring weights (a window-edge pair scores only "
            "_WEIGHT_DESCRIPTION, which must stay at or above this) and is "
            "validated against high_confidence_threshold. Transfer review uses "
            "transfer_review_threshold, not this."
        ),
    )
    date_window_days: int = Field(
        default=5,
        ge=0,
        description="Maximum days between transaction dates for candidate pairs",
    )
    source_priority: list[str] = Field(
        default=[
            "manual",
            "gsheet",
            "ofx",
            "plaid",
            "csv",
            "excel",
            "tsv",
            "parquet",
            "feather",
            "pipe",
            "simplefin",
        ],
        description="Source types in priority order (first = highest priority)",
    )
    transfer_review_threshold: float = Field(
        default=0.55,
        ge=0.0,
        le=1.0,
        description="Review queue threshold for transfer pairs",
    )
    transfer_signal_weights: dict[str, float] = Field(
        default_factory=lambda: {
            "date_distance": 0.6,
            "keyword": 0.4,
        },
        description="Per-signal weights for transfer confidence scoring",
    )

    @field_validator("source_priority")
    @classmethod
    def validate_source_priority(cls, v: list[str]) -> list[str]:
        """Ensure source_priority is not empty."""
        if not v:
            raise ValueError("source_priority must not be empty")
        return v

    @field_validator("transfer_signal_weights")
    @classmethod
    def validate_transfer_weights(cls, v: dict[str, float]) -> dict[str, float]:
        """Ensure all required scoring keys are present and sum to 1.0."""
        required = {"date_distance", "keyword"}
        missing = required - v.keys()
        if missing:
            raise ValueError(f"transfer_signal_weights missing keys: {missing}")
        extra = v.keys() - required
        if extra:
            raise ValueError(f"transfer_signal_weights has unrecognised keys: {extra}")
        negative = {k: w for k, w in v.items() if w < 0}
        if negative:
            raise ValueError(f"transfer_signal_weights has negative values: {negative}")
        total = sum(v.values())
        if not math.isclose(total, 1.0, abs_tol=1e-6):
            raise ValueError(
                f"transfer_signal_weights must sum to 1.0, got {total:.6f}"
            )
        return v

    @model_validator(mode="after")
    def validate_threshold_ordering(self) -> "MatchingSettings":
        """Ensure review_threshold does not exceed high_confidence_threshold."""
        if self.review_threshold > self.high_confidence_threshold:
            raise ValueError(
                f"review_threshold ({self.review_threshold}) must be <= "
                f"high_confidence_threshold ({self.high_confidence_threshold})"
            )
        return self


class CategorizationSettings(BaseModel):
    """Auto-rule proposal and lifecycle configuration."""

    model_config = ConfigDict(frozen=True)

    auto_rule_proposal_threshold: int = Field(
        default=1,
        ge=1,
        description="Propose an auto-rule after N matching user categorizations",
    )
    auto_rule_override_threshold: int = Field(
        default=2,
        ge=1,
        description="Deactivate an auto-rule after N user overrides of its assignments",
    )
    auto_rule_default_priority: int = Field(
        default=200,
        ge=1,
        description="Priority assigned to promoted auto-rules (higher number = lower priority)",
    )
    auto_rule_sample_txn_cap: int = Field(
        default=5,
        ge=1,
        description="Maximum number of sample transaction IDs retained per proposal",
    )
    auto_rule_list_default_limit: int = Field(
        default=100,
        ge=1,
        description=(
            "Default LIMIT applied to auto-rule listing endpoints "
            "(categorize auto review, categorize auto rules) when no explicit "
            "--limit is given. "
            "Caps memory and response size for unbounded queues."
        ),
    )
    auto_rule_min_contains_length: int = Field(
        default=4,
        ge=1,
        description=(
            "Minimum length for a machine-invented 'contains' pattern. Shorter "
            "patterns are proposed as 'exact' instead: a 2-char contains rule "
            "(e.g. 'TO', from a truncated 'TRANSFER TO ...') matches STORE, "
            "AUTO and TOTAL, so one accepted proposal silently relabels the "
            "ledger."
        ),
    )
    auto_rule_broad_match_min: int = Field(
        default=20,
        ge=1,
        description=(
            "Blast-radius floor. A proposal matching fewer transactions than "
            "this is never flagged broad, however thin its evidence — keeps the "
            "guard from crying wolf on small rules."
        ),
    )
    auto_rule_broad_match_factor: int = Field(
        default=10,
        ge=1,
        description=(
            "A proposal is broad when its estimated match count exceeds "
            "factor x trigger_count — i.e. its blast radius is disproportionate "
            "to the evidence behind it. Broad proposals cannot be accepted "
            "without an explicit allow_broad override."
        ),
    )
    auto_rule_backfill_scan_cap: int = Field(
        default=50_000,
        ge=1,
        description=(
            "Maximum number of uncategorized transactions scanned when "
            "backfilling a newly-approved auto-rule. Caps memory of the "
            "in-Python match loop; transactions beyond the cap remain "
            "uncategorized until the next apply_rules run picks them up."
        ),
    )

    # Cold-start LLM-assist
    assist_offer_threshold: int = Field(
        default=10,
        ge=1,
        description="Min uncategorized count to surface assist hint in import summary",
    )
    assist_default_batch_size: int = Field(
        default=100,
        ge=1,
        le=500,
        description="Default txns per categorize_assist call",
    )
    assist_max_batch_size: int = Field(
        default=200,
        ge=1,
        le=500,
        description="Hard upper bound enforced server-side",
    )

    @model_validator(mode="after")
    def proposal_threshold_lte_override_threshold(self) -> "CategorizationSettings":
        """Ensure proposal_threshold <= override_threshold.

        The deactivation bar must not be lower than the creation bar. If
        ``override_threshold`` were less than ``proposal_threshold``, a
        pattern could accumulate enough user corrections to deactivate its
        rule (via ``check_overrides``) before enough auto-categorizations
        had ever occurred to propose the rule (via ``record_categorization``)
        — an obviously degenerate configuration.
        """
        if self.auto_rule_proposal_threshold > self.auto_rule_override_threshold:
            raise ValueError(
                f"auto_rule_proposal_threshold ({self.auto_rule_proposal_threshold}) "
                f"must be <= auto_rule_override_threshold "
                f"({self.auto_rule_override_threshold})"
            )
        return self


class InvestmentsSettings(BaseModel):
    """Holdings valuation configuration (`investments-price-feeds.md`)."""

    model_config = ConfigDict(frozen=True)

    price_staleness_default_days: int = Field(
        default=4,
        ge=1,
        description=(
            "Age in days beyond which a security's last close is reported "
            "stale, for security types `moneybin.staleness."
            "SECURITY_TYPE_STALENESS_DAYS` does not name (`cash`, `other`). "
            "Defaults to the exchange-traded value because it absorbs an "
            "ordinary weekend; a tighter global default would fire on most "
            "days and train the reader to ignore the warning."
        ),
    )

    price_disagreement_tolerance_pct: float = Field(
        default=2.0,
        gt=0,
        description=(
            "Percent difference between two provider closes for the same "
            "security, date, and quote currency beyond which "
            "`investment_price_disagreement` reports them. Sized to the failure "
            "it actually catches — a feed key bound to the wrong security, "
            "which yields order-of-magnitude differences — rather than to the "
            "precision two feeds agree to. Legitimate differences exist and "
            "must not fire: a broker's crypto valuation is struck at its own "
            "snapshot time while CoinGecko's is a 00:00 UTC close, so a "
            "volatile day separates them by more than a percent with both "
            "correct."
        ),
    )


class CLISettings(BaseModel):
    """Persistent preferences for human terminal presentation."""

    model_config = ConfigDict(frozen=True)

    auto_pager: bool = Field(
        default=True,
        description="Page eligible interactive text results automatically.",
    )
    reduced_motion: bool = Field(
        default=False,
        description="Replace animated progress with static stage labels.",
    )
    ascii: bool = Field(
        default=False,
        description="Use portable ASCII symbols and minus signs in terminal text.",
    )


def settings_section_model(
    settings_cls: type[BaseSettings], section: str
) -> type[BaseModel] | None:
    """The nested model behind a settings section, or None if it is not one.

    Matches the alias too: ``import`` is the section's name in the environment,
    in dotenv files, and in config.yaml, and ``import_`` only in Python.
    """
    field = settings_cls.model_fields.get(section) or next(
        (f for f in settings_cls.model_fields.values() if f.alias == section), None
    )
    annotation = field.annotation if field else None
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        return annotation
    return None


def _section_error(
    section: str, model: type[BaseModel], values: dict[str, Any]
) -> str | None:
    """Why the section model rejects ``values``, or None if it accepts them.

    Validates through the model, not the bare annotation, so ``Field`` bounds,
    field validators, and cross-field validators all apply. Fields absent from
    ``values`` sit at their defaults; an environment override of one can make a
    refused combination valid, and refusing it then is the safe error.
    """
    try:
        model.model_validate(values)
    except ValidationError as e:
        error = e.errors()[0]
        where = f"{section}.{error['loc'][0]}" if error["loc"] else section
        return f"{where}: {error['msg']}"
    return None


def _is_secret(model: type[BaseModel], name: str) -> bool:
    annotation = model.model_fields[name].annotation
    return annotation is SecretStr or SecretStr in get_args(annotation)


def _secret_refusal(section: str, name: str) -> str:
    return (
        f"{section}.{name} is a secret and cannot be stored in config.yaml, "
        "which is plain text."
    )


def validate_profile_setting(
    section: str, name: str, raw: object, saved: dict[str, Any] | None = None
) -> Any:
    """Return ``raw`` as the value config.yaml should hold for ``section.name``.

    Refuses a key no setting declares, a secret-typed field (the file is plain
    text), and a value the field's type rejects or that breaks a cross-field
    rule together with the section's other ``saved`` values.
    """
    model = settings_section_model(MoneyBinSettings, section)
    if model is None:
        sections = sorted(
            f.alias or s
            for s, f in MoneyBinSettings.model_fields.items()
            if settings_section_model(MoneyBinSettings, s) is not None
        )
        raise ValueError(
            f"Unknown settings section {section!r}. "
            f"Valid sections: {', '.join(sections)}"
        )
    field = model.model_fields.get(name)
    if field is None:
        raise ValueError(
            f"Unknown setting {section}.{name}. "
            f"Valid fields in {section}: {', '.join(sorted(model.model_fields))}"
        )
    if _is_secret(model, name):
        raise ValueError(_secret_refusal(section, name))
    others = {k: v for k, v in (saved or {}).items() if k in model.model_fields}
    rejected = _section_error(section, model, {**others, name: raw})
    if rejected is not None:
        raise ValueError(rejected)
    # Through the model, not the bare annotation, so a field validator's
    # normalization (``info`` -> ``INFO``) is what the file stores.
    return model.model_validate({**others, name: raw}).model_dump(mode="json")[name]


def _load_profile_config(
    settings_cls: type[BaseSettings], path: Path
) -> dict[str, Any]:
    """Read a profile's config.yaml as a settings source.

    Each declared ``section.field`` value is validated here rather than left to
    the merged model, because only this function still knows which file a bad
    value came from. A secret is refused like a bad value: the file is plain
    text. Undeclared keys are dropped so an older file still loads.
    """
    if not path.exists():
        return {}
    try:
        loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as e:
        raise ValueError(f"{path} is not valid YAML: {e}") from e
    return _validate_profile_config(settings_cls, path, loaded)


def _validate_profile_config(
    settings_cls: type[BaseSettings], path: Path, loaded: object
) -> dict[str, Any]:
    """Validate disk and candidate YAML identically at their source boundary."""
    if loaded is None:
        return {}
    if not isinstance(loaded, dict):
        raise ValueError(f"{path} must hold section.field settings as a mapping")
    values: dict[str, Any] = {}
    for section, fields in cast(dict[object, object], loaded).items():
        model = settings_section_model(settings_cls, str(section))
        if model is None or not isinstance(fields, dict):
            continue
        declared = {
            str(name): value
            for name, value in cast(dict[object, object], fields).items()
            if str(name) in model.model_fields
        }
        if not declared:
            continue
        secret = next((n for n in declared if _is_secret(model, n)), None)
        if secret is not None:
            raise ValueError(f"{path}: {_secret_refusal(str(section), secret)}")
        rejected = _section_error(str(section), model, declared)
        if rejected is not None:
            raise ValueError(f"{path}: {rejected}")
        values[str(section)] = declared
    return values


_profile_yaml_override: ContextVar[tuple[str, dict[str, object]] | None] = ContextVar(
    "profile_yaml_override", default=None
)


def profile_settings_with_yaml(
    profile: str, candidate: dict[str, object]
) -> "MoneyBinSettings":
    """Resolve a candidate at the YAML slot, preserving operator precedence."""
    from moneybin.utils.user_config import normalize_profile_name

    normalized = normalize_profile_name(profile)
    token = _profile_yaml_override.set((normalized, deepcopy(candidate)))
    try:
        return MoneyBinSettings(profile=normalized)
    finally:
        _profile_yaml_override.reset(token)


def _profile_dotenv_source(
    settings_cls: type[BaseSettings], profile: str
) -> DotEnvSettingsSource:
    """The profile's dotenv file, falling back to ``.env`` when it has none."""
    base = get_base_dir()
    profile_env_file = base / f".env.{profile}"
    env_file = profile_env_file if profile_env_file.exists() else base / ".env"
    return DotEnvSettingsSource(
        settings_cls, env_file=str(env_file), env_file_encoding="utf-8"
    )


def setting_override(profile: str, section: str, name: str) -> object | None:
    """What the environment or the profile's dotenv supply for ``section.name``.

    Both outrank config.yaml, so a value saved there while one is present is
    shadowed. An override set to the empty string still counts.
    """
    for source in (
        EnvSettingsSource(MoneyBinSettings),
        _profile_dotenv_source(MoneyBinSettings, profile),
    ):
        supplied = source().get(section)
        if isinstance(supplied, dict) and name in supplied:
            return cast(dict[str, object], supplied)[name]
    return None


class MoneyBinSettings(BaseSettings):
    """Main application settings with environment variable integration.

    This class consolidates all configuration settings and provides
    automatic loading from environment variables with validation.

    Environment variables are loaded with the MONEYBIN_ prefix.
    For nested configs, use double underscores: MONEYBIN_DATABASE__PATH

    Profile Support:
    - Loads from .env.{profile} files (e.g., .env.dev, .env.prod)
    - Falls back to .env for backward compatibility
    - Profile defaults to "dev" for safety
    """

    # Core configuration sections
    database: DatabaseConfig = Field(default_factory=DatabaseConfig)
    data: DataConfig = Field(default_factory=DataConfig)
    logging: LoggingConfig = Field(default_factory=LoggingConfig)
    metrics: MetricsConfig = Field(default_factory=MetricsConfig)
    mcp: MCPConfig = Field(default_factory=MCPConfig)
    ai: AIConfig = Field(default_factory=AIConfig)
    sync: SyncConfig = Field(default_factory=SyncConfig)
    matching: MatchingSettings = Field(default_factory=MatchingSettings)
    doctor: DoctorSettings = Field(default_factory=DoctorSettings)
    investments: InvestmentsSettings = Field(default_factory=InvestmentsSettings)
    cli: CLISettings = Field(default_factory=CLISettings)
    categorization: CategorizationSettings = Field(
        default_factory=CategorizationSettings
    )
    import_: ImportSettings = Field(
        default_factory=ImportSettings,
        alias="import",
    )
    gsheet: GSheetSettings = Field(default_factory=GSheetSettings)
    providers: ProvidersSettings = Field(
        default_factory=ProvidersSettings,
        description="Per-provider configuration (OFX, Plaid, tabular).",
    )

    # Application settings
    debug: bool = Field(default=False, description="Enable debug mode")
    environment: Literal["development", "staging", "production"] = Field(
        default="development", description="Application environment"
    )
    profile: str = Field(
        default="default",
        description="User profile name (e.g., alice, bob, household)",
    )

    @field_validator("profile")
    @classmethod
    def validate_profile_name(cls, v: str) -> str:
        """Ensure profile name is safe for use as a filename and normalize it."""
        from moneybin.utils.user_config import normalize_profile_name

        if not v:
            raise ValueError("Profile name cannot be empty")

        # Normalize profile name to lowercase with hyphens
        # This allows users to provide "John Smith", "Alice_Work", etc.
        # and converts them to "john-smith", "alice-work", etc.
        try:
            normalized = normalize_profile_name(v)
            return normalized
        except ValueError as e:
            raise ValueError(f"Invalid profile name: {e}") from e

    @staticmethod
    def _active_dotenv_keys(profile: str) -> tuple[str | None, list[str]]:
        """The active dotenv's name and its assignment keys, or (None, []).

        Mirrors ``settings_customise_sources``: ``.env.{profile}`` wins over
        ``.env``, and only the first existing file is ever read. Read once and
        handed to every guard below — the file is opened on each settings
        construction, so re-reading it per guard is pure waste.

        Parsed with python-dotenv itself, the grammar ``DotEnvSettingsSource``
        delegates to, so the guards see exactly the keys the loader will define.
        A hand-rolled line scan diverges in both directions and each direction
        is a real failure: it reads a quoted value's continuation line as its
        own binding (refusing startup over a key that is only value text), and
        it misses spellings dotenv accepts — ``export<TAB>KEY=…`` among them —
        which lets through the silent misconfiguration these guards exist to
        catch.
        """
        from dotenv import dotenv_values

        base = get_base_dir()
        for env_file in (base / f".env.{profile}", base / ".env"):
            if not env_file.exists():
                continue
            return env_file.name, list(dotenv_values(env_file, encoding="utf-8"))
        return None, []

    @staticmethod
    def _raise_on_ineffective_home_key(
        env_file_name: str | None, dotenv_keys: list[str]
    ) -> None:
        """Fail loudly if MONEYBIN_HOME is assigned in the active dotenv file.

        That assignment can never take effect: the dotenv is looked up *inside*
        the data directory it would be naming, so the home is already resolved
        by the time the file is read, and pydantic-settings drops the key under
        ``extra="ignore"``. Quietly using a different database than the one the
        operator wrote down is worth refusing to start over, so name the two
        routes that do work.
        """
        if env_file_name is None:
            return
        if not any(key.upper() == "MONEYBIN_HOME" for key in dotenv_keys):
            return
        raise ValueError(
            f"MONEYBIN_HOME is set in {env_file_name}, where it has no effect: "
            "MoneyBin looks for that file inside the data directory it would "
            "name. Set MONEYBIN_HOME as an environment variable, or pass "
            "`moneybin --home <path>`."
        )

    @staticmethod
    def _raise_on_deprecated_tabular_keys(
        env_file_name: str | None, dotenv_keys: list[str]
    ) -> None:
        """Fail loudly if retired ``MONEYBIN_DATA__TABULAR__*`` keys are set.

        Scans both ``os.environ`` and the active dotenv file (the same
        lookup ``settings_customise_sources`` uses for the live load) so
        operators on either configuration path get a clear migration
        message rather than silently falling back to defaults.

        Prefix matching is case-insensitive to mirror pydantic-settings'
        ``case_sensitive=False`` config — lowercase or mixed-case legacy
        keys still get absorbed by the loader, so the guard must catch
        them too.
        """
        offenders: list[str] = sorted(
            k for k in os.environ if k.upper().startswith(_LEGACY_TABULAR_PREFIX)
        )

        if env_file_name is not None:
            offenders.extend(
                f"{env_file_name}:{key}"
                for key in dotenv_keys
                if key.upper().startswith(_LEGACY_TABULAR_PREFIX)
            )

        if offenders:
            raise ValueError(
                "Deprecated env var(s) found: "
                f"{', '.join(offenders)}. Tabular provider settings moved "
                "to the MONEYBIN_PROVIDERS__TABULAR__* namespace. Rename "
                "each variable accordingly and re-run."
            )

    def __init__(self, **kwargs: Any):
        """Initialize settings with profile-based directory layout.

        Args:
            **kwargs: Additional configuration overrides
        """
        from moneybin.utils.user_config import normalize_profile_name

        # Get and normalize profile name BEFORE using it for paths
        # This ensures directories are created with normalized names
        raw_profile = kwargs.get("profile", "default")
        profile = normalize_profile_name(raw_profile)

        # Fail loudly on the retired tabular env-var namespace. Tabular
        # provider knobs moved from ``MONEYBIN_DATA__TABULAR__*`` to
        # ``MONEYBIN_PROVIDERS__TABULAR__*`` (Plan 1 of extension-contracts).
        # pydantic-settings silently ignores unknown env vars and unknown
        # dotenv keys (``extra="ignore"``), so this check scans both
        # ``os.environ`` and the active ``.env`` file (the same lookup the
        # settings_customise_sources hook uses) to catch operators on either
        # configuration path.
        env_file_name, dotenv_keys = self._active_dotenv_keys(profile)
        self._raise_on_deprecated_tabular_keys(env_file_name, dotenv_keys)

        # Refuse a MONEYBIN_HOME the dotenv can never deliver — see the method
        # docstring for why that file structurally cannot name its own home.
        self._raise_on_ineffective_home_key(env_file_name, dotenv_keys)

        # Update kwargs with normalized profile name
        kwargs["profile"] = profile

        super().__init__(**kwargs)

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: Any,
        env_settings: Any,
        dotenv_settings: Any,
        file_secret_settings: Any,
    ) -> tuple[Any, ...]:
        """Customize how settings are loaded to support profile-based env files.

        This method is called by Pydantic Settings to determine the order and
        sources of configuration loading.
        """
        # Get profile from init settings if provided
        # Pyright reports "Type of 'get' is partially unknown" because init_settings
        # from Pydantic doesn't have well-defined types in the stubs.
        init_dict = init_settings.init_kwargs if init_settings else {}
        profile = init_dict.get("profile", "dev")  # type: ignore[reportUnknownMemberType] — Pydantic init_settings has incomplete type stubs

        custom_dotenv = _profile_dotenv_source(settings_cls, cast(str, profile))

        profile_dir: Path = get_base_dir() / "profiles" / cast(str, profile)

        def profile_path_defaults() -> dict[str, Any]:
            """Provide profile paths after operator configuration sources."""
            return {
                "database": {
                    "path": profile_dir / "moneybin.duckdb",
                    "backup_path": profile_dir / "backups",
                    "temp_directory": profile_dir / "temp",
                },
                "data": {
                    "raw_data_path": profile_dir / "raw",
                    "temp_data_path": profile_dir / "temp",
                },
                "logging": {"log_file_path": profile_dir / "logs" / "moneybin.log"},
            }

        def profile_config() -> dict[str, Any]:
            """Provide values saved to the profile's config.yaml."""
            override = _profile_yaml_override.get()
            path = profile_dir / "config.yaml"
            if override is not None and override[0] == profile:
                return _validate_profile_config(settings_cls, path, override[1])
            return _load_profile_config(settings_cls, path)

        # Return sources in priority order: the first source wins.
        return (
            init_settings,
            env_settings,
            custom_dotenv,
            file_secret_settings,
            profile_config,
            profile_path_defaults,
        )

    model_config = SettingsConfigDict(
        # No default env_file: settings_customise_sources builds the real,
        # profile-aware dotenv source from get_base_dir(), so a CWD-relative
        # ".env" default is redundant — and pydantic stats/reads it eagerly at
        # construction, which breaks sandboxed runs that deny the repo-root .env
        # (PermissionError). See tests/moneybin/test_config_dotenv_isolation.py.
        env_file=None,
        env_file_encoding="utf-8",
        env_prefix="MONEYBIN_",
        env_nested_delimiter="__",
        case_sensitive=False,
        extra="ignore",  # Allow extra env vars that don't match our schema
        frozen=True,
        populate_by_name=True,
    )

    @field_validator("environment")
    @classmethod
    def validate_environment(cls, v: str) -> str:
        """Validate application environment."""
        if v == "production" and os.getenv("DEBUG", "").lower() in ("true", "1"):
            raise ValueError("DEBUG mode cannot be enabled in production")
        return v

    @property
    def profile_inbox_dir(self) -> Path:
        """Active profile's inbox parent: <inbox_root>/<profile>/."""
        return self.import_.inbox_root / self.profile

    @property
    def profile_exports_dir(self) -> Path:
        """Active profile's visible export directory."""
        return self.import_.inbox_root / self.profile / "exports"

    @property
    def profile_dir(self) -> Path:
        """Active profile's directory: <base>/profiles/<profile>/.

        Derived from the profile name (not the database path) so callers that
        need profile-scoped identity — e.g. the sync client's per-profile id —
        don't couple to where the DB file happens to live.
        """
        return get_base_dir() / "profiles" / self.profile


# Global settings - single instance for current profile
_current_settings: MoneyBinSettings | None = None


_current_profile: str | None = None


# Lazy profile resolver. Registered by the CLI entry point so that profile
# resolution (env → config.yaml → first-run wizard) happens only when a
# command actually needs settings — not eagerly in the parent callback.
# Without this, ``moneybin logs`` (a docker-style usage error) would fire
# the first-run wizard before Click ever surfaces the missing-arg error.
_profile_resolver: Callable[[], None] | None = None
_profile_resolution_pending: bool = False


def register_profile_resolver(fn: Callable[[], None] | None) -> None:
    """Register a callback that resolves and sets the current profile.

    The callback is invoked from ``get_settings()`` / ``get_current_profile()``
    when no profile is set yet, or when the name that is set was only a hint
    (see ``mark_profile_resolution_pending``). It must call
    ``set_current_profile(name)`` as a side effect (and may also do CLI-level
    setup like observability). Pass ``None`` to clear the registration (used
    by tests); either way the pending flag resets with the registration.
    """
    global _profile_resolver, _profile_resolution_pending
    _profile_resolver = fn
    _profile_resolution_pending = False


def mark_profile_resolution_pending() -> None:
    """Declare the active profile name a hint that still owes full resolution.

    A name and a *resolved* profile are different things. The CLI sets the
    name eagerly from ``--profile`` / ``MONEYBIN_PROFILE`` so that readers
    which deliberately skip the resolver — ``get_current_profile(
    auto_resolve=False)``, which opts out of the first-run wizard, not out of
    an explicitly-named profile — still see it. But resolution also checks the
    profile directory and re-initializes observability against that profile's
    log files, and neither had happened yet.

    Conflating the two meant the eager set satisfied the resolver's gate, so
    an explicit profile ran with no CLI log, no sqlmesh log, and every
    suppressed ``sqlmesh.*`` INFO record on stderr — the console denylist
    stands down when no log file exists to hold what it drops. Only the CLI
    knows its set was provisional, so only the CLI raises this flag.
    """
    global _profile_resolution_pending
    _profile_resolution_pending = True


def _maybe_resolve_profile() -> None:
    """Invoke the resolver when no profile is set, or one is set only as a hint."""
    global _profile_resolution_pending
    if _profile_resolver is None:
        return
    if _current_profile is not None and not _profile_resolution_pending:
        return
    # Cleared before the call so the resolver's own get_settings() — reached
    # through observability setup — does not recurse back into here.
    _profile_resolution_pending = False
    _profile_resolver()


def get_settings() -> MoneyBinSettings:
    """Get the settings instance for the current user profile.

    This function provides a singleton pattern for accessing configuration
    throughout the application. Settings are loaded once and cached for the
    current profile.

    Returns:
        MoneyBinSettings: The configuration instance for the current profile

    Raises:
        ValueError: If required configuration is missing or invalid

    Note:
        The profile is determined by _current_profile, which can be changed
        via set_current_profile(). Changing the profile invalidates the cache.
    """
    global _current_settings, _current_profile

    # Return cached settings if available
    if _current_settings is not None:
        return _current_settings

    _maybe_resolve_profile()

    if _current_profile is None:
        raise RuntimeError(
            "No profile set. Call set_current_profile() before get_settings()."
        )

    # Load and cache new settings for current profile
    try:
        settings = MoneyBinSettings(profile=_current_profile)
        _current_settings = settings
        return settings

    except Exception as e:
        raise ValueError(
            f"Configuration error for profile '{_current_profile}': {e}"
        ) from e


def set_current_profile(profile: str) -> None:
    """Set the current active user profile.

    Changing the profile invalidates the cached settings, forcing a reload
    on the next call to get_settings().

    Args:
        profile: User profile name (e.g., 'alice', 'bob', 'household')
                 Will be normalized to lowercase with hyphens

    Raises:
        ValueError: If profile name contains invalid characters
    """
    from moneybin.utils.user_config import normalize_profile_name

    global _current_profile, _current_settings

    if not profile:
        raise ValueError("Profile name cannot be empty")

    # Normalize profile name
    try:
        normalized = normalize_profile_name(profile)

        # Only invalidate cache if profile actually changed
        if _current_profile is None or normalized != _current_profile:
            _current_profile = normalized
            _current_settings = None  # Invalidate settings cache
            # Each profile has its own encryption key; clear the process-level
            # key cache so the next Database() open fetches the correct key.
            from moneybin.database import (
                # deferred: module-scope import would cycle
                invalidate_encryption_key_cache,
            )

            invalidate_encryption_key_cache()
    except ValueError as e:
        raise ValueError(f"Invalid profile name: {e}") from e


def clear_current_profile() -> None:
    """Unset the current profile, restoring the "not yet resolved" state.

    The counterpart to `set_current_profile`. Without it, a caller that must set a
    profile temporarily has no way to put the process back as it found it when
    nothing was set to begin with, and leaks its own choice into global state.
    """
    global _current_profile, _current_settings

    if _current_profile is None:
        return

    _current_profile = None
    _current_settings = None  # Invalidate settings cache
    # Each profile has its own encryption key; clear the process-level key cache so
    # the next Database() open fetches the correct one.
    # deferred: module-scope import would cycle
    from moneybin.database import invalidate_encryption_key_cache

    invalidate_encryption_key_cache()


def get_current_profile(*, auto_resolve: bool = True) -> str:
    """Get the current active user profile.

    Args:
        auto_resolve: When True (default), invoke the registered profile
            resolver if no profile has been set yet. Profile-management
            commands (``profile show``, ``profile set``) pass False to
            avoid triggering the first-run wizard during recovery flows.

    Returns:
        str: The current profile name (e.g., 'alice', 'bob', 'default')

    Raises:
        RuntimeError: If no profile is set and the resolver could not set one.
    """
    if auto_resolve:
        _maybe_resolve_profile()
    if _current_profile is None:
        raise RuntimeError(
            "No profile set. Call set_current_profile() before get_current_profile()."
        )
    return _current_profile


def get_settings_for_profile(profile: str) -> MoneyBinSettings:
    """Get settings for a specific user profile.

    This is a convenience function that switches to the specified profile
    and returns its settings. The profile change persists after this call.

    Args:
        profile: User profile name (e.g., 'alice', 'bob', 'household')
                 Will be normalized to lowercase with hyphens

    Returns:
        MoneyBinSettings: The configuration instance for the specified profile

    Raises:
        ValueError: If required configuration is missing or invalid

    Note:
        This function changes the current profile via set_current_profile().
        If you need the current profile to remain unchanged, consider saving
        it first and restoring it after.
    """
    if not profile:
        raise ValueError("Profile name cannot be empty")

    # Switch to the requested profile
    try:
        set_current_profile(profile)
        return get_settings()
    except ValueError as e:
        raise ValueError(f"Invalid profile name: {e}") from e


def reload_settings(profile: str | None = None) -> MoneyBinSettings:
    """Reload settings from environment variables.

    This function forces a reload of the configuration, useful for testing
    or when environment variables change at runtime.

    Args:
        profile: Profile to reload. If None, reloads current profile.
                 If specified and different from current, switches to that profile.

    Returns:
        MoneyBinSettings: The reloaded configuration instance
    """
    global _current_settings, _current_profile

    # If profile specified, switch to it (which invalidates cache)
    if profile is not None and (
        _current_profile is None or profile != _current_profile
    ):
        set_current_profile(profile)
    else:
        # Just invalidate current cache to force reload
        _current_settings = None

    return get_settings()


def clear_settings_cache() -> None:
    """Clear cached settings and reset profile to None.

    This function is primarily for testing to ensure clean state between tests.
    It clears the cached settings and resets the current profile.
    """
    global _current_settings, _current_profile

    _current_settings = None
    _current_profile = None


# Convenience functions for common configuration access
def get_database_path() -> Path:
    """Get the configured database path for the current profile.

    Returns:
        Path: The database path
    """
    return get_settings().database.path


def get_raw_data_path() -> Path:
    """Get the configured raw data path for the current profile.

    Returns:
        Path: The raw data path
    """
    return get_settings().data.raw_data_path

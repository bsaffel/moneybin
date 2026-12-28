"""One ephemeral browser handoff per worker, with no grant or unlock authority."""

import secrets
import time
from dataclasses import dataclass
from hashlib import sha256

from starlette.requests import Request
from starlette.responses import Response

from moneybin.services.remote_access.control import valid_pairing_value

PAIR_PATH = "/setup/pair"
_COOKIE = "__Host-MoneyBinPair"
_PROOF_SECONDS = 60


def fingerprint(value: str) -> str:
    """Keep only a digest of each bearer value."""
    return sha256(value.encode()).hexdigest()


@dataclass(repr=False)
class BrowserPairing:
    """Hold digests only, bounded by wall and monotonic deadlines."""

    attempt_hash: str
    origin: str
    host: str
    proof_hash: str | None
    last_wall: float
    deadline: float
    monotonic_deadline: float
    cookie_hash: str | None = None
    claimed: bool = False

    @classmethod
    def issue(
        cls, attempt: str, origin: str, host: str, lifetime: int
    ) -> tuple["BrowserPairing", str]:
        """Mint a one-use proof for the initiating wizard origin."""
        proof = secrets.token_urlsafe(32)
        wall = time.time()
        seconds = min(_PROOF_SECONDS, lifetime)
        return cls(
            fingerprint(attempt),
            origin,
            host,
            fingerprint(proof),
            wall,
            wall + seconds,
            time.monotonic() + seconds,
        ), proof

    def current(self) -> bool:
        """Fail permanently on expiry or wall-clock rollback."""
        wall = time.time()
        if not (
            self.last_wall <= wall < self.deadline
            and time.monotonic() < self.monotonic_deadline
        ):
            self.monotonic_deadline = float("-inf")
            return False
        self.last_wall = wall
        return True

    def matches(self, request: Request) -> bool:
        """Reject ambiguous cookie values and foreign hosts."""
        if not self.cookie_hash or request.headers.getlist("host") != [self.host]:
            return False
        cookies = [
            item.strip().partition("=")[2]
            for header in request.headers.getlist("cookie")
            for item in header.split(";")
            if item.strip().partition("=")[0].strip() == _COOKIE
        ]
        return (
            len(cookies) == 1
            and valid_pairing_value(cookies[0])
            and secrets.compare_digest(self.cookie_hash, fingerprint(cookies[0]))
        )

    def exchange(self, request: Request, body: bytes, lifetime: int) -> Response | None:
        """Exchange only a canonical browser form for a short-lived cookie."""
        if (
            not self.current()
            or self.proof_hash is None
            or request.method != "POST"
            or request.scope.get("raw_path") != PAIR_PATH.encode()
            or request.scope.get("query_string")
            or request.headers.getlist("host") != [self.host]
            or request.headers.getlist("origin") != [self.origin]
            or request.headers.getlist("content-type")
            != ["application/x-www-form-urlencoded"]
            or len(body) != 49
            or not body.startswith(b"proof=")
            or not body.isascii()
        ):
            return None
        proof = body[6:].decode("ascii")
        if not valid_pairing_value(proof) or not secrets.compare_digest(
            self.proof_hash, fingerprint(proof)
        ):
            return None
        self.proof_hash = None
        cookie = secrets.token_urlsafe(32)
        self.cookie_hash = fingerprint(cookie)
        self.deadline = self.last_wall + lifetime
        self.monotonic_deadline = time.monotonic() + lifetime
        response = Response(
            status_code=204,
            headers={
                "cache-control": "no-store",
                "referrer-policy": "no-referrer",
                "content-security-policy": "default-src 'none'; frame-ancestors 'none'",
            },
        )
        response.set_cookie(
            _COOKIE,
            cookie,
            secure=True,
            httponly=True,
            samesite="lax",
            path="/",
            max_age=lifetime,
        )
        return response

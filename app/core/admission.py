"""What the waiting room signs: places, tickets and admission tokens (ADR-0007).

All three come from one secret, `ADMISSION_SECRET`, which every API container must share. Each use
has a key of its own, so one kind of signature can never pass for another.

- place: where a buyer stands among those who came before the sale started. Looks random, is always
  the same for the same buyer and sale, and cannot be calculated without the secret.
- ticket: proves a place. Redis may lose the queue; the ticket brings the place back.
- token: proves the admission, for one sale and one buyer, until a time.
"""

import hashlib
import hmac
import re
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import Enum

import jwt

MIN_SECRET_BYTES = 32
_EARLY = "e"
_TICKET = re.compile(r"(e|[0-9]{1,16})\.([0-9a-f]{32})")
_ALGORITHM = "HS256"
_AUDIENCE = "flashguard-admission"


class Token(Enum):
    VALID = "valid"  # signed by us for this sale and buyer; `expires_at` says until when
    INVALID = "invalid"  # missing, forged, or somebody else's


@dataclass(frozen=True, slots=True)
class CheckedToken:
    state: Token
    expires_at: datetime | None = None


class AdmissionKeys:
    def __init__(self, secret: str) -> None:
        if len(secret.encode()) < MIN_SECRET_BYTES:
            # Never say what it is.
            raise ValueError(f"ADMISSION_SECRET must have at least {MIN_SECRET_BYTES} bytes")
        self._places, self._tickets, self._tokens = (
            hmac.new(secret.encode(), purpose, hashlib.sha256).digest()
            for purpose in (b"place", b"ticket", b"token")
        )

    def early_place(self, sale_id: uuid.UUID, customer_id: str) -> float:
        """From 0 to 1, before every place given after the start."""
        digest = _sign(self._places, sale_id, customer_id)
        return (int.from_bytes(digest[:8]) >> 11) / 2**53  # as many bits as a float can hold

    def ticket(self, sale_id: uuid.UUID, customer_id: str, arrived_us: int | None) -> str:
        """`arrived_us`: None for whoever came before the start. The ticket then does not show the
        place, so nobody can compare customer ids before it matters."""
        place = _EARLY if arrived_us is None else str(arrived_us)
        return f"{place}.{_sign(self._tickets, sale_id, customer_id, place).hex()[:32]}"

    def place_on_ticket(self, ticket: str, sale_id: uuid.UUID, customer_id: str) -> float | None:
        """None if we did not sign this ticket for this sale and buyer."""
        match = _TICKET.fullmatch(ticket)
        if match is None:
            return None
        place, signature = match.groups()
        expected = _sign(self._tickets, sale_id, customer_id, place).hex()[:32]
        if not hmac.compare_digest(signature, expected):
            return None
        return self.early_place(sale_id, customer_id) if place == _EARLY else float(place)

    def token(self, sale_id: uuid.UUID, customer_id: str, expires_at: datetime) -> str:
        claims = {
            "aud": _AUDIENCE,
            "sale": str(sale_id),
            "sub": customer_id,
            "exp": int(expires_at.timestamp()),
        }
        return jwt.encode(claims, self._tokens, algorithm=_ALGORITHM)

    def check_token(self, token: str | None, sale_id: uuid.UUID, customer_id: str) -> CheckedToken:
        """Not whether it has expired: Postgres's clock decides that, not this process's."""
        if token is None:
            return CheckedToken(Token.INVALID)
        try:
            claims = jwt.decode(
                token,
                self._tokens,
                algorithms=[_ALGORITHM],  # never what the token itself says
                audience=_AUDIENCE,
                options={"require": ["exp", "sub", "sale", "aud"], "verify_exp": False},
            )
            expires_at = datetime.fromtimestamp(claims["exp"], UTC)
        except (jwt.InvalidTokenError, ValueError, TypeError, OverflowError):
            return CheckedToken(Token.INVALID)
        if (claims["sale"], claims["sub"]) != (str(sale_id), customer_id):
            return CheckedToken(Token.INVALID)
        return CheckedToken(Token.VALID, expires_at)


def _sign(key: bytes, sale_id: uuid.UUID, customer_id: str, place: str = "") -> bytes:
    # None of the parts can contain "|", so two different sets never give the same text.
    return hmac.new(key, f"{sale_id}|{customer_id}|{place}".encode(), hashlib.sha256).digest()

import json
import secrets
import statistics
import uuid
from base64 import urlsafe_b64decode, urlsafe_b64encode
from datetime import UTC, datetime, timedelta

import jwt
import pytest
from pydantic import SecretStr, ValidationError

from app.config import Settings
from app.core.admission import AdmissionKeys, Token
from app.main import create_app
from app.services.waiting_room import (
    LONGEST_POLL_S,
    PAUSE_AFTER_LOSS,
    SHORTEST_POLL_S,
    poll_after_s,
)

SALE, OTHER_SALE = uuid.uuid4(), uuid.uuid4()
LATER = datetime.now(UTC).replace(microsecond=0) + timedelta(minutes=3)


@pytest.fixture
def keys() -> AdmissionKeys:
    return AdmissionKeys(secrets.token_urlsafe(48))


# --- Places ---


def test_early_places_are_a_fair_shuffle_that_stays_the_same(keys: AdmissionKeys) -> None:
    places = [keys.early_place(SALE, f"c{i}") for i in range(2000)]
    assert places == [keys.early_place(SALE, f"c{i}") for i in range(2000)]
    assert all(0 <= place < 1 for place in places)
    assert len(set(places)) == 2000
    assert 0.45 < statistics.mean(places) < 0.55
    # Neither the order of the ids nor another sale says anything about it.
    assert abs(statistics.correlation(range(2000), places)) < 0.1
    elsewhere = [keys.early_place(OTHER_SALE, f"c{i}") for i in range(2000)]
    assert abs(statistics.correlation(elsewhere, places)) < 0.1


def test_places_cannot_be_calculated_without_the_secret(keys: AdmissionKeys) -> None:
    guess = AdmissionKeys(secrets.token_urlsafe(48))
    mine = [keys.early_place(SALE, f"c{i}") for i in range(2000)]
    theirs = [guess.early_place(SALE, f"c{i}") for i in range(2000)]
    assert abs(statistics.correlation(mine, theirs)) < 0.1


def test_an_early_ticket_does_not_show_its_place(keys: AdmissionKeys) -> None:
    ticket = keys.ticket(SALE, "c", None)
    place, signature = ticket.split(".")
    assert place == "e"
    # Nor does the signature: it is made with another key.
    assert int(signature[:8], 16) / 2**32 != pytest.approx(keys.early_place(SALE, "c"), abs=1e-6)


# --- Tickets ---


def test_a_ticket_brings_back_its_place_only_for_its_owner(keys: AdmissionKeys) -> None:
    arrived = 1_790_000_000_123_456
    early, late = keys.ticket(SALE, "c", None), keys.ticket(SALE, "c", arrived)
    assert keys.place_on_ticket(early, SALE, "c") == keys.early_place(SALE, "c")
    assert keys.place_on_ticket(late, SALE, "c") == arrived
    signature = late.split(".")[1]
    for ticket, sale, customer in (
        (late, SALE, "d"),
        (late, OTHER_SALE, "c"),
        (f"{arrived - 1}.{signature}", SALE, "c"),  # a better place
        (f"e.{signature}", SALE, "c"),
        (late[:-1], SALE, "c"),
        (late + "0", SALE, "c"),
        ("", SALE, "c"),
        ("e.", SALE, "c"),
        (AdmissionKeys("x" * 40).ticket(SALE, "c", None), SALE, "c"),
    ):
        assert keys.place_on_ticket(ticket, sale, customer) is None


# --- Tokens ---


def test_a_token_is_for_one_sale_and_one_buyer(keys: AdmissionKeys) -> None:
    token = keys.token(SALE, "c", LATER)
    checked = keys.check_token(token, SALE, "c")
    assert (checked.state, checked.expires_at) == (Token.VALID, LATER)
    assert keys.check_token(token, SALE, "d").state is Token.INVALID
    assert keys.check_token(token, OTHER_SALE, "c").state is Token.INVALID


def test_an_expired_token_is_genuine_and_says_since_when(keys: AdmissionKeys) -> None:
    past = LATER - timedelta(days=1)
    checked = keys.check_token(keys.token(SALE, "c", past), SALE, "c")
    assert (checked.state, checked.expires_at) == (Token.VALID, past)


def test_forged_tokens_are_invalid(keys: AdmissionKeys) -> None:
    good = keys.token(SALE, "c", LATER)
    header, claims, signature = good.split(".")

    def part(value: dict[str, object]) -> str:
        return urlsafe_b64encode(json.dumps(value).encode()).decode().rstrip("=")

    fields = json.loads(urlsafe_b64decode(claims + "=="))
    longer = part({**fields, "exp": fields["exp"] + 9999})
    for forged in (
        None,
        "",
        "x",
        good + "x",
        f"{header}.{longer}.{signature}",
        f"{part({'alg': 'none', 'typ': 'JWT'})}.{claims}.",
        AdmissionKeys("x" * 40).token(SALE, "c", LATER),
        keys.ticket(SALE, "c", None),
    ):
        assert keys.check_token(forged, SALE, "c").state is Token.INVALID


@pytest.mark.parametrize("missing", ["exp", "sub", "sale", "aud"])
def test_a_token_without_all_claims_is_invalid(keys: AdmissionKeys, missing: str) -> None:
    claims = {
        "aud": "flashguard-admission", "sale": str(SALE), "sub": "c",
        "exp": int(LATER.timestamp()),
    }  # fmt: skip
    signed = jwt.encode(claims, keys._tokens, algorithm="HS256")
    assert keys.check_token(signed, SALE, "c").state is Token.VALID
    del claims[missing]
    signed = jwt.encode(claims, keys._tokens, algorithm="HS256")
    assert keys.check_token(signed, SALE, "c").state is Token.INVALID


# --- The secret ---


def test_there_is_no_default_secret() -> None:
    assert Settings(_env_file=None).admission_secret.get_secret_value() == ""
    assert Settings(_env_file=None).waiting_rooms is False


@pytest.mark.parametrize("secret", ["", "   ", "only-31-bytes-long-----------x"])
async def test_the_api_does_not_start_without_a_usable_secret(
    settings: Settings, secret: str
) -> None:
    update = {"waiting_rooms": True, "admission_secret": SecretStr(secret)}
    app = create_app(settings.model_copy(update=update))
    with pytest.raises(ValueError, match="ADMISSION_SECRET") as error:
        async with app.router.lifespan_context(app):
            pass
    if secret.strip():
        assert secret not in str(error.value)
    # Without waiting rooms it is not needed.
    app = create_app(settings.model_copy(update={**update, "waiting_rooms": False}))
    async with app.router.lifespan_context(app):
        pass


def test_errors_about_settings_do_not_show_them(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("ADMISSION_SECRET", "RAZORPAY_KEY_SECRET", "DATABASE_URL"):
        monkeypatch.setenv(name, "do-not-show-me")
    with pytest.raises(ValidationError) as error:
        Settings(_env_file=None)
    assert "do-not-show-me" not in str(error.value) + repr(error.value)
    assert "do-not-show-me" not in repr(SecretStr("do-not-show-me"))


# --- When to poll again ---


def test_no_answer_exceeds_the_pause_after_a_loss() -> None:
    """Otherwise somebody with an early place could come back too late."""
    waits = [
        poll_after_s(expected, start, pause, has_stock=stock)
        for expected in (0, 1, 5, 29, 31, 1000, 100_000)
        for start in (-10, 0, 1, 29, 31, 100_000)
        for pause in (-10, 0, 31)
        for stock in (True, False)
        for _ in range(20)
    ]
    assert min(waits) >= SHORTEST_POLL_S and max(waits) <= LONGEST_POLL_S
    assert PAUSE_AFTER_LOSS.total_seconds() > LONGEST_POLL_S


def test_buyers_come_when_it_is_their_turn() -> None:
    assert 10 <= poll_after_s(10, -5, 0, has_stock=True) <= 11
    assert 15 <= poll_after_s(10, 5, 0, has_stock=True) <= 16  # five seconds before the start
    assert poll_after_s(0, -5, 0, has_stock=True) == SHORTEST_POLL_S
    assert poll_after_s(0, -5, 0, has_stock=False) == 5
    # Far from the start the place does not show.
    assert all(24 <= poll_after_s(e, 60, 0, has_stock=True) <= 30 for e in (0, 5, 5000))

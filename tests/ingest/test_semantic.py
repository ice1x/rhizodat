"""Semantic column types at import: what a column means, as a hint.

A CRM export holds emails, phone numbers, IBANs, ids, country and currency
codes next to free text. The rules (regexes, the IBAN checksum, the ISO code
lists) name each column's meaning with the share of values that match, flag
personal data, and change nothing: a hint is only reported.
"""

from pathlib import Path

import pytest
from faker import Faker

from rhizodat.ingest import infer_schema
from rhizodat.ingest.semantic import (
    COUNTRIES_ALPHA2,
    COUNTRIES_ALPHA3,
    CURRENCIES,
    CURRENCIES_WITHDRAWN,
    SemanticHint,
    detect,
    semantic_hints,
)


def values(faker: Faker, make: str, n: int = 200) -> list[str]:
    return [str(getattr(faker, make)()) for _ in range(n)]


@pytest.mark.parametrize(
    ("make", "kind", "personal"),
    [
        ("email", "email", True),
        ("company_email", "email", True),
        ("iban", "iban", True),
        ("uuid4", "uuid", False),
        ("country_code", "country_code", False),
    ],
)
def test_each_kind_is_detected(faker: Faker, make: str, kind: str, personal: bool) -> None:
    found = detect(values(faker, make))
    assert found is not None, make
    assert (found.kind, found.confidence, found.personal) == (kind, 1.0, personal)


def test_phone_numbers_in_their_written_forms(faker: Faker) -> None:
    us = Faker("en_US")
    us.seed_instance(1)
    gb = Faker("en_GB")
    gb.seed_instance(2)
    numbers = [us.phone_number() for _ in range(100)] + [gb.phone_number() for _ in range(100)]
    numbers += [f"+{faker.msisdn()}" for _ in range(100)]
    found = detect(numbers)
    assert found is not None
    assert (found.kind, found.personal) == ("phone", True)
    assert found.confidence >= 0.9, found


def test_alpha3_country_codes(faker: Faker) -> None:
    found = detect([faker.country_code(representation="alpha-3") for _ in range(200)])
    assert found is not None
    assert found.kind == "country_code"


# Codes faker draws that ISO 4217 never assigned: local names (Guernsey, Isle of
# Man and Jersey pounds, the Tuvaluan dollar, the Seborga luigino) and NIS for ILS.
NOT_ISO_CURRENCIES = {"GGP", "IMP", "JEP", "NIS", "SPL", "TVD"}


def test_the_iso_lists_cover_what_faker_draws(faker: Faker) -> None:
    assert len(COUNTRIES_ALPHA2) == len(COUNTRIES_ALPHA3) == 249
    assert not CURRENCIES & CURRENCIES_WITHDRAWN
    drawn = set()
    for _ in range(2000):
        assert faker.country_code() in COUNTRIES_ALPHA2
        assert faker.country_code(representation="alpha-3") in COUNTRIES_ALPHA3
        drawn.add(faker.currency_code())
    assert drawn - CURRENCIES - CURRENCIES_WITHDRAWN == NOT_ISO_CURRENCIES


def test_currency_codes_current_and_withdrawn(faker: Faker) -> None:
    codes = [c for c in (faker.currency_code() for _ in range(300)) if c not in NOT_ISO_CURRENCIES]
    found = detect(codes)
    assert found is not None
    assert (found.kind, found.confidence, found.personal) == ("currency_code", 1.0, False)
    assert "HRK" in CURRENCIES_WITHDRAWN, "kuna data from before 2023 is still currency"


def test_an_iban_needs_its_checksum(faker: Faker) -> None:
    ibans = values(faker, "iban", 50)
    # change one check digit: the mod-97 checksum no longer holds
    broken = [f"{i[:2]}{(int(i[2:4]) + 1) % 100:02}{i[4:]}" for i in ibans]
    found = detect(broken)
    assert found is None or found.kind != "iban"


def test_most_values_must_match(faker: Faker) -> None:
    mostly = values(faker, "email", 95) + [faker.word() for _ in range(5)]
    found = detect(mostly)
    assert found is not None
    assert (found.kind, found.confidence, found.checked) == ("email", 0.95, 100)

    half = values(faker, "email", 50) + [faker.word() for _ in range(50)]
    assert detect(half) is None


def test_text_names_and_numbers_have_no_meaning(faker: Faker) -> None:
    assert detect([faker.sentence() for _ in range(100)]) is None
    assert detect([faker.name() for _ in range(100)]) is None
    # order numbers are not phone numbers: no separator, no leading +
    assert detect([str(faker.random_int(10_000_000, 99_999_999)) for _ in range(100)]) is None
    # dates are digits and separators, not phone numbers
    assert detect([faker.date() for _ in range(50)]) is None
    assert detect([faker.date_object().strftime("%d.%m.%Y") for _ in range(50)]) is None
    assert detect([faker.date_object().strftime("%m/%d/%Y") for _ in range(50)]) is None
    # lower-case words that happen to be codes ("it", "no") are not countries
    assert detect(["it", "no", "is", "be", "me", "my", "in", "at", "by", "do"] * 10) is None


def test_missing_values_do_not_count(faker: Faker) -> None:
    found = detect([*values(faker, "email", 20), None, "", "  "])
    assert found is not None
    assert (found.confidence, found.checked) == (1.0, 20)
    assert detect([None, "", "a@b.co"]) is None, "too few values to tell"


def test_hints_for_a_file(tmp_path: Path, faker: Faker) -> None:
    source = tmp_path / "customers.csv"
    rows = ["id,name,email,phone,iban,country,currency,joined,note"]
    for i in range(60):
        rows.append(
            ",".join(
                [
                    str(i),
                    faker.name(),
                    faker.email(),
                    f"+{faker.msisdn()}",
                    faker.iban(),
                    faker.country_code(),
                    faker.currency_code(),
                    faker.date_between("-2y").isoformat(),
                    faker.word(),
                ]
            )
        )
    source.write_text("\n".join(rows) + "\n")
    hints = semantic_hints(source, infer_schema(source))
    assert {h.column: h.kind for h in hints} == {
        "email": "email",
        "phone": "phone",
        "iban": "iban",
        "country": "country_code",
        "currency": "currency_code",
    }
    assert [h.column for h in hints if h.personal] == ["email", "phone", "iban"]
    assert all(h.source == "rules" and h.checked == 60 for h in hints)


def test_a_hint_says_why() -> None:
    hint = SemanticHint("contact", "email", 0.97, 100, True, "rules")
    assert hint.describe() == "email (97% of 100 values, rules), personal data"


def test_hints_read_only_the_first_rows_and_only_text(tmp_path: Path, faker: Faker) -> None:
    numbers = tmp_path / "numbers.csv"
    numbers.write_text("a,b\n" + "".join(f"{i},{i * 2}\n" for i in range(20)))
    assert semantic_hints(numbers, infer_schema(numbers)) == ()

    # emails first, then junk: the first 50 rows are all the hint sees
    mixed = tmp_path / "mixed.csv"
    lines = [faker.email() for _ in range(50)] + [faker.word() for _ in range(150)]
    mixed.write_text("contact\n" + "\n".join(lines) + "\n")
    [hint] = semantic_hints(mixed, infer_schema(mixed), rows=50)
    assert (hint.kind, hint.checked) == ("email", 50)
    assert semantic_hints(mixed, infer_schema(mixed)) == ()

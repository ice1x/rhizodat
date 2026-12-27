"""Semantic column types at import: what a text column means, as a hint.

Import infers a column's logical type (``string``, ``int64`` ...), not what it
holds. The rules here name that for text columns: an email, a phone number,
an IBAN (with its mod-97 checksum), a UUID, an ISO 3166-1 country code or an
ISO 4217 currency code. A column gets a hint when at least
:data:`MIN_CONFIDENCE` of its non-empty values match one kind; the confidence is
that share. Emails, phone numbers and IBANs are personal data, flagged so they
do not land in a lake unnoticed. A hint is only reported: nothing is blocked or
changed, and each records what produced it (``rules``).
"""

import re
import uuid
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from rhizodat.ingest.schema import TableSchema

if TYPE_CHECKING:
    from rhizodat.ingest.semantic_model import SemanticModel

__all__ = [
    "COUNTRIES_ALPHA2",
    "COUNTRIES_ALPHA3",
    "CURRENCIES",
    "CURRENCIES_WITHDRAWN",
    "MIN_CONFIDENCE",
    "SemanticHint",
    "SemanticKind",
    "detect",
    "semantic_hints",
]

SemanticKind = Literal["email", "phone", "iban", "uuid", "country_code", "currency_code"]

MIN_CONFIDENCE = 0.9
"""The share of a column's values that must match a kind for a hint."""

MIN_VALUES = 5
"""Fewer non-empty values than this tell nothing."""

SAMPLE_ROWS = 1000
"""Rows read per file for hints."""

PERSONAL: frozenset[SemanticKind] = frozenset({"email", "phone", "iban"})


def _codes(table: str) -> list[str]:
    """The codes of a table written as whitespace-separated words."""
    return table.split()


# ISO 3166-1: every officially assigned code, alpha-2 with its alpha-3.
_COUNTRIES = _codes("""
AD AND AE ARE AF AFG AG ATG AI AIA AL ALB AM ARM AO AGO AQ ATA AR ARG AS ASM AT AUT
AU AUS AW ABW AX ALA AZ AZE BA BIH BB BRB BD BGD BE BEL BF BFA BG BGR BH BHR BI BDI
BJ BEN BL BLM BM BMU BN BRN BO BOL BQ BES BR BRA BS BHS BT BTN BV BVT BW BWA BY BLR
BZ BLZ CA CAN CC CCK CD COD CF CAF CG COG CH CHE CI CIV CK COK CL CHL CM CMR CN CHN
CO COL CR CRI CU CUB CV CPV CW CUW CX CXR CY CYP CZ CZE DE DEU DJ DJI DK DNK DM DMA
DO DOM DZ DZA EC ECU EE EST EG EGY EH ESH ER ERI ES ESP ET ETH FI FIN FJ FJI FK FLK
FM FSM FO FRO FR FRA GA GAB GB GBR GD GRD GE GEO GF GUF GG GGY GH GHA GI GIB GL GRL
GM GMB GN GIN GP GLP GQ GNQ GR GRC GS SGS GT GTM GU GUM GW GNB GY GUY HK HKG HM HMD
HN HND HR HRV HT HTI HU HUN ID IDN IE IRL IL ISR IM IMN IN IND IO IOT IQ IRQ IR IRN
IS ISL IT ITA JE JEY JM JAM JO JOR JP JPN KE KEN KG KGZ KH KHM KI KIR KM COM KN KNA
KP PRK KR KOR KW KWT KY CYM KZ KAZ LA LAO LB LBN LC LCA LI LIE LK LKA LR LBR LS LSO
LT LTU LU LUX LV LVA LY LBY MA MAR MC MCO MD MDA ME MNE MF MAF MG MDG MH MHL MK MKD
ML MLI MM MMR MN MNG MO MAC MP MNP MQ MTQ MR MRT MS MSR MT MLT MU MUS MV MDV MW MWI
MX MEX MY MYS MZ MOZ NA NAM NC NCL NE NER NF NFK NG NGA NI NIC NL NLD NO NOR NP NPL
NR NRU NU NIU NZ NZL OM OMN PA PAN PE PER PF PYF PG PNG PH PHL PK PAK PL POL PM SPM
PN PCN PR PRI PS PSE PT PRT PW PLW PY PRY QA QAT RE REU RO ROU RS SRB RU RUS RW RWA
SA SAU SB SLB SC SYC SD SDN SE SWE SG SGP SH SHN SI SVN SJ SJM SK SVK SL SLE SM SMR
SN SEN SO SOM SR SUR SS SSD ST STP SV SLV SX SXM SY SYR SZ SWZ TC TCA TD TCD TF ATF
TG TGO TH THA TJ TJK TK TKL TL TLS TM TKM TN TUN TO TON TR TUR TT TTO TV TUV TW TWN
TZ TZA UA UKR UG UGA UM UMI US USA UY URY UZ UZB VA VAT VC VCT VE VEN VG VGB VI VIR
VN VNM VU VUT WF WLF WS WSM YE YEM YT MYT ZA ZAF ZM ZMB ZW ZWE
""")
COUNTRIES_ALPHA2 = frozenset(_COUNTRIES[0::2])
COUNTRIES_ALPHA3 = frozenset(_COUNTRIES[1::2])

# ISO 4217: the active codes, funds and precious metals included.
CURRENCIES = frozenset(
    _codes("""
AED AFN ALL AMD ANG AOA ARS AUD AWG AZN BAM BBD BDT BGN BHD BIF BMD BND BOB BOV BRL
BSD BTN BWP BYN BZD CAD CDF CHE CHF CHW CLF CLP CNY COP COU CRC CUC CUP CVE CZK DJF
DKK DOP DZD EGP ERN ETB EUR FJD FKP GBP GEL GHS GIP GMD GNF GTQ GYD HKD HNL HTG HUF
IDR ILS INR IQD IRR ISK JMD JOD JPY KES KGS KHR KMF KPW KRW KWD KYD KZT LAK LBP LKR
LRD LSL LYD MAD MDL MGA MKD MMK MNT MOP MRU MUR MVR MWK MXN MXV MYR MZN NAD NGN NIO
NOK NPR NZD OMR PAB PEN PGK PHP PKR PLN PYG QAR RON RSD RUB RWF SAR SBD SCR SDG SEK
SGD SHP SLE SLL SOS SRD SSP STN SVC SYP SZL THB TJS TMT TND TOP TRY TTD TWD TZS UAH
UGX USD USN UYI UYU UYW UZS VED VES VND VUV WST XAF XAG XAU XBA XBB XBC XBD XCD XDR
XOF XPD XPF XPT XSU XTS XUA XXX YER ZAR ZMW ZWG ZWL
""")
)
# ISO 4217 codes withdrawn since 1999, still found in older exports.
CURRENCIES_WITHDRAWN = frozenset(
    _codes("""
ADP ATS BEF BYR CYP DEM EEK ESP FIM FRF GRD HRK IEP ITL LTL LUF LVL MRO MTL NLG PTE
SIT SKK STD VEB VEF XEU ZMK ZWD ZWN ZWR
""")
)

_EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}")
_UUID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
_IBAN = re.compile(r"[A-Z]{2}[0-9]{2}[A-Z0-9]{11,30}")
_PHONE = re.compile(r"\+?[0-9(][0-9 ()./-]{5,22}[0-9]")
_EXTENSION = re.compile(r"\s*(?:x|ext\.?)\s*[0-9]{1,6}$", re.IGNORECASE)
# dates are digits and separators too: 1982-11-14, 14.11.1982, 11/14/1982
_DATE = re.compile(r"[0-9]{4}[-./][0-9]{1,2}[-./][0-9]{1,2}|[0-9]{1,2}[-./][0-9]{1,2}[-./][0-9]{4}")


def _is_iban(value: str) -> bool:
    compact = value.replace(" ", "")
    if not _IBAN.fullmatch(compact) or compact[:2] not in COUNTRIES_ALPHA2:
        return False
    moved = compact[4:] + compact[:4]
    digits = "".join(str(int(ch, 36)) for ch in moved)
    return int(digits) % 97 == 1


def _is_phone(value: str) -> bool:
    number = _EXTENSION.sub("", value)
    if not _PHONE.fullmatch(number) or _DATE.fullmatch(number):
        return False
    digits = sum(ch.isdigit() for ch in number)
    # a bare run of digits is as likely an order number: a phone number is
    # written with a +, separators, or the trunk prefix 0 of a national number
    written = number.startswith(("+", "0")) or any(ch in " ()-./" for ch in number)
    return written and 7 <= digits <= 15


def _is_uuid(value: str) -> bool:
    if not _UUID.fullmatch(value):
        return False
    uuid.UUID(value)
    return True


_RULES: tuple[tuple[SemanticKind, Callable[[str], bool]], ...] = (
    # most specific first: it wins a tie
    ("iban", _is_iban),
    ("uuid", _is_uuid),
    ("email", lambda v: _EMAIL.fullmatch(v) is not None),
    ("currency_code", lambda v: v in CURRENCIES or v in CURRENCIES_WITHDRAWN),
    ("country_code", lambda v: v in COUNTRIES_ALPHA2 or v in COUNTRIES_ALPHA3),
    ("phone", _is_phone),
)


@dataclass(frozen=True, slots=True)
class SemanticHint:
    """What a column seems to hold: a hint, never applied by itself."""

    column: str
    kind: SemanticKind
    confidence: float
    """The share of the values checked that match the kind."""
    checked: int
    """Non-empty values checked."""
    personal: bool
    """Personal data (an email, a phone number, an IBAN)."""
    source: str = "rules"
    """What produced the hint."""

    def describe(self) -> str:
        text = f"{self.kind} ({self.confidence:.0%} of {self.checked} values, {self.source})"
        return f"{text}, personal data" if self.personal else text


def detect(values: Iterable[object], column: str = "") -> SemanticHint | None:
    """The kind most of ``values`` match, if any; ``None`` and blanks are skipped."""
    texts = [v.strip() for v in values if isinstance(v, str) and v.strip()]
    if len(texts) < MIN_VALUES:
        return None
    # the kind most values match; on a tie, the earlier (more specific) rule
    hits, _, kind = max(
        (sum(1 for v in texts if rule(v)), -i, kind) for i, (kind, rule) in enumerate(_RULES)
    )
    confidence = hits / len(texts)
    if confidence < MIN_CONFIDENCE:
        return None
    return SemanticHint(column, kind, round(confidence, 4), len(texts), kind in PERSONAL)


def semantic_hints(
    source: str | Path,
    schema: TableSchema,
    *,
    rows: int = SAMPLE_ROWS,
    model: "SemanticModel | None" = None,
) -> tuple[SemanticHint, ...]:
    """Hints for the text columns of ``source``, from its first ``rows`` rows.

    With ``model`` (:mod:`rhizodat.ingest.semantic_model`), a column the rules
    name nothing gets the model's hint, if it is confident.
    """
    from rhizodat.ingest.sources import read_batches

    text = [c.name for c in schema.columns if c.type == "string"]
    if not text:
        return ()
    seen: dict[str, list[object]] = {name: [] for name in text}
    read = 0
    for batch in read_batches(source, schema):
        part = batch.slice(0, rows - read)
        for name in text:
            seen[name].extend(part.column(name).to_pylist())
        read += part.num_rows
        if read >= rows:
            break
    found = (
        detect(seen[name], name) or (model.predict(seen[name], name) if model else None)
        for name in text
    )
    return tuple(h for h in found if h is not None)

from __future__ import annotations

import logging
import math
import re
from dataclasses import dataclass, field
from typing import Any

from ontario_data.cache import CacheManager, InvalidQueryError, QuerySyntaxError
from ontario_data.staleness import parse_timestamp, staleness_from_timestamps

logger = logging.getLogger("ontario_data.validate_results")

# Regex for extracting table names from SQL — captures FROM and JOIN targets
_TABLE_RE = re.compile(r'(?:FROM|JOIN)\s+"([^"]+)"', re.IGNORECASE)

# --- Fact extraction regexes (applied sequentially) ---
_PERCENTAGE_RE = re.compile(r"(\d[\d,]*\.?\d*)\s*%")
_NUMBER_RE = re.compile(r"(?<![%\w])(\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+\.\d+|\d+)(?![%\w])")
_QUOTED_STRING_RE = re.compile(r"""["']([^"']+)["']""")

_MAX_CLAIM_LENGTH = 10_000


@dataclass(frozen=True, slots=True)
class ValidationResult:
    """Outcome of validating a claim against query results."""

    valid: bool | None
    summary: str
    steps: list[str] = field(default_factory=list)

    def __bool__(self):
        raise TypeError(
            "Do not use ValidationResult in a boolean context. "
            "Check .valid explicitly."
        )


@dataclass(frozen=True, slots=True)
class _ExtractedFact:
    """A single verifiable fact extracted from a claim string."""

    raw: str
    value: float | str
    kind: str  # "percentage", "integer", "float", or "string"
    decimals: int = 0  # decimal places the claim states (numbers only)

    @property
    def half_unit(self) -> float:
        """Half a unit in the last stated decimal place: 0.05 for "45.2",
        0.5 for "45". A claim is a rounded figure, so data within this
        distance rounds to what was claimed."""
        return 0.5 * 10 ** -self.decimals


def _decimals(number_text: str) -> int:
    """Count the decimal places written in a number ("1,234.50" -> 2)."""
    _, _, fraction = number_text.partition(".")
    return len(fraction)


def _extract_facts(claim: str) -> list[_ExtractedFact]:
    """Extract verifiable facts from a claim via three sequential regex passes.

    Each pass removes matched text to prevent double-extraction.
    """
    facts: list[_ExtractedFact] = []
    remaining = claim

    # Pass 1: Percentages
    for m in _PERCENTAGE_RE.finditer(remaining):
        raw_num = m.group(1).replace(",", "")
        facts.append(_ExtractedFact(
            raw=m.group(0), value=float(raw_num), kind="percentage", decimals=_decimals(raw_num),
        ))
    remaining = _PERCENTAGE_RE.sub("", remaining)

    # Pass 2: Remaining numbers
    for m in _NUMBER_RE.finditer(remaining):
        raw_num = m.group(1).replace(",", "")
        if "." in m.group(1):
            facts.append(_ExtractedFact(
                raw=m.group(1), value=float(raw_num), kind="float", decimals=_decimals(raw_num),
            ))
        else:
            facts.append(_ExtractedFact(raw=m.group(1), value=int(raw_num), kind="integer"))
    remaining = _NUMBER_RE.sub("", remaining)

    # Pass 3: Quoted strings
    for m in _QUOTED_STRING_RE.finditer(remaining):
        facts.append(_ExtractedFact(raw=m.group(0), value=m.group(1), kind="string"))

    return facts


def _normalize_string(s: str) -> str:
    """Case-insensitive, whitespace-normalized string comparison."""
    return " ".join(str(s).lower().split())


def _build_value_index(
    rows: list[dict[str, Any]],
) -> dict[str, set[str]]:
    """Build {normalized_value: set_of_column_names} from query results.

    Numeric values are keyed by their float representation.
    String values are keyed by their normalized form.
    """
    index: dict[str, set[str]] = {}
    for row in rows:
        for col_name, val in row.items():
            if val is None:
                continue
            # Index numeric values by their float repr
            try:
                fval = float(val)
                key = f"num:{fval}"
                index.setdefault(key, set()).add(col_name)
            except (ValueError, TypeError):
                pass
            # Index string values by normalized form
            sval = _normalize_string(val)
            if sval:
                key = f"str:{sval}"
                index.setdefault(key, set()).add(col_name)
    return index


# Relative slack for display rounding of large values (0.5%).
_REL_TOL = 0.005


def _lookup_number(
    value: float, index: dict[str, set[str]], is_integer: bool, abs_tol: float = 0.0
) -> tuple[bool, str | None]:
    """Look up a numeric value in the index. Returns (found, column_name).

    Integers must match exactly. Other numbers match within 0.5% of the value
    or within *abs_tol*, whichever is larger. abs_tol is the precision of the
    claim (see _ExtractedFact.half_unit), not a fixed amount: a flat 0.5 used
    to let "0.55" match 0.1 and "45.2%" (0.452 as a fraction) match 0.1.
    """
    for key, cols in index.items():
        if not key.startswith("num:"):
            continue
        data_val = float(key[4:])
        if is_integer:
            # Exact match for integers
            if data_val == value:
                return True, next(iter(cols))
        else:
            # Float tolerance per PEP 485
            if math.isclose(data_val, value, rel_tol=_REL_TOL, abs_tol=abs_tol):
                return True, next(iter(cols))
    return False, None


def _lookup_percentage(
    value: float, index: dict[str, set[str]], half_unit: float = 0.0
) -> tuple[bool, str | None]:
    """Look up a percentage in the index. Try both N and N/100.

    The tolerance is scaled with the value: half a unit of the claim's last
    decimal for N, and a hundredth of that for the N/100 fraction.
    """
    # Try the raw percentage value (e.g., 45.2)
    found, col = _lookup_number(value, index, is_integer=False, abs_tol=half_unit)
    if found:
        return True, col
    # Try as fraction (e.g., 0.452)
    found, col = _lookup_number(value / 100, index, is_integer=False, abs_tol=half_unit / 100)
    if found:
        return True, col
    return False, None


def _lookup_string(
    value: str, index: dict[str, set[str]]
) -> tuple[bool, str | None]:
    """Look up a string in the index (case-insensitive, whitespace-normalized)."""
    key = f"str:{_normalize_string(value)}"
    cols = index.get(key)
    if cols:
        return True, next(iter(cols))
    return False, None


def _check_claim_vs_results(
    sql: str, claim: str, cache: CacheManager
) -> tuple[bool | None, list[str]]:
    """Check 1: Verify claim facts against query results."""
    steps: list[str] = []

    # Execute SQL
    try:
        rows, fields = cache.query_with_meta(sql, max_rows=2000)
    except QuerySyntaxError as exc:
        # Not a verdict on the claim: the SQL itself is broken.
        steps.append(f"Query execution failed: {exc}")
        return None, steps
    except InvalidQueryError as exc:
        steps.append(f"SQL failed validation: {exc}")
        return False, steps
    except Exception as exc:
        logger.debug("Query execution failed", exc_info=True)
        steps.append(f"Query execution failed: {exc}")
        return None, steps

    steps.append(f"Query returned {len(rows)} rows with {len(fields)} columns.")

    if not rows:
        steps.append("Result set is empty — cannot verify claim against data.")
        return None, steps

    # Extract facts
    facts = _extract_facts(claim)
    if not facts:
        steps.append("No verifiable facts (numbers or quoted strings) found in claim.")
        return None, steps

    steps.append(f"Extracted {len(facts)} verifiable facts from claim.")

    # Build index and check each fact
    index = _build_value_index(rows)
    found_count = 0
    not_found_facts: list[_ExtractedFact] = []

    for fact in facts:
        if fact.kind == "percentage":
            ok, col = _lookup_percentage(fact.value, index, fact.half_unit)
        elif fact.kind == "integer":
            ok, col = _lookup_number(fact.value, index, is_integer=True)
        elif fact.kind == "float":
            ok, col = _lookup_number(fact.value, index, is_integer=False, abs_tol=fact.half_unit)
        else:  # string
            ok, col = _lookup_string(fact.value, index)

        if ok:
            found_count += 1
            steps.append(f"  {fact.raw} — found in column \"{col}\".")
        else:
            not_found_facts.append(fact)

    # Determine verdict
    if not not_found_facts:
        return True, steps

    # If some facts matched and unmatched are numbers, they may be derived
    for fact in not_found_facts:
        if found_count > 0 and fact.kind in ("percentage", "integer", "float"):
            steps.append(
                f"  {fact.raw} — not found in data; "
                f"possibly a derived or computed value."
            )
        else:
            steps.append(f"  {fact.raw} — not found in query results.")

    # If all unmatched facts are possibly derived (some others were found), unverifiable
    if found_count > 0 and all(
        f.kind in ("percentage", "integer", "float") for f in not_found_facts
    ):
        return None, steps

    return False, steps


def _check_data_currency(
    sql: str, cache: CacheManager, query_started_at: float
) -> tuple[bool | None, list[str]]:
    """Check 2: how current is the cached data the query ran against?

    Reports each table's download time and whether it is past its refresh
    window. This cannot tell whether the *source* has changed since the
    download; it only says how old the local copy is.

    Returns (True, steps) when every table is fresh, (False, steps) when the
    result cannot be vouched for (a table is stale, has no cache record, or
    was re-downloaded while validating), and (None, steps) when the SQL names
    no tables, so there is nothing to check.
    """
    steps: list[str] = []
    table_names = list(dict.fromkeys(_TABLE_RE.findall(sql)))

    if not table_names:
        steps.append("No table names found in SQL — data currency not checked.")
        return None, steps

    metadata_list = cache.get_tables_metadata(table_names)
    meta_by_table = {m["table_name"]: m for m in metadata_list}

    all_current = True
    for table in table_names:
        meta = meta_by_table.get(table)
        if meta is None:
            steps.append(
                f"Table \"{table}\" has no cache record (removed, or never downloaded) — "
                f"its age cannot be determined."
            )
            all_current = False
            continue

        # DuckDB returns TIMESTAMP as a naive datetime holding UTC;
        # parse_timestamp also accepts the stringified form.
        downloaded_at = parse_timestamp(meta.get("downloaded_at"))
        if downloaded_at is None:
            steps.append(f"Table \"{table}\" has no usable download timestamp — its age cannot be determined.")
            all_current = False
            continue

        staleness = staleness_from_timestamps(downloaded_at, parse_timestamp(meta.get("expires_at")))
        when = f"downloaded {downloaded_at:%Y-%m-%d %H:%M} UTC ({_format_age(staleness['age_hours'])} ago)"

        if downloaded_at.timestamp() > query_started_at:
            steps.append(
                f"Table \"{table}\" was re-downloaded while validating ({when}) — "
                f"re-run the full analysis."
            )
            all_current = False
        elif staleness["is_stale"]:
            steps.append(
                f"Table \"{table}\": {when} — **stale**, past its refresh window "
                f"(since {staleness['expires_at'][:16]} UTC). The source may have newer data: "
                f"run refresh_cache(resource_id=\"{meta['resource_id']}\") and validate again."
            )
            all_current = False
        else:
            steps.append(
                f"Table \"{table}\": {when} — fresh (refresh due {staleness['expires_at'][:16]} UTC). "
                f"This is the age of the local copy, not a check against the live source."
            )

    return all_current, steps


def _format_age(hours: float) -> str:
    if hours < 1:
        return "less than an hour"
    if hours < 48:
        return f"{hours:.0f} hour{'s' if round(hours) != 1 else ''}"
    return f"{hours / 24:.0f} days"


def validate(sql: str, claim: str, cache: CacheManager) -> ValidationResult:
    """Validate that a claim is supported by query results.

    Executes the SQL, extracts verifiable facts from the claim, and checks
    them against the actual data. Also reports how current the cached data is.
    """
    # Guard against oversized claims
    if len(claim) > _MAX_CLAIM_LENGTH:
        return ValidationResult(
            valid=None,
            summary="Claim too long to validate.",
            steps=[f"Claim length ({len(claim)}) exceeds maximum ({_MAX_CLAIM_LENGTH})."],
        )

    import time

    query_started_at = time.time()

    # Check 1: Claim vs query results
    claim_valid, claim_steps = _check_claim_vs_results(sql, claim, cache)

    # Check 2: Data currency (always runs)
    currency_ok, currency_steps = _check_data_currency(sql, cache, query_started_at)

    # Combine results
    all_steps = ["**Check 1 — Claim vs Query Results:**", *claim_steps]
    all_steps += ["", "**Check 2 — Data Currency:**", *currency_steps]

    # Overall verdict. A mismatch is a failure whatever the data's age. A
    # match only passes when the data behind it can be vouched for: numbers
    # that agree with a stale or untracked table are unverifiable, not right.
    if claim_valid is False:
        valid = False
        summary = "Claim does not match the query results."
        if currency_ok is False:
            summary += " The cached data is also stale or untracked (see Check 2)."
    elif claim_valid is True and currency_ok is False:
        valid = None
        summary = (
            "The claim matches the cached data, but that data is stale or untracked (see Check 2), "
            "so the claim cannot be confirmed as current. Refresh the data and validate again."
        )
    elif claim_valid is True:
        valid = True
        summary = (
            "All extracted facts match the query results. "
            "Always perform your own checks if this result will be used for a serious matter."
        )
    else:
        valid = None
        summary = "Could not fully verify the claim against the data."

    return ValidationResult(valid=valid, summary=summary, steps=all_steps)

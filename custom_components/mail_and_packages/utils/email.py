"""Email parsing and validation utilities for Mail and Packages."""

import asyncio
import email
import logging
import re
import time
from typing import Any

from aioimaplib import IMAP4_SSL
from voluptuous import Email, MultipleInvalid, Schema

from custom_components.mail_and_packages.const import SENSOR_DATA
from custom_components.mail_and_packages.utils.cache import EmailCache

from .imap import email_fetch

_LOGGER = logging.getLogger(__name__)

# Cap on concurrent FETCHes during a body scan. Most IMAP servers (Gmail,
# Yahoo, Proton, iCloud) tolerate this comfortably; larger values risk
# rate-limiting on iCloud.
_BODY_SCAN_CONCURRENCY = 8


async def gather_bounded(coros, concurrency: int = 8):
    """asyncio.gather with bounded concurrency.

    Wraps each awaitable so at most `concurrency` of them are in flight at
    once. Order of returned results matches `coros`. Use this to parallelise
    per-email FETCH loops in shippers without overwhelming the IMAP server.
    """
    sem = asyncio.Semaphore(concurrency)

    async def _bounded(coro):
        async with sem:
            return await coro

    return await asyncio.gather(*(_bounded(c) for c in coros))


async def parallel_fetch_rfc822(
    account,
    ids,
    cache: EmailCache | None = None,
    concurrency: int = 8,
):
    """Fetch RFC822 of each id in parallel; return list of (id, msg_parts).

    Order matches `ids`. On failure for an individual id, msg_parts is the
    empty list (callers iterate `for response_part in msg_parts`, so empty
    is a safe no-op). Uses BODY[] under the hood for iCloud automatically
    via email_fetch / cache.fetch.
    """
    async def _one(eid):
        try:
            if cache:
                res = await cache.fetch(eid, "(RFC822)")
            else:
                res = await email_fetch(account, eid, "(RFC822)")
            return (eid, res[1] if res else [])
        except Exception as err:  # noqa: BLE001
            _LOGGER.warning("Parallel fetch for %s failed: %s", eid, err)
            return (eid, [])

    return await gather_bounded([_one(i) for i in ids], concurrency)


def validate_email_address(email_address: str) -> bool:
    """Validate the format of an email address.

    Args:
        email_address (str): The email address to validate.

    Returns:
        bool: `True` if the email address is valid, `False` otherwise.

    """
    try:
        schema = Schema(Email())  # pylint: disable=no-value-for-parameter
        schema(email_address)
    except MultipleInvalid:
        _LOGGER.error("'%s' does not look like a valid email address", email_address)
        return False

    _LOGGER.debug("%s is a valid email address", email_address)

    return True


def generate_service_email_domains(amazon_fwds: list) -> set[str]:
    """Generate a set of service email domains from amazon domains and SENSOR_DATA.

    Returns:
        set[str]: A set of unique email domains.

    """
    domains = {fwd.split("@")[1] for fwd in amazon_fwds if "@" in fwd}
    for sensor in SENSOR_DATA.values():
        for address in sensor.get("email", []):
            if "@" not in address:
                continue
            domains.add(address.split("@")[1])
    return domains


def _match_patterns(
    text: str,
    patterns: list[re.Pattern],
    body_count: bool,
) -> tuple[int, int | None]:
    """Apply patterns to text and return occurrence count and extracted value.

    Returns:
        tuple[int, int | None]: (count_of_matches, extracted_value)

    """
    local_count = 0
    extracted_value = None

    for pattern in patterns:
        if body_count:
            if (found := pattern.search(text)) and len(found.groups()) > 0:
                _LOGGER.debug(
                    "Found (%s) in email result: %s",
                    pattern.pattern,
                    found.groups(),
                )
                extracted_value = int(found.group(1))
        elif (found := pattern.findall(text)) and len(found) > 0:
            _LOGGER.debug(
                "Found (%s) in email %s times.",
                pattern.pattern,
                len(found),
            )
            local_count += len(found)

    return local_count, extracted_value


async def _scan_email_for_text(
    account: type[IMAP4_SSL],
    email_id: str,
    patterns: list[re.Pattern],
    body_count: bool,
    cache: EmailCache | None = None,
) -> tuple[int, int | None]:
    """Scan a single email for terms.

    Returns:
        tuple[int, int | None]: (total_matches, last_extracted_value)

    """
    total_matches = 0
    last_value = None

    if cache:
        data = (await cache.fetch(email_id, "(RFC822)"))[1]
    else:
        data = (await email_fetch(account, email_id, "(RFC822)"))[1]
    for response_part in data:
        if not isinstance(response_part, (bytes, bytearray)):
            continue

        msg = email.message_from_bytes(response_part)

        for part in msg.walk():
            if part.get_content_type() not in ["text/html", "text/plain"]:
                continue

            email_msg = part.get_payload(decode=True)
            try:
                email_msg = email_msg.decode("utf-8", "ignore")
            except (AttributeError, UnicodeError):
                continue

            matches, value = _match_patterns(email_msg, patterns, body_count)
            total_matches += matches
            if value is not None:
                last_value = value

    return total_matches, last_value


async def find_text(
    sdata: Any,
    account: type[IMAP4_SSL],
    search_terms: list,
    body_count: bool,
    cache: EmailCache | None = None,
) -> int:
    """Filter for specific words in email.

    Scans every email ID in `sdata[0]` in parallel (bounded by
    `_BODY_SCAN_CONCURRENCY`) and aggregates either occurrence counts
    (body_count=False) or last-extracted value (body_count=True) — same
    semantics as the previous sequential implementation.
    """
    _LOGGER.debug("Searching for (%s) in (%s) emails", search_terms, len(sdata))
    mail_list = sdata[0].split()
    if not mail_list:
        return 0

    # Pre-compile regex patterns once
    patterns = [re.compile(rf"{term}") for term in search_terms]

    sem = asyncio.Semaphore(_BODY_SCAN_CONCURRENCY)

    async def _scan_bounded(eid):
        async with sem:
            return await _scan_email_for_text(
                account, eid, patterns, body_count, cache
            )

    started = time.monotonic()
    results = await asyncio.gather(*(_scan_bounded(eid) for eid in mail_list))
    elapsed_ms = int((time.monotonic() - started) * 1000)

    if body_count:
        # last-found-value wins; preserve original "last in mail_list" order
        count = 0
        for _matches, value in results:
            if value is not None:
                count = value
    else:
        count = sum(matches for matches, _value in results)

    _LOGGER.warning(
        "find_text: scanned %d emails in %d ms for %s, count=%d",
        len(mail_list),
        elapsed_ms,
        search_terms,
        count,
    )
    return count

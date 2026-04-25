"""IMAP connection and search utilities for Mail and Packages."""

import asyncio
import logging
import time

from aioimaplib import AUTH, IMAP4, IMAP4_SSL, NONAUTH, SELECTED, AioImapException
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.util import ssl

_LOGGER = logging.getLogger(__name__)

ICLOUD_HOST = "imap.mail.me.com"
PER_FETCH_TIMEOUT = 10  # seconds — bound a single FETCH so one stuck UID can't sink the update
HELLO_TIMEOUT = 15  # IMAP server greeting
LOGIN_TIMEOUT = 20  # AUTHENTICATE/LOGIN round-trip
LIST_TIMEOUT = 15  # LIST command
SELECT_TIMEOUT = 15  # SELECT command


async def _fetch_with_timeout(account: IMAP4_SSL, num_str: str, parts: str) -> tuple:
    """Run a single account.fetch() under a hard wall-clock cap."""
    try:
        return await asyncio.wait_for(
            account.fetch(num_str, parts), timeout=PER_FETCH_TIMEOUT
        )
    except asyncio.TimeoutError as err:
        _LOGGER.warning(
            "FETCH for %s timed out after %ss", num_str, PER_FETCH_TIMEOUT
        )
        raise AioImapException(f"FETCH timeout after {PER_FETCH_TIMEOUT}s") from err


class InvalidAuth(HomeAssistantError):
    """Raise exception for invalid credentials."""


async def login(
    hass: HomeAssistant,
    host: str,
    port: int,
    user: str,
    pwd: str,
    security: str,
    verify: bool = True,
    oauth_token: str | None = None,
) -> IMAP4_SSL | IMAP4:
    """Login to IMAP server asynchronously.

    Supports both password and OAuth2 (XOAUTH2) authentication.
    If oauth_token is provided, uses XOAUTH2 SASL mechanism.
    Otherwise falls back to standard LOGIN command.
    """
    ssl_context = (
        ssl.client_context(ssl.SSLCipherList.PYTHON_DEFAULT)
        if verify
        else ssl.create_no_verify_ssl_context()
    )
    if security == "SSL":
        account = IMAP4_SSL(host=host, port=port, ssl_context=ssl_context)
    else:
        account = IMAP4(host=host, port=port)
    _LOGGER.warning("IMAP: connect requested host=%s port=%s ssl=%s", host, port, security)

    started = time.monotonic()
    try:
        await asyncio.wait_for(
            account.wait_hello_from_server(), timeout=HELLO_TIMEOUT
        )
    except asyncio.TimeoutError as err:
        _LOGGER.error(
            "IMAP: server greeting (HELLO) from %s did not arrive within %ss",
            host, HELLO_TIMEOUT,
        )
        raise InvalidAuth from err
    _LOGGER.warning(
        "IMAP: HELLO received from %s in %d ms (state=%s)",
        host, int((time.monotonic() - started) * 1000), account.protocol.state,
    )

    if account.protocol.state == NONAUTH:
        login_started = time.monotonic()
        try:
            if oauth_token:
                await asyncio.wait_for(
                    account.xoauth2(user, oauth_token), timeout=LOGIN_TIMEOUT
                )
            else:
                await asyncio.wait_for(
                    account.login(user, pwd), timeout=LOGIN_TIMEOUT
                )
        except asyncio.TimeoutError as err:
            _LOGGER.error(
                "IMAP: LOGIN to %s did not complete within %ss (likely auth-rate-limit or invalid credentials)",
                host, LOGIN_TIMEOUT,
            )
            raise InvalidAuth from err
        except (AioImapException, OSError) as err:
            _LOGGER.error("Error logging in to IMAP Server: %s", err)
            raise InvalidAuth from err
        _LOGGER.warning(
            "IMAP: LOGIN to %s OK in %d ms (state=%s)",
            host, int((time.monotonic() - login_started) * 1000), account.protocol.state,
        )

    if account.protocol.state not in {AUTH, SELECTED}:
        _LOGGER.error("Error logging in to IMAP Server")
        raise InvalidAuth
    return account


async def selectfolder(account: IMAP4_SSL, folder: str) -> bool:
    """Select folder inside the mailbox asynchronously."""
    _LOGGER.warning("IMAP: selectfolder requested folder=%r host=%s", folder, account.host)
    # iCloud's LIST against "INBOX" with "*" enumerates the entire mailbox
    # tree and is unnecessary just to SELECT a known folder. account.select()
    # itself returns NO for missing folders, so the LIST is redundant.
    if account.host != ICLOUD_HOST:
        list_started = time.monotonic()
        try:
            await asyncio.wait_for(account.list(folder, "*"), timeout=LIST_TIMEOUT)
        except asyncio.TimeoutError:
            _LOGGER.error(
                "IMAP: LIST %s did not complete within %ss", folder, LIST_TIMEOUT
            )
            return False
        except (AioImapException, OSError) as err:
            _LOGGER.error("Error listing folder %s: %s", folder, err)
            return False
        _LOGGER.warning(
            "IMAP: LIST %s OK in %d ms",
            folder, int((time.monotonic() - list_started) * 1000),
        )

    select_started = time.monotonic()
    try:
        res = await asyncio.wait_for(account.select(folder), timeout=SELECT_TIMEOUT)
    except asyncio.TimeoutError:
        _LOGGER.error(
            "IMAP: SELECT %s did not complete within %ss", folder, SELECT_TIMEOUT
        )
        return False
    except (AioImapException, OSError) as err:
        _LOGGER.error("Error selecting folder %s: %s", folder, err)
        return False
    _LOGGER.warning(
        "IMAP: SELECT %s -> %s in %d ms",
        folder,
        getattr(res, "result", res),
        int((time.monotonic() - select_started) * 1000),
    )
    return True


def build_search(address: list, date: str, subject: str | list[str] = "") -> tuple:
    """Build IMAP search query.

    Return tuple of utf8 flag and search query.
    Non-ASCII characters are stripped from subject to ensure compatibility
    with servers that only support US-ASCII charset (e.g. Microsoft Exchange).
    IMAP SUBJECT performs substring matching, so stripping non-ASCII chars
    still matches the original subject (e.g. 'Livr' matches 'Livré').
    """
    the_date = f"SINCE {date}"
    imap_search = None
    addr_prefix = None
    email_list = None

    if not address:
        raise ValueError("address list must not be empty")

    if len(address) == 1:
        email_list = address[0]
    else:
        email_list = '" FROM "'.join(address)
        addr_prefix = " ".join(["OR"] * (len(address) - 1))

    # Build the FROM part with explicit parentheses for OR groups
    if addr_prefix is not None:
        from_part = f'({addr_prefix} FROM "{email_list}")'
    else:
        from_part = f'FROM "{email_list}"'

    # Handle multiple subjects
    if subject:
        if isinstance(subject, str):
            subjects = [subject]
        else:
            subjects = subject

        # Strip non-ASCII characters for IMAP server compatibility
        safe_subjects = [s.encode("ascii", "ignore").decode("ascii") for s in subjects]
        # Filter out empty subjects after stripping
        safe_subjects = [s for s in safe_subjects if s] if subjects else []

        if not safe_subjects:
            subject_part = ""
        elif len(safe_subjects) == 1:
            subject_part = f'SUBJECT "{safe_subjects[0]}"'
        else:
            subject_prefix = " ".join(["OR"] * (len(safe_subjects) - 1))
            subject_part = (
                f'({subject_prefix} SUBJECT "{'" SUBJECT "'.join(safe_subjects)}")'
            )

        if subject_part:
            imap_search = f"({from_part} {subject_part} {the_date})"
        else:
            imap_search = f"({from_part} {the_date})"
    else:
        imap_search = f"({from_part} {the_date})"

    _LOGGER.debug("DEBUG imap_search: %s", imap_search)

    return (False, imap_search)


async def email_search(
    account: IMAP4_SSL,
    address: list,
    date: str,
    subject: str | list[str] = "",
) -> tuple:
    """Search emails with from, subject, and date asynchronously.

    Always uses charset=None to avoid sending CHARSET in the IMAP SEARCH
    command, ensuring compatibility with servers like Microsoft Exchange
    that only support US-ASCII.

    If multiple subjects are provided, they are searched in batches of 10
    to keep the search query length safe.
    """
    if not isinstance(subject, list) or len(subject) <= 10:
        _unused, search = build_search(address, date, subject)
        started = time.monotonic()
        try:
            res = await account.search(search, charset=None)
        except (AioImapException, OSError) as err:
            _LOGGER.error("Error searching emails: %s", err)
            return ("BAD", str(err))
        else:
            count = len(res.lines[0].split()) if res.lines and res.lines[0] else 0
            _LOGGER.warning(
                "IMAP SEARCH completed in %d ms, %d match(es)",
                int((time.monotonic() - started) * 1000),
                count,
            )
            return (res.result, res.lines)

    # Batch subjects in groups of 10
    all_matched_ids = []
    started = time.monotonic()
    for i in range(0, len(subject), 10):
        batch = subject[i : i + 10]
        _unused, search = build_search(address, date, batch)
        try:
            res = await account.search(search, charset=None)
            if res.result == "OK" and res.lines[0]:
                all_matched_ids.extend(res.lines[0].split())
        except (AioImapException, OSError) as err:
            _LOGGER.error("Error searching emails batch: %s", err)

    # Deduplicate and return in same format as individual search
    unique_ids = list(dict.fromkeys(all_matched_ids))
    _LOGGER.warning(
        "IMAP SEARCH (batched %d subjects) completed in %d ms, %d unique match(es)",
        len(subject),
        int((time.monotonic() - started) * 1000),
        len(unique_ids),
    )
    return ("OK", [b" ".join(unique_ids)])


async def email_fetch(account: IMAP4_SSL, num, parts: str = "(RFC822)") -> tuple:
    """Download specified email for parsing asynchronously."""
    if account.host == ICLOUD_HOST:
        parts = "BODY[]"

    num_str = num.decode() if isinstance(num, bytes) else str(num)

    try:
        res = await _fetch_with_timeout(account, num_str, parts)
    except (AioImapException, OSError) as err:
        _LOGGER.error("Error fetching email %s: %s", num_str, err)
        return ("BAD", str(err))
    else:
        return (res.result, res.lines)


async def email_fetch_headers(account: IMAP4_SSL, num) -> tuple:
    """Download only the subject header of an email asynchronously."""
    num_str = num.decode() if isinstance(num, bytes) else str(num)

    try:
        res = await _fetch_with_timeout(
            account, num_str, "(BODY[HEADER.FIELDS (SUBJECT)])"
        )
    except (AioImapException, OSError) as err:
        _LOGGER.error("Error fetching email headers %s: %s", num_str, err)
        return ("BAD", str(err))
    else:
        return (res.result, res.lines)


async def email_fetch_text(account: IMAP4_SSL, num, parts: str = "(BODY[1])") -> tuple:
    """Download the specific part of the email body asynchronously."""
    if account.host == ICLOUD_HOST:
        parts = "BODY[]"

    num_str = num.decode() if isinstance(num, bytes) else str(num)

    try:
        res = await _fetch_with_timeout(account, num_str, parts)
    except (AioImapException, OSError) as err:
        _LOGGER.error("Error fetching email text %s: %s", num_str, err)
        return ("BAD", str(err))
    else:
        return (res.result, res.lines)


async def email_fetch_batch(
    account: IMAP4_SSL, nums: list[str | bytes], parts: str = "(RFC822)"
) -> tuple:
    """Download specified emails for parsing asynchronously in a batch."""
    if not nums:
        return ("OK", [])

    if account.host == ICLOUD_HOST:
        parts = "BODY[]"

    num_strs = [num.decode() if isinstance(num, bytes) else str(num) for num in nums]
    num_list_str = ",".join(num_strs)

    # Batch fetches scale with N; use per-message budget × N as the cap so a
    # large batch isn't unfairly killed by the per-fetch ceiling.
    batch_timeout = max(PER_FETCH_TIMEOUT, PER_FETCH_TIMEOUT * len(num_strs) // 4)

    try:
        res = await asyncio.wait_for(
            account.fetch(num_list_str, parts), timeout=batch_timeout
        )
    except asyncio.TimeoutError as err:
        _LOGGER.warning(
            "Batch FETCH for %d UIDs timed out after %ss",
            len(num_strs),
            batch_timeout,
        )
        return ("BAD", f"batch FETCH timeout after {batch_timeout}s")
    except (AioImapException, OSError) as err:
        _LOGGER.error("Error fetching emails batch %s: %s", num_list_str, err)
        return ("BAD", str(err))
    else:
        return (res.result, res.lines)


async def logout(account: IMAP4_SSL | IMAP4) -> None:
    """Logout from IMAP server asynchronously."""
    try:
        await account.logout()
    except (TimeoutError, AioImapException, OSError, asyncio.CancelledError) as err:
        _LOGGER.debug("Error logging out of IMAP Server: %s", err)

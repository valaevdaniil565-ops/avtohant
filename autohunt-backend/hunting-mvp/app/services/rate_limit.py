"""Login rate limiting (audit/PRIORITY.md, К1 backend).

There is no rate limiting anywhere in the project and app_users has no
attempt counter or lockout column, so password guessing against any known
email is unbounded. This adds a limiter keyed on IP+email combined: IP alone
lets one attacker spray guesses across every account from a single address
with each account getting a full budget, and email alone lets a botnet
spread the same account's guesses across many IPs -- combining both closes
both gaps without any schema changes.

Built directly on `limits` (the library slowapi wraps) rather than slowapi's
route-decorator + Request-based key_func, so the key can be computed from
the already-validated login payload instead of re-parsing the request body
inside a key function.
"""

from __future__ import annotations

import os

from limits import parse
from limits.storage import storage_from_string
from limits.strategies import FixedWindowRateLimiter

# In-process memory storage by default -- fine for a single backend process.
# If this is ever run as multiple worker processes/instances behind a load
# balancer, the limit is per-process unless RATE_LIMIT_STORAGE_URI is pointed
# at a shared backend, e.g. "redis://host:6379" (limits supports it out of
# the box; just needs the redis extra installed).
_storage = storage_from_string(os.getenv("RATE_LIMIT_STORAGE_URI", "memory://"))
_strategy = FixedWindowRateLimiter(_storage)

LOGIN_RATE_LIMIT = parse(os.getenv("LOGIN_RATE_LIMIT", "5/minute"))


def check_login_rate_limit(*, ip: str, email: str) -> bool:
    """Consume one attempt for this IP+email combo. Returns False if the
    combo is already over LOGIN_RATE_LIMIT for the current window (caller
    should reject the request), True if the attempt is allowed."""
    key = f"{str(ip or '').strip()}:{str(email or '').strip().lower()}"
    return _strategy.hit(LOGIN_RATE_LIMIT, key)

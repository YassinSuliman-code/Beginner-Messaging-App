import hashlib
import asyncio
import hmac
import secrets
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import DB.database as database


# Password hashing settings
HASH_ALGORITHM = "sha256"
PBKDF2_ITERATIONS = 600_000
SALT_LENGTH = 16  # 16 bytes = 32 hexadecimal characters


def hash_password(password):
    """Generate a random salt and return (password_hash, salt)."""

    if not isinstance(password, str) or not password:
        raise ValueError("Password must be a non-empty string.")

    # Generate a cryptographically secure random salt.
    salt = secrets.token_hex(SALT_LENGTH)

    # Convert the hexadecimal salt into bytes.
    salt_bytes = bytes.fromhex(salt)

    # Derive the password hash using PBKDF2.
    password_hash = hashlib.pbkdf2_hmac(
        HASH_ALGORITHM,
        password.encode("utf-8"),
        salt_bytes,
        PBKDF2_ITERATIONS
    ).hex()

    return password_hash, salt


def verify_password(password, salt, stored_hash):
    """Verify a password against its stored salt and hash."""

    if not isinstance(password, str):
        return False

    try:
        salt_bytes = bytes.fromhex(salt)

        # Recreate the hash using the original salt.
        calculated_hash = hashlib.pbkdf2_hmac(
            HASH_ALGORITHM,
            password.encode("utf-8"),
            salt_bytes,
            PBKDF2_ITERATIONS
        ).hex()

        # Compare hashes using a constant-time comparison.
        return hmac.compare_digest(calculated_hash, stored_hash)

    except (ValueError, TypeError):
        return False


def register_user(username, password):
    username = username.strip()

    # Validate username length
    if not 3 <= len(username) <= 20:
        raise ValueError("Username must be between 3 and 20 characters.")

    # Validate password length
    if len(password) < 8:
        raise ValueError("Password must be at least 8 characters long.")

    password_hash, salt = hash_password(password)

    return database.create_user(
        username,
        password_hash,
        salt
    )


def login_user(username, password):
    """Verify login credentials and return user info, or None."""

    user = database.get_user_by_username(username)

    if user is None:
        return None

    password_is_valid = verify_password(
        password,
        user["salt"],
        user["password_hash"]
    )

    if not password_is_valid:
        return None

    # Return only information needed by the application.
    return {
        "user_id": user["user_id"],
        "username": user["username"]
    }


# --------------------------------------------------------------------------
# Async versions for use inside the server's event loop.
#
# PBKDF2 with 600,000 iterations takes a few hundred milliseconds of pure CPU, and
# the database calls block too. Calling the plain functions above directly from an
# async handler would freeze every connected client during each login/registration.
# These wrappers run the same code in a worker thread instead. The plain versions
# stay as they are, so tests and scripts can still call them normally.
#
# Usage in an async handler:   user = await login_user_async(username, password)
# --------------------------------------------------------------------------
async def register_user_async(username, password):
    """Async version of register_user. Raises the same exceptions."""
    return await asyncio.to_thread(register_user, username, password)


async def login_user_async(username, password):
    """Async version of login_user. Returns user info, or None."""
    return await asyncio.to_thread(login_user, username, password)
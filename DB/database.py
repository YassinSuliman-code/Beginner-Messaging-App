import sys
import threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pyodbc
import config
import secrets
import string


class StorageError(Exception):
    """Generic database failure (connection lost, unexpected SQL error, ...)."""


class UsernameTaken(StorageError):
    """Raised by create_user when the username already exists."""


class NotAGroupMember(StorageError):
    """Optional: raise if a group action is attempted by a non-member."""


_connection = None

_lock = threading.Lock()

# Name of the UNIQUE constraint on Messages(sender_id, client_msg_id) from TextingAppDB.sql
_MESSAGE_DUPLICATE_CONSTRAINT = "UQ_Messages_Sender_ClientMsg"


# --------------------------------------------------------------------------
# Small helpers
# --------------------------------------------------------------------------
def _safe_rollback(connection):
    """Roll back without ever raising (the connection may already be dead)."""
    try:
        connection.rollback()
    except pyodbc.Error:
        pass


def _is_message_duplicate(error):
    """True if the error is the unique-constraint violation on (sender_id, client_msg_id)."""
    return _MESSAGE_DUPLICATE_CONSTRAINT in str(error)


def _is_member_duplicate(error):
    """True if the error is the primary-key violation on ChatgroupMembers."""
    message = str(error)
    return "PRIMARY KEY constraint" in message and "ChatgroupMembers" in message


# --------------------------------------------------------------------------
# Connection management
# --------------------------------------------------------------------------
def get_connection():
    """Return the shared connection, opening it (or reopening it if it dropped).

    Callers must already hold _lock.
    """

    global _connection

    # Check if an existing connection is still usable
    if _connection is not None:
        try:
            cursor = _connection.cursor()
            cursor.execute("SELECT 1")
            cursor.fetchone()
            cursor.close()

            return _connection

        except pyodbc.Error:
            # Close the old connection if it has dropped
            try:
                _connection.close()
            except pyodbc.Error:
                pass

            _connection = None

    # Open a new connection
    try:
        _connection = pyodbc.connect(
            config.build_connection_string(),
            autocommit=False
        )

        return _connection

    except pyodbc.Error as e:
        _connection = None
        raise StorageError(
            f"Database connection failed: {e}"
        ) from e


def close():
    """Close the shared connection (call on server shutdown).
       Close _connection if open and reset it to None.
    """
    global _connection

    with _lock:
        if _connection is not None:
            try:
                _connection.close()
            except pyodbc.Error as e:
                raise StorageError(
                    f"Failed to close database connection: {e}"
                ) from e
            finally:
                _connection = None


# --------------------------------------------------------------------------
# Users
# --------------------------------------------------------------------------

def create_user(username, password_hash, salt):
    """Insert a new user and return the generated 6-character user_id."""

    # Characters allowed in randomly generated user IDs
    characters = string.ascii_uppercase + string.digits

    with _lock:
        connection = get_connection()
        cursor = connection.cursor()

        try:
            # Check whether the username is already registered
            cursor.execute(
                "SELECT 1 FROM dbo.Users WHERE username = ?",
                (username,)
            )

            if cursor.fetchone():
                raise UsernameTaken(f"Username '{username}' is already taken.")

            # Generate an ID and retry if it already exists
            while True:
                user_id = ''.join(
                    secrets.choice(characters)
                    for _ in range(config.USER_ID_LENGTH)
                )

                # Check whether the generated ID already exists
                cursor.execute(
                    "SELECT 1 FROM dbo.Users WHERE user_id = ?",
                    (user_id,)
                )

                if cursor.fetchone():
                    continue

                try:
                    # Insert the new user
                    cursor.execute(
                        """
                        INSERT INTO dbo.Users
                            (user_id, username, password_hash, salt)
                        VALUES (?, ?, ?, ?)
                        """,
                        (user_id, username, password_hash, salt)
                    )

                    # Save the transaction
                    connection.commit()

                    return user_id

                except pyodbc.Error:
                    # Undo the failed insertion
                    connection.rollback()

                    # Check whether another request registered this username
                    cursor.execute(
                        "SELECT 1 FROM dbo.Users WHERE username = ?",
                        (username,)
                    )

                    if cursor.fetchone():
                        connection.rollback()
                        raise UsernameTaken(
                            f"Username '{username}' is already taken."
                        )

                    # Check whether another request generated the same ID
                    cursor.execute(
                        "SELECT 1 FROM dbo.Users WHERE user_id = ?",
                        (user_id,)
                    )

                    if cursor.fetchone():
                        connection.rollback()
                        continue

                    # The error was caused by something else
                    raise

        except UsernameTaken:
            _safe_rollback(connection)
            raise

        except pyodbc.Error as e:
            _safe_rollback(connection)
            raise StorageError(f"Failed to create user: {e}") from e

        finally:
            cursor.close()


def get_user_by_username(username):
    """Return user information or None if the username is not found."""

    with _lock:
        connection = get_connection()
        cursor = connection.cursor()

        try:
            cursor.execute(
                """
                SELECT user_id, username, password_hash, salt
                FROM dbo.Users
                WHERE username = ?
                """,
                (username,)
            )

            row = cursor.fetchone()

            # End the read transaction
            connection.commit()

            # Username does not exist
            if row is None:
                return None

            # Convert the result into a dictionary
            return {
                "user_id": row.user_id.strip(),
                "username": row.username,
                "password_hash": row.password_hash,
                "salt": row.salt
            }

        except pyodbc.Error as e:
            _safe_rollback(connection)
            raise StorageError(
                f"Failed to retrieve user: {e}"
            ) from e

        finally:
            cursor.close()


def get_user_by_id(user_id):
    """Return {'user_id', 'username'} or None."""

    with _lock:
        connection = get_connection()
        cursor = connection.cursor()

        try:
            cursor.execute(
                """
                SELECT user_id, username
                FROM dbo.Users
                WHERE user_id = ?
                """,
                (user_id,)
            )

            row = cursor.fetchone()

            # End the read transaction
            connection.commit()

            if row is None:
                return None

            return {
                "user_id": row.user_id.strip(),
                "username": row.username
            }

        except pyodbc.Error as e:
            _safe_rollback(connection)
            raise StorageError(
                f"Failed to retrieve user: {e}"
            ) from e

        finally:
            cursor.close()


# --------------------------------------------------------------------------
# Messages
# --------------------------------------------------------------------------
def store_message(client_msg_id, sender_id, recipient_id, group_id,
                  message_text, msg_type="text"):
    """Store a message and return {'seq', 'sent_at', 'duplicate'}."""

    # Exactly one target must be provided.
    if (recipient_id is None) == (group_id is None):
        raise ValueError(
            "Exactly one of recipient_id or group_id must be provided."
        )

    with _lock:
        connection = get_connection()
        cursor = connection.cursor()

        try:
            # Step 1: try to insert. A retry collides with the UNIQUE constraint.
            try:
                cursor.execute(
                    """
                    INSERT INTO dbo.Messages
                        (client_msg_id, sender_id, recipient_id, group_id,
                         message_text, msg_type)
                    OUTPUT INSERTED.seq, INSERTED.sent_at
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        client_msg_id,
                        sender_id,
                        recipient_id,
                        group_id,
                        message_text,
                        msg_type
                    )
                )

                row = cursor.fetchone()

                connection.commit()

                return {
                    "seq": row.seq,
                    "sent_at": row.sent_at,
                    "duplicate": False
                }

            except pyodbc.IntegrityError as e:
                _safe_rollback(connection)

                # Any integrity error other than "this message already exists"
                # (bad foreign key, failed CHECK, ...) is a real failure.
                if not _is_message_duplicate(e):
                    raise StorageError(
                        f"Failed to store message: {e}"
                    ) from e

            # Step 2: it was a duplicate. Look up the existing row so the caller can re-ack.
            cursor.execute(
                """
                SELECT seq, sent_at
                FROM dbo.Messages
                WHERE sender_id = ? AND client_msg_id = ?
                """,
                (sender_id, client_msg_id)
            )

            row = cursor.fetchone()

            # End the read transaction
            connection.commit()

            if row is None:
                raise StorageError(
                    "Failed to store message: duplicate reported but original not found."
                )

            return {
                "seq": row.seq,
                "sent_at": row.sent_at,
                "duplicate": True
            }

        except StorageError:
            raise

        except pyodbc.Error as e:
            _safe_rollback(connection)
            raise StorageError(
                f"Failed to store message: {e}"
            ) from e

        finally:
            cursor.close()


def get_messages_after(user_id, last_seq, limit=config.REPLAY_BATCH_LIMIT):
    """Return messages visible to the user with seq > last_seq, ordered by seq ASC."""

    if limit <= 0:
        raise ValueError("limit must be greater than zero.")

    with _lock:
        connection = get_connection()
        cursor = connection.cursor()

        try:
            cursor.execute(
                """
                SELECT TOP (?)
                    m.seq,
                    m.client_msg_id,
                    m.sender_id,
                    m.recipient_id,
                    m.group_id,
                    m.message_text,
                    m.msg_type,
                    m.sent_at
                FROM dbo.Messages AS m
                WHERE m.seq > ?
                  AND (
                        m.recipient_id = ?
                        OR m.sender_id = ?
                        OR EXISTS (
                            SELECT 1
                            FROM dbo.ChatgroupMembers AS gm
                            WHERE gm.group_id = m.group_id
                              AND gm.user_id = ?
                              AND m.sent_at >= gm.joined_at
                        )
                  )
                ORDER BY m.seq ASC
                """,
                (limit, last_seq, user_id, user_id, user_id)
            )

            rows = cursor.fetchall()

            # End the read transaction
            connection.commit()

            return [
                {
                    "seq": row.seq,
                    # SQL Server returns GUIDs in uppercase; browsers generate lowercase
                    # UUIDs, so normalize to lowercase to keep ID comparisons consistent.
                    "client_msg_id": str(row.client_msg_id).lower(),
                    "sender_id": row.sender_id.strip(),
                    "recipient_id": (
                        row.recipient_id.strip()
                        if row.recipient_id is not None
                        else None
                    ),
                    "group_id": row.group_id,
                    "message_text": row.message_text,
                    "msg_type": row.msg_type,
                    "sent_at": row.sent_at
                }
                for row in rows
            ]

        except pyodbc.Error as e:
            _safe_rollback(connection)
            raise StorageError(
                f"Failed to retrieve messages: {e}"
            ) from e

        finally:
            cursor.close()


# --------------------------------------------------------------------------
# Groups
# --------------------------------------------------------------------------
def create_group(group_name, created_by):
    """Create a group, add the creator as its first member, return group_id."""

    with _lock:
        connection = get_connection()
        cursor = connection.cursor()

        try:
            # Create the group and retrieve its automatically generated ID.
            cursor.execute(
                """
                INSERT INTO dbo.Chatgroups (group_name, created_by)
                OUTPUT INSERTED.group_id
                VALUES (?, ?)
                """,
                (group_name, created_by)
            )

            group_id = cursor.fetchone().group_id

            # Add the creator as the first group member.
            cursor.execute(
                """
                INSERT INTO dbo.ChatgroupMembers (group_id, user_id)
                VALUES (?, ?)
                """,
                (group_id, created_by)
            )

            # Save both inserts together.
            connection.commit()

            return group_id

        except pyodbc.Error as e:
            _safe_rollback(connection)
            raise StorageError(
                f"Failed to create group: {e}"
            ) from e

        finally:
            cursor.close()


def add_group_member(group_id, user_id):
    """Add a user to a group. Returns True if added, False if already a member."""

    with _lock:
        connection = get_connection()
        cursor = connection.cursor()

        try:
            try:
                cursor.execute(
                    """
                    INSERT INTO dbo.ChatgroupMembers (group_id, user_id)
                    VALUES (?, ?)
                    """,
                    (group_id, user_id)
                )

                connection.commit()
                return True

            except pyodbc.IntegrityError as e:
                _safe_rollback(connection)

                # Primary-key violation means the user is already in the group.
                if _is_member_duplicate(e):
                    return False

                # Anything else (bad group_id / user_id foreign key, ...) is a real failure.
                raise StorageError(
                    f"Failed to add group member: {e}"
                ) from e

        except StorageError:
            raise

        except pyodbc.Error as e:
            _safe_rollback(connection)
            raise StorageError(
                f"Failed to add group member: {e}"
            ) from e

        finally:
            cursor.close()


def get_group_members(group_id):
    """Return a list of user_ids in the group."""

    with _lock:
        connection = get_connection()
        cursor = connection.cursor()

        try:
            cursor.execute(
                """
                SELECT user_id
                FROM dbo.ChatgroupMembers
                WHERE group_id = ?
                ORDER BY user_id ASC
                """,
                (group_id,)
            )

            rows = cursor.fetchall()

            # End the read transaction
            connection.commit()

            return [
                row.user_id.strip()
                for row in rows
            ]

        except pyodbc.Error as e:
            _safe_rollback(connection)
            raise StorageError(
                f"Failed to retrieve group members: {e}"
            ) from e

        finally:
            cursor.close()


def is_group_member(group_id, user_id):
    """Return True if the user belongs to the group, otherwise False."""

    with _lock:
        connection = get_connection()
        cursor = connection.cursor()

        try:
            cursor.execute(
                """
                SELECT 1
                FROM dbo.ChatgroupMembers
                WHERE group_id = ? AND user_id = ?
                """,
                (group_id, user_id)
            )

            found = cursor.fetchone() is not None

            # End the read transaction
            connection.commit()

            return found

        except pyodbc.Error as e:
            _safe_rollback(connection)
            raise StorageError(
                f"Failed to check group membership: {e}"
            ) from e

        finally:
            cursor.close()


def get_group_by_id(group_id):
    """Return {'group_id', 'created_by', 'group_name'} or None if the group does not exist."""

    with _lock:
        connection = get_connection()
        cursor = connection.cursor()

        try:
            cursor.execute(
                """
                SELECT group_id, created_by, group_name
                FROM dbo.Chatgroups
                WHERE group_id = ?
                """,
                (group_id,)
            )

            row = cursor.fetchone()

            # End the read transaction
            connection.commit()

            if row is None:
                return None

            return {
                "group_id": row.group_id,
                "created_by": row.created_by.strip(),
                "group_name": row.group_name
            }

        except pyodbc.Error as e:
            _safe_rollback(connection)
            raise StorageError(
                f"Failed to retrieve group: {e}"
            ) from e

        finally:
            cursor.close()


def get_all_users():
    """Return a list of all users, containing only user_id and username."""

    with _lock:
        connection = get_connection()
        cursor = connection.cursor()

        try:
            cursor.execute(
                """
                SELECT user_id, username
                FROM dbo.Users
                ORDER BY username ASC
                """
            )

            rows = cursor.fetchall()
            connection.commit()

            return [
                {
                    "user_id": row.user_id.strip(),
                    "username": row.username
                }
                for row in rows
            ]

        except pyodbc.Error as e:
            _safe_rollback(connection)
            raise StorageError(
                f"Failed to retrieve users: {e}"
            ) from e

        finally:
            cursor.close()




def get_user_groups(user_id):
    """Return all groups the user belongs to."""

    with _lock:
        connection = get_connection()
        cursor = connection.cursor()

        try:
            cursor.execute(
                """
                SELECT
                    g.group_id,
                    g.group_name,
                    g.created_by
                FROM dbo.Chatgroups AS g
                INNER JOIN dbo.ChatgroupMembers AS gm
                    ON g.group_id = gm.group_id
                WHERE gm.user_id = ?
                ORDER BY g.group_name ASC
                """,
                (user_id,)
            )

            rows = cursor.fetchall()
            connection.commit()

            return [
                {
                    "group_id": row.group_id,
                    "group_name": row.group_name,
                    "created_by": row.created_by.strip()
                }
                for row in rows
            ]

        except pyodbc.Error as e:
            _safe_rollback(connection)
            raise StorageError(
                f"Failed to retrieve user groups: {e}"
            ) from e

        finally:
            cursor.close()




if __name__ == "__main__":
    with _lock:
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT 1")
        print("Successfully connected to SQL Server! Result:", cursor.fetchone()[0])
        cursor.close()
        conn.commit()
    close()
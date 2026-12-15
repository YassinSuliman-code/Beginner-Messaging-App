import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import DB.database as database

GROUP_NAME_MAX_LENGTH = 100
USER_ID_LENGTH = 6         


class GroupError(Exception):
    """A rule was broken (bad name, not the creator, unknown group...)."""


def create_group_for_user(user_id, group_name):
    """Create a group owned by user_id. Returns {'group_id', 'group_name'}."""

    if not isinstance(group_name, str) or not group_name.strip():
        raise GroupError("Group name cannot be empty.")

    group_name = group_name.strip()

    if len(group_name) > GROUP_NAME_MAX_LENGTH:
        raise GroupError(f"Group name must be at most {GROUP_NAME_MAX_LENGTH} characters.")

    group_id = database.create_group(group_name, user_id)

    return {"group_id": group_id, "group_name": group_name}


def add_member_to_group(requester_id, group_id, new_user_id):
    """Add new_user_id to a group. Only the group's creator may do this.

    Returns True if the user was added, False if they were already a member.
    """

    if isinstance(group_id, bool) or not isinstance(group_id, int) or group_id <= 0:
        raise GroupError("Invalid group ID.")

    if not isinstance(new_user_id, str) or len(new_user_id) != USER_ID_LENGTH:
        raise GroupError("Invalid user ID.")

    group = database.get_group_by_id(group_id)

    if group is None:
        raise GroupError("Group does not exist.")

    if group["created_by"] != requester_id:
        raise GroupError("Only the group creator can add members.")

    if database.get_user_by_id(new_user_id) is None:
        raise GroupError("User does not exist.")

    return database.add_group_member(group_id, new_user_id)
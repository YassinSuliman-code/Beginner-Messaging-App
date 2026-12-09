_connections = {}


def add_connection(user_id, connection):
    """Add a connection to a user's active connections."""

    if user_id not in _connections:
        _connections[user_id] = set()

    _connections[user_id].add(connection)


def remove_connection(user_id, connection):
    """Remove a connection from a user's active connections."""

    user_connections = _connections.get(user_id)

    if user_connections is None:
        return False

    if connection not in user_connections:
        return False

    user_connections.remove(connection)

    # Remove the user from the registry if they have no connections left.
    if not user_connections:
        del _connections[user_id]

    return True


def get_user_connections(user_id):
    """Return all active connections belonging to a user."""

    return tuple(_connections.get(user_id, set()))


def get_all_connections():
    """Return a snapshot (tuple) of every registered connection, for all users."""

    return tuple(
        connection
        for connections in list(_connections.values())
        for connection in connections
    )


def get_connection_count(user_id=None):
    """Return the total number of active connections.

    If user_id is provided, return only that user's connection count.
    """

    if user_id is not None:
        return len(_connections.get(user_id, set()))

    return sum(
        len(connections)
        for connections in _connections.values()
    )
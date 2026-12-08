import os

# Override any of these with environment variables.
DB_DRIVER = os.environ.get("TEXTING_DB_DRIVER", "ODBC Driver 18 for SQL Server")
DB_SERVER = os.environ.get("TEXTING_DB_SERVER", r"DESKTOP-8LKPJKG\SQLEXPRESS")
DB_NAME = os.environ.get("TEXTING_DB_NAME", "TextingAppDB")

# Limits used in database.py
USER_ID_LENGTH = 6          # must match CHAR(6) in the Users table
REPLAY_BATCH_LIMIT = 500    # max messages returned per get_messages_after call


def build_connection_string() -> str:
    """Return the pyodbc connection string built from the settings above."""
    return (
        f"DRIVER={{{DB_DRIVER}}};"
        f"SERVER={DB_SERVER};"
        f"DATABASE={DB_NAME};"
        "Trusted_Connection=yes;"
        "Encrypt=yes;"
        "TrustServerCertificate=yes;"
    )
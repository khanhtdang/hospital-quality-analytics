import os
from pathlib import Path
from getpass import getpass

import snowflake.connector
from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[1]

load_dotenv(PROJECT_ROOT / ".env")


def get_connection():
    """
    Establish and return a Snowflake connection.
    """

    key_path = Path(
        os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"]
    ).expanduser()

    if not key_path.is_absolute():
        key_path = PROJECT_ROOT / key_path

    connection = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        authenticator=os.environ["SNOWFLAKE_AUTHENTICATOR"],
        private_key_file=str(key_path),
        role=os.environ["SNOWFLAKE_ROLE"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
        schema=os.environ["SNOWFLAKE_SCHEMA"],
        private_key_file_pwd=getpass("Enter private key passphrase: "),
    )

    return connection
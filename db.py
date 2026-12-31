import os

from dotenv import load_dotenv
from sqlalchemy import create_engine

load_dotenv()


def get_engine():
    url = os.environ.get("DATABASE_URL") or (
        f"mysql+pymysql://{os.environ['MYSQL_USER']}:{os.environ['MYSQL_PASSWORD']}"
        f"@localhost:3307/{os.environ['MYSQL_DATABASE']}"
    )
    return create_engine(url)
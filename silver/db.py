"""PostgreSQL connections and short, independently committed transactions."""

from contextlib import contextmanager
import os

from dotenv import load_dotenv


def connect_catalog():
    """Connect as rag_silver; never fall back to the PostgreSQL administrator.

    On the host use POSTGRES_PORT. Inside Compose explicitly set
    CATALOG_DB_HOST=postgres and CATALOG_DB_PORT=5432.
    """
    import psycopg2

    load_dotenv('.env', override=False)
    password = os.getenv('SILVER_DB_PASSWORD')
    if not password:
        raise ValueError('SILVER_DB_PASSWORD is required')
    return psycopg2.connect(
        host=os.getenv('CATALOG_DB_HOST', '127.0.0.1'),
        port=os.getenv('CATALOG_DB_PORT') or os.getenv('POSTGRES_PORT', '55432'),
        dbname='rag_office', user='rag_silver', password=password,
        connect_timeout=5, application_name='rag-office-catalog',
    )


@contextmanager
def transaction(connect):
    """Own one connection, commit/rollback the operation, and always close it."""
    from psycopg2.extras import RealDictCursor

    connection = connect()
    try:
        with connection: #tự động rollback khi gặp lỗi
            with connection.cursor(cursor_factory=RealDictCursor) as cursor:
                yield cursor
    finally:
        connection.close()

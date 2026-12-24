from sqlalchemy import inspect, text

from app.core.database import Base, engine

# Import models so SQLAlchemy registers all tables before create_all.
from app import models  # noqa: F401,E402


def init_db() -> None:
    """Create missing tables and apply safe schema additions without dropping data."""
    Base.metadata.create_all(bind=engine)
    if engine.dialect.name == "sqlite":
        from app.scanner.iv_skew_flip.native_iv_schema import ensure_native_iv_columns

        try:
            ensure_native_iv_columns(engine)
        except RuntimeError as exc:
            if "IV_SCHEMA_TABLE_MISSING" not in str(exc):
                raise


if __name__ == "__main__":
    init_db()
    print("Database initialized successfully")

# database.py
import os
import json
import logging
from decimal import Decimal
from datetime import date, datetime
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker, declarative_base
from dotenv import load_dotenv

logger = logging.getLogger(__name__)

# Load environment variables from .env file
load_dotenv()

# Base class for our SQLAlchemy models
Base = declarative_base()

# Get the database URL from environment variables
DATABASE_URL = os.getenv("DATABASE_URL")
if not DATABASE_URL:
    raise ValueError("DATABASE_URL environment variable not set. Please create a .env file.")

# Custom JSON encoder to handle Decimal and Date objects in JSONB columns
def sqlalchemy_json_serializer(obj):
    if isinstance(obj, Decimal):
        return float(obj)
    if isinstance(obj, (date, datetime)):
        return obj.isoformat()  # Converts dates to "YYYY-MM-DD" strings
    raise TypeError(f"Object of type {obj.__class__.__name__} is not JSON serializable")

# Create the SQLAlchemy engine with a custom JSON serializer
_connect_args = {}
if not DATABASE_URL.startswith("sqlite"):
    _connect_args = {
        "keepalives": 1,
        "keepalives_idle": 30,
        "keepalives_interval": 10,
        "keepalives_count": 3,
    }

engine = create_engine(
    DATABASE_URL, 
    pool_pre_ping=True,
    pool_size=int(os.getenv("DB_POOL_SIZE", "15")),
    max_overflow=int(os.getenv("DB_MAX_OVERFLOW", "20")),
    pool_timeout=int(os.getenv("DB_POOL_TIMEOUT", "30")),
    pool_recycle=int(os.getenv("DB_POOL_RECYCLE", "1800")),
    connect_args=_connect_args,
    # This now handles Decimals AND Dates for the audit log JSONB column
    json_serializer=lambda obj: json.dumps(obj, default=sqlalchemy_json_serializer),
    # PRIVACY: keep bound parameter values (LG numbers, amounts, emails...) out of
    # exception messages and SQL logs. Set SQL_SHOW_PARAMS=true locally to debug.
    hide_parameters=os.getenv("SQL_SHOW_PARAMS", "").lower() not in ("true", "1"),
)


# Tag every connection with the owning OS process id (resolved at connect time, so it is
# correct across Gunicorn forks / Windows spawn workers). Makes stale/orphaned processes that
# hold locks identifiable via pg_stat_activity.application_name.
@event.listens_for(engine, "do_connect")
def _tag_connection_with_pid(dialect, conn_rec, cargs, cparams):
    cparams.setdefault("application_name", f"grow-app-pid{os.getpid()}")

# Create a SessionLocal class to get database sessions
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)

# Dependency to get a database session
def get_db():
    from starlette.exceptions import HTTPException as StarletteHTTPException
    from fastapi import HTTPException as FastAPIHTTPException

    db = SessionLocal()
    try:
        yield db
        logger.debug("Committing DB Session")
        db.commit()
    except (StarletteHTTPException, FastAPIHTTPException) as http_exc:
        # Expected client-side errors (400, 401, 403, 404, etc.) - rollback cleanly without false error alarm
        logger.debug(f"Rolling back DB Session due to client HTTP {http_exc.status_code}: {http_exc.detail}")
        db.rollback()
        raise
    except Exception as e:
        logger.error(f"Rolling back DB Session due to error: {e}")
        db.rollback()
        raise
    finally:
        db.close()


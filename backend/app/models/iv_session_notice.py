"""Durable, restart-safe scanner session notifications (not strategy events)."""
from sqlalchemy import BigInteger, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class IVSessionNotice(Base):
    __tablename__ = "iv_session_notices"

    session_date: Mapped[str] = mapped_column(String(10), primary_key=True)
    stream: Mapped[str] = mapped_column(String(32), primary_key=True)
    status: Mapped[str] = mapped_column(String(24), nullable=False, default="PENDING")
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    next_attempt_ns: Mapped[int] = mapped_column(BigInteger, nullable=False)
    lease_until_ns: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    lease_token: Mapped[str | None] = mapped_column(String(64), nullable=True)
    observed_at_ns: Mapped[int] = mapped_column(BigInteger, nullable=False)
    payload_json: Mapped[str] = mapped_column(Text, nullable=False)
    last_error: Mapped[str] = mapped_column(String(128), nullable=False, default="")

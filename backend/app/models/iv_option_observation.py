"""Durable source-timestamped IV/OI option observations for validation."""
from sqlalchemy import BigInteger, Float, Index, Integer, String
from sqlalchemy.orm import Mapped, mapped_column

from app.core.database import Base


class IVOptionObservation(Base):
    """One accepted broker option quote/IV sample; duplicates are source-time keyed."""

    __tablename__ = "iv_option_observations"
    __table_args__ = (
        Index(
            "uq_iv_option_observation_source",
            "token",
            "source_timestamp_ns",
            "received_at_wall_ns",
            unique=True,
        ),
        Index(
            "ix_iv_option_observation_contract_time",
            "underlying",
            "expiry",
            "token",
            "source_timestamp_ns",
        ),
        # The restart restore window filters expiry + source time without token.
        # Keep this separate from contract_time, whose token position is needed
        # by the per-contract latest-row aggregation.
        Index(
            "ix_iv_option_observation_expiry_time",
            "underlying",
            "expiry",
            "source_timestamp_ns",
        ),
        Index("ix_iv_option_observation_time", "source_timestamp_ns"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    token: Mapped[str] = mapped_column(String(64), nullable=False)
    underlying: Mapped[str] = mapped_column(String(32), nullable=False)
    expiry: Mapped[str] = mapped_column(String(32), nullable=False)
    strike: Mapped[float] = mapped_column(Float, nullable=False)
    option_type: Mapped[str] = mapped_column(String(2), nullable=False)
    source_timestamp_ns: Mapped[int] = mapped_column(BigInteger, nullable=False)
    # OI events may advance while the option quote timestamp remains unchanged.
    # This non-null identity component preserves each distinct broker OI event.
    event_timestamp_ns: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0, server_default="0")
    received_at_wall_ns: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0, server_default="0")
    spot_timestamp_ns: Mapped[int] = mapped_column(BigInteger, nullable=False)
    spot_price: Mapped[float | None] = mapped_column(Float, nullable=True)
    sampled_at_ns: Mapped[int] = mapped_column(BigInteger, nullable=False)
    iv: Mapped[float | None] = mapped_column(Float, nullable=True)
    iv_source: Mapped[str] = mapped_column(String(24), nullable=False, default="LOCAL_MODEL", server_default="LOCAL_MODEL")
    iv_timestamp_ns: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    oi: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    oi_timestamp_ns: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    bid: Mapped[float | None] = mapped_column(Float, nullable=True)
    ask: Mapped[float | None] = mapped_column(Float, nullable=True)
    ltp: Mapped[float | None] = mapped_column(Float, nullable=True)
    mark: Mapped[float | None] = mapped_column(Float, nullable=True)
    volume: Mapped[int | None] = mapped_column(BigInteger, nullable=True)


__all__ = ["IVOptionObservation"]

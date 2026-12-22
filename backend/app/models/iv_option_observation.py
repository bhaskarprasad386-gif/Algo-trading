"""Durable source-timestamped IV/OI option observations for validation."""
from sqlalchemy import BigInteger, Float, Index, Integer, String, and_, or_, not_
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
    spot_timestamp_ns: Mapped[int] = mapped_column(BigInteger, nullable=False)
    spot_price: Mapped[float | None] = mapped_column(Float, nullable=True)
    sampled_at_ns: Mapped[int] = mapped_column(BigInteger, nullable=False)
    iv: Mapped[float | None] = mapped_column(Float, nullable=True)
    iv_source: Mapped[str] = mapped_column(String(24), nullable=False, default="LOCAL_MODEL", server_default="LOCAL_MODEL")
    # Nullable on migration: old rows have no explicit WS/REST provenance.
    observation_kind: Mapped[str | None] = mapped_column(String(24), nullable=True, default="WS_QUOTE")
    iv_timestamp_ns: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    oi: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    oi_timestamp_ns: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    bid: Mapped[float | None] = mapped_column(Float, nullable=True)
    ask: Mapped[float | None] = mapped_column(Float, nullable=True)
    ltp: Mapped[float | None] = mapped_column(Float, nullable=True)
    mark: Mapped[float | None] = mapped_column(Float, nullable=True)
    volume: Mapped[int | None] = mapped_column(BigInteger, nullable=True)

    native_iv_capture_digest: Mapped[str | None] = mapped_column(
        String(128), nullable=True
    )
    iv_change_since_prev: Mapped[float | None] = mapped_column(
        Float, nullable=True
    )
    iv_interval_seconds: Mapped[float | None] = mapped_column(
        Float, nullable=True
    )



def is_exchange_observation(row) -> bool:
    kind = row.observation_kind
    return kind == "WS_QUOTE" or (kind is None and not (
        row.iv_source == "ANGEL_ONE" and row.source_timestamp_ns == row.sampled_at_ns
        and row.oi_timestamp_ns is None
    ))


def exchange_observation_filter():
    """Exclude REST display captures from authoritative exchange history.

    Pre-migration REST snapshots stored their local capture in both quote and
    sample clocks, had no OI source clock, and were always ANGEL_ONE. Those
    ambiguous legacy rows remain available for display, never for source cursors.
    No destructive backfill is required.
    """
    row = IVOptionObservation
    return or_(
        row.observation_kind == "WS_QUOTE",
        and_(
            row.observation_kind.is_(None),
            not_(and_(
                row.iv_source == "ANGEL_ONE",
                row.source_timestamp_ns == row.sampled_at_ns,
                row.oi_timestamp_ns.is_(None),
            )),
        ),
    )


__all__ = ["IVOptionObservation", "exchange_observation_filter", "is_exchange_observation"]

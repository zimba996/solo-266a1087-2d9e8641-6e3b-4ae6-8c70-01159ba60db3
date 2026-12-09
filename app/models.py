"""Request/response models for the calibration curve API."""
from __future__ import annotations

import math
import re

from pydantic import BaseModel, Field, field_validator, model_validator

MAX_POINTS_PER_CURVE = 5000

# Work order numbers: printable, path-safe, bounded length.
WORK_ORDER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")


def _check_work_order(v: str) -> str:
    if not WORK_ORDER_RE.match(v):
        raise ValueError(
            "work_order must match ^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$"
        )
    return v


class CurvePoint(BaseModel):
    """One measured point of a torque calibration curve."""

    setpoint_nm: float = Field(description="commanded torque setpoint [N·m]")
    indicated_nm: float = Field(description="torque indicated by the DUT [N·m]")

    @field_validator("setpoint_nm", "indicated_nm")
    @classmethod
    def _finite(cls, v: float) -> float:
        if not math.isfinite(v):
            raise ValueError("value must be finite")
        return v


class CurvePair(BaseModel):
    """A loading curve and an unloading curve submitted as one unit."""

    loading: list[CurvePoint] = Field(min_length=2, max_length=MAX_POINTS_PER_CURVE)
    unloading: list[CurvePoint] = Field(min_length=2, max_length=MAX_POINTS_PER_CURVE)

    @model_validator(mode="after")
    def _monotonic(self) -> "CurvePair":
        for name, points, ordered in (
            ("loading", self.loading, lambda a, b: a <= b),
            ("unloading", self.unloading, lambda a, b: a >= b),
        ):
            xs = [p.setpoint_nm for p in points]
            if any(not ordered(a, b) for a, b in zip(xs, xs[1:])):
                direction = "non-decreasing" if name == "loading" else "non-increasing"
                raise ValueError(f"{name} setpoints must be {direction}")
        return self


class CurveSubmission(CurvePair):
    """Curve pair plus the work order it belongs to.

    ``work_order`` is required (and must match the current one) once a part
    replacement is registered for the station; stations without a registered
    replacement keep the original interface and must not send one.
    """

    work_order: str | None = Field(default=None, max_length=64)

    @field_validator("work_order")
    @classmethod
    def _wo_format(cls, v: str | None) -> str | None:
        if v is not None:
            _check_work_order(v)
        return v


class PartReplacementRequest(BaseModel):
    """Maintenance registration of a torque-sensor replacement."""

    work_order: str = Field(min_length=1, max_length=64)

    @field_validator("work_order")
    @classmethod
    def _wo_format(cls, v: str) -> str:
        return _check_work_order(v)

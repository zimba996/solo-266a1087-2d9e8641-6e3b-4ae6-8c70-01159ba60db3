"""Request/response models for the calibration curve API."""
from __future__ import annotations

import math

from pydantic import BaseModel, Field, field_validator, model_validator

MAX_POINTS_PER_CURVE = 5000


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

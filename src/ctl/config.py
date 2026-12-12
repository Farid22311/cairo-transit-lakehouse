"""Central configuration. Every path is derived from LAKE_ROOT so the same code
runs against a local folder, a Docker volume, or s3a://bucket on AWS."""
from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Paths:
    root: str

    @property
    def landing(self) -> str:
        return f"{self.root}/landing"

    @property
    def bronze(self) -> str:
        return f"{self.root}/bronze"

    @property
    def silver(self) -> str:
        return f"{self.root}/silver"

    @property
    def gold(self) -> str:
        return f"{self.root}/gold"

    @property
    def quarantine(self) -> str:
        return f"{self.root}/quarantine"

    @property
    def reports(self) -> str:
        return f"{self.root}/reports"


def get_paths() -> Paths:
    return Paths(os.environ.get("LAKE_ROOT", os.path.abspath("data")).rstrip("/"))


TZ = "Africa/Cairo"
SEAT_CAPACITY = {"minibus": 14, "bus": 28, "coach": 45}

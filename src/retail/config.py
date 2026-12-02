"""Object names in one place, so notebooks, dbt and docs agree."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Names:
    catalog: str = "workspace"  # Free Edition's default catalog

    @property
    def bronze(self) -> str:
        return f"{self.catalog}.retail_bronze"

    @property
    def silver(self) -> str:
        return f"{self.catalog}.retail_silver"

    @property
    def ops(self) -> str:
        return f"{self.catalog}.retail_ops"

    @property
    def landing_path(self) -> str:
        return f"/Volumes/{self.catalog}/retail_ops/landing"

    @property
    def checkpoint_path(self) -> str:
        return f"/Volumes/{self.catalog}/retail_ops/checkpoints"

    def bronze_table(self, source: str) -> str:
        return f"{self.bronze}.{source}"

    def checkpoint(self, layer: str, name: str) -> str:
        return f"{self.checkpoint_path}/{layer}/{name}"

"""Dual-process GeoPackage streaming helpers for Step6 notebook."""
from __future__ import annotations

from pathlib import Path
from typing import Optional
import multiprocessing as mp
import pandas as pd
import geopandas as gpd


class PanelStreamWriter:
    """Stream GeoDataFrame chunks into a GeoPackage layer, tracking simple stats."""

    def __init__(self, output_path: Path, layer_name: str, truncate: bool = True) -> None:
        self.output_path = output_path
        self.layer_name = layer_name
        if truncate and output_path.exists():
            output_path.unlink()
        self._initialized = False
        self.total_rows = 0
        self.unique_grids: set[int] = set()
        self.unique_months: set[pd.Timestamp] = set()
        self._preview: list[gpd.GeoDataFrame] = []

    def write(self, panel_chunk: gpd.GeoDataFrame, county_name: Optional[str] = None) -> None:
        if panel_chunk.empty:
            return
        mode = "w" if not self._initialized else "a"
        panel_chunk.to_file(
            self.output_path,
            layer=self.layer_name,
            driver="GPKG",
            mode=mode,
            index=False,
        )
        self._initialized = True
        self.total_rows += len(panel_chunk)
        if "grid_uid" in panel_chunk.columns:
            self.unique_grids.update(panel_chunk["grid_uid"].unique())
        if "case_month" in panel_chunk.columns:
            self.unique_months.update(panel_chunk["case_month"].dropna().unique())
        if not self._preview:
            self._preview.append(panel_chunk.head(5).copy())

    def summary(self) -> dict:
        return {
            "rows": self.total_rows,
            "unique_grids": len(self.unique_grids),
            "unique_months": len(self.unique_months),
        }

    def preview(self, n: int = 5) -> gpd.GeoDataFrame:
        if not self._preview:
            return gpd.GeoDataFrame()
        return gpd.GeoDataFrame(pd.concat(self._preview, ignore_index=True)).head(n)


def _select_mp_start_method(preferred: str = "spawn") -> str:
    available = mp.get_all_start_methods()
    if preferred in available:
        return preferred
    return "spawn"


def _panel_writer_worker(
    output_path: Path,
    layer_name: str,
    truncate: bool,
    task_queue: "mp.Queue[Optional[tuple[Optional[str], gpd.GeoDataFrame]]]",
) -> None:
    """Background process: consume panel chunks and append them to GeoPackage."""

    writer = PanelStreamWriter(output_path, layer_name, truncate=truncate)
    while True:
        payload = task_queue.get()
        if payload is None:
            break
        county_name, panel_chunk = payload
        writer.write(panel_chunk, county_name)
    task_queue.close()


class DualProcessPanelWriter:
    """Orchestrate two processes: main builds chunks, worker writes to GeoPackage."""

    def __init__(
        self,
        output_path: Path,
        layer_name: str,
        truncate: bool = True,
        queue_size: int = 2,
        start_method: Optional[str] = None,
    ) -> None:
        self.output_path = output_path
        self.layer_name = layer_name
        self.total_rows = 0
        self.unique_grids: set[int] = set()
        self.unique_months: set[pd.Timestamp] = set()
        self._preview: list[gpd.GeoDataFrame] = []
        self._closed = False

        method = start_method or _select_mp_start_method()
        ctx = mp.get_context(method)
        self._queue = ctx.Queue(maxsize=queue_size)
        self._process = ctx.Process(
            target=_panel_writer_worker,
            args=(self.output_path, self.layer_name, truncate, self._queue),
            daemon=True,
        )
        self._process.start()

    def write(self, panel_chunk: gpd.GeoDataFrame, county_name: Optional[str] = None) -> None:
        if panel_chunk.empty:
            return
        self.total_rows += len(panel_chunk)
        if "grid_uid" in panel_chunk.columns:
            self.unique_grids.update(panel_chunk["grid_uid"].unique())
        if "case_month" in panel_chunk.columns:
            self.unique_months.update(panel_chunk["case_month"].dropna().unique())
        if not self._preview:
            self._preview.append(panel_chunk.head(5).copy())
        self._queue.put((county_name, panel_chunk))

    def close(self) -> None:
        if self._closed:
            return
        self._queue.put(None)
        self._process.join()
        self._queue.close()
        self._closed = True

    def summary(self) -> dict:
        return {
            "rows": self.total_rows,
            "unique_grids": len(self.unique_grids),
            "unique_months": len(self.unique_months),
        }

    def preview(self, n: int = 5) -> gpd.GeoDataFrame:
        if not self._preview:
            return gpd.GeoDataFrame()
        return gpd.GeoDataFrame(pd.concat(self._preview, ignore_index=True)).head(n)

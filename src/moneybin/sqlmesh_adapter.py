"""DuckDB compatibility at the SQLMesh adapter boundary."""

from typing import Any

from sqlmesh.core.engine_adapter.duckdb import DuckDBEngineAdapter
from sqlmesh.core.engine_adapter.shared import SourceQuery


class MoneyBinDuckDBEngineAdapter(DuckDBEngineAdapter):
    """Finish pending DuckDB results before SQLMesh stages a DataFrame."""

    def _df_to_source_queries(self, *args: Any, **kwargs: Any) -> list[SourceQuery]:
        # SQLMesh 0.236.3 switches from execute() to sql() for DataFrames.
        # DuckDB 2 requires the previous result to finish before that switch.
        self.cursor.complete()
        return super()._df_to_source_queries(*args, **kwargs)  # pyright: ignore[reportUnknownMemberType]  # SQLMesh DF includes optional Spark types.

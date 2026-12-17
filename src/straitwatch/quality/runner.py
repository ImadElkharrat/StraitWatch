"""T4.4 — GX runners (plan B3).

PandasGate  — streaming micro-batches: failing msg_ids + reasons (result_format COMPLETE), ~ms per batch.
SparkGate   — large batch backfills: SUMMARY counts on the Spark DataFrame (no row ids collected to the driver);
              the row-level decision uses the identical Spark rules (clean_ais.blocking_rules()).
We create the SparkSession ourselves and pass DataFrames (GX's own session helpers are deprecated).
"""
from __future__ import annotations

import copy
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone

import great_expectations as gx

from straitwatch.quality.suites import BLOCKING, GX_COLUMNS, WARNING, reason_of

COMPLETE = {"result_format": "COMPLETE", "unexpected_index_column_names": ["msg_id"]}
SUMMARY = {"result_format": "SUMMARY"}


@dataclass
class GateResult:
    suite: str
    checked_rows: int
    failing: dict = field(default_factory=dict)       # msg_id → sorted reasons (pandas engine only)
    failed_expectations: list = field(default_factory=list)
    unexpected_counts: dict = field(default_factory=dict)  # reason → count
    warnings_failed: list = field(default_factory=list)

    @property
    def blocking_failed(self) -> bool:
        return bool(self.failed_expectations)

    def dq_row(self, *, layer: str, table: str, run_kind: str, batch_id: int | None, failed_rows: int) -> dict:
        ok = self.checked_rows - failed_rows
        return {"run_ts": datetime.now(timezone.utc).replace(tzinfo=None), "suite": self.suite, "layer": layer,
                "table_name": table, "run_kind": run_kind, "batch_id": batch_id, "checked_rows": self.checked_rows,
                "failed_rows": failed_rows,
                "success_pct": round(100.0 * ok / self.checked_rows, 3) if self.checked_rows else 100.0,
                "blocking_failed": self.blocking_failed,
                "failed_expectations": ",".join(sorted(set(self.failed_expectations))) or None,
                "warnings_failed": ",".join(sorted(set(self.warnings_failed))) or None}


class _Gate:
    engine = ""

    def __init__(self, name: str = "silver_ais_position", blocking=None, columns=None):
        self.name = name
        self.blocking_list = blocking or BLOCKING
        self.columns = columns or GX_COLUMNS
        self.ctx = gx.get_context(mode="ephemeral")
        ds = self._datasource(self.ctx)
        bd = ds.add_dataframe_asset("batch").add_batch_definition_whole_dataframe("whole")
        self.blocking = self._vd(bd, f"{name}_blocking", [e for e, _ in self.blocking_list])
        self.warning = self._vd(bd, f"{name}_warn", WARNING)

    def _vd(self, bd, suite_name, expectations):
        suite = self.ctx.suites.add(gx.ExpectationSuite(name=suite_name))
        for e in expectations:
            suite.add_expectation(copy.deepcopy(e))  # a suite owns its expectations
        return self.ctx.validation_definitions.add(gx.ValidationDefinition(name=f"vd_{suite_name}", data=bd,
                                                                           suite=suite))

    def _datasource(self, ctx):
        raise NotImplementedError

    def _run(self, df, checked_rows: int, fmt: dict) -> GateResult:
        res = GateResult(suite=f"{self.name}_blocking", checked_rows=checked_rows)
        if checked_rows == 0:
            return res
        failing = defaultdict(set)
        for r in self.blocking.run(batch_parameters={"dataframe": df}, result_format=fmt).results:
            if r.success:
                continue
            reason = reason_of(r.expectation_config, self.blocking_list)
            res.failed_expectations.append(reason)
            res.unexpected_counts[reason] = res.unexpected_counts.get(reason, 0) + \
                int(r.result.get("unexpected_count") or 0)
            for x in r.result.get("unexpected_index_list") or []:
                failing[x["msg_id"] if isinstance(x, dict) else x].add(reason)
        res.failing = {k: sorted(v) for k, v in failing.items()}
        for r in self.warning.run(batch_parameters={"dataframe": df}, result_format=SUMMARY).results:
            if not r.success:
                res.warnings_failed.append(f"{r.expectation_config.type}:{r.expectation_config.kwargs.get('column')}")
        return res


class PandasGate(_Gate):
    engine = "pandas"

    def _datasource(self, ctx):
        return ctx.data_sources.add_pandas(f"{self.name}_pandas")

    def validate(self, spark_df) -> GateResult:
        """spark_df: cleaned micro-batch. Raw MMSI is used transiently in memory, never written."""
        pdf = spark_df.select(*self.columns).toPandas()
        return self._run(pdf, len(pdf), COMPLETE)


class SparkGate(_Gate):
    engine = "spark"

    def _datasource(self, ctx):
        return ctx.data_sources.add_spark(f"{self.name}_spark")

    def validate(self, spark_df, checked_rows: int) -> GateResult:
        return self._run(spark_df.select(*self.columns), checked_rows, SUMMARY)

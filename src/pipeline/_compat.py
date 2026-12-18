"""Compatibility shim for Spark Declarative Pipelines expectations.

Why this file exists, in one paragraph a reviewer (or an interviewer)
can follow:

Apache Spark 4.3 ships the open-source Spark Declarative Pipelines
API in ``pyspark.pipelines`` (imported everywhere here as ``dp``). That
API has the dataset decorators - ``materialized_view``, ``table``,
``temporary_view`` - but it does NOT have data-quality expectations.
Expectations (``dp.expect``, ``dp.expect_or_drop``, ``dp.expect_all``
and friends) are a Databricks Lakeflow extension: the same
``pyspark.pipelines`` module, running on Databricks, provides them,
open-source Spark does not.

So this shim is the single place that papers over the difference:

- On Databricks, each helper below delegates to the real ``dp``
  decorator, and the Lakeflow expectations engine enforces the rules
  and reports them in the pipeline event log.
- On open-source Spark, each helper is a documented no-op: it returns
  the dataset function unchanged, so the pipeline still runs. The
  row-dropping rule is NOT lost there, because silver.py ALSO applies
  it as an in-query filter (see bls_observations (silver)). The
  warn-only rules are not filters anywhere; off Databricks they are
  checked by the local harness and by src/validation instead, which
  the comments in silver.py say out loud.

Everything else in the pipeline (dataset decorators, reads) uses the
plain Spark 4.3 API directly and needs no shim.
"""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession


def get_spark():
    """Return the pipeline's Spark session.

    Spark 4.2+ injects a ``spark`` variable into pipeline source files,
    and there is always an active session while a pipeline runs.
    ``SparkSession.active()`` is the portable way to reach that same
    session from any pipeline file, on Databricks and on open-source
    Spark alike, without relying on the injected global being in
    scope inside this helper module.
    """
    return SparkSession.active()


def _expectation(kind, *args):
    """Delegate to dp.<kind> when the runtime provides it, else no-op.

    ``kind`` is the Databricks decorator name, for example "expect" or
    ``expect_or_drop``. Called as ``_expectation("expect", name, expr)``
    or ``_expectation("expect_all", {name: expr, ...})``; either way it
    returns a decorator for the dataset function.
    """
    real = getattr(dp, kind, None)
    if real is not None:
        # Databricks Lakeflow: the real expectations decorator.
        return real(*args)

    # Open-source Spark: no expectations engine. Return the function
    # unchanged so the dataset still registers and runs.
    def _no_op(function):
        return function

    return _no_op


def expect(name, condition):
    """Databricks: record violations of the rule, keep the rows."""
    return _expectation("expect", name, condition)


def expect_or_drop(name, condition):
    """Databricks: drop rows that violate the rule."""
    return _expectation("expect_or_drop", name, condition)


def expect_all(definitions):
    """Databricks: record violations of every rule in the dict."""
    return _expectation("expect_all", definitions)


def expect_all_or_drop(definitions):
    """Databricks: drop rows that violate any rule in the dict."""
    return _expectation("expect_all_or_drop", definitions)

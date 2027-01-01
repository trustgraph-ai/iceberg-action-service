"""
Iceberg Action Service - query and ingest for Apache Iceberg tables via
PyIceberg.

Runs two processors in a shared asyncio event loop:

  QueryProcessor (topic: iceberg-query)
    Translates QuerySpecArtifact queries into scans against an Iceberg
    catalog.  Supports select (with filters, aggregations, ordering,
    group_by, limit) and join.

  IngestProcessor (topic: iceberg-ingest)
    Handles IngestSpecArtifact operations: create-namespace, create-table,
    and insert (append / overwrite).

Catalog configuration via environment:
    ICEBERG_CATALOG_TYPE     rest (default), hive, glue, sql, ...
    ICEBERG_CATALOG_URI      catalog endpoint
    ICEBERG_CATALOG_WAREHOUSE
    ICEBERG_NAMESPACE        default namespace (default: "default")
    ICEBERG_CATALOG_PROP_*   arbitrary catalog properties; double
                             underscores map to dots, e.g.
                             ICEBERG_CATALOG_PROP_S3__ENDPOINT -> s3.endpoint
"""

import asyncio
import datetime
import decimal
import json
import logging
import os
import time

import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import (
    AlwaysTrue, And,
    EqualTo, NotEqualTo,
    GreaterThan, GreaterThanOrEqual,
    LessThan, LessThanOrEqual,
    In, NotIn,
    IsNull, NotNull,
)
from pyiceberg.io.pyarrow import schema_to_pyarrow

from trustgraph.base import RemoteActionService

logger = logging.getLogger(__name__)

default_ident = "iceberg-action-service"
query_topic = "iceberg-query"
ingest_topic = "iceberg-ingest"

BATCH_SIZE = 20

AGGREGATION_FUNCTIONS = {"sum", "count", "avg", "min", "max"}

ARROW_TYPE_MAP = {
    "boolean": pa.bool_(),
    "integer": pa.int32(),
    "long": pa.int64(),
    "float": pa.float32(),
    "double": pa.float64(),
    "string": pa.string(),
    "date": pa.date32(),
    "timestamp": pa.timestamp("us"),
    "binary": pa.binary(),
}


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

def build_catalog():
    props = {}

    catalog_type = os.environ.get("ICEBERG_CATALOG_TYPE", "rest")
    props["type"] = catalog_type

    uri = os.environ.get("ICEBERG_CATALOG_URI")
    if uri:
        props["uri"] = uri

    warehouse = os.environ.get("ICEBERG_CATALOG_WAREHOUSE")
    if warehouse:
        props["warehouse"] = warehouse

    prefix = "ICEBERG_CATALOG_PROP_"
    for key, val in os.environ.items():
        if key.startswith(prefix):
            prop_name = key[len(prefix):].lower().replace("__", ".")
            props[prop_name] = val

    return load_catalog("default", **props)


def get_table_names(catalog, namespace):
    tables = catalog.list_tables(namespace)
    return {t[1] for t in tables}


def get_column_info(table):
    return {
        field.name: field.field_type
        for field in table.schema().fields
    }


def validate_identifier(name, valid_set, kind="identifier"):
    if name not in valid_set:
        raise ValueError(
            f"Unknown {kind} '{name}'. "
            f"Available: {', '.join(sorted(valid_set))}"
        )


def _coerce(val):
    if isinstance(val, (datetime.datetime, datetime.date)):
        return val.isoformat()
    if isinstance(val, datetime.timedelta):
        return val.total_seconds()
    if isinstance(val, decimal.Decimal):
        return float(val)
    if isinstance(val, bytes):
        return val.decode("utf-8", errors="replace")
    return val


def arrow_type_category(arrow_type):
    if (pa.types.is_integer(arrow_type)
            or pa.types.is_floating(arrow_type)
            or pa.types.is_decimal(arrow_type)):
        return "number"
    return "string"


# ---------------------------------------------------------------------------
# Query helpers
# ---------------------------------------------------------------------------

def build_iceberg_filter(filters):
    """Translate QuerySpecArtifact filters to PyIceberg expressions.

    Returns (iceberg_expr, post_filters) where post_filters are ops that
    cannot be pushed down (e.g. 'contains') and must be applied after scan.
    """
    expr = AlwaysTrue()
    post_filters = []

    for f in filters:
        col = f["column"]
        op = f["op"]
        val = f.get("value")

        if op == "eq":
            if val is None:
                expr = And(expr, IsNull(col))
            else:
                expr = And(expr, EqualTo(col, val))
        elif op == "ne":
            if val is None:
                expr = And(expr, NotNull(col))
            else:
                expr = And(expr, NotEqualTo(col, val))
        elif op == "gt":
            expr = And(expr, GreaterThan(col, val))
        elif op == "gte":
            expr = And(expr, GreaterThanOrEqual(col, val))
        elif op == "lt":
            expr = And(expr, LessThan(col, val))
        elif op == "lte":
            expr = And(expr, LessThanOrEqual(col, val))
        elif op == "in":
            vals = val if isinstance(val, list) else [val]
            expr = And(expr, In(col, vals))
        elif op == "not_in":
            vals = val if isinstance(val, list) else [val]
            expr = And(expr, NotIn(col, vals))
        elif op == "is_null":
            expr = And(expr, IsNull(col))
        elif op == "is_not_null":
            expr = And(expr, NotNull(col))
        elif op == "contains":
            post_filters.append(f)
        else:
            raise ValueError(
                f"Unknown filter op '{op}'. Supported: eq, ne, gt, gte, "
                f"lt, lte, contains, in, not_in, is_null, is_not_null"
            )

    return expr, post_filters


def apply_post_filters(arrow_table, post_filters):
    for f in post_filters:
        col = f["column"]
        val = f.get("value")
        if f["op"] == "contains":
            mask = pc.match_substring(arrow_table[col], val)
            arrow_table = arrow_table.filter(mask)
    return arrow_table


def apply_aggregations(arrow_table, group_by, aggregations):
    AGG_MAP = {
        "sum": "sum", "count": "count", "avg": "mean",
        "min": "min", "max": "max",
    }

    agg_specs = []
    aliases = []

    for agg in aggregations:
        func = agg["function"].lower()
        col = agg["column"]
        alias = agg.get("alias", f"{func}_{col}")
        if func not in AGG_MAP:
            raise ValueError(
                f"Unknown aggregation '{func}'. "
                f"Supported: {', '.join(sorted(AGGREGATION_FUNCTIONS))}"
            )
        agg_specs.append((col, AGG_MAP[func]))
        aliases.append(alias)

    result = arrow_table.group_by(group_by).aggregate(agg_specs)

    rename = {}
    for (col, func), alias in zip(agg_specs, aliases):
        pa_name = f"{col}_{func}"
        if pa_name != alias:
            rename[pa_name] = alias

    if rename:
        names = [rename.get(n, n) for n in result.column_names]
        result = result.rename_columns(names)

    return result


def apply_ordering(arrow_table, ordering):
    sort_keys = []
    for o in ordering:
        col = o["column"]
        direction = o.get("direction", "asc").lower()
        order = "ascending" if direction == "asc" else "descending"
        sort_keys.append((col, order))
    indices = pc.sort_indices(arrow_table, sort_keys=sort_keys)
    return arrow_table.take(indices)


# ---------------------------------------------------------------------------
# QueryProcessor
# ---------------------------------------------------------------------------

class QueryProcessor(RemoteActionService):

    inputs = {
        "query": {"artifact-type": "QuerySpecArtifact"},
    }
    outputs = {
        "results": {"artifact-type": "TabularArtifact"},
    }

    def __init__(self, **params):
        namespace = params.pop("namespace", None) or os.environ.get(
            "ICEBERG_NAMESPACE", "default"
        )
        super(QueryProcessor, self).__init__(**params)

        self.catalog = build_catalog()
        self.namespace = namespace
        self.table_names = get_table_names(self.catalog, self.namespace)

        logger.info(
            f"QueryProcessor initialized, "
            f"namespace: {self.namespace}, "
            f"tables: {', '.join(sorted(self.table_names))}"
        )

    async def process(self, invocation, inputs):

        if "query" not in inputs:
            raise ValueError(
                "Missing 'query' (QuerySpecArtifact). "
                f"Available tables: "
                f"{', '.join(sorted(self.table_names))}"
            )

        query_spec = inputs["query"][0]

        if not isinstance(query_spec, dict) or "type" not in query_spec:
            raise ValueError(
                "Invalid query spec: must be a QuerySpecArtifact "
                "with a 'type' field"
            )

        spec_type = query_spec.get("type")
        t0 = time.monotonic()

        if spec_type == "select":
            arrow_table = self._execute_select(query_spec)
        elif spec_type == "join":
            arrow_table = self._execute_join(query_spec)
        else:
            raise ValueError(
                f"Unsupported query type '{spec_type}'. "
                f"Supported: select, join"
            )

        columns = [
            {
                "name": name,
                "type": arrow_type_category(
                    arrow_table.schema.field(name).type
                ),
            }
            for name in arrow_table.column_names
        ]

        total = arrow_table.num_rows

        for offset in range(0, total, BATCH_SIZE):
            batch = arrow_table.slice(offset, BATCH_SIZE)
            rows = [
                {
                    name: _coerce(batch.column(name)[i].as_py())
                    for name in arrow_table.column_names
                }
                for i in range(batch.num_rows)
            ]
            await invocation.send(
                "results",
                {"columns": columns, "rows": rows},
            )

        duration_ms = int((time.monotonic() - t0) * 1000)
        logger.info(f"Query returned {total} rows")

        await self._emit_explain_detail(
            invocation, query_spec, total, duration_ms,
        )

        await invocation.close()

        return None

    def _load_table(self, table_name):
        self.table_names = get_table_names(self.catalog, self.namespace)
        validate_identifier(table_name, self.table_names, "table")
        return self.catalog.load_table(f"{self.namespace}.{table_name}")

    def _scan_with_filters(self, table, filters, column_info):
        for f in filters:
            validate_identifier(f["column"], set(column_info), "column")
        iceberg_expr, post_filters = build_iceberg_filter(filters)
        arrow_table = table.scan(row_filter=iceberg_expr).to_arrow()
        if post_filters:
            arrow_table = apply_post_filters(arrow_table, post_filters)
        return arrow_table

    def _execute_select(self, spec):
        table_name = spec.get("table", "")
        table = self._load_table(table_name)
        column_info = get_column_info(table)

        selected = spec.get("columns")
        group_by = spec.get("group_by")
        aggregations = spec.get("aggregations")
        ordering = spec.get("ordering")
        limit = spec.get("limit")

        if selected and not (aggregations and group_by):
            for col in selected:
                validate_identifier(col, set(column_info), "column")
        if group_by:
            for col in group_by:
                validate_identifier(col, set(column_info), "column")
        if aggregations:
            for agg in aggregations:
                func = agg["function"].lower()
                if func not in AGGREGATION_FUNCTIONS:
                    raise ValueError(
                        f"Unknown aggregation '{func}'. Supported: "
                        f"{', '.join(sorted(AGGREGATION_FUNCTIONS))}"
                    )
                validate_identifier(
                    agg["column"], set(column_info), "column"
                )
        if ordering:
            for o in ordering:
                validate_identifier(
                    o["column"], set(column_info), "column"
                )

        filters = spec.get("filters", [])
        for f in filters:
            validate_identifier(f["column"], set(column_info), "column")

        iceberg_expr, post_filters = build_iceberg_filter(filters)

        needs_post = bool(post_filters or aggregations or ordering)

        scan_kwargs = {"row_filter": iceberg_expr}
        if limit is not None and not needs_post:
            scan_kwargs["limit"] = int(limit)

        arrow_table = table.scan(**scan_kwargs).to_arrow()

        if post_filters:
            arrow_table = apply_post_filters(arrow_table, post_filters)

        if aggregations and group_by:
            arrow_table = apply_aggregations(
                arrow_table, group_by, aggregations,
            )

        if ordering:
            available = set(arrow_table.column_names)
            for o in ordering:
                validate_identifier(o["column"], available, "column")
            arrow_table = apply_ordering(arrow_table, ordering)

        if limit is not None and needs_post:
            arrow_table = arrow_table.slice(0, int(limit))

        if selected and not (aggregations and group_by):
            arrow_table = arrow_table.select(selected)

        return arrow_table

    def _execute_join(self, spec):
        left_spec = spec["left"]
        right_spec = spec["right"]

        left_name = left_spec.get("table", "")
        right_name = right_spec.get("table", "")

        left_table = self._load_table(left_name)
        right_table = self._load_table(right_name)

        left_cols = get_column_info(left_table)
        right_cols = get_column_info(right_table)

        on_clauses = spec.get("on", [])
        if not on_clauses:
            raise ValueError(
                "Join spec must have at least one 'on' clause"
            )

        for clause in on_clauses:
            validate_identifier(
                clause["left_column"], set(left_cols), "column",
            )
            validate_identifier(
                clause["right_column"], set(right_cols), "column",
            )

        left_arrow = self._scan_with_filters(
            left_table, left_spec.get("filters", []), left_cols,
        )
        right_arrow = self._scan_with_filters(
            right_table, right_spec.get("filters", []), right_cols,
        )

        left_keys = [c["left_column"] for c in on_clauses]
        right_keys = [c["right_column"] for c in on_clauses]

        overlap = (
            set(left_arrow.column_names)
            & set(right_arrow.column_names)
        )
        join_right_keys = set(right_keys)
        cols_to_rename = overlap - join_right_keys

        if cols_to_rename:
            new_names = [
                f"{right_name}.{col}" if col in cols_to_rename else col
                for col in right_arrow.column_names
            ]
            right_arrow = right_arrow.rename_columns(new_names)

        result = left_arrow.join(
            right_arrow,
            keys=left_keys,
            right_keys=(
                right_keys if left_keys != right_keys else None
            ),
            join_type="inner",
            coalesce_keys=True,
        )

        group_by = spec.get("group_by")
        aggregations = spec.get("aggregations")

        if aggregations and group_by:
            all_cols = set(result.column_names)
            for col in group_by:
                validate_identifier(col, all_cols, "column")
            for agg in aggregations:
                func = agg["function"].lower()
                if func not in AGGREGATION_FUNCTIONS:
                    raise ValueError(
                        f"Unknown aggregation '{func}'. Supported: "
                        f"{', '.join(sorted(AGGREGATION_FUNCTIONS))}"
                    )
                validate_identifier(agg["column"], all_cols, "column")
            result = apply_aggregations(
                result, group_by, aggregations,
            )

        return result

    async def _emit_explain_detail(
        self, invocation, query_spec, total, duration_ms,
    ):
        cap = invocation.explain_text_limit

        def _cap(text):
            if len(text) <= cap:
                return text
            return text[:cap] + f"... [{len(text)} chars]"

        base_uri = (
            invocation.parent_uri
            or f"urn:tg:action:{invocation.run_id}:{invocation.step_id}"
        )

        spec_json = json.dumps(query_spec, indent=2)

        node = {
            "@id": base_uri + "/iceberg-query",
            "@type": [
                "http://www.w3.org/ns/prov#Entity",
                "https://trustgraph.ai/ns/IcebergQuery",
            ],
            "http://www.w3.org/2000/01/rdf-schema#label": [
                {"@value": "Iceberg Query"},
            ],
            "https://trustgraph.ai/ns/durationMs": [
                {"@value": str(duration_ms)},
            ],
            "https://trustgraph.ai/ns/querySpec": [
                {"@value": _cap(spec_json)},
            ],
            "https://trustgraph.ai/ns/queryType": [
                {"@value": query_spec.get("type", "")},
            ],
            "https://trustgraph.ai/ns/resultCount": [
                {"@value": str(total)},
            ],
            "https://trustgraph.ai/ns/columnCount": [
                {"@value": str(len(query_spec.get("columns", [])))},
            ],
        }

        if query_spec.get("type") == "select":
            node["https://trustgraph.ai/ns/table"] = [
                {"@value": query_spec.get("table", "")},
            ]
            if query_spec.get("filters"):
                node["https://trustgraph.ai/ns/filterCount"] = [
                    {"@value": str(len(query_spec["filters"]))},
                ]

        if invocation.parent_uri:
            node["http://www.w3.org/ns/prov#wasDerivedFrom"] = [
                {"@id": invocation.parent_uri},
            ]

        await invocation.send_explain({"graph": [node]})

    @staticmethod
    def add_args(parser):
        RemoteActionService.add_args(parser)

        parser.add_argument(
            "--namespace",
            default=os.environ.get("ICEBERG_NAMESPACE", "default"),
            help="Iceberg namespace (default: default)",
        )

        parser.add_argument(
            "--catalog-uri",
            default=os.environ.get("ICEBERG_CATALOG_URI"),
            help="Iceberg catalog URI",
        )

        for action in parser._actions:
            if "--topic" in action.option_strings:
                action.default = query_topic
                break


# ---------------------------------------------------------------------------
# IngestProcessor
# ---------------------------------------------------------------------------

class IngestProcessor(RemoteActionService):

    inputs = {
        "spec": {"artifact-type": "IngestSpecArtifact"},
        "data": {"artifact-type": "TabularArtifact"},
    }
    outputs = {
        "result": {"artifact-type": "TabularArtifact"},
    }

    def __init__(self, **params):
        namespace = params.pop("namespace", None) or os.environ.get(
            "ICEBERG_NAMESPACE", "default"
        )
        super(IngestProcessor, self).__init__(**params)

        self.catalog = build_catalog()
        self.namespace = namespace

        logger.info(
            f"IngestProcessor initialized, namespace: {self.namespace}"
        )

    async def process(self, invocation, inputs):

        if "spec" not in inputs:
            raise ValueError(
                "Missing 'spec' (IngestSpecArtifact)"
            )

        spec = inputs["spec"][0]

        if not isinstance(spec, dict) or "type" not in spec:
            raise ValueError(
                "Invalid ingest spec: must have a 'type' field"
            )

        spec_type = spec["type"]
        t0 = time.monotonic()

        if spec_type == "create-namespace":
            result = self._create_namespace(spec)
        elif spec_type == "create-table":
            result = self._create_table(spec)
        elif spec_type == "insert":
            result = self._execute_insert(spec, inputs)
        else:
            raise ValueError(
                f"Unsupported ingest type '{spec_type}'. "
                f"Supported: create-namespace, create-table, insert"
            )

        duration_ms = int((time.monotonic() - t0) * 1000)

        await invocation.send("result", result)

        await self._emit_explain_detail(
            invocation, spec, duration_ms,
        )

        await invocation.close()

        return None

    def _resolve_namespace(self, spec):
        return spec.get("namespace", self.namespace)

    def _create_namespace(self, spec):
        ns = self._resolve_namespace(spec)
        if not ns:
            raise ValueError(
                "create-namespace requires 'namespace'"
            )

        self.catalog.create_namespace_if_not_exists(ns)
        logger.info(f"Namespace created: {ns}")

        return {
            "columns": [
                {"name": "namespace", "type": "string"},
                {"name": "status", "type": "string"},
            ],
            "rows": [{"namespace": ns, "status": "created"}],
        }

    def _create_table(self, spec):
        table_name = spec.get("table")
        if not table_name:
            raise ValueError("create-table requires 'table'")

        columns = spec.get("columns")
        if not columns:
            raise ValueError("create-table requires 'columns'")

        fields = []
        for col in columns:
            name = col["name"]
            col_type = col["type"]
            arrow_type = ARROW_TYPE_MAP.get(col_type)
            if arrow_type is None:
                raise ValueError(
                    f"Unknown column type '{col_type}'. "
                    f"Supported: "
                    f"{', '.join(sorted(ARROW_TYPE_MAP))}"
                )
            fields.append(pa.field(name, arrow_type))

        arrow_schema = pa.schema(fields)
        ns = self._resolve_namespace(spec)
        identifier = f"{ns}.{table_name}"

        self.catalog.create_table_if_not_exists(
            identifier, schema=arrow_schema,
        )

        logger.info(f"Table created: {identifier}")

        return {
            "columns": [
                {"name": "table", "type": "string"},
                {"name": "status", "type": "string"},
            ],
            "rows": [{"table": identifier, "status": "created"}],
        }

    def _execute_insert(self, spec, inputs):
        table_name = spec.get("table")
        if not table_name:
            raise ValueError("insert requires 'table'")

        mode = spec.get("mode", "append")
        if mode not in ("append", "overwrite"):
            raise ValueError(
                f"Unknown insert mode '{mode}'. "
                f"Supported: append, overwrite"
            )

        data_batches = inputs.get("data", [])
        if not data_batches:
            raise ValueError(
                "insert requires 'data' (TabularArtifact)"
            )

        all_rows = []
        for batch in data_batches:
            all_rows.extend(batch.get("rows", []))

        if not all_rows:
            raise ValueError("No data rows provided for insert")

        ns = self._resolve_namespace(spec)
        identifier = f"{ns}.{table_name}"
        table = self.catalog.load_table(identifier)

        arrow_schema = schema_to_pyarrow(table.schema())
        arrow_table = pa.Table.from_pylist(all_rows, schema=arrow_schema)

        if mode == "overwrite":
            table.overwrite(arrow_table)
        else:
            table.append(arrow_table)

        total = len(all_rows)
        logger.info(
            f"Inserted {total} rows into {identifier} (mode={mode})"
        )

        return {
            "columns": [
                {"name": "table", "type": "string"},
                {"name": "rows_written", "type": "number"},
                {"name": "mode", "type": "string"},
            ],
            "rows": [{
                "table": identifier,
                "rows_written": total,
                "mode": mode,
            }],
        }

    async def _emit_explain_detail(self, invocation, spec, duration_ms):
        cap = invocation.explain_text_limit

        def _cap(text):
            if len(text) <= cap:
                return text
            return text[:cap] + f"... [{len(text)} chars]"

        base_uri = (
            invocation.parent_uri
            or f"urn:tg:action:{invocation.run_id}:{invocation.step_id}"
        )

        spec_json = json.dumps(spec, indent=2)

        node = {
            "@id": base_uri + "/iceberg-ingest",
            "@type": [
                "http://www.w3.org/ns/prov#Entity",
                "https://trustgraph.ai/ns/IcebergIngest",
            ],
            "http://www.w3.org/2000/01/rdf-schema#label": [
                {"@value": "Iceberg Ingest"},
            ],
            "https://trustgraph.ai/ns/durationMs": [
                {"@value": str(duration_ms)},
            ],
            "https://trustgraph.ai/ns/ingestSpec": [
                {"@value": _cap(spec_json)},
            ],
            "https://trustgraph.ai/ns/ingestType": [
                {"@value": spec.get("type", "")},
            ],
        }

        if spec.get("table"):
            node["https://trustgraph.ai/ns/table"] = [
                {"@value": spec["table"]},
            ]

        if invocation.parent_uri:
            node["http://www.w3.org/ns/prov#wasDerivedFrom"] = [
                {"@id": invocation.parent_uri},
            ]

        await invocation.send_explain({"graph": [node]})

    @staticmethod
    def add_args(parser):
        RemoteActionService.add_args(parser)

        parser.add_argument(
            "--namespace",
            default=os.environ.get("ICEBERG_NAMESPACE", "default"),
            help="Iceberg namespace (default: default)",
        )

        parser.add_argument(
            "--catalog-uri",
            default=os.environ.get("ICEBERG_CATALOG_URI"),
            help="Iceberg catalog URI",
        )

        for action in parser._actions:
            if "--topic" in action.option_strings:
                action.default = ingest_topic
                break


# ---------------------------------------------------------------------------
# Combined launcher
# ---------------------------------------------------------------------------

async def launch_all(args):
    async with asyncio.TaskGroup() as tg:
        q_args = dict(
            args, topic=query_topic, id="iceberg-query", taskgroup=tg,
        )
        q = QueryProcessor(**q_args)
        await q.start()
        tg.create_task(q.run())

        i_args = dict(
            args, topic=ingest_topic, id="iceberg-ingest", taskgroup=tg,
        )
        i = IngestProcessor(**i_args)
        await i.start()
        tg.create_task(i.run())


def run():
    import argparse

    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    RemoteActionService.add_args(parser)

    parser.add_argument(
        "--namespace",
        default=os.environ.get("ICEBERG_NAMESPACE", "default"),
        help="Iceberg namespace (default: default)",
    )
    parser.add_argument(
        "--catalog-uri",
        default=os.environ.get("ICEBERG_CATALOG_URI"),
        help="Iceberg catalog URI",
    )

    args = vars(parser.parse_args())

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
    )

    while True:
        try:
            asyncio.run(launch_all(args))
        except Exception as e:
            logger.error(f"Service error: {e}")
            time.sleep(4)


def run_query():
    QueryProcessor.launch("iceberg-query-service", __doc__)


def run_ingest():
    IngestProcessor.launch("iceberg-ingest-service", __doc__)


if __name__ == "__main__":
    run()

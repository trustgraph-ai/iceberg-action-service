"""
Iceberg Action Service - executes structured queries against Apache Iceberg
tables via PyIceberg.

A general-purpose TrustGraph remote action service that translates
QuerySpecArtifact queries into scans and runs them against an Apache Iceberg
catalog.

Inputs:
    query: QuerySpecArtifact — a query specification with table,
    columns, filters, ordering, limit, group_by, and aggregations.

Outputs:
    results: TabularArtifact with the query results.

Example remote-action config:
{
    "iceberg-query": "{
        \\"request-topic\\": \\"request:tg:iceberg-query\\",
        \\"response-topic\\": \\"response:tg:iceberg-query\\"
    }"
}
"""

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

from trustgraph.base import RemoteActionService

logger = logging.getLogger(__name__)

default_ident = "iceberg-action-service"
default_topic = "iceberg-query"

BATCH_SIZE = 20

AGGREGATION_FUNCTIONS = {"sum", "count", "avg", "min", "max"}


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

    # Pass through ICEBERG_CATALOG_PROP_* env vars as catalog properties.
    # Double underscores map to dots: ICEBERG_CATALOG_PROP_S3__ENDPOINT -> s3.endpoint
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


class Processor(RemoteActionService):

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
        super(Processor, self).__init__(**params)

        self.catalog = build_catalog()
        self.namespace = namespace
        self.table_names = get_table_names(self.catalog, self.namespace)

        logger.info(
            f"Iceberg action service initialized, "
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

        if selected:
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
                action.default = default_topic
                break


def run():
    Processor.launch(default_ident, __doc__)


if __name__ == "__main__":
    run()

"""Turn config/gold.yml into the SQL of the gold dimensions (ADR 0006).

Place in the flow: silver -> gold. transformations/dimensions.py runs what is made here. Everything
here is config in, SQL text out, so it can be tested without Spark.

Steps:
1. Read the config, and check that every entity and product has a line.
2. Make dim_date, dim_entity and dim_product from config only.
3. Make dim_customer and dim_policy from the history tables of silver: SCD type 2, for all entities
   together, without erased people.
4. Give every dimension an unknown member with key -1, for facts whose parent is missing.

Every dimension is a Dimension: a name, columns with types and comments, and a query. The columns
become the table definition, which is needed to declare a primary key.

Exam §9: dimensional model (star schema, surrogate keys, SCD type 2, unknown member).
"""

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from common.domains import SourceTable

# The first version of a record is extended to this day, and the current version has no end. Real
# dates and not null, so that a join needs only: valid_from <= date AND date < valid_to.
BEGINNING, FOREVER = "1900-01-01", "9999-12-31"
UNKNOWN_KEY = -1
FREQUENCIES = ("monthly", "single")


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    comment: str = ""

    @property
    def unknown(self) -> str:
        """SQL for the value in the unknown member: a word for text, so that reports show it."""
        value = "'Unknown'" if self.type == "STRING" else "NULL"
        return f"CAST({value} AS {self.type}) AS {self.name}"


@dataclass(frozen=True)
class Dimension:
    """One dimension table. The first column is always the surrogate key."""

    name: str
    comment: str
    columns: list[Column]
    query: str  # without the unknown member

    @property
    def key(self) -> str:
        return self.columns[0].name

    @property
    def schema(self) -> str:
        """The column list of the table, with an informational primary key.

        Informational means that Databricks does not check it: duplicates would be stored without an
        error, so a data test checks it. It documents the model, and BI tools use it to find the
        joins. The column must be NOT NULL, or the primary key is refused. NOT NULL is enforced.

        No RELY: that lets the optimizer trust the key, for example to skip a DISTINCT. If the key
        is then not unique after all, queries give wrong results.

        Exam §9: informational constraints.
        """
        lines = [
            f"{column.name} {column.type}{' NOT NULL' if column.name == self.key else ''}"
            f" COMMENT '{column.comment}'"
            for column in self.columns
        ]
        return ", ".join([*lines, f"CONSTRAINT {self.name}_pk PRIMARY KEY ({self.key})"])

    @property
    def sql(self) -> str:
        """The query with the unknown member.

        The CAST per column makes the types exactly those of the schema. UNION ALL would otherwise
        pick a common type, and the table would refuse the result.
        """
        names = ", ".join(f"CAST({c.name} AS {c.type}) AS {c.name}" for c in self.columns)
        unknown = [f"CAST({UNKNOWN_KEY} AS {self.columns[0].type}) AS {self.key}"]
        for column in self.columns[1:]:
            fixed = UNKNOWN_PERIOD.get(column.name)
            unknown.append(f"{fixed} AS {column.name}" if fixed else column.unknown)
        return f"SELECT {names} FROM ({self.query}) UNION ALL SELECT {', '.join(unknown)}"


# The unknown member is always valid, so that a join on a period can find it too.
UNKNOWN_PERIOD = {
    "valid_from": f"DATE'{BEGINNING}'",
    "valid_to": f"DATE'{FOREVER}'",
    "is_current": "true",
}
ENTITY = Column("entity", "STRING", "Legal entity: life, syariah or general")


def key_sql(*parts: str) -> str:
    """SQL for a surrogate key: a hash of the business key.

    A materialized view has no identity columns, and a sequence would give every row another number
    after a full refresh. A hash is always the same for the same record, so facts and dimensions can
    calculate it independently of each other.

    Gotcha: the types count too. The same moment as DATE and as TIMESTAMP gives two hashes.
    """
    return f"xxhash64({', '.join(parts)})"


def erased_sql(events: str) -> str:
    """SQL for the people with an erasure request, as entity and customer_id.

    Temporary: the erasure job will remove closed requests from bronze, and before that, this must
    read governance.erasure_log instead (docs/backlog.md). It is the only place to change.

    Exam §6: right to erasure.
    """
    return f"""
            SELECT DISTINCT entity, payload:customer_id::string AS customer_id FROM {events}
            WHERE event_type = 'erasure_requests' AND size(_quarantine_reasons) = 0"""


def _text_rows(rows: list[list[str]]) -> str:
    """Rows for VALUES. A quote in a name gets a backslash, or it would end the text.

    Gotcha: doubling the quote, as in most databases, does not work in Spark. It reads 'a''b' as two
    texts next to each other and joins them, so the quote disappears.
    """
    quoted = (", ".join("'" + v.replace("'", "\\'") + "'" for v in row) for row in rows)
    return ", ".join(f"({row})" for row in quoted)


def date_dimension(first: str, last: str) -> Dimension:
    """One row per day. The key is a readable number, such as 20260131.

    sequence() makes an array with all days, and explode() turns it into rows.
    """
    query = f"""
        SELECT CAST(date_format(date, 'yyyyMMdd') AS INT) AS date_key, date,
            year(date) AS year, quarter(date) AS quarter, month(date) AS month,
            trunc(date, 'MM') AS month_start, date_format(date, 'MMMM') AS month_name,
            date_format(date, 'EEEE') AS day_name,
            -- dayofweek counts from Sunday = 1 to Saturday = 7
            dayofweek(date) IN (1, 7) AS is_weekend
        FROM (SELECT explode(sequence(DATE'{first}', DATE'{last}', INTERVAL 1 DAY)) AS date)"""
    columns = [
        Column("date_key", "INT", "The day as a number, yyyymmdd. -1 = no date"),
        Column("date", "DATE", "The day"),
        Column("year", "INT", "Calendar year"),
        Column("quarter", "INT", "Quarter, 1 to 4"),
        Column("month", "INT", "Month, 1 to 12"),
        Column("month_start", "DATE", "First day of the month, to group by month"),
        Column("month_name", "STRING", "Name of the month"),
        Column("day_name", "STRING", "Name of the day"),
        Column("is_weekend", "BOOLEAN", "Saturday or Sunday"),
    ]
    return Dimension("dim_date", "Calendar, shared by all entities", columns, query)


def entity_dimension(entities: dict[str, dict[str, str]]) -> Dimension:
    rows = [[entity, e["entity_name"], e["business"]] for entity, e in entities.items()]
    query = f"""
        SELECT {key_sql("entity")} AS entity_key, *
        FROM VALUES {_text_rows(rows)} AS t(entity, entity_name, business)"""
    columns = [
        Column("entity_key", "BIGINT", "Surrogate key: hash of entity"),
        ENTITY,
        Column("entity_name", "STRING", "Name for reports"),
        Column("business", "STRING", "Kinds of insurance"),
    ]
    return Dimension("dim_entity", "The legal entities", columns, query)


def product_dimension(products: dict[str, dict[str, dict[str, str]]]) -> Dimension:
    """Products belong to one entity: health of Life and of Syariah are different contracts."""
    rows = [
        [entity, product, spec["product_name"], spec["assumed_payment_frequency"]]
        for entity, specs in products.items()
        for product, spec in specs.items()
    ]
    names = "entity, product, product_name, assumed_payment_frequency"
    query = f"""
        SELECT {key_sql("entity", "product")} AS product_key, *
        FROM VALUES {_text_rows(rows)} AS t({names})"""
    columns = [
        Column("product_key", "BIGINT", "Surrogate key: hash of entity and product"),
        ENTITY,
        Column("product", "STRING", "Standard product code"),
        Column("product_name", "STRING", "Name for reports"),
        Column(
            "assumed_payment_frequency",
            "STRING",
            "ASSUMPTION, not sent by any source: monthly or single. Used for earned premium",
        ),
    ]
    return Dimension("dim_product", "Products per entity", columns, query)


def history_dimension(
    name: str, spec: dict[str, Any], histories: dict[str, str], events: str
) -> Dimension:
    """An SCD type 2 dimension for all entities, from {entity: history table} of silver.

    How it works:
    1. `versions` puts the entities together. Life has dates and the others have times, so both
       become times: UNION ALL needs one type, and the key must be calculated from one type.
    2. `erased` holds the people with an erasure request, and the anti join leaves them out. Only
       them: a record that the source deleted for another reason keeps its closed versions.
    3. `per_day` keeps the last version of each day, because facts have only dates.
    4. `dated` makes the periods. The first version starts at the beginning of time, because the
       first delivery only says since when the source reports a record.
    5. A version that would start and end on the same day is left out: no date can fall in it. That
       is a record that was changed and deleted on one day.

    The window functions all have PARTITION BY. Without it, all rows would go to one task, and the
    materialized view could not be refreshed incrementally.

    Exam §3: window functions, anti join. Exam §9: SCD type 2.
    """
    id_column = next(iter(spec["columns"]))
    selected = ", ".join(
        f"{column['from']} AS {column_name}" if "from" in column else column_name
        for column_name, column in spec["columns"].items()
    )
    versions = " UNION ALL ".join(
        f"SELECT '{entity}' AS entity, {selected}, CAST(__START_AT AS TIMESTAMP) AS recorded_from,"
        f" CAST(__END_AT AS TIMESTAMP) AS recorded_to FROM {table}"
        for entity, table in histories.items()
    )
    query = f"""
        WITH versions AS ({versions}),
        erased AS ({erased_sql(events)}),
        per_day AS (
            SELECT versions.* FROM versions LEFT ANTI JOIN erased
                ON versions.entity = erased.entity AND versions.customer_id = erased.customer_id
            QUALIFY row_number() OVER (PARTITION BY versions.entity, versions.{id_column},
                to_date(recorded_from) ORDER BY recorded_from DESC) = 1),
        dated AS (
            SELECT *,
                CASE WHEN row_number() OVER (
                        PARTITION BY entity, {id_column} ORDER BY recorded_from) = 1
                    THEN DATE'{BEGINNING}' ELSE to_date(recorded_from) END AS valid_from,
                coalesce(to_date(recorded_to), DATE'{FOREVER}') AS valid_to
            FROM per_day)
        SELECT {key_sql("entity", id_column, "recorded_from")} AS {name}_key, *,
            recorded_to IS NULL AS is_current
        FROM dated WHERE valid_from < valid_to"""
    columns = [
        Column(f"{name}_key", "BIGINT", f"Surrogate key: hash of entity, {id_column}, start"),
        ENTITY,
        *(Column(c, s["type"], s.get("comment", "")) for c, s in spec["columns"].items()),
        Column("valid_from", "DATE", "First day of this version. First version: 1900-01-01"),
        Column("valid_to", "DATE", "First day after this version. Current version: 9999-12-31"),
        Column("recorded_from", "TIMESTAMP", "When the source recorded this version"),
        Column("is_current", "BOOLEAN", "False for old versions and for deleted records"),
    ]
    comment = f"Every version of the {spec['domain']} of all entities (SCD type 2)"
    return Dimension(f"dim_{name}", comment, columns, query)


# Checks the config before any table is defined, so that a mistake stops the update at the start. A
# missing product would otherwise only show up as facts with an unknown product.
def parse_gold(
    raw: dict[str, Any], mappings: dict[str, Any], sources: list[SourceTable]
) -> dict[str, Any]:
    entities = {source.entity for source in sources}
    if set(raw["entities"]) != entities:
        raise ValueError(f"gold.yml: entities must be exactly {sorted(entities)}")
    for entity in entities:
        known, given = set(mappings["product"][entity].values()), raw["products"].get(entity, {})
        if set(given) != known:
            raise ValueError(f"gold.yml: products of {entity} must be exactly {sorted(known)}")
        for product, spec in given.items():
            if spec["assumed_payment_frequency"] not in FREQUENCIES:
                raise ValueError(f"gold.yml: {product}: frequency must be one of {FREQUENCIES}")
    for name, spec in raw["history"].items():
        # Without this column, the policies of an erased person could not be left out.
        if "customer_id" not in spec["columns"]:
            raise ValueError(f"gold.yml: {name} needs customer_id, to leave out erased people")
    return raw


def load_dimensions(
    folder: Path, sources: list[SourceTable], silver: str, events: str
) -> list[Dimension]:
    """All dimensions, from config. `silver` is a schema, and `events` the checked events table."""
    raw, mappings = (
        yaml.safe_load((folder / name).read_text(encoding="utf-8"))
        for name in ("gold.yml", "code_mappings.yml")
    )
    config = parse_gold(raw, mappings, sources)
    histories = {
        name: {
            s.entity: f"{silver}.{s.name}_history" for s in sources if s.domain == spec["domain"]
        }
        for name, spec in config["history"].items()
    }
    return [
        date_dimension(**{name: str(day) for name, day in config["calendar"].items()}),
        entity_dimension(config["entities"]),
        product_dimension(config["products"]),
        *(
            history_dimension(name, spec, histories[name], events)
            for name, spec in config["history"].items()
        ),
    ]

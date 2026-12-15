import pyarrow as pa
import pyarrow.csv as arrow_csv
from pyiceberg.catalog import load_catalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import MonthTransform
from pyiceberg.types import BooleanType, DateType, DecimalType, IntegerType, ListType, LongType, NestedField, StringType


def open_catalog(run_dir, run_id, profile=None):
    properties = {"type": "sql", "uri": f"sqlite:///{(run_dir / 'catalog.sqlite').as_posix()}"}
    if profile is None:
        properties["warehouse"] = (run_dir / "warehouse").as_uri()
        properties["py-io-impl"] = "pyiceberg.io.fsspec.FsspecFileIO"
    else:
        properties.update({
            "warehouse": f"s3://hh-lake/lab6/{run_id}",
            "s3.endpoint": profile["endpoint"],
            "s3.region": profile["region"],
            "s3.access-key-id": profile["access_key"],
            "s3.secret-access-key": profile["secret_key"],
        })
    catalog = load_catalog("lab6", **properties)
    catalog.create_namespace_if_not_exists("vacancies")
    return catalog


def bronze_schema(columns):
    return Schema(*(NestedField(index, name, StringType()) for index, name in enumerate(columns, start=1)))


SILVER_SCHEMA = Schema(
    NestedField(1, "source", StringType()),
    NestedField(2, "vacancy_id", StringType()),
    NestedField(3, "name", StringType()),
    NestedField(4, "published_at", DateType()),
    NestedField(5, "snapshot_date", DateType()),
    NestedField(6, "area", StringType()),
    NestedField(7, "experience", StringType()),
    NestedField(8, "skills", ListType(element_id=9, element_type=StringType())),
    NestedField(10, "salary_from", DecimalType(18, 2)),
    NestedField(11, "salary_to", DecimalType(18, 2)),
    NestedField(12, "currency", StringType()),
    NestedField(13, "gross", BooleanType()),
    NestedField(14, "salary_net_rub", DecimalType(18, 2)),
)
SILVER_PARTITION = PartitionSpec(PartitionField(
    source_id=4, field_id=1000, transform=MonthTransform(), name="published_month",
))
GOLD_SCHEMA = Schema(
    NestedField(1, "kind", IntegerType()),
    NestedField(2, "skills", ListType(element_id=3, element_type=StringType())),
    NestedField(4, "vacancies_n", LongType()),
    NestedField(5, "salary_n", LongType()),
    NestedField(6, "median_net_rub", DecimalType(18, 2)),
)


def append_csv(table, source):
    options = arrow_csv.ConvertOptions(column_types={field.name: pa.string() for field in table.schema().fields})
    schema = table.schema().as_arrow()
    total = 0
    with arrow_csv.open_csv(
        source, read_options=arrow_csv.ReadOptions(block_size=16 * 1024**2),
        parse_options=arrow_csv.ParseOptions(newlines_in_values=True), convert_options=options,
    ) as batches, table.transaction() as transaction:
        for batch in batches:
            transaction.append(pa.Table.from_batches([batch]).cast(schema))
            total += batch.num_rows
    return total

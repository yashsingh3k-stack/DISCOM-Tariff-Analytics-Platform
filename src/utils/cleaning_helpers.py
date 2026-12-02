import re
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

NULL_SENTINELS = {"", "na", "n/a", "null", "none", "-", "--"}


def to_snake_case(column_name: str) -> str:
    cleaned = column_name.strip().lower().replace("&", "and").replace("%", "pct")
    return re.sub(r"[^a-z0-9]+", "_", cleaned).strip("_")


def standardize_column_names(df: DataFrame) -> DataFrame:
    for col_name in df.columns:
        df = df.withColumnRenamed(col_name, to_snake_case(col_name))
    return df


def clean_indian_number(col_expr):
    stripped = F.regexp_replace(F.trim(col_expr.cast("string")), r"[,Rs\s]", "")
    return F.when(
        F.lower(stripped).isin(list(NULL_SENTINELS)) | stripped.isNull(),
        F.lit(None).cast(DoubleType()),
    ).otherwise(stripped.cast(DoubleType()))

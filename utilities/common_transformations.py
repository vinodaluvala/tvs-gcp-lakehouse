from pyspark.sql.functions import (
    col, regexp_replace, trim, initcap,
    lower, when, length, substring
)
from pyspark.sql.types import LongType


def standardize_text_column(df, column_list):
    """
    - Removes non-alphabetic characters
    - Collapses multiple spaces
    - Trims and initcaps text
    """
    for c in column_list:
        df = (
            df.withColumn(
                c,
                regexp_replace(col(c), r'[^a-zA-Z\s]', '')
            )
            .withColumn(
                c,
                regexp_replace(col(c), r' {2,}', ' ')
            )
            .withColumn(
                c,
                initcap(trim(col(c)))
            )
        )
    return df


def standardize_mobile_number(df, column_list):
    """
    - Removes non-digits
    - Removes country code 91 if present
    - Casts to Long
    """

    for c in column_list:
        # 1. Remove non-digits
        df = df.withColumn(
            c,
            regexp_replace(col(c).cast("string"), r"[^0-9]", "")
        )

        # 2. Remove country code 91 ONLY when applicable
        df = df.withColumn(
            c,
            when(
                (col(c).startswith("91")) & (length(col(c)) >= 12),
                substring(col(c), 3, 10)
            ).otherwise(col(c))
        )

        # 3. Keep only valid 10-digit numbers
        df = df.withColumn(
            c,
            when(length(col(c)) == 10, col(c)).otherwise(None)
        )

        # 4. Cast to Long
        df = df.withColumn(c, col(c).cast(LongType()))

    return df


def clean_email(df, column_list):
    """
    - Lowercases
    - Trims
    - Removes whitespace
    """
    for c in column_list:
        df = df.withColumn(
            c,
            regexp_replace(
                lower(trim(col(c))),
                r'\s+',
                ''
            )
        )
    return df


def standardize_date_to_yyyy_mm_dd(df, column_list):
    """
    - Casts date columns safely
    """
    for c in column_list:
        df = df.withColumn(c, col(c).cast("date"))
    return df

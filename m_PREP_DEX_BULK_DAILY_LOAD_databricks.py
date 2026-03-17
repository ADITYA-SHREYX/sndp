# Databricks notebook source
# MAGIC %md
# MAGIC # m_PREP_DEX_BULK_DAILY_LOAD (Informatica -> PySpark)
# MAGIC
# MAGIC This notebook reproduces the Informatica mapping logic from
# MAGIC `m_PREP_DEX_BULK_DAILY_LOAD.xml` using PySpark + Delta MERGE operations.
# MAGIC
# MAGIC ## Mapping behavior implemented
# MAGIC - Source: `DEX_ONE_HEADING_STG`
# MAGIC - Target: `DEX_ONE_HEADING`
# MAGIC - Router rules:
# MAGIC   - `DELTA_ID = 'I'` -> insert path
# MAGIC   - `DELTA_ID = 'U'` -> update path
# MAGIC   - `DELTA_ID = 'D'` -> delete path
# MAGIC - Secondary-instance branches controlled by `$$SECOND_INSTANCE = 'Y'`

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable

# COMMAND ----------

# Parameters (configure with Databricks widgets or jobs)
dbutils.widgets.text("src_table", "PREP.DEX_ONE_HEADING_STG")
dbutils.widgets.text("target_table", "PREP.DEX_ONE_HEADING")
dbutils.widgets.text("remote_target_table", "PREP.DEX_ONE_HEADING_REMOTE")
dbutils.widgets.text("instance2_target_table", "PREP.DEX_ONE_HEADING_INSTANCE2")
dbutils.widgets.text("second_instance", "N")

src_table = dbutils.widgets.get("src_table")
target_table = dbutils.widgets.get("target_table")
remote_target_table = dbutils.widgets.get("remote_target_table")
instance2_target_table = dbutils.widgets.get("instance2_target_table")
second_instance = dbutils.widgets.get("second_instance").upper()

# COMMAND ----------

required_cols = [
    "STATE_CD",
    "HEADING_CD",
    "HEADING_NM",
    "DELTA_ID",
    "ETL_CREATE_TIMESTAMP",
    "ETL_UPDATE_TIMESTAMP",
    "CHECK_SUM",
]

src_df = spark.table(src_table).select(*required_cols)

# Expression transform in Informatica is passthrough, so we keep columns as-is.
base_df = src_df

insert_df = base_df.filter(F.col("DELTA_ID") == F.lit("I")).select(
    "STATE_CD", "HEADING_CD", "HEADING_NM", "ETL_CREATE_TIMESTAMP", "ETL_UPDATE_TIMESTAMP", "CHECK_SUM"
)

update_df = base_df.filter(F.col("DELTA_ID") == F.lit("U")).select(
    "STATE_CD", "HEADING_CD", "HEADING_NM", "ETL_CREATE_TIMESTAMP", "ETL_UPDATE_TIMESTAMP", "CHECK_SUM"
)

delete_df = base_df.filter(F.col("DELTA_ID") == F.lit("D")).select(
    "STATE_CD", "HEADING_CD"
)

# COMMAND ----------

def merge_insert(target_tbl: str, df):
    """Implements DD_INSERT behavior."""
    tgt = DeltaTable.forName(spark, target_tbl)
    (
        tgt.alias("t")
        .merge(
            df.alias("s"),
            "t.STATE_CD = s.STATE_CD AND t.HEADING_CD = s.HEADING_CD",
        )
        .whenNotMatchedInsert(values={
            "STATE_CD": "s.STATE_CD",
            "HEADING_CD": "s.HEADING_CD",
            "HEADING_NM": "s.HEADING_NM",
            "ETL_CREATE_TIMESTAMP": "s.ETL_CREATE_TIMESTAMP",
            "ETL_UPDATE_TIMESTAMP": "s.ETL_UPDATE_TIMESTAMP",
            "CHECK_SUM": "s.CHECK_SUM",
        })
        .execute()
    )


def merge_update(target_tbl: str, df):
    """Implements DD_UPDATE behavior."""
    tgt = DeltaTable.forName(spark, target_tbl)
    (
        tgt.alias("t")
        .merge(
            df.alias("s"),
            "t.STATE_CD = s.STATE_CD AND t.HEADING_CD = s.HEADING_CD",
        )
        .whenMatchedUpdate(set={
            "HEADING_NM": "s.HEADING_NM",
            "ETL_UPDATE_TIMESTAMP": "s.ETL_UPDATE_TIMESTAMP",
            "CHECK_SUM": "s.CHECK_SUM",
        })
        .execute()
    )


def merge_delete(target_tbl: str, df):
    """Implements DD_DELETE behavior."""
    tgt = DeltaTable.forName(spark, target_tbl)
    (
        tgt.alias("t")
        .merge(
            df.alias("s"),
            "t.STATE_CD = s.STATE_CD AND t.HEADING_CD = s.HEADING_CD",
        )
        .whenMatchedDelete()
        .execute()
    )

# COMMAND ----------

# Main target branches (DEX_ONE_HEADING_insert/update/delete)
merge_insert(target_table, insert_df)
merge_update(target_table, update_df)
merge_delete(target_table, delete_df)

# Remote target branches (DEX_ONE_HEADING_*_REMOTE)
merge_insert(remote_target_table, insert_df)
merge_update(remote_target_table, update_df)
merge_delete(remote_target_table, delete_df)

# Optional second instance branches, equivalent to Informatica filter:
# $$SECOND_INSTANCE = 'Y'
if second_instance == "Y":
    merge_insert(instance2_target_table, insert_df)
    merge_update(instance2_target_table, update_df)
    merge_delete(instance2_target_table, delete_df)

# COMMAND ----------

summary = {
    "source_table": src_table,
    "target_table": target_table,
    "remote_target_table": remote_target_table,
    "instance2_target_table": instance2_target_table,
    "second_instance": second_instance,
    "insert_count": insert_df.count(),
    "update_count": update_df.count(),
    "delete_count": delete_df.count(),
}

display(spark.createDataFrame([summary]))

# Databricks notebook source
# ============================================================
# CELL 1: Read from Bronze Layer
# ============================================================

# Always read from the previous layer — never re-generate datagit 
# This ensures our pipeline is sequential and traceable

df_bronze = spark.table("healthcare_db.bronze_patients")

print(f"✅ Loaded Bronze table: {df_bronze.count()} rows")
df_bronze.printSchema()

# COMMAND ----------

# ============================================================
# CELL 2: Fix Data Types
# ============================================================

# Even though inferSchema=True was used, date columns often 
# come in as STRING. We need to cast them to proper DateType
# so we can do date arithmetic (like calculating days between dates)

from pyspark.sql.functions import col, to_date

df_typed = df_bronze \
    .withColumn("admission_date", to_date(col("admission_date"), "yyyy-MM-dd")) \
    .withColumn("discharge_date", to_date(col("discharge_date"), "yyyy-MM-dd")) \
    .withColumn("age",            col("age").cast("integer")) \
    .withColumn("treatment_cost", col("treatment_cost").cast("double"))

# Verify the new schema
df_typed.printSchema()
print("✅ Data types fixed!")

# COMMAND ----------

# ============================================================
# CELL 3: Calculate Length of Stay
# ============================================================

# datediff(end, start) → returns number of days between two dates
# This is a KEY healthcare metric — longer stays = higher cost & complexity

from pyspark.sql.functions import datediff

df_los = df_typed.withColumn(
    "length_of_stay",
    datediff(col("discharge_date"), col("admission_date"))
)

# Quick sanity check — make sure no negative values exist
negative_stays = df_los.filter(col("length_of_stay") < 0).count()
print(f"❗ Records with negative length of stay: {negative_stays}")

display(df_los.select("patient_id", "admission_date", "discharge_date", "length_of_stay").limit(10))

# COMMAND ----------

# ============================================================
# CELL 4: Standardize & Enrich Columns
# ============================================================

# Real-world data is messy — values like "male", "MALE", "M" 
# all mean the same thing. We standardize them.
# We also create an age_group column for easier analysis later.

from pyspark.sql.functions import upper, trim, when

df_clean = df_los \
    .withColumn("gender", trim(upper(col("gender")))) \
    .withColumn("diagnosis", trim(upper(col("diagnosis")))) \
    .withColumn("readmitted", trim(upper(col("readmitted")))) \
    .withColumn(
        "age_group",
        when(col("age") < 30, "18-29")
        .when(col("age") < 45, "30-44")
        .when(col("age") < 60, "45-59")
        .when(col("age") < 75, "60-74")
        .otherwise("75+")
    ) \
    .withColumn(
        "cost_category",
        when(col("treatment_cost") < 5000,  "Low")
        .when(col("treatment_cost") < 20000, "Medium")
        .otherwise("High")
    )

print("✅ Columns standardized and enriched!")
display(df_clean.limit(5))

# COMMAND ----------

# ============================================================
# CELL 5: Handle Nulls
# ============================================================

# Check null counts across all columns before saving
from pyspark.sql.functions import sum as spark_sum

null_counts = df_clean.select([
    spark_sum(col(c).isNull().cast("int")).alias(c)
    for c in df_clean.columns
])

print("🔍 Null counts in Silver layer:")
display(null_counts)

# Drop any rows where critical columns are null
df_silver = df_clean.dropna(subset=["patient_id", "admission_date", "discharge_date", "diagnosis"])

print(f"✅ Rows before null drop : {df_clean.count()}")
print(f"✅ Rows after null drop  : {df_silver.count()}")

# COMMAND ----------

# ============================================================
# CELL 6: Save as Silver Delta Table
# ============================================================

df_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("healthcare_db.silver_patients")

print("✅ Silver Delta table saved!")

# COMMAND ----------

# ============================================================
# CELL 7: Verify Silver Table with SQL
# ============================================================

spark.sql("USE healthcare_db")

result = spark.sql("""
    SELECT 
        age_group,
        cost_category,
        ROUND(AVG(length_of_stay), 2)  AS avg_stay_days,
        ROUND(AVG(treatment_cost), 2)  AS avg_cost,
        COUNT(*)                        AS total_patients
    FROM healthcare_db.silver_patients
    GROUP BY age_group, cost_category
    ORDER BY age_group, cost_category
""")

display(result)

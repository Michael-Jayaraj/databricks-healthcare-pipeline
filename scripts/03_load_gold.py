# Databricks notebook source
# ============================================================
# CELL 1: Read from Silver Layer
# ============================================================

spark.sql("USE healthcare_db")

df_silver = spark.table("healthcare_db.silver_patients")

print(f"✅ Loaded Silver table: {df_silver.count()} rows")
display(df_silver.limit(3))

# COMMAND ----------

# ============================================================
# CELL 2: Gold Table 1 — Hospital Performance Summary
# ============================================================

# This table answers: Which hospitals have the highest costs,
# longest stays, and worst readmission rates?
# Hospital admins and operations teams use exactly this kind of report.

from pyspark.sql.functions import (
    count, round, avg, sum as spark_sum,
    when, col
)

gold_hospital = df_silver.groupBy("hospital").agg(

    count("patient_id")
        .alias("total_patients"),

    round(avg("length_of_stay"), 2)
        .alias("avg_length_of_stay"),

    round(avg("treatment_cost"), 2)
        .alias("avg_treatment_cost"),

    round(spark_sum("treatment_cost"), 2)
        .alias("total_revenue"),

    # Readmission rate = readmitted patients / total patients * 100
    round(
        (spark_sum(when(col("readmitted") == "YES", 1).otherwise(0)) /
         count("patient_id")) * 100, 2
    ).alias("readmission_rate_pct")

).orderBy("total_patients", ascending=False)

gold_hospital.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("healthcare_db.gold_hospital_summary")

print("✅ Gold Table 1 saved: gold_hospital_summary")
display(gold_hospital)

# COMMAND ----------

# ============================================================
# CELL 3: Gold Table 2 — Diagnosis Summary
# ============================================================

# Which diagnoses are most common, most expensive, 
# and have the longest treatment durations?
# Useful for resource planning and insurance analysis.

gold_diagnosis = df_silver.groupBy("diagnosis").agg(

    count("patient_id")
        .alias("total_patients"),

    round(avg("treatment_cost"), 2)
        .alias("avg_cost"),

    round(spark_sum("treatment_cost"), 2)
        .alias("total_cost"),

    round(avg("length_of_stay"), 2)
        .alias("avg_length_of_stay"),

    round(
        (spark_sum(when(col("readmitted") == "YES", 1).otherwise(0)) /
         count("patient_id")) * 100, 2
    ).alias("readmission_rate_pct")

).orderBy("total_cost", ascending=False)

gold_diagnosis.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("healthcare_db.gold_diagnosis_summary")

print("✅ Gold Table 2 saved: gold_diagnosis_summary")
display(gold_diagnosis)

# COMMAND ----------

# ============================================================
# CELL 4: Gold Table 3 — Age Group Summary
# ============================================================

# Which age groups are most vulnerable and most expensive to treat?
# Critical for public health policy and hospital resource allocation.

gold_age = df_silver.groupBy("age_group", "gender").agg(

    count("patient_id")
        .alias("total_patients"),

    round(avg("treatment_cost"), 2)
        .alias("avg_cost"),

    round(avg("length_of_stay"), 2)
        .alias("avg_length_of_stay"),

    round(
        (spark_sum(when(col("readmitted") == "YES", 1).otherwise(0)) /
         count("patient_id")) * 100, 2
    ).alias("readmission_rate_pct")

).orderBy("age_group", "gender")

gold_age.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("healthcare_db.gold_age_summary")

print("✅ Gold Table 3 saved: gold_age_summary")
display(gold_age)

# COMMAND ----------

# ============================================================
# CELL 5: Gold Table 4 — Monthly Admissions Trend
# ============================================================

# How many patients were admitted each month?
# Are costs rising over time? Are there seasonal patterns?
# This is a TIME SERIES analysis — very common in healthcare reporting.

from pyspark.sql.functions import date_format, year, month

gold_monthly = df_silver \
    .withColumn("year",       year(col("admission_date"))) \
    .withColumn("month",      month(col("admission_date"))) \
    .withColumn("year_month", date_format(col("admission_date"), "yyyy-MM")) \
    .groupBy("year", "month", "year_month").agg(

        count("patient_id")
            .alias("total_admissions"),

        round(avg("treatment_cost"), 2)
            .alias("avg_cost"),

        round(avg("length_of_stay"), 2)
            .alias("avg_length_of_stay")

    ).orderBy("year", "month")

gold_monthly.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("healthcare_db.gold_monthly_admissions")

print("✅ Gold Table 4 saved: gold_monthly_admissions")
display(gold_monthly)

# COMMAND ----------

# ============================================================
# CELL 6: Verify All Gold Tables Exist
# ============================================================

spark.sql("USE healthcare_db")

tables = spark.sql("SHOW TABLES IN healthcare_db")
display(tables)

# COMMAND ----------

# ============================================================
# CELL 7: Final Cross-Table SQL — Top Insight
# ============================================================

# Which diagnosis has the highest readmission rate 
# AND the highest average cost? (The most problematic ones)
# This kind of query directly informs hospital management decisions.

result = spark.sql("""
    SELECT
        diagnosis,
        total_patients,
        avg_cost,
        avg_length_of_stay,
        readmission_rate_pct,
        RANK() OVER (ORDER BY readmission_rate_pct DESC) AS readmission_rank,
        RANK() OVER (ORDER BY avg_cost DESC)             AS cost_rank
    FROM healthcare_db.gold_diagnosis_summary
    ORDER BY readmission_rate_pct DESC
""")

display(result)

# Databricks notebook source
# ============================================================
# CELL 1: Generate Synthetic Healthcare Data
# ============================================================

# We import these libraries:
# - pandas: to create and manipulate our dataset easily
# - numpy: for random number generation
# - random & datetime: to generate realistic fake data
# #

import pandas as pd
import numpy as np
import random
from datetime import datetime, timedelta

# Set a seed so results are reproducible (same data every run)
random.seed(42)
np.random.seed(42)

# --- Define realistic options for our columns ---
diagnoses = [
    "Diabetes", "Hypertension", "Asthma", "COVID-19",
    "Heart Failure", "Pneumonia", "Kidney Disease", "Cancer"
]

hospitals = [
    "City General Hospital", "Green Valley Medical",
    "Sunrise Health Center", "Metro Care Hospital", "Lakeside Clinic"
]

genders = ["Male", "Female", "Other"]

# --- Function to generate one patient record ---
def generate_patient(patient_id):
    admission = datetime(2022, 1, 1) + timedelta(days=random.randint(0, 700))
    discharge  = admission + timedelta(days=random.randint(1, 30))
    
    return {
        "patient_id"     : f"P{patient_id:04d}",          # e.g. P0001
        "name"           : f"Patient_{patient_id}",        # anonymized
        "age"            : random.randint(18, 90),
        "gender"         : random.choice(genders),
        "diagnosis"      : random.choice(diagnoses),
        "admission_date" : admission.strftime("%Y-%m-%d"),
        "discharge_date" : discharge.strftime("%Y-%m-%d"),
        "hospital"       : random.choice(hospitals),
        "treatment_cost" : round(random.uniform(500, 50000), 2),
        "readmitted"     : random.choice(["Yes", "No"])
    }

# --- Generate 1000 patient records ---
patients_data = [generate_patient(i) for i in range(1, 1001)]

# Convert list of dicts → pandas DataFrame
pdf = pd.DataFrame(patients_data)

# Preview first 5 rows
print(f"Total Records: {len(pdf)}")
pdf.head()

# COMMAND ----------

# ============================================================
# CELL 2 (FIXED): Save CSV to a Unity Catalog volume
# ============================================================

# In Databricks Community Edition, directly writing to /dbfs/ 
# via Python's os/open can throw I/O errors.
# The correct approach is to convert pandas df → Spark df → write via Spark
# OR use dbutils to work with DBFS safely.

# Step A: Create a Unity Catalog volume for raw files
# (dbfs:/ paths are not writable on this compute - public DBFS root is disabled)
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.default.healthcare_raw")

# Step B: Convert pandas DataFrame → Spark DataFrame
df_spark_temp = spark.createDataFrame(pdf)

# Step C: Write it as a CSV into the volume using Spark's writer
# This is the reliable way to land files in Unity Catalog
df_spark_temp.write \
    .mode("overwrite") \
    .option("header", "true") \
    .csv("/Volumes/workspace/default/healthcare_raw/patients_raw.csv")

print("✅ CSV saved successfully to Unity Catalog volume using Spark writer!")

# Verify the file exists
display(dbutils.fs.ls("/Volumes/workspace/default/healthcare_raw/"))

# COMMAND ----------

# ============================================================
# CELL 2 (NEW): Create Database/Schema
# ============================================================

# Since DBFS public root is disabled, we skip CSV entirely.
# We'll work directly with managed Delta tables — 
# this is actually the MODERN and PREFERRED approach in Databricks!

# Create a database (also called schema) to hold all our tables
spark.sql("CREATE DATABASE IF NOT EXISTS healthcare_db")
spark.sql("USE healthcare_db")

print("✅ Database 'healthcare_db' ready!")

# COMMAND ----------

# ============================================================
# CELL 3 (NEW): Convert pandas → Spark → Save as Bronze Delta Table directly
# ============================================================

# createDataFrame() converts our pandas DataFrame 
# into a distributed Spark DataFrame
df_bronze = spark.createDataFrame(pdf)

# Write directly as a MANAGED Delta table
# Managed = Databricks controls the storage location (no path needed!)
# This completely avoids DBFS restrictions

df_bronze.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("healthcare_db.bronze_patients")  # ← managed table

print("✅ Bronze Delta table created successfully!")
print(f"✅ Total rows: {df_bronze.count()}")

# COMMAND ----------

# ============================================================
# CELL 4 (UPDATED): Preview and Validate
# ============================================================

# Now read from the managed Delta table instead of a file path
df_bronze = spark.table("healthcare_db.bronze_patients")

display(df_bronze)

print(f"Total Rows : {df_bronze.count()}")
print(f"Total Cols : {len(df_bronze.columns)}")

from pyspark.sql.functions import col, sum as spark_sum

null_counts = df_bronze.select([
    spark_sum(col(c).isNull().cast("int")).alias(c)
    for c in df_bronze.columns
])

print("\n🔍 Null counts per column:")
display(null_counts)

# COMMAND ----------

# ============================================================
# CELL 5 (NEW): Verify with SQL
# ============================================================

# Since it's already a managed Delta table, 
# we can query it with SQL directly — no extra registration needed!

result = spark.sql("""
    SELECT 
        diagnosis,
        COUNT(*) AS total_patients
    FROM healthcare_db.bronze_patients
    GROUP BY diagnosis
    ORDER BY total_patients DESC
""")

display(result)

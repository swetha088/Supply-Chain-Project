from pyspark.sql import SparkSession
import pandas as pd

import shutil

import os
import sys



os.environ['JAVA_HOME'] = r"C:/Program Files/Java/jdk-17"
os.environ['PATH'] = os.environ['JAVA_HOME'] + r"\bin;" + os.environ['PATH']
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable
os.environ['SPARK_HOME'] = r"C:\Revature Training\Supply_Chain_Integration_System\.venv\Lib\site-packages\pyspark"

# ---------------------------------------------
# 1️⃣ Create Spark Session
# ---------------------------------------------
spark = SparkSession.builder \
    .appName("Supply Chain Insights") \
    .master("local[*]") \
    .getOrCreate()

sc = spark.sparkContext

# ---------------------------------------------
# 2️⃣ Load Data using PySpark
# ---------------------------------------------
logistics = spark.read.csv(
    r"C:/Revature Training/Supply_Chain_Integration_System/Data/logistics_data.csv",
    header=True,
    inferSchema=True
)

data_co = spark.read.csv(
    r"C:/Revature Training/Supply_Chain_Integration_System/Data/DataCo_Ref.csv",
    header=True,
    inferSchema=True
)

print("\nLogistics Data:")
logistics.show(5)
print("\nDataCo Data:")
data_co.show(5)

# ---------------------------------------------
# 3️⃣ Clean Data (Drop Nulls)
# ---------------------------------------------
logistics_cleaned = logistics.dropna()
data_co_cleaned = data_co.dropna()

print("\nAfter Cleaning:")
logistics_cleaned.show(5)
data_co_cleaned.show(5)

# ---------------------------------------------
# 4️⃣ Select Key Columns
# ---------------------------------------------
logistics_cols = [
    'vendor_id', 'vendor_name', 'category_id', 'category_name',
    'sales', 'order_profit_per_order'
]

data_co_cols = [
    'vendor_id', 'vendor_name', 'category_id', 'category_name',
    'benefit_per_order', 'delivery_status'
]

logistics_filtered = logistics_cleaned.select(logistics_cols)
data_co_filtered = data_co_cleaned.select(data_co_cols)

# ---------------------------------------------
# 5️⃣ JOIN on keys
# ---------------------------------------------
merged_data = logistics_filtered.join(
    data_co_filtered,
    on=['vendor_id', 'vendor_name', 'category_id', 'category_name'],
    how='inner'
)
merged_data.show()
# ---------------------------------------------
# 6️⃣ Insight 1: Vendor Performance (Sales + Profit + Margin)
from pyspark.sql import functions as F

# 6️⃣ Insight 1: Vendor Performance (Sales + Profit + Margin)
vendor_perf = merged_data.groupBy('vendor_name').agg(
    F.sum('sales').alias('sales'),
    F.sum('order_profit_per_order').alias('order_profit_per_order')
)

output_dir = "../Output"
os.makedirs(output_dir, exist_ok=True)

# Subfolders to clear (if you are using subfolders)
for subdir in ["vendor_perf", "delivery_insight", "vendor_sales_share"]:
    path = os.path.join(output_dir, subdir)
    if os.path.exists(path):
        shutil.rmtree(path)
        print(f"🗑️ Removed old folder: {path}")

# Now you can save CSVs here safely


# Calculate profit margin %
vendor_perf = vendor_perf.withColumn(
    'profit_margin_%',
    (F.col('order_profit_per_order') / F.col('sales')) * 100
)

# Sort by sales descending and take top 10
vendor_perf = vendor_perf.orderBy(F.desc('sales')).limit(10)

# Convert to Pandas for saving to CSV
vendor_perf_pd = vendor_perf.toPandas()

print("\n Top 10 Vendors by Sales with Profit Margin:\n", vendor_perf_pd)

# Save CSV
vendor_perf_pd.to_csv(os.path.join(output_dir, 'vendor_perf.csv'), index=False)
  # ensure

# Ensure output folder exists
import os
output_dir = "../Output"
os.makedirs(output_dir, exist_ok=True)

# Check vendor_sales_share_pd.to_csv(csv_path, index=False)

# Convert PySpark DF to Pandas
vendor_perf_pd = vendor_perf.toPandas()

# -----------------------------
# Detect sales and profit columns
# -----------------------------
sales_col = next((c for c in vendor_perf_pd.columns if 'sales' in c.lower()), None)
profit_col = next((c for c in vendor_perf_pd.columns if 'profit' in c.lower()), None)

import os
import pandas as pd
from SCIS.SCI import vendor_perf  # Assuming your PySpark DataFrame

# Ensure output folder exists
output_dir = "../Output"
os.makedirs(output_dir, exist_ok=True)

# Convert vendor_perf to Pandas if not already
vendor_perf_pd = vendor_perf.toPandas() if not isinstance(vendor_perf, pd.DataFrame) else vendor_perf

# Detect sales and profit columns
sales_col = next((c for c in vendor_perf_pd.columns if 'sales' in c.lower()), None)
profit_col = next((c for c in vendor_perf_pd.columns if 'profit' in c.lower()), None)

# -----------------------------
# Save Insight 2: Average Sales Contribution per Vendor
# -----------------------------
if sales_col and not vendor_perf_pd.empty:
    avg_sales_per_vendor = vendor_perf_pd.groupby('vendor_name')[sales_col].mean().reset_index()
    avg_sales_per_vendor.rename(columns={sales_col: 'avg_sales'}, inplace=True)
    avg_sales_per_vendor['sales_percent'] = (avg_sales_per_vendor['avg_sales'] / avg_sales_per_vendor['avg_sales'].sum()) * 100

    # Save CSV
    avg_sales_per_vendor.to_csv(os.path.join(output_dir, 'insight2_avg_sales_per_vendor.csv'), index=False)
    print("✅ Insight 2 saved successfully: Average Sales per Vendor")
else:
    print("⚠️ Sales column not found or vendor_perf_pd is empty. Insight 2 not saved.")

# -----------------------------
# Save Insight 3: Top 5 Most Profitable Vendors
# -----------------------------
if profit_col and not vendor_perf_pd.empty:
    top_profit_vendors = vendor_perf_pd.sort_values(by=profit_col, ascending=False).head(5).reset_index(drop=True)

    # Save CSV
    top_profit_vendors.to_csv(os.path.join(output_dir, 'insight3_top5_profitable_vendors.csv'), index=False)
    print("✅ Insight 3 saved successfully: Top 5 Most Profitable Vendors")
else:
    print("⚠️ Profit column not found or vendor_perf_pd is empty. Insight 3 not saved.")

# ---------------------------------------------
# 9️⃣ Save CSV Outputs
# ---------------------------------------------

# Save Vendor Performance
if 'vendor_perf' in locals() and vendor_perf is not None:
    vendor_perf_pd = vendor_perf.toPandas() if not isinstance(vendor_perf, pd.DataFrame) else vendor_perf
    vendor_perf_pd.to_csv(os.path.join(output_dir, 'vendor_perf.csv'), index=False)
    print("✅ Vendor performance saved successfully!")



print("\n✅ All CSVs saved successfully!")

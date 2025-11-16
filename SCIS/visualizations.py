import matplotlib.pyplot as plt
import os
from SCIS.SCI import vendor_perf

# Ensure output folder exists
output_dir = "../Output"
os.makedirs(output_dir, exist_ok=True)

# Convert PySpark DataFrames to Pandas
vendor_perf_pd = vendor_perf.toPandas()

# -----------------------------
# Top Vendors: Sales & Profit (Insight 1)
# -----------------------------
# Attempt to find sales and profit columns
sales_col = next((c for c in vendor_perf_pd.columns if 'sales' in c.lower()), None)
profit_col = next((c for c in vendor_perf_pd.columns if 'profit' in c.lower()), None)

if sales_col:
    plt.figure(figsize=(10, 6))
    plt.bar(vendor_perf_pd['vendor_name'], vendor_perf_pd[sales_col], color='skyblue', label='Sales')

    if profit_col:
        profit_data = vendor_perf_pd[profit_col]
        ax2 = plt.twinx()
        ax2.plot(vendor_perf_pd['vendor_name'], profit_data, color='red', marker='o', label='Profit Margin')
        ax2.set_ylabel('Profit Margin', color='red')

    plt.title('Top Vendors by Sales and Profit', fontsize=14, fontweight='bold')
    plt.xlabel('Vendor Name', fontsize=12)
    plt.ylabel('Sales', color='blue')
    plt.xticks(rotation=45)
    plt.grid(axis='y', linestyle='--', alpha=0.6)
    plt.tight_layout()
    plt.savefig(os.path.join(output_dir, "insight1_top_vendors.png"))
    plt.show()
else:
    print("⚠️ Sales column not found. Insight 1 cannot be plotted.")

# Pie Chart: Average Sales Contribution per Vendor-insight-2
if sales_col:
    # Calculate total sales per vendor (or use average if multiple rows per vendor)
    avg_sales_per_vendor = vendor_perf_pd.groupby('vendor_name')[sales_col].mean()

    # Calculate percentage for pie chart
    sales_percent = (avg_sales_per_vendor / avg_sales_per_vendor.sum()) * 100

    plt.figure(figsize=(8, 8))
    plt.pie(
        sales_percent,
        labels=avg_sales_per_vendor.index,
        autopct='%1.1f%%',
        startangle=90,
        colors=plt.cm.tab20.colors
    )
    plt.title('Average Sales Contribution per Vendor', fontsize=14, fontweight='bold')
    plt.tight_layout()
    plt.savefig(os.path.join(output_dir, "insight2_avg_sales_per_vendor_pie.png"))
    plt.show()
else:
    print("⚠️ Sales column missing. Cannot create pie chart for Insight 2.")

# -----------------------------
# Top 5 Most Profitable Vendors-insight 3
if profit_col:
    top_profit_vendors = vendor_perf_pd.sort_values(by=profit_col, ascending=False).head(5)
    plt.figure(figsize=(8, 5))
    plt.bar(top_profit_vendors['vendor_name'], top_profit_vendors[profit_col], color='teal')
    plt.title('Top 5 Most Profitable Vendors', fontsize=14, fontweight='bold')
    plt.xlabel('Vendor Name', fontsize=12)
    plt.ylabel('Profit' if 'profit' in profit_col.lower() else 'Profit Margin (%)', fontsize=12)
    plt.xticks(rotation=45)
    plt.tight_layout()
    plt.savefig(os.path.join(output_dir, "insight3_top5_profitable_vendors.png"))
    plt.show()
else:
    print("⚠️ Profit data missing for Insight 3.")

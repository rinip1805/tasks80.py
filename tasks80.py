import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
import requests
from bs4 import BeautifulSoup
df=pd.read_csv("sales.csv")
print("First 5 records:")
print(df.head())
print("\nDataset Information:")
print(df.info())
print("\nDescriptive statistics:")
print(df.describe())
sorted_sales=df.sort_values(by="Sales",ascending=False)
print("Top 5 Sales records:")
print(sorted_sales.head(5))
region_analysis=df.groupby("Region").agg({
    "Sales":"sum",
    "Profit":"mean"
})
print("\nRegion-wise Analysis:")
print(region_analysis)
correlation=df["Sales"].corr(df["Profit"])
print("\nSales and Profit correlation:")
print(correlation)
monthly_sales=df.groupby("Month")["Sales"].sum()
plt.figure(figsize=(8,5))
plt.plot(monthly_sales.index,monthly_sales.values,marker='o')
plt.title("monthly sales performance")
plt.xlabel("month")
plt.ylabel("total sales")
plt.grid(True)
plt.show()

region_sales=df.groupby("Region")["Sales"].sum()
plt.figure(figure=(8,5))
plt.bar(region_sales.index,region_sales.values)
plt.title("Region-wise sales")
plt.xlabel("region")
plt.ylabel("Total sales")
plt.show()

plt.figure(figsize=(8,5))
plt.scatter(df["sales"],df["profit"])
plt.title("sales vs profit")
plt.xlabel("sales")
plt.ylabel("profit")
plt.show()

plt.figure(figsize=(8,5))
plt.hist(df["Profit"], bins=10)

plt.title("Profit Distribution")
plt.xlabel("Profit")
plt.ylabel("Frequency")
plt.show()

plt.figure(figsize=(8,5))
plt.boxplot(df["Sales"])

plt.title("Sales Distribution")
plt.ylabel("Sales")
plt.show()

corr_matrix = df.corr(numeric_only=True)
print("Correlation Matrix:")
print(corr_matrix)

plt.figure(figsize=(8,6))
sns.heatmap(
    corr_matrix,
    annot=True,
    cmap="coolwarm",
    fmt=".2f"
)
plt.title("Correlation Heatmap")
plt.show()


url = "https://books.toscrape.com/"
response = requests.get(url)
if response.status_code == 200:

    soup = BeautifulSoup(response.text, "html.parser")

    products = soup.find_all("article", class_="product_pod")

    print("Product Details:")
    for product in products:

        name = product.h3.a["title"]

        price = product.find(
            "p", class_="price_color"
             ).text

        rating = product.find(
            "p", class_="star-rating"
        )["class"][1]
        print("Product Name:", name)
        print("Price:", price)
        print("Rating:", rating)
        print("------------------")

else:
    print("Failed to retrieve webpage")


from pyspark.sql import SparkSession
from pyspark.sql.functions import sum, avg
spark = SparkSession.builder \
    .appName("Sales Analytics System") \
    .getOrCreate()
    spark_df = spark.read.csv(
    "sales.csv",
    header=True,
    inferSchema=True
)
print("Dataset Schema:")
spark_df.printSchema()
print("Sample Records:")
spark_df.show(5)
high_sales = spark_df.filter(
    spark_df.Sales > 30000
)

print("Sales Greater Than 30000:")
high_sales.show()
region_summary = spark_df.groupBy("Region").agg(
    sum("Sales").alias("Total Sales"),
    avg("Profit").alias("Average Profit")
)
print("Region-wise Aggregation:")
region_summary.show()
spark.stop()
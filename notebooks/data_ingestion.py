
from pyspark.sql import SparkSession

# 1. Create Spark session
spark = SparkSession.builder \
    .appName("Student Data Pipeline") \
    .getOrCreate()

# 2. Define CSV location
csv_path = r"C:\Users\Dickson\Desktop\Databricks\data\student.csv"

# 3. Read CSV
students_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(csv_path)
)

# 4. Display first 5 records
students_df.show(5)

# 5. Display schema
students_df.printSchema()

# 6. Count students
total_students = students_df.count()

print(f"Total students: {total_students}")

# 7. Display column names
print("Columns:", students_df.columns)

# 8. Save data as Parquet
output_path = "C:/Users/Dickson/Desktop/Databricks/data/processed/students"

students_df.write \
    .mode("overwrite") \
    .parquet(output_path)

print("Student data successfully saved as Parquet!")

# 9. Read the saved Parquet data
students_parquet = spark.read.parquet(output_path)

print("Successfully read Parquet data!")

students_parquet.show(5)

# 10. Register temporary SQL view
students_parquet.createOrReplaceTempView("students")

# 11. Run SQL query
spark.sql("""
    SELECT grade, COUNT(*) AS total_students
    FROM students
    GROUP BY grade
    ORDER BY total_students DESC
""").show()

import psycopg2

connection = psycopg2.connect(
    host="localhost",
    database="hr_pipeline",
    user="postgres",
    password="postgre@sql",
    port="5432"
)

cursor = connection.cursor()

cursor.execute("SELECT COUNT(*) FROM employees")

count = cursor.fetchone()[0]

print("Total employees:", count)

cursor.close()
connection.close()
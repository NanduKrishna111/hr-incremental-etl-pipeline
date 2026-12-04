import os
import psycopg2
from datetime import date
from tqdm import tqdm
import time
import logging
from dotenv import load_dotenv


# --------------------------------
# Load environment variables
# --------------------------------

load_dotenv(r"C:\airflow\.env")


# --------------------------------
# Logging setup
# --------------------------------

logging.basicConfig(
    filename="etl.log",
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logging.info("ETL started")


# --------------------------------
# Database host
# --------------------------------

# VS Code / Windows → localhost
# Airflow / Docker → host.docker.internal

if os.path.exists("/.dockerenv"):
    postgres_host = "host.docker.internal"
else:
    postgres_host = "localhost"


# --------------------------------
# Variables
# --------------------------------

connection = None
read_cursor = None
insert_cursor = None


try:

    # --------------------------------
    # Connect to PostgreSQL
    # --------------------------------

    connection = psycopg2.connect(
        host=postgres_host,
        database="hr_pipeline",
        user="postgres",
        password=os.getenv("POSTGRES_PASSWORD"),
        port="5432"
    )

    logging.info(
        f"Connected to PostgreSQL using host: {postgres_host}"
    )

    print("Connected to PostgreSQL")


    # --------------------------------
    # Create cursors
    # --------------------------------

    read_cursor = connection.cursor()
    insert_cursor = connection.cursor()


    # --------------------------------
    # Get last ETL run time
    # --------------------------------

    read_cursor.execute("""
        SELECT last_run_time
        FROM etl_control
        WHERE pipeline_name = 'hr_etl_pipeline'
    """)

    result = read_cursor.fetchone()

    if result is None:
        raise ValueError(
            "ETL pipeline not found in etl_control"
        )

    last_run_time = result[0]

    print("Last ETL run:", last_run_time)

    logging.info(
        f"Last ETL run: {last_run_time}"
    )


    # --------------------------------
    # Extract incremental data
    # --------------------------------

    read_cursor.execute("""
        SELECT
            employee_id,
            full_name,
            department,
            job_title,
            hire_date,
            location,
            performance_rating,
            experience_years,
            status,
            work_mode,
            salary_inr
        FROM employees
        WHERE last_updated > %s
    """, (last_run_time,))

    logging.info(
        "Incremental data extraction started"
    )

    print("Incremental data extraction started")


    # --------------------------------
    # Batch processing
    # --------------------------------

    batch_size = 10000
    total_processed = 0

    start_time = time.time()

    today = date.today()


    # --------------------------------
    # Process records
    # --------------------------------

    with tqdm(
        desc="ETL Processing",
        unit="records"
    ) as progress:

        while True:

            # Fetch 10,000 records
            rows = read_cursor.fetchmany(batch_size)

            if not rows:
                break


            transformed_rows = []


            # --------------------------------
            # Transform
            # --------------------------------

            for row in rows:

                employee_id = row[0]
                name = row[1]
                department = row[2]
                job_title = row[3]
                hire_date = row[4]
                location = row[5]
                performance_rating = row[6]
                experience = int(row[7])
                status = row[8]
                work_mode = row[9]
                salary = float(row[10])


                # --------------------------------
                # Data Quality Checks
                # --------------------------------

                if not employee_id:
                    raise ValueError(
                        "Employee ID is missing"
                    )

                if salary <= 0:
                    raise ValueError(
                        "Invalid salary"
                    )

                if (
                    performance_rating is None
                    or performance_rating < 1
                    or performance_rating > 5
                ):
                    raise ValueError(
                        "Invalid performance rating"
                    )

                if experience < 0:
                    raise ValueError(
                        "Invalid experience"
                    )

                if hire_date is None:
                    raise ValueError(
                        "Hire date is missing"
                    )


                # --------------------------------
                # Years of Service
                # --------------------------------

                years_of_service = (
                    today.year
                    - hire_date.year
                    - (
                        (today.month, today.day)
                        < (hire_date.month, hire_date.day)
                    )
                )


                # --------------------------------
                # Experience Category
                # --------------------------------

                if experience < 3:

                    experience_category = "Junior"

                elif experience < 8:

                    experience_category = "Mid"

                else:

                    experience_category = "Senior"


                # --------------------------------
                # Active Flag
                # --------------------------------

                if status == "Active":

                    is_active = 1

                else:

                    is_active = 0


                # --------------------------------
                # Add transformed row
                # --------------------------------

                transformed_rows.append(
                    (
                        employee_id,
                        name,
                        department,
                        job_title,
                        hire_date,
                        location,
                        performance_rating,
                        experience,
                        experience_category,
                        status,
                        is_active,
                        work_mode,
                        salary,
                        years_of_service
                    )
                )


            # --------------------------------
            # Load into Data Mart
            # --------------------------------

            insert_cursor.executemany("""
                INSERT INTO employee_data_mart (
                    employee_id,
                    full_name,
                    department,
                    job_title,
                    hire_date,
                    location,
                    performance_rating,
                    experience_years,
                    experience_category,
                    status,
                    is_active,
                    work_mode,
                    salary_inr,
                    years_of_service
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s, %s
                )
            """, transformed_rows)


            connection.commit()


            # --------------------------------
            # Update progress
            # --------------------------------

            total_processed += len(rows)

            progress.update(len(rows))

            logging.info(
                f"Processed {total_processed} records"
            )


    # --------------------------------
    # Update ETL control time
    # --------------------------------

    read_cursor.execute("""
        SELECT MAX(last_updated)
        FROM employees
    """)

    new_last_run_time = read_cursor.fetchone()[0]

    insert_cursor.execute("""
        UPDATE etl_control
        SET last_run_time = %s
        WHERE pipeline_name = 'hr_etl_pipeline'
    """, (new_last_run_time,))

    connection.commit()


    # --------------------------------
    # Finish ETL
    # --------------------------------

    end_time = time.time()

    time_taken = round(
        end_time - start_time,
        2
    )


    logging.info(
        f"Total records processed: {total_processed}"
    )

    logging.info(
        f"Time taken: {time_taken} seconds"
    )

    logging.info(
        f"ETL control updated to: {new_last_run_time}"
    )

    logging.info(
        "ETL completed successfully"
    )


    print()
    print("ETL completed successfully!")
    print("Total records:", total_processed)
    print("Time taken:", time_taken, "seconds")
    print("Last ETL time updated:", new_last_run_time)


# --------------------------------
# Error handling
# --------------------------------

except Exception as e:

    if connection:
        connection.rollback()

    logging.exception("ETL failed")

    print()
    print("ETL failed!")
    print("Error:", e)

    # Important for Airflow
    raise


# --------------------------------
# Close resources
# --------------------------------

finally:

    if read_cursor:
        read_cursor.close()

    if insert_cursor:
        insert_cursor.close()

    if connection:
        connection.close()

    logging.info(
        "Database connection closed"
    )
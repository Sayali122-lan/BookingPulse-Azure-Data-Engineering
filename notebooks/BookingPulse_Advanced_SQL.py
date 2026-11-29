# BookingPulse Advanced SQL
# Step 1: Inspect existing Gold Delta tables

gold_path = "/Volumes/workspace/default/bookingpulse_bronze_vol/gold"

gold_folders = dbutils.fs.ls(gold_path)

print("BOOKINGPULSE GOLD TABLES")
print("------------------------")

for folder in gold_folders:
    if folder.isDir():
        print(folder.name)
        
 # Step 2: Inspect fact and dimension table schemas

tables_to_inspect = [
    "fact_bookings",
    "dim_hotel",
    "dim_customer",
    "dim_date"
]

for table_name in tables_to_inspect:

    table_path = f"{gold_path}/{table_name}"

    df = spark.read.format("delta").load(table_path)

    print("\n================================")
    print("TABLE:", table_name)
    print("================================")

    df.printSchema()

    print("Total records:", df.count())

    display(df.limit(5))

 # Step 3: Inspect hotel dimension

hotel_path = f"{gold_path}/dim_hotel"

dim_hotel = spark.read.format("delta").load(hotel_path)

print("HOTEL DIMENSION SCHEMA")
print("----------------------")

dim_hotel.printSchema()

print("Total hotels:", dim_hotel.count())

display(dim_hotel.limit(10))

# Exercise 1: Register Gold tables for SQL analysis

fact_bookings = spark.read.format("delta").load(
    f"{gold_path}/fact_bookings"
)

dim_hotel = spark.read.format("delta").load(
    f"{gold_path}/dim_hotel"
)

fact_bookings.createOrReplaceTempView("fact_bookings")
dim_hotel.createOrReplaceTempView("dim_hotel")

print("SQL views registered successfully")
print("fact_bookings:", spark.table("fact_bookings").count())
print("dim_hotel:", spark.table("dim_hotel").count())

# Exercise 1: CTE - Hotel Revenue Analysis

hotel_revenue_sql = """

WITH hotel_revenue AS (

    SELECT
        h.hotel_key,
        h.hotel_id,
        h.city,
        h.country,

        COUNT(f.booking_id) AS total_bookings,

        SUM(f.total_amount_inr) AS total_revenue,

        AVG(f.total_amount_inr) AS average_booking_value

    FROM fact_bookings f

    INNER JOIN dim_hotel h
        ON f.hotel_key = h.hotel_key

    GROUP BY
        h.hotel_key,
        h.hotel_id,
        h.city,
        h.country
)

SELECT
    hotel_id,
    city,
    country,
    total_bookings,
    ROUND(total_revenue, 2) AS total_revenue_inr,
    ROUND(average_booking_value, 2) AS avg_booking_value_inr

FROM hotel_revenue

ORDER BY total_revenue_inr DESC

LIMIT 20

"""

hotel_revenue_result = spark.sql(hotel_revenue_sql)

display(hotel_revenue_result)

# Exercise 2: Window Functions

window_sql = """

SELECT
    booking_id,
    hotel_key,
    booking_status_std,
    total_amount_inr,

    SUM(total_amount_inr) OVER (
        PARTITION BY hotel_key
    ) AS hotel_total_revenue,

    AVG(total_amount_inr) OVER (
        PARTITION BY hotel_key
    ) AS hotel_average_booking_value,

    COUNT(*) OVER (
        PARTITION BY hotel_key
    ) AS hotel_total_bookings

FROM fact_bookings

ORDER BY hotel_key, booking_id

"""

window_result = spark.sql(window_sql)

display(window_result.limit(20))

# Exercise 3: RANK and DENSE_RANK

ranking_sql = """

WITH hotel_revenue AS (

    SELECT
        h.hotel_id,
        h.city,
        h.country,
        SUM(f.total_amount_inr) AS total_revenue

    FROM fact_bookings f

    INNER JOIN dim_hotel h
        ON f.hotel_key = h.hotel_key

    GROUP BY
        h.hotel_id,
        h.city,
        h.country
),

hotel_ranking AS (

    SELECT
        hotel_id,
        city,
        country,
        total_revenue,

        RANK() OVER (
            PARTITION BY country
            ORDER BY total_revenue DESC
        ) AS revenue_rank,

        DENSE_RANK() OVER (
            PARTITION BY country
            ORDER BY total_revenue DESC
        ) AS dense_revenue_rank

    FROM hotel_revenue
)

SELECT *
FROM hotel_ranking
WHERE revenue_rank <= 5
ORDER BY country, revenue_rank

"""

ranking_result = spark.sql(ranking_sql)

# =====================================================
# BOOKINGPULSE - ADVANCED SQL
# EXERCISE 4: REGISTER GOLD TABLES
# =====================================================

gold_path = "/Volumes/workspace/default/bookingpulse_bronze_vol/gold"

# Load existing Gold Delta tables
fact_df = spark.read.format("delta").load(
    f"{gold_path}/fact_bookings"
)

date_df = spark.read.format("delta").load(
    f"{gold_path}/dim_date"
)

# Register temporary SQL views
fact_df.createOrReplaceTempView("fact_bookings")
date_df.createOrReplaceTempView("dim_date")

print("GOLD SQL VIEWS REGISTERED SUCCESSFULLY")
print("Fact records:", fact_df.count())
print("Date dimension records:", date_df.count())

print("Available views: fact_bookings, dim_date")


#=====================================================
# EXERCISE 4: MONTHLY REVENUE ANALYSIS
#  ADVANCED SQL WINDOW FUNCTIONS
# =====================================================

monthly_revenue_query = """
WITH monthly_revenue AS (
    SELECT
        d.year,
        d.month,
        d.month_name,
        COUNT(DISTINCT f.booking_id) AS total_bookings,
        SUM(f.total_amount_inr) AS total_revenue_inr
    FROM fact_bookings f
    INNER JOIN dim_date d
        ON f.booking_date_key = d.date_key
    GROUP BY
        d.year,
        d.month,
        d.month_name
),

revenue_analysis AS (
    SELECT
        year,
        month,
        month_name,
        total_bookings,
        total_revenue_inr,

        LAG(total_revenue_inr) OVER (
            ORDER BY year, month
        ) AS previous_month_revenue,

        LEAD(total_revenue_inr) OVER (
            ORDER BY year, month
        ) AS next_month_revenue,

        RANK() OVER (
            ORDER BY total_revenue_inr DESC
        ) AS revenue_rank,

        SUM(total_revenue_inr) OVER (
            ORDER BY year, month
            ROWS BETWEEN UNBOUNDED PRECEDING
            AND CURRENT ROW
        ) AS cumulative_revenue

    FROM monthly_revenue
)

SELECT
    year,
    month,
    month_name,
    total_bookings,
    ROUND(total_revenue_inr, 2) AS total_revenue_inr,
    ROUND(previous_month_revenue, 2) AS previous_month_revenue,
    ROUND(next_month_revenue, 2) AS next_month_revenue,
    revenue_rank,
    ROUND(cumulative_revenue, 2) AS cumulative_revenue,
    ROUND(
        total_revenue_inr - previous_month_revenue, 2
    ) AS revenue_difference

FROM revenue_analysis
ORDER BY year, month
"""

# Execute SQL query using Spark
exercise4_result = spark.sql(monthly_revenue_query)

print("EXERCISE 4: MONTHLY REVENUE ANALYSIS")
print("SQL EXECUTION SUCCESSFUL")

display(exercise4_result)


# =====================================================
# EXERCISE 5: CUSTOMER BOOKING ANALYSIS
# =====================================================

customer_analysis_query = """

WITH customer_summary AS (

    SELECT
        customer_key,
        COUNT(DISTINCT booking_id) AS total_bookings,
        SUM(total_amount_inr) AS total_revenue_inr,
        AVG(total_amount_inr) AS avg_booking_value

    FROM fact_bookings

    GROUP BY customer_key
),

customer_segmentation AS (

    SELECT
        customer_key,
        total_bookings,
        total_revenue_inr,
        avg_booking_value,

        CASE
            WHEN total_bookings >= 5 THEN 'Frequent Customer'
            WHEN total_bookings >= 3 THEN 'Regular Customer'
            ELSE 'Occasional Customer'
        END AS customer_segment

    FROM customer_summary
)

SELECT
    customer_key,
    total_bookings,
    ROUND(total_revenue_inr, 2) AS total_revenue_inr,
    ROUND(avg_booking_value, 2) AS avg_booking_value,
    customer_segment

FROM customer_segmentation

ORDER BY total_revenue_inr DESC

"""

customer_analysis = spark.sql(customer_analysis_query)

print("EXERCISE 5: CUSTOMER BOOKING ANALYSIS")
print("Total customers analysed:", customer_analysis.count())

display(customer_analysis)


# =====================================================
# EXERCISE 5 - PART 2
# LATEST BOOKING FOR EACH CUSTOMER
# =====================================================

latest_booking_query = """

WITH ranked_bookings AS (

    SELECT
        customer_key,
        booking_id,
        booking_date_key,
        booking_status_std,
        total_amount_inr,

        ROW_NUMBER() OVER (
            PARTITION BY customer_key
            ORDER BY booking_date_key DESC, booking_id DESC
        ) AS booking_rank

    FROM fact_bookings
)

SELECT
    customer_key,
    booking_id,
    booking_date_key,
    booking_status_std,
    ROUND(total_amount_inr, 2) AS total_amount_inr

FROM ranked_bookings
WHERE booking_rank = 1

ORDER BY customer_key

"""

latest_booking_result = spark.sql(latest_booking_query)

print("EXERCISE 5 - LATEST CUSTOMER BOOKINGS")
print("Total customers:", latest_booking_result.count())

display(latest_booking_result)


# =====================================================
# EXERCISE 6: HOTEL PERFORMANCE ANALYSIS
# STEP 1: REGISTER HOTEL DIMENSION
# =====================================================

gold_path = "/Volumes/workspace/default/bookingpulse_bronze_vol/gold"

hotel_df = spark.read.format("delta").load(
    f"{gold_path}/dim_hotel"
)

hotel_df.createOrReplaceTempView("dim_hotel")

print("HOTEL DIMENSION REGISTERED SUCCESSFULLY")
print("Total hotels:", hotel_df.count())

display(hotel_df.limit(10))


# =====================================================
# EXERCISE 6: HOTEL PERFORMANCE AND REVENUE RANKING
# =====================================================

hotel_performance_query = """

WITH hotel_summary AS (

    SELECT
        h.hotel_id,
        h.city,
        h.country,

        COUNT(DISTINCT f.booking_id) AS total_bookings,

        SUM(f.total_amount_inr) AS total_revenue_inr,

        AVG(f.total_amount_inr) AS avg_booking_value

    FROM fact_bookings f

    INNER JOIN dim_hotel h
        ON f.hotel_key = h.hotel_key

    GROUP BY
        h.hotel_id,
        h.city,
        h.country

    HAVING COUNT(DISTINCT f.booking_id) >= 100
),

hotel_ranking AS (

    SELECT
        *,

        DENSE_RANK() OVER (
            PARTITION BY country
            ORDER BY total_revenue_inr DESC
        ) AS revenue_rank,

        CASE
            WHEN total_revenue_inr >= 10000000
                THEN 'High Revenue'
            WHEN total_revenue_inr >= 5000000
                THEN 'Medium Revenue'
            ELSE 'Standard Revenue'
        END AS performance_category

    FROM hotel_summary
)

SELECT
    hotel_id,
    city,
    country,
    total_bookings,
    ROUND(total_revenue_inr, 2) AS total_revenue_inr,
    ROUND(avg_booking_value, 2) AS avg_booking_value,
    revenue_rank,
    performance_category

FROM hotel_ranking

ORDER BY country, revenue_rank

"""

hotel_performance = spark.sql(hotel_performance_query)

print("EXERCISE 6: HOTEL PERFORMANCE ANALYSIS")
print("Hotels meeting booking threshold:", hotel_performance.count())

display(hotel_performance)


# =====================================================
# EXERCISE 7: BOOKING STATUS AND CANCELLATION ANALYSIS
# =====================================================

booking_status_query = """

SELECT
    h.country,

    COUNT(DISTINCT f.booking_id) AS total_bookings,

    SUM(CASE
        WHEN UPPER(f.booking_status_std) = 'CONFIRMED'
        THEN 1 ELSE 0
    END) AS confirmed_bookings,

    SUM(CASE
        WHEN UPPER(f.booking_status_std) = 'COMPLETED'
        THEN 1 ELSE 0
    END) AS completed_bookings,

    SUM(CASE
        WHEN UPPER(f.booking_status_std) = 'PENDING'
        THEN 1 ELSE 0
    END) AS pending_bookings,

    SUM(CASE
        WHEN UPPER(f.booking_status_std) = 'CANCELLED'
        THEN 1 ELSE 0
    END) AS cancelled_bookings,

    ROUND(
        100.0 * SUM(CASE
            WHEN UPPER(f.booking_status_std) = 'CANCELLED'
            THEN 1 ELSE 0
        END) / COUNT(DISTINCT f.booking_id),
        2
    ) AS cancellation_rate_pct,

    ROUND(
        COALESCE(SUM(f.total_amount_inr), 0),
        2
    ) AS total_revenue_inr

FROM fact_bookings f

INNER JOIN dim_hotel h
    ON f.hotel_key = h.hotel_key

GROUP BY h.country

ORDER BY cancellation_rate_pct DESC

"""

booking_status_result = spark.sql(booking_status_query)

print("EXERCISE 7: BOOKING STATUS ANALYSIS")
print("Countries analysed:", booking_status_result.count())

display(booking_status_result)


# =====================================================
# EXERCISE 8: TOP-N HOTEL REVENUE ANALYSIS
# TOP 5 HOTELS IN EACH COUNTRY
# =====================================================

top_hotels_query = """

WITH hotel_revenue AS (

    SELECT
        h.hotel_id,
        h.city,
        h.country,
        COUNT(DISTINCT f.booking_id) AS total_bookings,
        SUM(f.total_amount_inr) AS total_revenue_inr

    FROM fact_bookings f

    INNER JOIN dim_hotel h
        ON f.hotel_key = h.hotel_key

    GROUP BY
        h.hotel_id,
        h.city,
        h.country
),

ranked_hotels AS (

    SELECT
        *,
        DENSE_RANK() OVER (
            PARTITION BY country
            ORDER BY total_revenue_inr DESC
        ) AS revenue_rank

    FROM hotel_revenue
)

SELECT
    hotel_id,
    city,
    country,
    total_bookings,
    ROUND(total_revenue_inr, 2) AS total_revenue_inr,
    revenue_rank

FROM ranked_hotels
WHERE revenue_rank <= 5

ORDER BY country, revenue_rank

"""

top_hotels = spark.sql(top_hotels_query)

print("EXERCISE 8: TOP 5 HOTELS BY COUNTRY")
print("Top hotel records:", top_hotels.count())

display(top_hotels)


# =====================================================
# EXERCISE 8 - PART 2
# TOP 10 CUSTOMERS BY TOTAL SPENDING
# =====================================================

top_customers_query = """

WITH customer_revenue AS (

    SELECT
        customer_key,
        COUNT(DISTINCT booking_id) AS total_bookings,
        SUM(total_amount_inr) AS total_spending_inr,
        AVG(total_amount_inr) AS avg_booking_value

    FROM fact_bookings

    GROUP BY customer_key
),

ranked_customers AS (

    SELECT
        *,
        DENSE_RANK() OVER (
            ORDER BY total_spending_inr DESC
        ) AS spending_rank

    FROM customer_revenue
)

SELECT
    customer_key,
    total_bookings,
    ROUND(total_spending_inr, 2) AS total_spending_inr,
    ROUND(avg_booking_value, 2) AS avg_booking_value,
    spending_rank

FROM ranked_customers

WHERE spending_rank <= 10

ORDER BY spending_rank

"""

top_customers = spark.sql(top_customers_query)

print("EXERCISE 8: TOP 10 CUSTOMERS BY SPENDING")
print("Customer records returned:", top_customers.count())

display(top_customers)


# =====================================================
# EXERCISE 9 - ROW_NUMBER, RANK AND DENSE_RANK
# =====================================================

ranking_query = """

WITH hotel_revenue AS (

    SELECT
        h.country,
        h.hotel_id,
        h.city,
        SUM(f.total_amount_inr) AS total_revenue

    FROM fact_bookings f

    INNER JOIN dim_hotel h
        ON f.hotel_key = h.hotel_key

    GROUP BY
        h.country,
        h.hotel_id,
        h.city
)

SELECT
    country,
    hotel_id,
    city,
    ROUND(total_revenue, 2) AS total_revenue,

    ROW_NUMBER() OVER (
        PARTITION BY country
        ORDER BY total_revenue DESC
    ) AS row_number_rank,

    RANK() OVER (
        PARTITION BY country
        ORDER BY total_revenue DESC
    ) AS rank_value,

    DENSE_RANK() OVER (
        PARTITION BY country
        ORDER BY total_revenue DESC
    ) AS dense_rank_value

FROM hotel_revenue

ORDER BY country, row_number_rank

"""

ranking_result = spark.sql(ranking_query)

print("EXERCISE 9: SQL WINDOW RANKING FUNCTIONS")
print("Total hotel records:", ranking_result.count())

display(ranking_result)



# BOOKINGPULSE ADVANCED SQL
# EXERCISE 10: CTEs AND CUSTOMER SEGMENTATION

customer_segmentation_query = """

WITH customer_metrics AS (

    SELECT
        customer_key,
        COUNT(DISTINCT booking_id) AS total_bookings,
        SUM(total_amount_inr) AS total_revenue_inr,
        AVG(total_amount_inr) AS avg_booking_value_inr,
        MAX(booking_date_key) AS latest_booking_date_key

    FROM fact_bookings

    GROUP BY customer_key
),

customer_segments AS (

    SELECT
        customer_key,
        total_bookings,
        total_revenue_inr,
        avg_booking_value_inr,
        latest_booking_date_key,

        CASE
            WHEN total_bookings >= 8 THEN 'Frequent Customer'
            WHEN total_bookings >= 4 THEN 'Regular Customer'
            ELSE 'Occasional Customer'
        END AS customer_segment

    FROM customer_metrics
),

segment_summary AS (

    SELECT
        customer_segment,
        COUNT(*) AS total_customers,
        SUM(total_bookings) AS total_bookings,
        ROUND(SUM(total_revenue_inr), 2) AS total_revenue_inr,
        ROUND(AVG(avg_booking_value_inr), 2) AS avg_customer_booking_value

    FROM customer_segments

    GROUP BY customer_segment
)

SELECT
    customer_segment,
    total_customers,
    total_bookings,
    total_revenue_inr,
    avg_customer_booking_value

FROM segment_summary

ORDER BY total_revenue_inr DESC

"""

customer_segmentation_result = spark.sql(customer_segmentation_query)

print("EXERCISE 10: CUSTOMER SEGMENTATION USING CTEs")
print("--------------------------------------------")
print("Total customer segments:", customer_segmentation_result.count())

display(customer_segmentation_result)



# BOOKINGPULSE ADVANCED SQL
# EXERCISE 11: CONDITIONAL AGGREGATION AND PIVOT ANALYSIS

booking_status_query = """

SELECT
    h.country,

    COUNT(DISTINCT f.booking_id) AS total_bookings,

    COUNT(DISTINCT CASE
        WHEN UPPER(f.booking_status_std) = 'CONFIRMED'
        THEN f.booking_id
    END) AS confirmed_bookings,

    COUNT(DISTINCT CASE
        WHEN UPPER(f.booking_status_std) = 'COMPLETED'
        THEN f.booking_id
    END) AS completed_bookings,

    COUNT(DISTINCT CASE
        WHEN UPPER(f.booking_status_std) = 'PENDING'
        THEN f.booking_id
    END) AS pending_bookings,

    COUNT(DISTINCT CASE
        WHEN UPPER(f.booking_status_std) = 'CANCELLED'
        THEN f.booking_id
    END) AS cancelled_bookings,

    ROUND(
        100.0 * COUNT(DISTINCT CASE
            WHEN UPPER(f.booking_status_std) = 'CANCELLED'
            THEN f.booking_id
        END)
        / COUNT(DISTINCT f.booking_id),
        2
    ) AS cancellation_rate_pct,

    ROUND(SUM(f.total_amount_inr), 2) AS total_revenue_inr

FROM fact_bookings f

INNER JOIN dim_hotel h
    ON f.hotel_key = h.hotel_key

GROUP BY h.country

ORDER BY cancellation_rate_pct DESC

"""

booking_status_result = spark.sql(booking_status_query)

print("EXERCISE 11: COUNTRY-WISE BOOKING STATUS ANALYSIS")
print("------------------------------------------------")
print("Countries analysed:", booking_status_result.count())

display(booking_status_result)


# BOOKINGPULSE ADVANCED SQL
# EXERCISE 12: HOTEL REVENUE AND PERFORMANCE CAPSTONE

capstone_query = """

WITH hotel_metrics AS (

    SELECT
        h.country,
        h.hotel_id,
        h.city,

        COUNT(DISTINCT f.booking_id) AS total_bookings,

        ROUND(SUM(f.total_amount_inr), 2) AS total_revenue_inr,

        ROUND(AVG(f.total_amount_inr), 2) AS avg_booking_value_inr,

        COUNT(DISTINCT CASE
            WHEN UPPER(f.booking_status_std) = 'COMPLETED'
            THEN f.booking_id
        END) AS completed_bookings,

        COUNT(DISTINCT CASE
            WHEN UPPER(f.booking_status_std) = 'CANCELLED'
            THEN f.booking_id
        END) AS cancelled_bookings

    FROM fact_bookings f

    INNER JOIN dim_hotel h
        ON f.hotel_key = h.hotel_key

    GROUP BY
        h.country,
        h.hotel_id,
        h.city
),

hotel_performance AS (

    SELECT
        *,

        ROUND(
            100.0 * cancelled_bookings
            / NULLIF(total_bookings, 0),
            2
        ) AS cancellation_rate_pct,

        ROW_NUMBER() OVER (
            PARTITION BY country
            ORDER BY total_revenue_inr DESC
        ) AS row_number_rank,

        RANK() OVER (
            PARTITION BY country
            ORDER BY total_revenue_inr DESC
        ) AS revenue_rank,

        DENSE_RANK() OVER (
            PARTITION BY country
            ORDER BY total_revenue_inr DESC
        ) AS dense_revenue_rank,

        SUM(total_revenue_inr) OVER (
            PARTITION BY country
        ) AS country_total_revenue

    FROM hotel_metrics
),

final_analysis AS (

    SELECT
        *,

        ROUND(
            100.0 * total_revenue_inr
            / NULLIF(country_total_revenue, 0),
            2
        ) AS revenue_contribution_pct

    FROM hotel_performance
)

SELECT
    country,
    hotel_id,
    city,
    total_bookings,
    completed_bookings,
    cancelled_bookings,
    cancellation_rate_pct,
    total_revenue_inr,
    revenue_contribution_pct,
    row_number_rank,
    revenue_rank,
    dense_revenue_rank

FROM final_analysis

WHERE row_number_rank <= 3

ORDER BY
    country,
    row_number_rank

"""

capstone_result = spark.sql(capstone_query)

print("EXERCISE 12: HOTEL PERFORMANCE CAPSTONE")
print("---------------------------------------")
print("Top hotel records returned:", capstone_result.count())
print("Countries analysed:", capstone_result.select("country").distinct().count())

display(capstone_result)

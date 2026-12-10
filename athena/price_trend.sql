WITH daily AS (
    SELECT CAST(quote_date AS date) AS day,
           symbol,
           avg(price) AS average_usd
    FROM crypto_pipeline.quotes
    WHERE quote_date BETWEEN CAST(date_add('day', -30, current_date) AS varchar)
                         AND CAST(date_add('day', -1, current_date) AS varchar)
    GROUP BY quote_date, symbol
),
history AS (
    SELECT *,
           lag(day) OVER (PARTITION BY symbol ORDER BY day) AS previous_day,
           lag(average_usd) OVER (PARTITION BY symbol ORDER BY day) AS previous_usd
    FROM daily
)
SELECT day,
       symbol,
       average_usd,
       CASE WHEN date_diff('day', previous_day, day) = 1
            THEN 100.0 * (average_usd / nullif(previous_usd, 0) - 1)
       END AS change_pct
FROM history
ORDER BY day DESC, symbol;

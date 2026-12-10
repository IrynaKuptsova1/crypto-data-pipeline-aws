SELECT quote_date,
       symbol,
       avg(price) AS average_usd,
       min(price) AS minimum_usd,
       max(price) AS maximum_usd,
       count(*) AS quote_count
FROM crypto_pipeline.quotes
WHERE quote_date BETWEEN CAST(date_add('day', -30, current_date) AS varchar)
                     AND CAST(date_add('day', -1, current_date) AS varchar)
GROUP BY quote_date, symbol
ORDER BY quote_date DESC, symbol;

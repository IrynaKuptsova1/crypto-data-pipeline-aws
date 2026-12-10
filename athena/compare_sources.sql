-- Compare sources in the same interval. Single-source intervals have no spread.
SELECT quote_date,
       symbol,
       from_unixtime(interval_start / 1000.0, 'UTC') AS interval_utc,
       max(CASE WHEN market = 'CoinBase' THEN price END) AS coinbase_usd,
       max(CASE WHEN market = 'CoinMarketCap' THEN price END) AS coinmarketcap_usd,
       max(CASE WHEN market = 'Kucoin' THEN price END) AS kucoin_usd,
       max(CASE WHEN market = 'CoinStats' THEN price END) AS coinstats_usd,
       count(DISTINCT market) AS source_count,
       CASE WHEN count(DISTINCT market) > 1 THEN max(price) - min(price) END AS spread_usd
FROM crypto_pipeline.quotes
WHERE quote_date BETWEEN CAST(date_add('day', -7, current_date) AS varchar)
                     AND CAST(date_add('day', -1, current_date) AS varchar)
GROUP BY quote_date, symbol, interval_start
ORDER BY interval_utc DESC, symbol;

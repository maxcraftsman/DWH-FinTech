-- Сверка балансов (Reconciliation) в единой временной точке (Point-in-Time),
-- чтобы исключить транзакции, прилетевшие в OLTP уже после старта dbt run
WITH cutoff AS (
    SELECT COALESCE(MAX(created_at), NOW()) AS max_tx_time
    FROM {{ ref('stg_transactions') }}
),
oltp_sum AS (
    SELECT t.currency, COALESCE(SUM(t.amount), 0) AS total_oltp
    FROM {{ source('oltp_core', 'transactions') }} t
    CROSS JOIN cutoff c
    WHERE t.status = 'APPROVED'
      AND t.created_at <= c.max_tx_time
    GROUP BY 1
),
dwh_sum AS (
    SELECT currency, COALESCE(SUM(gmv_approved), 0) AS total_dwh
    FROM {{ ref('dm_daily_turnover') }}
    GROUP BY 1
)
SELECT
    COALESCE(o.currency, d.currency) AS currency,
    o.total_oltp,
    d.total_dwh,
    ABS(COALESCE(o.total_oltp, 0) - COALESCE(d.total_dwh, 0)) AS diff
FROM oltp_sum o
FULL OUTER JOIN dwh_sum d ON o.currency = d.currency
WHERE ABS(COALESCE(o.total_oltp, 0) - COALESCE(d.total_dwh, 0)) > 0.001

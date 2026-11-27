SELECT
    DATE(t.created_at) AS report_date,
    t.currency,
    COUNT(t.transaction_id) AS total_transactions,
    SUM(CASE WHEN t.status = 'APPROVED' THEN 1 ELSE 0 END) AS approved_transactions,
    ROUND(
        SUM(CASE WHEN t.status = 'APPROVED' THEN 1 ELSE 0 END)::numeric / NULLIF(COUNT(t.transaction_id), 0) * 100,
        2
    ) AS approval_rate_pct,
    COALESCE(SUM(CASE WHEN t.status = 'APPROVED' THEN t.amount ELSE 0 END), 0) AS gmv_approved
FROM {{ ref('stg_transactions') }} t
GROUP BY 1, 2

SELECT
    transaction_id,
    client_id,
    amount,
    UPPER(TRIM(currency)) AS currency,
    mcc_code,
    status,
    created_at
FROM {{ source('oltp_core', 'transactions') }}
WHERE amount > 0

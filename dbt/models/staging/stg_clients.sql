SELECT
    client_id,
    -- Маскирование ФИО: оставляем первую букву имени и звездочки (демонстрация)
    LEFT(full_name, 1) || '*** ' || SPLIT_PART(full_name, ' ', 2) AS masked_name,
    -- Необратимое хэширование номера карты (не является доказательством соответствия стандарту)
    ENCODE(SHA256(card_number::bytea), 'hex') AS card_number_hash,
    -- Оставляем только последние 4 цифры карты для поддержки
    RIGHT(card_number, 4) AS card_last_4,
    credit_limit,
    kyc_status,
    updated_at
FROM {{ source('oltp_core', 'clients') }}

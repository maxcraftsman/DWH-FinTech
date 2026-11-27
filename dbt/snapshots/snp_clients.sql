{% snapshot snp_clients %}

{{
    config(
      target_schema='dds',
      unique_key='client_id',
      strategy='check',
      check_cols=['credit_limit', 'kyc_status'],
    )
}}

SELECT
    client_id,
    masked_name,
    card_number_hash,
    credit_limit,
    kyc_status,
    updated_at
FROM {{ ref('stg_clients') }}

{% endsnapshot %}

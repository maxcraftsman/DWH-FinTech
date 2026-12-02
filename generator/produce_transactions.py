import os
import time
import uuid
import random
import psycopg2
from faker import Faker

fake = Faker("ru_RU")

conn = psycopg2.connect(
    dbname="oltp_core",
    user="admin",
    password=os.environ["DEMO_DB_PASSWORD"],
    host="localhost",
    port="5432"
)
conn.autocommit = True
cur = conn.cursor()

# Создаем 10 тестовых клиентов, если их еще нет
client_ids = [f"c-{i:03d}" for i in range(1, 11)]
for cid in client_ids:
    cur.execute("""
        INSERT INTO clients (client_id, full_name, card_number, credit_limit, kyc_status)
        VALUES (%s, %s, %s, %s, 'VERIFIED')
        ON CONFLICT (client_id) DO NOTHING;
    """, (cid, fake.name(), fake.credit_card_number(), random.choice([100000, 300000, 500000])))

print("Генератор транзакций запущен. Нажмите Ctrl+C для остановки...")

mccs = ["5411", "5812", "4111", "5999", "6011"]

while True:
    tx_id = str(uuid.uuid4())
    cid = random.choice(client_ids)
    
    # Каждая 10-я транзакция — подозрительная (фрод > 100 000)
    if random.random() < 0.15:
        amount = round(random.uniform(120000.0, 450000.0), 2)
    else:
        amount = round(random.uniform(100.0, 25000.0), 2)
        
    currency = random.choices(["RUB", "USD", "EUR"], weights=[0.85, 0.10, 0.05])[0]
    mcc = random.choice(mccs)
    status = random.choices(["APPROVED", "DECLINED"], weights=[0.92, 0.08])[0]

    cur.execute("""
        INSERT INTO transactions (transaction_id, client_id, amount, currency, mcc_code, status)
        VALUES (%s, %s, %s, %s, %s, %s);
    """, (tx_id, cid, amount, currency, mcc, status))

    print(f"[TX] {tx_id[:8]} | Client: {cid} | {amount} {currency} | {status}")
    time.sleep(1.5)

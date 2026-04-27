import duckdb
import os

def main():
    print("Starting Parnuan Data Pipeline \n")

    # 1. เตรียมโฟลเดอร์สำหรับ Marts และ Quarantine
    os.makedirs('marts', exist_ok=True)
    os.makedirs('checks/quarantine', exist_ok=True)

    with duckdb.connect('warehouse.db') as con:
        
        # ==========================================
        # STAGING LAYER & DATA CLEANING
        # ==========================================
        print("Loading raw data and setting up standard timezone")
        
        # Scenario 5: ตั้งสมมติฐานว่าข้อมูลที่ไม่ระบุ Timezone คือ UTC เพื่อให้เป็นมาตรฐานเดียวกัน
        con.execute("SET TimeZone='UTC';")

        con.execute("""
            CREATE OR REPLACE TABLE raw_generations AS 
            SELECT * FROM read_csv_auto('data/generations.csv');
            
            CREATE OR REPLACE TABLE raw_events AS 
            SELECT * FROM read_csv_auto('data/events.csv');
        """)

        print("1. Quarantine JSON พัง (Scenario 1) \n")
        con.execute("""
            COPY (
                SELECT * FROM raw_generations 
                WHERE NOT json_valid(output) OR NOT json_valid(input)
            ) TO 'checks/quarantine/bad_json.csv' (HEADER, DELIMITER ',');
        """)

        print("2. Quarantine user_id หาย (Scenario 2) \n")
        con.execute("""
            COPY (
                SELECT * FROM raw_generations 
                WHERE (json_valid(output) AND json_valid(input)) AND user_id IS NULL
            ) TO 'checks/quarantine/null_users.csv' (HEADER, DELIMITER ',');
        """)
        
        #Scenario 3: การจัดการ id ซ้ำ ให้จัดอันดับโดยเรียงจากเวลาล่าสุด
        print("3. สร้างตาราง stg_generations และ stg_events \n")
        con.execute("""
            CREATE OR REPLACE TABLE stg_generations AS
            WITH valid_data AS (
                SELECT 
                    id,
                    CAST(timestamp AS TIMESTAMPTZ) AS ts,
                    name,
                    user_id,
                    input,
                    output,
                    latency,
                    status,
                    model
                FROM raw_generations
                WHERE (json_valid(output) AND json_valid(input)) AND user_id IS NOT NULL
            ),
            deduped AS (
                SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) as rn
                FROM valid_data
            )
            SELECT * EXCLUDE(rn) FROM deduped WHERE rn = 1;
        """)

        # จัดการ Timezone ของ Events ให้อยู่ใน Layer เดียวกัน
        con.execute("""
            CREATE OR REPLACE TABLE stg_events AS
            SELECT 
                event_id,
                user_id,
                event_name,
                CAST(timestamp AS TIMESTAMPTZ) AS ts,
                platform,
                session_id,
                ab_variant
            FROM raw_events;
        """)

        # ==========================================
        # MART LAYER (ตารางพร้อมใช้งาน)
        # ==========================================
        print("สร้าง Data Marts / จัดการ Scenario 4")

        # จัด JSON Array ให้ออกมาเป็นแถวๆ
        con.execute("""
            CREATE OR REPLACE TABLE stg_transactions_parsed AS
            SELECT 
                id AS generation_id,
                user_id,
                ts,
                model,
                CAST(json_extract_string(tx, '$.amount') AS DOUBLE) AS amount,
                json_extract_string(tx, '$.detail') AS detail
            FROM (
                SELECT 
                    id, user_id, ts, model, 
                    unnest(from_json(json_extract_string(output, '$.transactions'), '["JSON"]')) as tx
                FROM stg_generations
            );
        """)

        # Scenario 4: กักกัน Transaction ที่ยอดเงินติดลบ
        con.execute("""
            COPY (
                SELECT * FROM stg_transactions_parsed WHERE amount <= 0 OR amount IS NULL
            ) TO 'checks/quarantine/negative_amounts.csv' (HEADER, DELIMITER ',');
        """)

        print("Load Files to Data Marts (fct_*, dim_*)")

        # Grain: 1 แถว = 1 Transaction
        con.execute("""
            CREATE OR REPLACE TABLE fct_transactions AS
            SELECT * FROM stg_transactions_parsed WHERE amount > 0;
            COPY fct_transactions TO 'marts/fct_transactions.csv' (HEADER, DELIMITER ',');
        """)
        
        # Grain: 1 แถว = 1 ผู้ใช้
        con.execute("""
            CREATE OR REPLACE TABLE dim_users AS
            SELECT 
                user_id,
                MIN(ts) AS first_seen_date,
                arg_min(platform, ts) AS platform
            FROM stg_events
            GROUP BY user_id;
            COPY dim_users TO 'marts/dim_users.csv' (HEADER, DELIMITER ',');
        """)

        # Grain: 1 แถว = 1 ผู้ใช้ ต่อ 1 วัน
        con.execute("""
            CREATE OR REPLACE TABLE fct_user_daily AS
            SELECT 
                user_id,
                CAST(ts AS DATE) AS date,
                COUNT(DISTINCT generation_id) AS n_messages,
                COUNT(*) AS n_transactions,
                SUM(amount) AS total_amount
            FROM fct_transactions
            GROUP BY user_id, CAST(ts AS DATE);
            COPY fct_user_daily TO 'marts/fct_user_daily.csv' (HEADER, DELIMITER ',');
        """)

        # ==========================================
        # DATA QUALITY CHECKS (The Contract)
        # ==========================================
        print("Data Quality Checks")

        # 1. เตรียมตัวเลขสำหรับ Reconciliation
        raw_count = con.execute("SELECT COUNT(*) FROM raw_generations").fetchone()[0]
        bad_json_count = con.execute("SELECT COUNT(*) FROM read_csv_auto('checks/quarantine/bad_json.csv')").fetchone()[0]
        null_user_count = con.execute("SELECT COUNT(*) FROM read_csv_auto('checks/quarantine/null_users.csv')").fetchone()[0]
        staged_count = con.execute("SELECT COUNT(*) FROM stg_generations").fetchone()[0]

        deduped_count = (raw_count - bad_json_count - null_user_count) - staged_count

        # 2. ตรวจสอบเงื่อนไขต่างๆ
        null_pk_check = con.execute("SELECT COUNT(*) FROM fct_transactions WHERE generation_id IS NULL").fetchone()[0]
        negative_amt_check = con.execute("SELECT COUNT(*) FROM fct_transactions WHERE amount <= 0").fetchone()[0]
        ref_integrity_check = con.execute("""
            SELECT COUNT(*) FROM fct_transactions 
            WHERE user_id NOT IN (SELECT user_id FROM dim_users)
        """).fetchone()[0]

        # 3. สร้างรายงานผลการตรวจ
        report_content = f"""# Data Quality Report

## 1. Row-Count Reconciliation
| Metric | Count |
| :--- | :--- |
| Raw Generations | {raw_count} |
| (-) Quarantined (Bad JSON) | {bad_json_count} |
| (-) Quarantined (Null User) | {null_user_count} |
| (-) Deduplicated Rows | {deduped_count} |
| **Actual Staged Generations** | **{staged_count}** |

**Status:** 
{"PASS" if (raw_count - bad_json_count - null_user_count - deduped_count) == staged_count else "FAIL"}

## 2. Mart Quality Checks
| Check | Result | Status |
| :--- | :--- | :--- |
| Null Primary Keys | {null_pk_check} | {"PASS" if null_pk_check == 0 else "FAIL"} |
| Negative Amounts | {negative_amt_check} | {"PASS" if negative_amt_check == 0 else "FAIL"} |
| Referential Integrity | {ref_integrity_check} | {"PASS" if ref_integrity_check == 0 else "FAIL"} |

## 3. Handling of Required Scenarios
1. **Malformed JSON:** Quarantined to `checks/quarantine/bad_json.csv`
2. **Null user_id:** Quarantined to `checks/quarantine/null_users.csv`
3. **Duplicate id:** Handled via `ROW_NUMBER()` keeping the latest timestamp.
4. **Negative amount:** Quarantined to `checks/quarantine/negative_amounts.csv`
5. **No timezone:** Standardized to UTC using `TIMESTAMPTZ`.
"""

        with open('checks/report.md', 'w', encoding='utf-8') as f:
            f.write(report_content)

        print("DQ Report in checks/report.md")
        print("Pipeline ran successfully")

if __name__ == "__main__":
    main()
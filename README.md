# Assignment 1 — Transactions Pipeline & Data Quality

**Position:** Data Engineer (Intern/Junior) @**Parnuan (ป้านวล)**
**Candidate Name:** [Singhanart Chaichimplee]

## 1. Approach (แนวทางการทำงาน)
โปรเจกต์นี้ใช้แนวคิด **ELT (Extract, Load, Transform)** โดยใช้ **DuckDB** เป็นหัวใจหลักในการประมวลผลข้อมูล เนื่องจากมีความรวดเร็วในการจัดการไฟล์ CSV และมีฟังก์ชันจัดการ JSON

ลำดับการทำงานของ Pipeline:
1.  **Extract & Load:** โหลดข้อมูลดิบเข้าสู่ `raw` tables
2.  **Staging Layer:** คลีนข้อมูลเบื้องต้น จัดการเรื่อง Timezone และทำการ **Quarantine** ข้อมูลที่ไม่ได้คุณภาพแยกออกไปตามประเภทปัญหา (เช่น JSON พัง, Null) เพื่อไม่ให้ข้อมูลขยะไหลเข้าสู่ Marts
3.  **Mart Layer:** แปลงข้อมูลจาก JSON ให้เป็นตาราง Transaction ที่พร้อมใช้งาน และสร้างตารางสรุปผล (Aggregated tables) สำหรับทีม Bussiness
4.  **Data Quality Contract:** ตรวจสอบความถูกต้องของข้อมูลในขั้นตอนสุดท้าย (Reconciliation) เพื่อยืนยันว่าจำนวนแถวทั้งหมด "Balance" กันพอดี และไม่มีข้อมูลหายไป

---

## 2. Data Model (โครงสร้างข้อมูล)

| Table Name | Grain (ระดับของข้อมูล) | Primary Key | Description |
| :--- | :--- | :--- | :--- |
| `stg_generations` | 1 LLM Generation log | `id` | ข้อมูล Log ที่ผ่านการ Clean และ Deduped แล้ว |
| `stg_events` | 1 App Event | `event_id` | ข้อมูลการใช้งาน App ที่มีการ Normalize Timezone |
| `fct_transactions` | **1 Extracted Transaction** | `generation_id` | ข้อมูลธุรกรรมที่ AI แกะออกมาได้ (1 generation อาจมีหลาย transactions) |
| `dim_users` | 1 User | `user_id` | ข้อมูลพื้นฐานของผู้ใช้งานและ Platform แรกที่เริ่มใช้ |
| `fct_user_daily` | 1 User / 1 Day | `user_id`, `date` | ตารางสรุปยอดการใช้งานและจำนวนเงินรวมรายวันของผู้ใช้แต่ละคน |

---

## 3. Assumptions (สมมติฐานในการออกแบบ)
* **Timezone:** ข้อมูลที่ไม่มี Timezone กำกับจะถูกถือว่าเป็น **UTC** ทั้งหมดเพื่อให้เป็นมาตรฐานเดียวกันในการ Query
* **Deduplication Strategy:** หากพบ `id` ซ้ำกันใน `generations` จะเลือกเก็บแถวที่มี `timestamp` ล่าสุดไว้ โดยถือว่าเป็นข้อมูลสถานะปัจจุบัน (Latest State)
* **Transaction Validity:** ยอดเงิน (`amount`) ที่ติดลบหรือเป็น 0 จะถูกถือว่าเป็นความผิดพลาดของ LLM (Hallucination) และจะถูกกักกันไว้ใน Quarantine

---

## 4. Handling of the 5 Required Scenarios
เพื่อให้มั่นใจในคุณภาพข้อมูล Pipeline นี้จัดการ 5 เคสดังนี้:

1.  **Malformed JSON:** ใช้ฟังก์ชัน `json_valid()` ตรวจสอบใน Staging หากพังจะถูกแยกไปไว้ที่ `bad_json.csv`
2.  **Null `user_id`:** กรองออกทันทีในขั้นตอน Staging และส่งไปที่ `null_users.csv` เพราะข้อมูลที่ระบุตัวตนไม่ได้จะไม่สามารถนำไปวิเคราะห์ต่อในรายคนได้
3.  **Duplicate `id`:** ใช้ `ROW_NUMBER()` จัดอันดับตามเวลาล่าสุดและเลือกเฉพาะอันดับ 1 เพื่อป้องกันยอด Transaction บวมเกินจริง
4.  **Negative `amount`:** หลังจากแกะ JSON แล้ว หากพบยอดเงิน <= 0 จะถูกแยกไปไว้ที่ `negative_amounts.csv`
5.  **Timestamp No Marker:** ใช้ระบบ `SET TimeZone='UTC'` ของ DuckDB และแปลงเป็น `TIMESTAMPTZ` เพื่อให้ระบบจัดการ Timezone ให้อยู่ในมาตรฐานเดียวกันทั้งหมด

---

## 5. Data Quality (การตรวจสอบคุณภาพ)
ผมได้สร้างสคริปต์ตรวจสอบคุณภาพข้อมูล (Reconciliation) ซึ่งจะปรากฏใน `checks/report.md` โดยมีประเด็นหลักคือ:
* **Row-count Balance:** `Raw - Quarantine - Deduplicate = Staged` ยอดต้องตรงกันเป๊ะ
* **Referential Integrity:** ตรวจสอบว่า `user_id` ในธุรกรรม ต้องมีอยู่จริงในตาราง `dim_users`
* **Amount Sanity:** ตรวจสอบให้มั่นใจว่าไม่มีค่าติดลบหลุดเข้าไปในตาราง Mart

---

## 6. Scale Thinking (แนวคิดเมื่อข้อมูลสเกลสู่ 1 พันล้านแถว)
หากข้อมูลมีขนาดใหญ่ถึง 1,000,000,000 แถว ผมจะปรับเปลี่ยนสถาปัตยกรรมดังนี้:
* **เปลี่ยน Storage & Compute:** ย้ายจาก DuckDB (Local) ไปใช้ **Cloud Data Warehouse** เช่น BigQuery หรือ Snowflake ซึ่งรองรับการประมวลผลแบบขนาน (Parallel Processing) ได้ดีกว่า
* **Partitioning:** แบ่งการจัดเก็บข้อมูลตามวัน (`timestamp`) เพื่อให้เวลาประมวลผลไม่ต้องอ่านข้อมูลทั้งหมด (Scan เฉพาะวันที่ต้องการ)
* **Incremental Loads:** เปลี่ยนจากการโหลดข้อมูลใหม่ทั้งหมด (Full Refresh) เป็นการประมวลผลเฉพาะข้อมูลที่เข้ามาใหม่ในแต่ละชั่วโมงหรือแต่ละวัน (Incremental) เพื่อประหยัดทรัพยากรและเวลา
* **Data Lake:** เก็บ Raw Data ในรูปแบบ **Parquet** แทน CSV เพื่อประสิทธิภาพในการบีบอัดข้อมูลและเข้าถึงได้เร็วขึ้น

---

## 7. Trade-offs & Limitations
* **Optimized for:** ความแม่นยำและความโปร่งใส (Traceability) ของข้อมูล ข้อมูลที่พังจะไม่หายไปแต่ถูกกักกันไว้ตรวจสอบ
* **Sacrificed:** ความรวดเร็วในการประมวลผลข้อมูลที่พัง เพราะเราเลือกที่จะ "แยกและนับ" ข้อมูลเสียทุกแถว แทนที่จะ Drop ทิ้งไปเฉยๆ
* **Known Limitations:** ปัจจุบันรันบนเครื่องเดียว (Single Machine) หากข้อมูล Raw มีขนาดใหญ่เกินกว่า Memory ของเครื่อง อาจจะต้องปรับไปใช้การอ่านแบบ Stream แทน

---

## 8. What I'd Improve Next
1.  **Logging System:** เปลี่ยนจาก `print()` เป็นระบบ `logging` ที่ได้มาตรฐาน และเก็บ Log ลงไฟล์เพื่อดูย้อนหลัง
2.  **Schema Enforcement:** เพิ่มการเช็ค Schema (Data Types) ที่เข้มงวดมากขึ้นในระดับ Staging
3.  **Orchestration:** นำ Airflow หรือ Dagster มาใช้ในการตั้งเวลารันและดู Dependency ของตาราง

---

**Time Spent:** ประมาณ 3-4 ชั่วโมง
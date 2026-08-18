# Python Data Pipeline Engineering — Omnichannel Retail ETL

## วิธีติดตั้ง

```bash
pip install pandas openpyxl
```

Python 3.10+ (ใช้ `dataclass`, `sqlite3`, `pathlib` ในไลบรารีมาตรฐาน)

## วิธีรัน

วางไฟล์ dataset (`dataset.xlsx`) ไว้โฟลเดอร์เดียวกับ `pipeline.py` แล้วรัน:

```bash
python pipeline.py
```

สคริปต์จะรัน pipeline 4 รอบตามลำดับเพื่อพิสูจน์ idempotency และ incremental loading:

1. โหลด `batch_1` ครั้งแรก
2. โหลด `batch_1` ซ้ำ → จำนวนแถวใน `fact_sales` ต้องไม่เพิ่ม (มี `assert` ตรวจอัตโนมัติ)
3. โหลด `batch_2`
4. โหลด `batch_3`

ผลลัพธ์ทั้งหมดจะถูกเขียนไปที่โฟลเดอร์ `outputs/`:

- `retail_dw.db` — SQLite Star Schema database
- `quarantine.csv` — แถวที่ไม่ผ่านการตรวจสอบ พร้อม `reason_code`
- `pipeline_run_log.csv` — ประวัติการรันแต่ละ batch (watermark log)

## โครงสร้าง Star Schema

| ตาราง | Grain / คำอธิบาย |
|---|---|
| `dim_customer` | หนึ่งแถวต่อลูกค้า (`customer_id` unique) |
| `dim_product` | หนึ่งแถวต่อสินค้า (`product_id` unique) |
| `dim_date` | หนึ่งแถวต่อวันที่ (`date_key = YYYYMMDD`) |
| `fact_sales` | **หนึ่งรายการขายสินค้าที่ผ่านการตรวจสอบ ต่อ order_id** (`order_id` unique) |
| `quarantine` | แถวที่ไม่ผ่านการตรวจสอบ พร้อมเหตุผล (`reason_code`) และ `source_batch` |
| `pipeline_run_log` | watermark/log การรันแต่ละ batch |

Referential integrity: `fact_sales.customer_key` และ `fact_sales.product_key` เป็น `FOREIGN KEY` ไปยัง dimension ตาราง (`PRAGMA foreign_keys = ON`)

## กฎการทำความสะอาดข้อมูล (สรุป)

- แปลงวันที่/ตัวเลขด้วย `errors="coerce"` → แปลงไม่ได้ = ค่า `NaN` → ติด reason code แล้วเข้า quarantine
- Normalize `payment_method` (Cash/Credit Card/PromptPay/Bank Transfer, ไม่สนตัวพิมพ์เล็ก-ใหญ่) และ `sales_channel` (map `E-Commerce` → `Online`)
- ตรวจ `quantity` เป็นจำนวนเต็ม 1–20, `unit_price > 0`, `discount_pct` อยู่ในช่วง 0–100
- ตรวจ `customer_id`/`product_id` ต้องมีอยู่จริงใน dimension (สินค้าต้อง `active_flag = 'Y'`)
- Deduplicate ด้วย `order_id` โดยเก็บ record ที่ `updated_at` ล่าสุด (**หลัง**ผ่านการตรวจสอบคุณภาพแล้ว)
- **สูตร run log**: `rows_read = rows_valid(ก่อน dedup) + rows_rejected` — ส่วน `rows_duplicated` คือจำนวนที่ถูกตัดออกจาก `rows_valid` ระหว่างขั้น dedup (ไม่ถูกนับเป็น rejected เพราะไม่ใช่ข้อมูลผิด แต่เป็น record เก่าของ order เดียวกัน)

## Idempotency / Incremental Loading

- `fact_sales.order_id` เป็น `UNIQUE` และใช้ `INSERT ... ON CONFLICT(order_id) DO UPDATE`
- ก่อน upsert จะเทียบ `updated_at` เดิมในตารางกับค่าใหม่: ถ้าค่าใหม่ไม่ใหม่กว่า → **ข้าม** (idempotent)
- รัน batch เดิมซ้ำจึงไม่เพิ่มจำนวนแถวและไม่แก้ไขข้อมูลถ้าไม่มีอะไรเปลี่ยน
- `pipeline_run_log` เก็บ `batch, started_at, ended_at, rows_read, rows_valid, rows_rejected, rows_duplicated, rows_loaded, status` ทุกครั้งที่รัน ใช้เป็น watermark ตรวจสอบย้อนหลังได้

## Error Handling

- แถวเดี่ยวที่ผิดกฎ → ไปตาราง/ไฟล์ `quarantine` พร้อม `reason_code` (ไม่ทำให้ batch ล้ม)
- ถ้าทั้ง batch อ่านไม่ได้/ประมวลผลไม่ได้ → บันทึกสถานะ `FAILED` ใน `pipeline_run_log` แต่ **ไม่ rollback** ข้อมูลที่ batch ก่อนหน้าโหลดสำเร็จแล้ว (แต่ละ batch commit แยกกัน)
- `PipelineConfig.error_mode = "strict"` เป็นโหมดเสริมสำหรับ CI/debug ที่จะโยน exception ทันทีถ้า batch มีแถวเสีย (ค่า default คือ `"quarantine"` ซึ่งเหมาะกับ production)

## Reflection: เหตุใด Availability จึงมักสำคัญกว่า Strictness ใน Production Pipeline

ใน production pipeline ข้อมูลต้นทางแทบไม่เคยสมบูรณ์แบบ 100% เสมอ ถ้าออกแบบให้ pipeline หยุดทำงานทั้งระบบทันทีที่เจอแถวผิดปกติเพียงแถวเดียว (strict mode) ผลกระทบจะลามไปถึงข้อมูลที่ถูกต้องอีกหลายพันแถวที่รอโหลดอยู่ในแบตช์เดียวกันหรือแบตช์ถัดไปด้วย ทำให้ Data Warehouse ล้าหลังความเป็นจริง (stale) และทีมวิเคราะห์ไม่มีข้อมูลใหม่ให้ใช้งานเลย ทั้งที่ข้อมูลส่วนใหญ่ใช้ได้ปกติดี

การออกแบบแบบ "quarantine" ที่แยกเฉพาะแถวเสียออกไปโดยไม่หยุดทั้งระบบ ทำให้ธุรกิจยังคงเห็นยอดขาย รายงาน และ KPI ที่อัปเดตต่อเนื่องได้ (Availability) ในขณะที่ทีมวิศวกรสามารถไปตรวจ quarantine table แยกต่างหากและแก้ไขต้นตอได้โดยไม่กระทบ SLA ของระบบหลัก ต้นทุนของข้อมูลไม่ครบ 100% ในระยะสั้นมักน้อยกว่าต้นทุนของการที่ dashboard ทั้งบริษัทหยุดอัปเดตไปหลายชั่วโมงหรือหลายวัน

นอกจากนี้ ระบบที่ idempotent และ incremental (อย่างที่ทำใน Task 4) ยังช่วยเสริม availability ทางอ้อม เพราะสามารถรัน pipeline ซ้ำได้อย่างปลอดภัยเมื่อเกิดข้อผิดพลาดชั่วคราว (เช่น network timeout) โดยไม่ต้องกังวลว่าข้อมูลจะซ้ำหรือเพี้ยน ทำให้ทีม Operations กล้า retry ได้ทันทีแทนที่จะต้องรอการแทรกแซงด้วยมือ ซึ่งก็คือการรักษา availability ของทั้งระบบในอีกมิติหนึ่ง อย่างไรก็ตาม Strictness ยังจำเป็นสำหรับกฎที่กระทบความถูกต้องทางการเงินโดยตรง (เช่น net_amount ติดลบ) ซึ่งควรถูกกันออกเสมอไม่ว่าจะโหมดใด เพื่อไม่ให้ตัวเลขที่ผิดหลุดเข้าไปปนกับรายงานจริง

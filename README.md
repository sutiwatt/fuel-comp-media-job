# fuel-comp-media-job

Cloud Run Job สำหรับดึงรูปภาพและวิดีโอคำขอชดเชยน้ำมันจาก LINE (ผ่าน `mongodbapi` -> `presign-api` -> S3) เก็บถาวรก่อนไฟล์หมดอายุบน LINE

## การทำงาน
1. เรียก `GET /v1/fuel-compensations` เพื่อหารายการย้อนหลังตาม `MAX_AGE_DAYS` ที่ยังมีไฟล์ LINE และยังไม่ถูก backup
2. เรียก `POST /v1/fuel-compensations/backup-media` (ทีละ batch สูงสุด 50 รายการ) เพื่อดูดไฟล์ขึ้น S3 และอัปเดตสถานะใน MongoDB
3. แสดง log สรุปจำนวนรายการ รูปภาพ และวิดีโอ แยกรายวันที่ส่ง

## การตั้งค่า (Environment Variables)
ดูตัวอย่างใน `sync_fuel_comp_media.env.example` (ห้าม commit ไฟล์ `.env` จริงขึ้น Git):
- `MONGODB_API_BASE_URL`: URL ของ `mongodbapi`
- `MONGODB_API_KEY`: API Key สำหรับเรียก `mongodbapi` (ตั้งผ่าน Secret Manager บน Cloud Run)
- `MAX_AGE_DAYS`: จำนวนวันย้อนหลังที่ตรวจสอบ (แนะนำ `3`–`5` สำหรับรันทุกเที่ยงคืน)
- `BATCH_SIZE`: จำนวนรายการต่อ batch (สูงสุด `50`)

## การรัน
```bash
python3 sync_fuel_comp_media.py
```

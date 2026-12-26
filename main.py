import os
import re
import asyncio
import calendar
import csv
import io
import secrets
import threading
import time
import zlib
import json as _json
from collections import defaultdict
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from dotenv import load_dotenv
load_dotenv()  # โหลดค่าจากไฟล์ .env ถ้ามี (สำหรับรันที่เครื่องตัวเอง)

import psycopg2
import psycopg2.extras
import psycopg2.pool
import requests

from telethon import TelegramClient, events
from telethon.sessions import StringSession
from telethon.tl.types import InputMessagesFilterPinned
from flask import Flask, jsonify, send_from_directory, request, Response, session, redirect
from werkzeug.security import generate_password_hash, check_password_hash

# ----- ตั้งค่า -----
# ค่าทั้งหมดอ่านจาก environment variable เท่านั้น (ห้ามฝังค่าจริงในโค้ดที่จะขึ้น git)
api_id = int(os.environ.get("TG_API_ID", "0"))
api_hash = os.environ.get("TG_API_HASH", "")
session_string = os.environ.get("TG_SESSION", "")
group_id = int(os.environ.get("TG_GROUP_ID", "0"))
checkin_group_id = int(os.environ.get("TG_GROUP_ID_CHECKIN", "0"))
# บอทแยกต่างหาก (ผูกกับ BotFather ไม่ใช่ TG_SESSION) ใช้ส่งแจ้งเตือนแอดมินเท่านั้น — ไม่แตะ
# การเช็คชื่อ/อ่านข้อความเลย กันไม่ให้กระทบ session หลักที่ล่มง่ายอยู่แล้ว
TG_BOT_TOKEN = os.environ.get("TG_BOT_TOKEN", "")
ADMIN_TG_CHAT_ID = os.environ.get("ADMIN_TG_CHAT_ID", "")

# แจ้งเตือนแอดมินถ้ามีคนเช็คชื่อรอบปัจจุบันช้าเกิน LATE_CHECKIN_GRACE_MINUTES นาที (เทียบจาก announced_at)
# เอาเฉพาะคนที่ยังมีความเคลื่อนไหวภายใน LATE_CHECKIN_ACTIVE_DAYS วัน กันแจ้งเตือนคนลาออก/หายไปนานแล้ว
LATE_CHECKIN_GRACE_MINUTES = float(os.environ.get("LATE_CHECKIN_GRACE_MINUTES", "10"))
LATE_CHECKIN_ACTIVE_DAYS = int(os.environ.get("LATE_CHECKIN_ACTIVE_DAYS", "10"))
LATE_CHECKIN_POLL_INTERVAL = float(os.environ.get("LATE_CHECKIN_POLL_INTERVAL", "60"))

DATABASE_URL = os.environ.get("DATABASE_URL", "")

# คนที่ไม่มีความเคลื่อนไหวเกินกี่วัน ให้หายไปจากแดชบอร์ดเอง (คนลาออก/ย้ายทีม)
# ข้อมูลเดิมยังอยู่ในฐานข้อมูล แค่ไม่แสดงผล — ปรับได้โดยไม่ต้องแก้โค้ด
ACTIVE_DAYS = int(os.environ.get("ACTIVE_DAYS", "14"))

# ใช้ครั้งเดียวตอน init_db() เพื่อสร้างบัญชีแอดมินแรกเข้าตาราง dashboard_users
# (เดิมเคยใช้เป็น Basic Auth ตรงๆ — เปลี่ยนมาใช้ระบบล็อกอิน/สมัครสมาชิกแทนแล้ว)
DASH_USER = os.environ.get("DASH_USER", "")
DASH_PASS = os.environ.get("DASH_PASS", "")

# เซ็น session cookie — ถ้าไม่ตั้งไว้ จะสุ่มใหม่ทุกครั้งที่ redeploy/restart (ทุกคนหลุดล็อกอินหมด)
SECRET_KEY = os.environ.get("SECRET_KEY") or secrets.token_hex(32)

# รีสตาร์ทตัวเองเป็นระยะกัน Telethon ค้างเงียบๆ ไม่รับ event ใหม่โดยไม่มี error ให้เห็นเลย
# (เจอเคสจริงที่กลุ่มเช็คชื่อค้างไปเกือบทั้งวัน) — Railway ตั้ง restartPolicyType=ON_FAILURE ไว้แล้ว
# พอเราปิดตัวเอง (os._exit) จะเปิดใหม่ให้อัตโนมัติโดยไม่ต้อง build ใหม่ ใช้เวลาสั้นๆ
# ตั้งเป็น 0 เพื่อปิดฟีเจอร์นี้ถ้าไม่ต้องการ
WATCHDOG_RESTART_HOURS = float(os.environ.get("WATCHDOG_RESTART_HOURS", "4"))

# รหัสแอดมินสำหรับแก้ไข/ลบข้อมูลในตารางกะรายเดือน (ดูตารางได้ปกติ แต่แก้ไขต้องใส่รหัสนี้)
# ถ้าไม่ตั้งไว้ จะเปิดให้แก้ไขได้เลยเหมือนเดิม (เหมือนพฤติกรรม DASH_USER)
SHIFT_ADMIN_CODE = os.environ.get("SHIFT_ADMIN_CODE", "")

# ดึงตารางกะ/วันหยุดอัตโนมัติจากเว็บต้นทาง (ops.jed89.com) แทนการวาง CSV เอง — ถ้าไม่ตั้ง
# JED89_SCHEDULE_API_KEY ไว้ ฟีเจอร์นี้จะปิดเงียบๆ (ใช้ CSV import แบบเดิมได้ตามปกติ)
JED89_API_BASE = os.environ.get("JED89_API_BASE", "https://api.jed89.com/api/v1")
JED89_SCHEDULE_API_KEY = os.environ.get("JED89_SCHEDULE_API_KEY", "")
JED89_SYNC_INTERVAL = float(os.environ.get("JED89_SYNC_INTERVAL", "3600"))  # วินาที (ค่าเริ่มต้น 1 ชม.)
_jed89_last_sync_at = None  # เวลาซิงก์ตารางกะจาก ops.jed89.com ล่าสุดที่สำเร็จ — โชว์ในหน้าแดชบอร์ด

# เสียงเตือนเกินเวลา (ElevenLabs Text-to-Speech) — ถ้าไม่ตั้ง ELEVENLABS_API_KEY ไว้
# หน้าเว็บจะ fallback ไปใช้เสียงเบราว์เซอร์ (speechSynthesis) แทนเอง
ELEVENLABS_API_KEY = os.environ.get("ELEVENLABS_API_KEY", "")
ELEVENLABS_VOICE_ID = os.environ.get("ELEVENLABS_VOICE_ID", "EXAVITQu4vr4xnSDxMaL")  # Sarah (premade — ใช้ผ่าน API ได้บน free tier)

# เปิด CORS เฉพาะเมื่อระบุโดเมนไว้ (เว้นว่าง = ปิด ปลอดภัยกว่า)
CORS_ORIGINS = os.environ.get("CORS_ORIGINS", "")

DB_POOL_MAX = int(os.environ.get("DB_POOL_MAX", "8"))
SHIFT_CACHE_TTL = 60  # วินาที — cache ตารางกะไว้ ไม่ต้อง query ทุกครั้ง
# รอบสูงสุดระหว่างการ refresh (วินาที) — ถ้ามีข้อความใหม่จาก Telegram จะ refresh ทันทีไม่ต้องรอครบ
SNAPSHOT_INTERVAL = float(os.environ.get("SNAPSHOT_INTERVAL", "2"))

# สำรองกรณี event ข้อความประกาศรอบหลุดจากการรับแบบเรียลไทม์ (เคยเกิดจริง 10 ธ.ค. 2026 — connection ไม่ขาด
# แต่ข้อความประกาศรอบที่ 3 ข้อความเดียวไม่ถูกส่งมาที่ event handler เลย ทำให้คนเช็คชื่อรอบ 3 ไปติดรอบ 2
# แทนเป็นร้อยคน) โพลล์ข้อความที่ปักหมุดล่าสุดในกลุ่มเช็คชื่อเป็นระยะแทน กันพลาดรอบใหม่เกิน
# PINNED_POLL_INTERVAL วินาที แม้ live event จะหลุดไปจริงๆ ก็ตาม
PINNED_POLL_INTERVAL = float(os.environ.get("PINNED_POLL_INTERVAL", "30"))

# ปุ่มกิจกรรมที่บอทมี — เพิ่มปุ่มใหม่ได้โดยไม่ต้องแก้โค้ด
# ตั้ง env: ACTIVITIES=กินข้าว,ปวดหนัก,ปวดน้อย,พักเบรก
ACTIVITIES = [a.strip() for a in os.environ.get(
    "ACTIVITIES", "กินข้าว,ปวดหนัก,ปวดน้อย").split(",") if a.strip()]

# หมวดหมู่พนักงานตามคำนำหน้า username — คำนำหน้าที่ลงท้าย 'OL' ถือเป็นหมวดเดียวกับตัวย่อที่ตัด 'OL' ออก
# เช่น 'OD' และ 'ODOL' รวมเป็นหมวด 'OD', 'FT'/'FTOL' รวมเป็นหมวด 'FT'
# ตั้ง env: CATEGORIES=OD,FT,AM (เพิ่มหมวดใหม่ได้โดยไม่ต้องแก้โค้ด)
CATEGORIES = [c.strip().upper() for c in os.environ.get(
    "CATEGORIES", "OD,FT,AM").split(",") if c.strip()]

# ในกลุ่มเช็คชื่อ: ถ้าตั้งเป็น 1 จะนับเฉพาะข้อความที่แนบรูปเท่านั้น
# (กันคนพิมพ์คุยเล่นในกลุ่มแล้วได้เช็คชื่อฟรี)
CHECKIN_REQUIRE_PHOTO = os.environ.get("CHECKIN_REQUIRE_PHOTO", "").strip().lower() in ("1", "true", "yes")
# ข้อความยาวเกินนี้ในกลุ่มเช็คชื่อ ถือว่าเป็นการคุย ไม่ใช่เช็คชื่อ
CHECKIN_MAX_LEN = int(os.environ.get("CHECKIN_MAX_LEN", "200"))

# เวลาจำกัดของแต่ละกิจกรรม (วินาที) — ต้องตรงกับ OVERTIME_LIMITS ในหน้าแดชบอร์ดและในกระดิ่งทอง
OVERTIME_LIMITS = {"ปวดหนัก": 20 * 60, "ปวดน้อย": 6 * 60, "กินข้าว": 30 * 60}
AT_SEAT = "กลับที่นั่ง"

# รอบกะสำหรับสถิติ (เวลาไทย) — ตรงกับที่ระบบของเจ้าของบอทรีเซ็ตโควตา: 08:00-20:00 และ 20:00-08:00
SHIFT_DAY_HOUR = int(os.environ.get("SHIFT_DAY_HOUR", "8"))
SHIFT_NIGHT_HOUR = int(os.environ.get("SHIFT_NIGHT_HOUR", "20"))
SHIFT_LENGTH_HOURS = SHIFT_NIGHT_HOUR - SHIFT_DAY_HOUR  # กะละ 12 ชม.
DAILY_STATS_TTL = float(os.environ.get("DAILY_STATS_TTL", "10"))  # cache กี่วินาที (กันยิงถี่จนกิน DB)

# ชื่อที่ลงท้ายด้วยคำพวกนี้ ไม่ใช่พนักงานของเรา ให้กรองออก
EXCLUDED_SUFFIXES = [
    "Vv72", "PG688", "Jun88", "MK8", "JL69",
    "F168", "K188", "NM9", "BT678", "TH26",
]

# บอทตัวนี้แปะบล็อก "⚠️ คำเตือน： ...เกินเวลา!" ไว้ใน "ข้อความที่สำเร็จจริง" ด้วย
# ฉะนั้นห้ามใช้คำว่า เตือน/เกินเวลา เป็นตัวตัดสินว่าไม่สำเร็จ เด็ดขาด
# เหลือไว้เฉพาะคำที่แปลว่า "ไม่สำเร็จ" จริงๆ เท่านั้น
NOISE_WORDS = [
    "ยังไม่", "ไม่สำเร็จ", "ล้มเหลว", "กรุณา", "โปรด", "อย่าลืม",
]

# สัญญาณว่าบอทยืนยันว่าทำรายการสำเร็จ (ใช้ตอนข้อความไม่มีบรรทัด "ลงทะเบียนสำเร็จ")
SUCCESS_MARKERS = ["สำเร็จ", "✅", "回座", "成功", "เรียบร้อย"]

# บรรทัดสอนวิธีใช้ที่บอทแนบท้าย ไม่ใช่การกดจริง
INSTRUCTION_HINTS = [
    "/back", "ทิป", "คำแนะนำ", "คุณสามารถ", "หลังจาก", "เวลาจำกัด", "วิธีใช้", "กดปุ่ม", "คำสั่ง",
]

# ตั้ง DEBUG_RAW=1 เพื่อให้ log ข้อความดิบของทุกกลุ่ม (ใช้ตอนหาสาเหตุ แล้วปิดกลับ)
DEBUG_RAW = os.environ.get("DEBUG_RAW", "").strip().lower() not in ("", "0", "false", "no")

# ชื่อเรียกตัวอักษรภาษาอังกฤษแบบไทย ใช้สะกดคำนำหน้า username (ODOL -> "โอดีโอแอล") ตอนพูดเสียงเตือน
LETTER_TH = {
    "A": "เอ", "B": "บี", "C": "ซี", "D": "ดี", "E": "อี", "F": "เอฟ", "G": "จี",
    "H": "เอช", "I": "ไอ", "J": "เจ", "K": "เค", "L": "แอล", "M": "เอ็ม", "N": "เอ็น",
    "O": "โอ", "P": "พี", "Q": "คิว", "R": "อาร์", "S": "เอส", "T": "ที", "U": "ยู",
    "V": "วี", "W": "ดับเบิลยู", "X": "เอ็กซ์", "Y": "วาย", "Z": "แซด",
}


def spell_prefix_thai(prefix):
    return "".join(LETTER_TH.get(ch.upper(), "") for ch in (prefix or "") if ch.isalpha())


# คำอ่านชื่อแบบไทยของแต่ละคน (เสียงไทยอ่านชื่อภาษาอังกฤษตรงๆ มักสะกดทีละตัวอักษรแทนที่จะอ่านเป็นคำ)
# เพิ่มชื่อใหม่ได้เรื่อยๆ ตามนี้ — ชื่อที่ยังไม่มีในนี้จะ fallback ไปสะกดทีละตัวแทน (คู่กับ dashboard.html)
NAME_TH = {
    "CAPA": "แค้ปป้า",
    "AHEYE": "อ๊ะอาย",
}


def name_to_thai(name):
    key = (name or "").strip().upper()
    return NAME_TH.get(key) or spell_prefix_thai(key)

ROUND_LABELS = [
    "กะเช้า(08.00-20.00 น.) รอบที่ 1",
    "กะเช้า(08.00-20.00 น.) รอบที่ 2",
    "กะเช้า(08.00-20.00 น.) รอบที่ 3",
    "กะดึก(20.00-08.00 น.) รอบที่ 1",
    "กะดึก(20.00-08.00 น.) รอบที่ 2",
    "กะดึก(20.00-08.00 น.) รอบที่ 3",
]
# -------------------

# จับเลขรอบจากข้อความประกาศ แทนการเทียบ ROUND_LABELS ทั้งก้อนตรงๆ เพราะเจอจริงว่าแอดมินกลุ่มเช็คชื่อ
# เปลี่ยนรูปแบบข้อความได้เอง (6 ต.ค. 69: จากเดิมมีบรรทัด "กะ...() รอบที่ N" แยกต่างหาก กลายเป็นเลขรอบ
# ต่อท้ายบรรทัด "เวลาเช็คชื่อไม่เกิน 10 นาที N" แทน ไม่มีบรรทัด "กะ...รอบที่" อีกเลย) ถ้าเทียบทั้งก้อน
# แบบเดิมจะไม่ตรงอีกต่อไป ทำให้พลาดรอบประกาศเงียบๆ เหมือนเหตุการณ์ 24 ก.ย. — ตรวจแบบนี้แทนให้ทนทาน
# กับการเปลี่ยนรูปแบบ (รองรับทั้งข้อความเก่าและใหม่): หาเลขรอบจากบรรทัด "ไม่เกิน ... นาที" ก่อน (รูปแบบใหม่)
# ถ้าไม่เจอค่อย fallback ไปหาคำว่า "รอบที่ N" (รูปแบบเดิม) แล้วค่อยต่อกับกะที่กำลังทำงานอยู่ ณ เวลานั้น
ROUND_NUMBER_NEW_RE = re.compile(r"เวลาเช็คชื่อไม่เกิน\s*\d+\s*นาที\s*([123])")
ROUND_NUMBER_OLD_RE = re.compile(r"รอบที่\s*([123])")


def detect_round_label(text, when):
    # เจอจริง 6 ต.ค. 69 12:10: กลุ่มเช็คชื่อมีประกาศของ "กะอื่นๆ (11:00-23:00)+(12:00-23:00) รอบที่ 1"
    # ปนอยู่ด้วย (ไม่ใช่กะเช้า/ดึกที่ระบบนี้ติดตาม) — ตอนนั้นจับแค่เลขรอบแล้วจับคู่กับกะเช้า/ดึกที่กำลัง
    # ทำงานอยู่ ณ เวลานั้นไปเลย ไม่ได้เช็คว่าข้อความนี้เป็นของกะไหนจริง ทำให้ไปทับเวลาประกาศรอบเช้าจริง
    # เช็คชื่อที่เช็คไปแล้วก่อนหน้ากลายเป็น "ตกรอบ" กันหมด — กันไว้ตรงนี้: ถ้าข้อความระบุชัดว่าเป็นกะอื่นๆ
    # (ไม่ใช่เช้า/ดึก) ไม่ต้องไปจับคู่กับกะปัจจุบันเดาๆ ข้ามไปเลย
    if "อื่นๆ" in text:
        return None
    m = ROUND_NUMBER_NEW_RE.search(text) or ROUND_NUMBER_OLD_RE.search(text)
    if not m:
        return None
    n = int(m.group(1))
    return get_current_shift_rounds(when)[n - 1]

if not api_id or not api_hash or not group_id:
    raise RuntimeError(
        "กรุณาตั้งค่า environment variable: TG_API_ID, TG_API_HASH, TG_GROUP_ID ก่อนรัน "
        "(ดูวิธีตั้งค่าใน README.md)"
    )

if not DATABASE_URL:
    raise RuntimeError(
        "กรุณาตั้งค่า environment variable: DATABASE_URL (connection string ของ PostgreSQL)"
    )

BANGKOK_TZ = ZoneInfo("Asia/Bangkok")
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# ถ้ามี TG_SESSION (รันบน server) ใช้ string session, ถ้าไม่มี (รันที่คอมตัวเอง) ใช้ไฟล์ปกติ
_client_kwargs = dict(
    connection_retries=None,   # ลองใหม่ไม่จำกัด
    retry_delay=1,
    auto_reconnect=True,
    request_retries=5,
)
if session_string:
    client = TelegramClient(StringSession(session_string), api_id, api_hash, **_client_kwargs)
else:
    client = TelegramClient("my_session", api_id, api_hash, **_client_kwargs)

app = Flask(__name__)
app.secret_key = SECRET_KEY
app.permanent_session_lifetime = timedelta(days=30)

if CORS_ORIGINS:
    from flask_cors import CORS
    CORS(app, origins=[o.strip() for o in CORS_ORIGINS.split(",") if o.strip()])

# หน้า/endpoint ที่ต้องเข้าถึงได้โดยไม่ต้องล็อกอิน (หน้าล็อกอินเอง + สมัครสมาชิก)
_PUBLIC_PATHS = {
    "/login", "/register", "/api/login", "/api/register", "/auth.css", "/favicon.svg",
    "/preview", "/api/preview-status", "/api/preview-stream",
}


@app.before_request
def _require_auth():
    """ต้องล็อกอิน (session cookie) ก่อนถึงจะใช้งานหน้า/API อื่นได้ทั้งหมด"""
    if request.path in _PUBLIC_PATHS:
        return None
    if session.get("user_id"):
        return None
    if request.path.startswith("/api/"):
        return jsonify({"error": "กรุณาเข้าสู่ระบบก่อน"}), 401
    return redirect("/login")


def _require_admin_session():
    return bool(session.get("is_admin"))


def _admin_code_ok():
    """ต้องล็อกอินด้วยบัญชีแอดมิน (is_admin ใน dashboard_users) เท่านั้นถึงจะแก้ไข/ลบตารางกะได้
    (เดิมเช็คแค่ SHIFT_ADMIN_CODE แยกต่างหาก — เปลี่ยนมาผูกกับระบบล็อกอิน/สิทธิ์แอดมินแทนแล้ว)"""
    return _require_admin_session()


# ===== ส่วนฐานข้อมูล (PostgreSQL) =====

# เงื่อนไข SQL กรองชื่อที่มี suffix พวกนี้ต่อจาก "-" ที่ไม่ใช่พนักงานของเรา (ใช้ซ้ำหลายจุด)
# เดิมใช้ "username NOT LIKE '%suffix'" (ต้องลงท้ายด้วย suffix เป๊ะๆ) แต่ชื่อ Telegram จริงมักมีห้อยท้าย
# เพิ่ม เช่น ตารางเวลา "(08:00-20:00)" หรืออีโมจิ ทำให้ไม่ "ลงท้าย" ด้วย suffix แล้วหลุดผ่านตัวกรองไป —
# เปลี่ยนเป็น regex เช็คว่ามี "-suffix" ตามด้วยจบสตริงหรืออักขระที่ไม่ใช่ A-Z/0-9 (กัน MK8 ไปแมตช์ MK88 ผิด)
# — บางคนพิมพ์เว้นวรรคแทรกหลัง "-" ด้วย (เช่น "- Jun88", "- JL69") เลยต้องรับช่องว่างหลัง "-" ได้ด้วย
EXCLUDED_SUFFIX_PATTERN = r"-\s*(?:" + "|".join(EXCLUDED_SUFFIXES) + r")($|[^A-Za-z0-9])"
EXCLUDED_SUFFIX_RE = re.compile(EXCLUDED_SUFFIX_PATTERN)
EXCLUDE_SQL = " AND username !~ %s"
EXCLUDE_PARAMS = (EXCLUDED_SUFFIX_PATTERN,)

_pool = None
_pool_lock = threading.Lock()


def _get_pool():
    """connection pool — เดิมเปิด connection ใหม่ทุก query (นาทีละหลายร้อยครั้ง)"""
    global _pool
    if _pool is None:
        with _pool_lock:
            if _pool is None:
                _pool = psycopg2.pool.ThreadedConnectionPool(
                    1, DB_POOL_MAX,
                    dsn=DATABASE_URL,
                    cursor_factory=psycopg2.extras.RealDictCursor,
                )
    return _pool


@contextmanager
def db(commit=False):
    """ยืม connection จาก pool และคืนให้เสมอ แม้ query จะพัง (เดิมมี connection รั่ว)"""
    pool = _get_pool()
    conn = pool.getconn()

    # เช็คว่า connection ยังใช้ได้จริง (กันเคสค้างจาก DB restart / เน็ตหลุด)
    try:
        if conn.closed:
            raise psycopg2.OperationalError("connection closed")
        with conn.cursor() as ping:
            ping.execute("SELECT 1")
        conn.rollback()
    except psycopg2.Error:
        try:
            pool.putconn(conn, close=True)
        except Exception:
            pass
        conn = pool.getconn()

    cur = conn.cursor()
    try:
        yield cur
        if commit:
            conn.commit()
        else:
            conn.rollback()  # ปิด transaction ของ SELECT ไม่ให้ค้างเป็น idle in transaction
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        try:
            cur.close()
        except Exception:
            pass
        pool.putconn(conn)


def norm_name(name):
    """ทำชื่อให้เทียบกันได้ — ตัดช่องว่างหัวท้าย/ซ้ำ และไม่สนตัวพิมพ์เล็กใหญ่
    (กันเคส 'ODOL-TAO-HT99 🎲' หรือ iOS123 / IOS123 หากันไม่เจอ)"""
    return re.sub(r"\s+", " ", (name or "")).strip().lower()


def get_category(username):
    """แยกหมวดจากคำนำหน้า username — คำนำหน้าที่ลงท้าย 'OL' นับรวมกับตัวย่อที่ตัด 'OL' ออก
    เช่น 'OD-x' และ 'ODOL-x' ทั้งคู่เป็นหมวด 'OD' — คืน 'อื่นๆ' ถ้าไม่ตรงกับ CATEGORIES ที่ตั้งไว้"""
    m = re.match(r"^([A-Za-z]+)", username or "")
    if not m:
        return "อื่นๆ"
    prefix = m.group(1).upper()
    if prefix in CATEGORIES:
        return prefix
    if prefix.endswith("OL") and prefix[:-2] in CATEGORIES:
        return prefix[:-2]
    return "อื่นๆ"


_shift_cache = {"data": {}, "at": 0.0, "loaded": False}
_shift_lock = threading.Lock()


def load_shift_map(force=False):
    """โหลดรายชื่อกะ (ชื่อ normalize แล้ว -> 'เช้า'/'ดึก') จาก PostgreSQL พร้อม cache"""
    now_ts = time.time()
    with _shift_lock:
        if not force and _shift_cache["loaded"] and now_ts - _shift_cache["at"] < SHIFT_CACHE_TTL:
            return _shift_cache["data"]
    try:
        with db() as cur:
            cur.execute("SELECT username, shift FROM shift_assignments")
            result = {norm_name(r["username"]): r["shift"] for r in cur.fetchall()}
        with _shift_lock:
            _shift_cache["data"] = result
            _shift_cache["at"] = now_ts
            _shift_cache["loaded"] = True
        return result
    except Exception as e:
        print(f"โหลดข้อมูลกะไม่สำเร็จ: {e}")
        with _shift_lock:
            return _shift_cache["data"]


def invalidate_shift_cache():
    with _shift_lock:
        _shift_cache["at"] = 0.0


# รหัสในตารางกะรับได้หลากหลายตามที่ไฟล์ต้นทางใช้จริง (D/N/X/XX/PN/PL/SL/TX/...) เก็บ/โชว์ตามที่ import มาเป๊ะๆ
# ไม่ล็อกเป็นลิสต์ตายตัว เผื่อไฟล์ต้นทางมีโค้ดใหม่เพิ่มมาในอนาคต
SHIFT_CODE_RE = re.compile(r"^[A-Z]{1,4}$")


# แต่กับการตัดสินกะเพื่อเช็คชื่อ มีแค่ D กับ N เท่านั้นที่เป็นวันทำงานจริง โค้ดอื่นทั้งหมดถือเป็น "หยุด" เหมือนกันหมด
def shift_label_for_code(code):
    if code == "D":
        return "เช้า"
    if code == "N":
        return "ดึก"
    return "หยุด"

_calendar_cache = {"data": {}, "at": 0.0, "day": None}
_calendar_lock = threading.Lock()


def load_today_shift_map(force=False):
    """โหลดกะของ 'วันนี้' (เวลาไทย) จากตาราง shift_calendar — คืน {ชื่อ normalize แล้ว -> 'เช้า'/'ดึก'/'หยุด'}
    ใช้แทน load_shift_map()/shift_assignments.shift ในการตัดสินกะของแต่ละคนแล้ว (ตามที่ตกลงให้ยึดตารางกะรายวันเป็นหลัก)
    คนที่ไม่มีแถวของวันนี้ (เช่น ยังไม่ได้ import เดือนถัดไป) จะไม่อยู่ใน dict นี้ -> ถือว่า 'ไม่จำกัดกะ'
    (พฤติกรรมเดิมตอนยังไม่ได้เลือกกะ กันคนหายไปจากทุกกะถ้าลืม import ตารางเดือนใหม่)"""
    today_bkk = datetime.now(BANGKOK_TZ).date()
    now_ts = time.time()
    with _calendar_lock:
        if not force and _calendar_cache["day"] == today_bkk and now_ts - _calendar_cache["at"] < SHIFT_CACHE_TTL:
            return _calendar_cache["data"]
    try:
        with db() as cur:
            cur.execute("SELECT username, code FROM shift_calendar WHERE day = %s", (today_bkk,))
            result = {norm_name(r["username"]): shift_label_for_code(r["code"]) for r in cur.fetchall()}
        with _calendar_lock:
            _calendar_cache["data"] = result
            _calendar_cache["at"] = now_ts
            _calendar_cache["day"] = today_bkk
        return result
    except Exception as e:
        print(f"โหลดตารางกะรายวันไม่สำเร็จ: {e}")
        with _calendar_lock:
            return _calendar_cache["data"]


_yesterday_calendar_cache = {"data": {}, "at": 0.0, "day": None}


def load_yesterday_shift_map(force=False):
    """เหมือน load_today_shift_map() แต่ของ 'เมื่อวาน' — ใช้เฉพาะช่วงเลยเที่ยงคืนของกะดึก (ก่อน 08:05)
    เพื่อเช็คว่าเมื่อคืนคนนี้มีกะดึกจริงไหม (ตารางกะ 'วันนี้' ข้ามเที่ยงคืนไปแล้วใช้เช็คไม่ได้อีกต่อไป)"""
    yesterday_bkk = datetime.now(BANGKOK_TZ).date() - timedelta(days=1)
    now_ts = time.time()
    with _calendar_lock:
        if not force and _yesterday_calendar_cache["day"] == yesterday_bkk and now_ts - _yesterday_calendar_cache["at"] < SHIFT_CACHE_TTL:
            return _yesterday_calendar_cache["data"]
    try:
        with db() as cur:
            cur.execute("SELECT username, code FROM shift_calendar WHERE day = %s", (yesterday_bkk,))
            result = {norm_name(r["username"]): shift_label_for_code(r["code"]) for r in cur.fetchall()}
        with _calendar_lock:
            _yesterday_calendar_cache["data"] = result
            _yesterday_calendar_cache["at"] = now_ts
            _yesterday_calendar_cache["day"] = yesterday_bkk
        return result
    except Exception as e:
        print(f"โหลดตารางกะเมื่อวานไม่สำเร็จ: {e}")
        with _calendar_lock:
            return _yesterday_calendar_cache["data"]


def invalidate_calendar_cache():
    with _calendar_lock:
        _calendar_cache["at"] = 0.0
        _yesterday_calendar_cache["at"] = 0.0


# ชื่อสั้นบางคนจากเว็บต้นทางไม่ตรงกับ short-name ที่ไขได้จาก username ใน shift_assignments
# (เช่นมี 1 ต่อท้าย, หรือ username จริงมี emoji ปนจนตัด "-" แล้วได้ช่วงผิด) — แก้เฉพาะที่เจอจริง
JED89_NAME_ALIASES = {"AMADA1": "AMADA", "RONDA": "RONDA_XO789"}
JED89_EXTRA_USERNAMES = {"SEAWYUE": ["🌞-AMOL-SEAWYUE-EE89-🌙"]}
JED89_MARK_ACTIVE_STATUSES = {"pending", "approved"}  # เหมือนที่หน้าเว็บต้นทางเองใช้ตัดสินว่า "มีการลา/หยุดวันนี้"


def _jed89_day_code_for_user(user, day, date_str, shifts_by_id, cl_code, nv_code, marks_by_date):
    """คืนรหัสกะ/วันหยุดของ 1 คนใน 1 วัน ตามตรรกะเดียวกับที่หน้าเว็บต้นทางใช้แสดงผลเอง
    (ดูจาก schedule-grid-model ของเว็บนั้น): มีคำขอลา/หยุดที่ pending หรือ approved ให้ใช้ค่านั้นก่อน
    ไม่งั้นถ้ายังไม่ถึงวันเริ่มงาน/ลาออกไปแล้ว ให้ใช้ CL/NV ไม่งั้นค่อยดูกะตามช่วงวันที่ (segments)"""
    active_marks = [m for m in marks_by_date.get(date_str, []) if m.get("status") in JED89_MARK_ACTIVE_STATUSES]
    if active_marks:
        return active_marks[0].get("_code")
    start_date = user.get("startDate")
    resigned_at = user.get("resignedAt")
    if start_date and date_str < start_date:
        return cl_code
    if resigned_at and date_str >= resigned_at:
        return nv_code
    for seg in user.get("segments") or []:
        if seg.get("from", "") <= date_str <= seg.get("to", ""):
            shift = shifts_by_id.get(seg.get("shiftId"))
            return shift["code"] if shift else None
    return None


def jed89_fetch_and_apply_schedule(cur, year, month):
    """ดึงตารางกะ/วันหยุดเดือนนั้นจาก ops.jed89.com มาอัปเดตตาราง shift_calendar ของเราโดยตรง
    แทนการวาง CSV เอง (ดูที่มาของ endpoint/คีย์ที่: หน้า 'API ตารางวันหยุด' ในเว็บ ops.jed89.com)"""
    resp = requests.get(
        f"{JED89_API_BASE}/schedule-export",
        params={"month": f"{year:04d}-{month:02d}"},
        headers={"Authorization": f"Bearer {JED89_SCHEDULE_API_KEY}"},
        timeout=20,
    )
    resp.raise_for_status()
    data = resp.json()

    days_in_month = int(data.get("days") or calendar.monthrange(year, month)[1])
    shifts_by_id = {s["id"]: s for s in data.get("shifts", [])}
    marktypes_by_id = {m["id"]: m for m in data.get("markTypes", [])}
    cl_code = next((m["code"] for m in data.get("markTypes", []) if m.get("isCl")), None)
    nv_code = next((m["code"] for m in data.get("markTypes", []) if m.get("isResignation")), None)

    marks_by_user_date = defaultdict(lambda: defaultdict(list))
    for mk in data.get("marks", []):
        mt = marktypes_by_id.get(mk.get("markTypeId"))
        if not mt:
            continue
        mk = dict(mk, _code=mt["code"])
        marks_by_user_date[mk["userId"]][mk["date"]].append(mk)

    cur.execute("SELECT username FROM shift_assignments")
    by_short = {}
    for r in cur.fetchall():
        u = r["username"]
        parts = u.split("-")
        short = parts[1].strip().upper() if len(parts) > 1 else u.upper()
        by_short.setdefault(short, []).append(u)

    matched_names = 0
    unmatched = []
    rows_to_upsert = []
    for user in data.get("users", []):
        short = (user.get("username") or "").strip().upper()
        usernames = JED89_EXTRA_USERNAMES.get(short) or by_short.get(JED89_NAME_ALIASES.get(short, short))
        if not usernames:
            unmatched.append(short)
            continue
        matched_names += 1
        marks_by_date = marks_by_user_date.get(user.get("id"), {})
        for day in range(1, days_in_month + 1):
            date_str = f"{year:04d}-{month:02d}-{day:02d}"
            code = _jed89_day_code_for_user(user, day, date_str, shifts_by_id, cl_code, nv_code, marks_by_date)
            if not code:
                continue
            for uname in usernames:
                rows_to_upsert.append((uname, date_str, code))

    BATCH_SIZE = 200
    for start in range(0, len(rows_to_upsert), BATCH_SIZE):
        for uname, date_str, code in rows_to_upsert[start:start + BATCH_SIZE]:
            cur.execute(
                """
                INSERT INTO shift_calendar (username, day, code)
                VALUES (%s, %s, %s)
                ON CONFLICT (username, day) DO UPDATE SET code = EXCLUDED.code
                """,
                (uname, date_str, code),
            )

    return {"matched_names": matched_names, "unmatched": unmatched, "cells_imported": len(rows_to_upsert)}


def jed89_schedule_sync_loop():
    """เรียก jed89_fetch_and_apply_schedule ของเดือนนี้ + เดือนหน้าเป็นระยะ (ทุก JED89_SYNC_INTERVAL
    วินาที) แทนที่ต้องรอให้แอดมินส่งออก CSV มาวางเองทุกครั้งที่มีแก้ไข — ปิดอัตโนมัติถ้าไม่ได้ตั้งคีย์ไว้"""
    global _jed89_last_sync_at
    if not JED89_SCHEDULE_API_KEY:
        return
    while True:
        try:
            now = datetime.now(BANGKOK_TZ)
            with db(commit=True) as cur:
                this_month = jed89_fetch_and_apply_schedule(cur, now.year, now.month)
            ny, nm = (now.year + 1, 1) if now.month == 12 else (now.year, now.month + 1)
            with db(commit=True) as cur:
                next_month = jed89_fetch_and_apply_schedule(cur, ny, nm)
            invalidate_calendar_cache()
            _jed89_last_sync_at = datetime.now(timezone.utc)
            print(f"[jed89-sync] {now.year}-{now.month:02d}: {this_month} | {ny}-{nm:02d}: {next_month}")
        except Exception as e:
            print(f"[jed89-sync] error: {e}")
        time.sleep(JED89_SYNC_INTERVAL)


def ensure_shift_placeholder(username):
    """เห็นชื่อนี้ครั้งแรก (กดสถานะเข้ามา) ให้ขึ้นทะเบียนใน shift_assignments อัตโนมัติแบบ
    'ยังไม่เลือกกะ' (shift=NULL) — กันไม่ต้องมานั่งไมเกรดเองทีหลัง แล้วให้ไปเลือกกะเอาเองที่หน้าแก้กะ"""
    if norm_name(username) in load_shift_map():
        return
    with db(commit=True) as cur:
        cur.execute(
            "INSERT INTO shift_assignments (username, shift) VALUES (%s, NULL) "
            "ON CONFLICT (username) DO NOTHING",
            (username,),
        )
    invalidate_shift_cache()


def init_db():
    with db(commit=True) as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS current_status (
                user_id TEXT PRIMARY KEY,
                username TEXT,
                status TEXT,
                since TIMESTAMPTZ
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS status_log (
                id SERIAL PRIMARY KEY,
                user_id TEXT,
                username TEXT,
                activity TEXT,
                timestamp TIMESTAMPTZ,
                raw_text TEXT
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS round_status (
                round_label TEXT PRIMARY KEY,
                announced_at TIMESTAMPTZ
            )
        """)
        # เก็บ id ของข้อความ Telegram ต้นทางที่ใช้ตั้งเวลาประกาศไว้ด้วย — กันปัญหาที่เจอจริง 15 ธ.ค. 2026:
        # แอดมินแก้ไข (edit) ข้อความประกาศเดิมซ้ำในวันเดียวกัน (ไม่ได้ตั้งใจประกาศรอบใหม่จริงๆ) ทำให้
        # edit_date ใหม่กว่าดันเวลา announced_at ไปข้างหน้า คนที่เช็คชื่อถูกต้องไปแล้วก่อนหน้าโดนมองว่า
        # "ยังไม่เช็คชื่อ" (เทียบ checked_at >= announced_at ไม่ผ่าน) ทั้งที่ checkin_log ถูกต้องอยู่แล้ว
        cur.execute("ALTER TABLE round_status ADD COLUMN IF NOT EXISTS source_message_id BIGINT")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS checkin_log (
                user_id TEXT,
                round_label TEXT,
                checked_at TIMESTAMPTZ,
                PRIMARY KEY (user_id, round_label)
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS shift_assignments (
                username TEXT PRIMARY KEY,
                shift TEXT
            )
        """)
        # ตารางกะรายวัน (ปฏิทิน) — แยกจาก shift_assignments.shift ซึ่งเป็นแค่กะ "ปกติ" ของแต่ละคน
        # ตารางนี้ใช้บันทึกวันหยุด/สลับกะล่วงหน้าเป็นรายวันของแต่ละเดือน (D=เช้า, N=ดึก, X=หยุด)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS shift_calendar (
                username TEXT NOT NULL,
                day DATE NOT NULL,
                code TEXT NOT NULL,
                PRIMARY KEY (username, day)
            )
        """)
        # เพิ่ม index เพื่อให้ query เร็วขึ้น (สำคัญมากเมื่อข้อมูลสะสมเยอะ)
        cur.execute("CREATE INDEX IF NOT EXISTS idx_status_log_ts ON status_log (timestamp)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_status_log_user_ts ON status_log (user_id, timestamp)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_status_log_username ON status_log (username)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_current_status_since ON current_status (since)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_shift_calendar_day ON shift_calendar (day)")

        # บัญชีผู้ใช้แดชบอร์ด — แทนที่ Basic Auth เดิม มีระบบสมัครสมาชิก/รออนุมัติ
        cur.execute("""
            CREATE TABLE IF NOT EXISTS dashboard_users (
                id SERIAL PRIMARY KEY,
                username TEXT UNIQUE NOT NULL,
                password_hash TEXT NOT NULL,
                display_name TEXT,
                status TEXT NOT NULL DEFAULT 'pending',
                is_admin BOOLEAN NOT NULL DEFAULT FALSE,
                created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                approved_at TIMESTAMPTZ
            )
        """)
        # กันแจ้งเตือน "ยังไม่เช็คชื่อ" ซ้ำทุกรอบโพลล์ — เทียบ announced_at ของแถวนี้กับของรอบปัจจุบัน
        # ถ้าไม่ตรงกัน (รอบใหม่ถูกประกาศแล้ว) ถือว่ายังไม่เคยแจ้งสำหรับรอบนี้ แจ้งได้อีกครั้ง
        cur.execute("""
            CREATE TABLE IF NOT EXISTS late_checkin_notified (
                user_id TEXT,
                round_label TEXT,
                announced_at TIMESTAMPTZ,
                notified_at TIMESTAMPTZ,
                PRIMARY KEY (user_id, round_label)
            )
        """)

        # bootstrap แอดมินคนแรกจาก DASH_USER/DASH_PASS (รันครั้งเดียว ถ้ามีอยู่แล้วจะไม่ทับ)
        if DASH_USER and DASH_PASS:
            cur.execute(
                """
                INSERT INTO dashboard_users (username, password_hash, display_name, status, is_admin)
                VALUES (%s, %s, %s, 'approved', TRUE)
                ON CONFLICT (username) DO NOTHING
                """,
                (DASH_USER, generate_password_hash(DASH_PASS), "แอดมิน"),
            )


def get_period_start(now, override=None):
    """หาจุดเริ่มรอบกะปัจจุบัน (รีเซตทุก 08:05 และ 20:05 'เวลาไทย' เสมอ
    ไม่ว่า server จะรันอยู่ timezone ไหนก็ตาม) — now ต้องเป็น UTC-aware datetime
    ถ้าระบุ override ('เช้า'/'ดึก') จะคืนจุดเริ่มรอบล่าสุดของกะนั้นแทนกะตามเวลาจริง
    (ใช้ตอนผู้ใช้กดดูกะอื่นที่ไม่ตรงกับเวลาจริง — เดิมไม่รองรับ ทำให้รอบที่ประกาศไปแล้วจริง
    ของกะที่ไม่ใช่กะปัจจุบันขึ้นเป็น "ยังไม่ประกาศ" ทันทีที่ผ่านจุดตัดรอบของเวลาจริง)"""
    now_bkk = now.astimezone(BANGKOK_TZ)

    bkk_0805 = now_bkk.replace(hour=8, minute=5, second=0, microsecond=0)
    bkk_2005 = now_bkk.replace(hour=20, minute=5, second=0, microsecond=0)

    if override == "เช้า":
        period_start_bkk = bkk_0805 if now_bkk >= bkk_0805 else bkk_0805 - timedelta(days=1)
        return period_start_bkk.astimezone(timezone.utc)
    if override == "ดึก":
        period_start_bkk = bkk_2005 if now_bkk >= bkk_2005 else bkk_2005 - timedelta(days=1)
        return period_start_bkk.astimezone(timezone.utc)

    if now_bkk >= bkk_2005:
        period_start_bkk = bkk_2005
    elif now_bkk >= bkk_0805:
        period_start_bkk = bkk_0805
    else:
        period_start_bkk = bkk_2005 - timedelta(days=1)

    return period_start_bkk.astimezone(timezone.utc)


def get_current_shift_rounds(now, override=None):
    """คืนชื่อ 3 รอบของกะ — ถ้าระบุ override ('เช้า'/'ดึก') จะใช้กะนั้นแทนเวลาจริง"""
    if override == "เช้า":
        return ROUND_LABELS[0], ROUND_LABELS[1], ROUND_LABELS[2]
    if override == "ดึก":
        return ROUND_LABELS[3], ROUND_LABELS[4], ROUND_LABELS[5]

    now_bkk = now.astimezone(BANGKOK_TZ)
    is_day_shift = (now_bkk.hour, now_bkk.minute) >= (8, 5) and (now_bkk.hour, now_bkk.minute) < (20, 5)
    if is_day_shift:
        return ROUND_LABELS[0], ROUND_LABELS[1], ROUND_LABELS[2]
    else:
        return ROUND_LABELS[3], ROUND_LABELS[4], ROUND_LABELS[5]


def save_round_announcement(round_label, now, message_id=None):
    """บันทึกเวลาประกาศรอบ — กันข้อความประกาศเก่าที่มาถึงช้า (backlog หลัง reconnect) เขียนทับ
    เวลาประกาศจริงที่ใหม่กว่าที่บันทึกไว้แล้ว ไม่งั้น checkin_log ที่ผูกกับรอบนี้จะพลอยเพี้ยนตามไปด้วย

    message_id (ถ้ามี) กันอีกเคสนึงที่เจอจริง 15 ธ.ค. 2026: แอดมินแก้ไข (edit) ข้อความประกาศเดิมซ้ำ
    ในวันเดียวกัน (ข้อความเดิม แค่แก้ edit_date ใหม่กว่า ไม่ใช่ประกาศรอบใหม่จริงๆ) ถ้าไม่กัน จะดัน
    announced_at ไปข้างหน้าทุกครั้งที่ตรวจพบ (ทุก 30 วิจาก pinned-poll ตราบใดที่ข้อความยังปักหมุดอยู่)
    ทำให้คนที่เช็คชื่อถูกต้องไปแล้วก่อนหน้า (checked_at < announced_at ใหม่) กลายเป็น "ยังไม่เช็คชื่อ"
    ทั้งที่ checkin_log ถูกต้องอยู่แล้ว — ถ้า message_id เดิม (ข้อความเดียวกันถูกตรวจพบซ้ำ) ให้ถือว่าไม่ใช่
    การประกาศใหม่ ไม่ขยับเวลา ไม่ว่า edit_date จะใหม่กว่าแค่ไหนก็ตาม
    คืนค่า True ถ้าเพิ่ง insert/update จริง (ไว้ให้ pinned_announcement_poll_loop รู้ว่าควร log/refresh ไหม)"""
    with db(commit=True) as cur:
        if message_id is not None:
            cur.execute(
                "SELECT source_message_id FROM round_status WHERE round_label = %s",
                (round_label,),
            )
            row = cur.fetchone()
            if row and row["source_message_id"] == message_id:
                return False
        cur.execute(
            """
            INSERT INTO round_status (round_label, announced_at, source_message_id)
            VALUES (%s, %s, %s)
            ON CONFLICT (round_label) DO UPDATE
                SET announced_at = EXCLUDED.announced_at,
                    source_message_id = EXCLUDED.source_message_id
                WHERE EXCLUDED.announced_at > round_status.announced_at
            """,
            (round_label, now, message_id),
        )
        return cur.rowcount > 0


async def pinned_announcement_poll_loop():
    """สำรองกรณี event ประกาศรอบหลุดจากการรับแบบเรียลไทม์ของ Telethon (ยืนยันเกิดจริง 10 ธ.ค. 2026 —
    connection ไม่ได้ขาดเลย ข้อความอื่นยังประมวลผลต่อเนื่อง แต่ข้อความประกาศรอบที่ 3 ข้อความเดียวไม่ถูกส่ง
    มาที่ NewMessage/MessageEdited handler เลย ทำให้คนเช็คชื่อรอบ 3 ไปติดรอบ 2 แทนเป็นร้อยคน กว่าจะรู้ตัว
    ก็ต้องตามแก้ย้อนหลังด้วยมือ) โพลล์ข้อความที่ปักหมุดล่าสุดในกลุ่มเช็คชื่อเป็นระยะแทน — เบาเพราะขอแค่
    ข้อความเดียว (ปักหมุด) ไม่ต้องไล่ history ทั้งกลุ่ม เรียก save_round_announcement ซ้ำได้เรื่อยๆ โดยไม่
    เสียหาย (กันด้วย WHERE announced_at ใหม่กว่าอยู่แล้ว) จึงจะ log/refresh เฉพาะตอนที่เจอรอบใหม่จริงๆ"""
    if not checkin_group_id:
        return
    while True:
        try:
            msg = None
            async for m in client.iter_messages(checkin_group_id, limit=1, filter=InputMessagesFilterPinned()):
                msg = m
                break
            if msg:
                text = msg.raw_text or msg.text or ""
                when = msg.edit_date or msg.date
                label = detect_round_label(text, when)
                if label:
                    changed = await asyncio.to_thread(save_round_announcement, label, when, msg.id)
                    if changed:
                        request_refresh()
                        print(f"[pinned-poll] เจอประกาศรอบใหม่จากข้อความปักหมุด (เผื่อ event หลักพลาดไป): {label}")
        except Exception as e:
            print(f"[pinned-poll] error: {type(e).__name__}: {e}")
        await asyncio.sleep(PINNED_POLL_INTERVAL)


def save_checkin(user_id, now):
    """บันทึกว่า user_id เช็คชื่อสำหรับรอบล่าสุดที่ถูกประกาศ 'ในกะปัจจุบัน'
    (เดิมไม่กรองกะ ทำให้ไปเกาะรอบของเมื่อวานแล้วเงียบหาย)
    UPSERT กันไม่ให้ค่าเก่ากว่าเขียนทับค่าใหม่กว่า — จำเป็นตอน Telegram ส่ง backlog ข้อความเก่ามาถึง
    ช้าหลัง reconnect แล้วประมวลผลไม่เรียงเวลา ไม่งั้นเช็คชื่อรอบหลังที่ถูกต้องจะโดนทับด้วยรอบก่อนหน้าที่มาถึงช้ากว่า"""
    period_start = get_period_start(now)
    with db(commit=True) as cur:
        cur.execute(
            """
            SELECT round_label FROM round_status
            WHERE announced_at >= %s
            ORDER BY announced_at DESC LIMIT 1
            """,
            (period_start,),
        )
        row = cur.fetchone()
        if not row:
            print("   (ยังไม่มีรอบไหนถูกประกาศในกะนี้ — ข้ามการบันทึกเช็คชื่อ)")
            return

        current_round = row["round_label"]
        cur.execute(
            """
            INSERT INTO checkin_log (user_id, round_label, checked_at)
            VALUES (%s, %s, %s)
            ON CONFLICT (user_id, round_label) DO UPDATE
                SET checked_at = EXCLUDED.checked_at
                WHERE EXCLUDED.checked_at > checkin_log.checked_at
            """,
            (user_id, current_round, now),
        )


def ensure_known_user(username, user_id, now):
    """บันทึกชื่อของคนที่ "รู้จักจากข้อความเช็คชื่อ" แต่ไม่เคยกดปุ่มสถานะในกลุ่มหลักเลยสักครั้ง — ไม่งั้น
    ไม่มีที่ไหนเก็บชื่อของเขาไว้เลย (checkin_log เก็บแค่ user_id) ทำให้หายไปจากตารางทั้งที่เช็คชื่อจริง
    ทุกรอบ ON CONFLICT DO NOTHING กันไม่ให้ไปทับสถานะจริงของคนที่เคยกดปุ่มสถานะแล้ว (ค่าจริงของเขาสำคัญกว่า
    ค่า default ตรงนี้)"""
    with db(commit=True) as cur:
        cur.execute(
            """
            INSERT INTO current_status (user_id, username, status, since)
            VALUES (%s, %s, 'กลับที่นั่ง', %s)
            ON CONFLICT (user_id) DO NOTHING
            """,
            (user_id, username, now),
        )
    ensure_shift_placeholder(username)


# ===== ส่วน parse ข้อความ Telegram =====

def clean_text(text):
    return text.replace("**", "").replace("`", "")


def classify_result(result_text):
    """แปลงข้อความผลลัพธ์ที่บอทยืนยัน ให้เป็นชื่อกิจกรรมที่เรารู้จัก"""
    if "กลับที่นั่ง" in result_text:
        return "กลับที่นั่ง"
    for act in ACTIVITIES:
        if act in result_text:
            return act
    return None


def parse_message(text):
    """อ่านข้อความบอทแบบ "ทีละบรรทัด" ไม่ใช่หาคำทั้งก้อน

    เหตุผล: ข้อความยืนยันตอนกดออกไปไหน จะมีคำว่า "กลับที่นั่ง" แถมมาเสมอ
    ในบรรทัดสอนวิธีใช้ (ทิป／/back) ถ้าหาคำแบบทั้งก้อนจะอ่านสลับกันทันที
    """
    cleaned = clean_text(text)

    # (?<!รหัส) กัน regex ไปแมตช์บรรทัด "รหัสผู้ใช้" แทนบรรทัด "ผู้ใช้"
    user_match = re.search(r"(?<!รหัส)ผู้ใช้\s*[:：]\s*\[?([^\]\(\n]+)", cleaned)
    userid_match = re.search(r"รหัสผู้ใช้\s*[:：]\s*(\d+)", cleaned)

    if not user_match or not userid_match:
        return None

    username = user_match.group(1).strip()
    user_id = userid_match.group(1).strip()

    if EXCLUDED_SUFFIX_RE.search(username):
        return None  # มี suffix ที่ไม่ใช่พนักงานของเรา ข้ามไปเลย

    lines = cleaned.split("\n")

    # --- ทางหลัก: ยึดจากบรรทัด "ลงทะเบียนสำเร็จ： xxx" เท่านั้น ---
    for line in lines:
        if "ลงทะเบียนสำเร็จ" not in line:
            continue
        # บอทเขียนได้ 2 แบบ ต้องรับได้ทั้งคู่:
        #   ออกไป : "✅ ลงทะเบียนสำเร็จ： ปวดน้อย.สูบบุหรี่ - 07/29 21:07:31"
        #   กลับมา: "✅ 07/29 23:11:46 ลงทะเบียนสำเร็จ กลับที่นั่ง สำเร็จ : ปวดหนัก"
        # จึงตัดทุกอย่างหน้าคำว่า "ลงทะเบียนสำเร็จ" ทิ้ง แล้วดูเฉพาะส่วนที่เหลือ
        result_text = line.split("ลงทะเบียนสำเร็จ", 1)[1].lstrip(" \t:：")
        # ตัดวันที่เวลาท้ายบรรทัดทิ้ง เช่น "ปวดน้อย.สูบบุหรี่ - 07/29 21:07:31"
        result_text = re.split(r"\s+-\s+\d", result_text)[0].strip()

        activity = classify_result(result_text)
        if activity:
            return {"user_id": user_id, "username": username,
                    "activity": activity, "detail": result_text, "raw": cleaned}

        # มีบรรทัดยืนยันแต่ไม่รู้จักกิจกรรม — อย่าเดา ให้ log ไว้แล้วข้าม
        print(f"[ไม่รู้จักกิจกรรม] {username}: {result_text!r}")
        return None

    # --- ทางสำรอง: ข้อความ "กลับที่นั่ง" ที่ไม่มีบรรทัดลงทะเบียนสำเร็จ ---
    if "กลับที่นั่ง" in cleaned:
        ok = any(m in cleaned for m in SUCCESS_MARKERS)
        bad = next((w for w in NOISE_WORDS if w in cleaned), None)

        if ok and not bad:
            back_lines = [l for l in lines if "กลับที่นั่ง" in l]
            if not any(not any(h in l for h in INSTRUCTION_HINTS) for l in back_lines):
                print(f"[น่าสงสัย] {username}: เจอ 'กลับที่นั่ง' เฉพาะในบรรทัดสอนวิธีใช้ "
                      f"— นับเป็นกลับที่นั่งไว้ก่อน: {cleaned[:80]!r}")
            return {"user_id": user_id, "username": username,
                    "activity": "กลับที่นั่ง", "detail": "กลับที่นั่ง", "raw": cleaned}

        reason = f"เจอคำว่า '{bad}'" if bad else "ไม่มีสัญญาณยืนยันความสำเร็จ"
        print(f"[ข้าม] {username}: {reason} — ไม่นับเป็นการกดกลับ: {cleaned[:80]!r}")
        return None

    return None


def save_status(data, when=None):
    # ใช้เวลาที่ Telegram ประทับบนข้อความ ไม่ใช่เวลาที่เราประมวลผลเสร็จ
    now = when or datetime.now(timezone.utc)
    with db(commit=True) as cur:
        cur.execute(
            "INSERT INTO status_log (user_id, username, activity, timestamp, raw_text) VALUES (%s, %s, %s, %s, %s)",
            (data["user_id"], data["username"], data["activity"], now, data["raw"]),
        )
        cur.execute(
            """
            INSERT INTO current_status (user_id, username, status, since)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (user_id) DO UPDATE SET
                username = EXCLUDED.username,
                status = EXCLUDED.status,
                since = EXCLUDED.since
            """,
            (data["user_id"], data["username"], data["activity"], now),
        )
    ensure_shift_placeholder(data["username"])


CHAT_IDS = [group_id] + ([checkin_group_id] if checkin_group_id else [])


def event_time(event):
    """คืน (เวลาที่ Telegram ประทับบนข้อความ, ช้ากี่วินาทีกว่าจะถึงเรา)

    ถ้าอัปเดตมาถึงช้า ตัวเลขบนแดชบอร์ดจะยังตรงกับเวลาที่พนักงานกดจริง
    และค่า lag ใช้เป็นตัวชี้ว่าอาการช้าเกิดที่ฝั่ง Telegram หรือฝั่งเรา"""
    now = datetime.now(timezone.utc)
    # ถ้าเป็นข้อความที่ถูกแก้ไข (MessageEdited) ต้องใช้ edit_date ไม่ใช่ date — date คือเวลาที่ "สร้าง"
    # ข้อความครั้งแรกเท่านั้น ไม่ขยับอีกเลยไม่ว่าจะแก้กี่ครั้งก็ตาม เจอจริงว่าประกาศรอบที่ 3 ของกะเช้า
    # เป็นข้อความเดิมที่ถูกแก้ไขซ้ำทุกวัน (ไม่ได้โพสต์ข้อความใหม่) ทำให้ before this fix เวลาประกาศค้าง
    # อยู่ที่วันแรกที่สร้างข้อความตลอด ถึงจะแก้ไขใหม่ทุกวันก็ตาม — เช็คชื่อรอบ 3 เลยไม่ถูกบันทึกอีกเลย
    when = getattr(event.message, "edit_date", None) or getattr(event.message, "date", None)
    if not when:
        return now, 0.0
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    lag = (now - when).total_seconds()
    # กันเวลาเพี้ยน (นาฬิกาเครื่องไม่ตรง หรือ forward ข้อความเก่ามา)
    if lag < -60 or lag > 86400:
        return now, 0.0
    return when, lag


async def checkin_skip_reason(event, text):
    """คืนเหตุผลถ้าข้อความนี้ไม่ควรถูกนับเป็นการเช็คชื่อ, คืน None ถ้านับได้"""
    has_photo = bool(event.message.photo or event.message.media)

    if CHECKIN_REQUIRE_PHOTO and not has_photo:
        return "ตั้งค่าให้รับเฉพาะรูป"
    if text.startswith("/"):
        return "เป็นคำสั่ง"
    if not has_photo and len(text) > CHECKIN_MAX_LEN:
        return f"ข้อความยาวเกิน {CHECKIN_MAX_LEN} ตัว น่าจะเป็นการคุย"

    try:
        sender = await event.get_sender()
        if getattr(sender, "bot", False):
            return "ส่งโดยบอท"
    except Exception:
        pass
    return None


@client.on(events.NewMessage(chats=CHAT_IDS))
async def handler(event):
    await process_event(event)


@client.on(events.MessageEdited(chats=CHAT_IDS))
async def edited_handler(event):
    # บางบอทประกาศรอบ (เช่น OA-IVY-ONLINE) แก้ไข (edit) ข้อความเดิมแทนที่จะส่งข้อความใหม่
    # NewMessage ไม่ trigger ให้กับข้อความที่ถูกแก้ไข ต้องดัก MessageEdited แยกด้วย
    # ไม่งั้นการประกาศรอบจะเงียบหายไปทั้งที่ข้อความจริงเปลี่ยนแล้วในกลุ่ม
    await process_event(event)


# user_id ที่เคยเช็ค/บันทึกชื่อไปแล้วในรอบการรันนี้ — กัน ensure_known_user ยิง DB ซ้ำทุกครั้งที่คนๆ
# เดิมเช็คชื่อ (เดิมยิงทุกครั้งไม่มีเว้น ทำให้ตอนเปิดรอบใหม่คนเช็คชื่อพร้อมกันเป็นร้อย connection pool
# เต็มจนบางครั้ง /api/status ยิง error ไปเลย — ON CONFLICT DO NOTHING ของ ensure_known_user ทำให้ไม่เคย
# อัปเดตชื่อซ้ำอยู่แล้ว แคชนี้เลยไม่เปลี่ยนพฤติกรรม แค่เลิกยิง DB ที่รู้คำตอบอยู่แล้วทิ้งเปล่าๆ) รีเซ็ตเองทุก
# ครั้งที่บอทรีสตาร์ท (ทุก 4 ชม. ผ่าน watchdog) ไม่ต้องกังวลว่าจะค้างข้อมูลเก่าข้ามวัน
_known_checkin_user_ids = set()


async def process_event(event):
    # raw_text = ข้อความล้วน ไม่มีสัญลักษณ์ markdown (** __ ` ) ปนมา
    # ถ้าใช้ .text บอทที่ใส่ตัวหนา/ขีดเส้นใต้จะทำให้ regex หาไม่เจอ
    text = event.message.raw_text or event.message.text or ""
    when, lag = event_time(event)
    stamp = when.astimezone(BANGKOK_TZ).strftime("%H:%M:%S")
    lag_note = f"  [ข้อความมาถึงช้า {lag:.1f} วิ]" if lag > 3 else ""

    if event.chat_id == group_id:
        if not text:
            return
        data = parse_message(text)
        if data:
            # เขียน DB ใน thread แยก ไม่ให้ไปบล็อก event loop ของ Telethon
            t0 = time.monotonic()
            await asyncio.to_thread(save_status, data, when)
            db_ms = (time.monotonic() - t0) * 1000
            request_refresh()  # ดันขึ้นหน้าเว็บทันที ไม่ต้องรอรอบถัดไป
            print(f"[{stamp}] {data['username']} -> {data['activity']}"
                  f"  (เขียน DB {db_ms:.0f} ms){lag_note}")

    elif checkin_group_id and event.chat_id == checkin_group_id:
        # ตรวจจับประกาศรอบจาก "ข้อความล้วน" เท่านั้น (text ไม่ใช่ caption)
        # กัน forward รูปประกาศพร้อมแคปชั่นทำให้ announced_at ถูก reset ผิดพลาด
        round_label = detect_round_label(text, when)

        if round_label:
            await asyncio.to_thread(save_round_announcement, round_label, when, event.message.id)
            request_refresh()
            print(f"[{stamp}] ประกาศรอบใหม่: {round_label}{lag_note}")
        else:
            # เช็คชื่อ — รองรับทั้งส่งรูปเฉยๆ, ข้อความล้วน, หรือรูปพร้อมแคปชั่น
            # แต่กันข้อความที่เห็นชัดว่าไม่ใช่การเช็คชื่อออกก่อน
            skip = await checkin_skip_reason(event, text)
            if skip:
                print(f"[{stamp}] ข้ามในกลุ่มเช็คชื่อ ({skip})")
                return

            sender_id = str(event.sender_id)

            # บางคนเช็คชื่อ (ส่งรูป) อย่างเดียว ไม่เคยกดปุ่มสถานะในกลุ่มหลักเลยสักครั้ง เลยไม่มีชื่อเก็บไว้
            # ที่ไหนในระบบ (checkin_log เก็บแค่ user_id) หายไปจากตารางทั้งที่เช็คชื่อจริงทุกรอบ — เดิมพยายาม
            # อ่านชื่อจากข้อความยืนยันของบอทเช็คชื่ออีกตัว แต่ตรวจแล้วว่ากลุ่มนี้ไม่มีบอทตอบกลับด้วยข้อความ
            # ที่อ่านได้เลยสักครั้ง (extract_user_ref หาไม่เจอจริงๆ) ทำให้คนที่ไม่เคยกดปุ่มสถานะในกลุ่มหลัก
            # หายไปจากแดชบอร์ดเป็นจำนวนมาก (วัดได้ 35-70% ของแต่ละรอบ) — ใช้ชื่อที่พนักงานตั้งเองใน Telegram
            # (first_name) แทน เพราะทั้งบริษัทตั้งชื่อ Telegram เป็น "แผนก-ชื่อ-เว็บ" กันอยู่แล้ว (ยืนยันจาก
            # ข้อมูลจริงหลายคน) — กรอง EXCLUDED_SUFFIXES เหมือนเดิมกันบัญชีที่ไม่ใช่พนักงานเราหลุดเข้ามา
            try:
                if sender_id not in _known_checkin_user_ids:
                    sender = await event.get_sender()
                    display_name = (getattr(sender, "first_name", "") or "").strip()
                    if display_name and not EXCLUDED_SUFFIX_RE.search(display_name):
                        await asyncio.to_thread(ensure_known_user, display_name, sender_id, when)
                    _known_checkin_user_ids.add(sender_id)
            except Exception as e:
                print(f"[{stamp}] หาชื่อ Telegram ของ user_id {sender_id} ไม่สำเร็จ: {type(e).__name__}: {e}")

            await asyncio.to_thread(save_checkin, sender_id, when)
            request_refresh()
            print(f"[{stamp}] เช็คชื่อจาก user_id {sender_id}{lag_note}")


if DEBUG_RAW:
    @client.on(events.NewMessage())
    async def debug_handler(event):
        """log ข้อความดิบจากทุกกลุ่ม เพื่อดูว่า chat_id ตรงกับที่ตั้งไว้ไหม
        และข้อความจริงหน้าตาเป็นยังไง — เปิดด้วย DEBUG_RAW=1 แล้วปิดกลับเมื่อเสร็จ"""
        try:
            raw = event.message.raw_text or ""
            if not raw:
                return
            which = []
            if event.chat_id == group_id:
                which.append("= TG_GROUP_ID")
            if checkin_group_id and event.chat_id == checkin_group_id:
                which.append("= TG_GROUP_ID_CHECKIN")
            tag = " ".join(which) or "ไม่ได้ตั้งค่าไว้"
            print("\n" + "=" * 60)
            print(f"[DEBUG] chat_id={event.chat_id}  ({tag})")
            print("-" * 60)
            print(raw[:1200])
            print("-" * 60)
            print(f"[DEBUG] ผล parse: {parse_message(raw)}")
            print("=" * 60 + "\n")
        except Exception as e:
            print(f"debug_handler error: {e}")


# ===== ส่วน Flask API =====

@app.route("/")
def serve_dashboard():
    return send_from_directory(BASE_DIR, "dashboard.html")


@app.route("/shift-calendar")
def serve_shift_calendar():
    return send_from_directory(BASE_DIR, "shift_calendar.html")


@app.route("/preview")
def serve_preview():
    """หน้าพรีวิวสาธารณะ ดูได้ไม่ต้องล็อกอิน แต่กดอะไรไม่ได้เลย (เบลอชื่อ/ล็อกปุ่มฝั่ง JS
    ตามด้วย path "/preview") ใช้ไฟล์เดียวกับแดชบอร์ดจริง"""
    return send_from_directory(BASE_DIR, "dashboard.html")


@app.route("/login")
def serve_login():
    return send_from_directory(BASE_DIR, "login.html")


@app.route("/register")
def serve_register():
    return send_from_directory(BASE_DIR, "register.html")


@app.route("/auth.css")
def serve_auth_css():
    """สไตล์ชีตที่ใช้ร่วมกันของหน้าล็อกอิน/สมัครสมาชิก (แยกออกมาจาก inline <style> เดิมที่ซ้ำกันทั้ง 2 ไฟล์)"""
    return send_from_directory(BASE_DIR, "auth.css")


@app.route("/favicon.svg")
def serve_favicon():
    return send_from_directory(BASE_DIR, "favicon.svg")


@app.route("/api/login", methods=["POST"])
def api_login():
    data = request.get_json(silent=True) or {}
    username = str(data.get("username") or "").strip()
    password = str(data.get("password") or "")
    remember = bool(data.get("remember"))

    with db() as cur:
        cur.execute("SELECT * FROM dashboard_users WHERE username = %s", (username,))
        user = cur.fetchone()

    if not user or not check_password_hash(user["password_hash"], password):
        return jsonify({"error": "ชื่อผู้ใช้หรือรหัสผ่านไม่ถูกต้อง"}), 401
    if user["status"] != "approved":
        return jsonify({"error": "บัญชีนี้ยังไม่ได้รับการอนุมัติ กรุณารอแอดมิน"}), 403

    session.clear()
    session["user_id"] = user["id"]
    session["username"] = user["username"]
    session["display_name"] = user["display_name"]
    session["is_admin"] = user["is_admin"]
    session.permanent = remember
    return jsonify({"ok": True, "is_admin": user["is_admin"]})


@app.route("/api/logout", methods=["POST"])
def api_logout():
    session.clear()
    return jsonify({"ok": True})


@app.route("/api/register", methods=["POST"])
def api_register():
    data = request.get_json(silent=True) or {}
    username = str(data.get("username") or "").strip()
    password = str(data.get("password") or "")
    display_name = str(data.get("display_name") or "").strip()

    if not username or not password or not display_name:
        return jsonify({"error": "กรุณากรอกชื่อผู้ใช้ รหัสผ่าน และชื่อในที่ทำงานให้ครบ"}), 400

    with db() as cur:
        cur.execute("SELECT 1 FROM dashboard_users WHERE username = %s", (username,))
        if cur.fetchone():
            return jsonify({"error": "ชื่อผู้ใช้นี้มีคนใช้แล้ว"}), 409

    with db(commit=True) as cur:
        cur.execute(
            """
            INSERT INTO dashboard_users (username, password_hash, display_name, status, is_admin)
            VALUES (%s, %s, %s, 'pending', FALSE)
            RETURNING id
            """,
            (username, generate_password_hash(password), display_name),
        )
        new_id = cur.fetchone()["id"]

    now_bkk_str = datetime.now(BANGKOK_TZ).strftime("%H:%M น. %d/%m/%Y")
    text = (
        f"🆕 <b>มีผู้สมัครใหม่รอการอนุมัติ</b>\n"
        f"{_TG_DIVIDER}\n"
        f"👤 <b>ชื่อในที่ทำงาน</b>\n<code>{_tg_escape_html(display_name)}</code>\n\n"
        f"🔑 <b>ชื่อผู้ใช้</b>\n<code>{_tg_escape_html(username)}</code>\n\n"
        f"🕐 {now_bkk_str}\n"
        f"{_TG_DIVIDER}"
    )
    keyboard = {
        "inline_keyboard": [[
            {"text": "✅ อนุมัติ", "callback_data": f"approve:{new_id}"},
            {"text": "❌ ปฏิเสธ", "callback_data": f"reject:{new_id}"},
        ]]
    }
    notify_admin_telegram(text, parse_mode="HTML", reply_markup=keyboard)
    return jsonify({"ok": True})


@app.route("/api/me")
def api_me():
    return jsonify({"username": session.get("username"), "is_admin": bool(session.get("is_admin"))})


@app.route("/api/admin/pending-users")
def api_admin_pending_users():
    if not _require_admin_session():
        return jsonify({"error": "ต้องเป็นแอดมิน"}), 403
    with db() as cur:
        cur.execute(
            "SELECT id, username, display_name, created_at FROM dashboard_users "
            "WHERE status = 'pending' ORDER BY created_at"
        )
        rows = cur.fetchall()
    return jsonify({"users": rows})


def approve_pending_user(user_id):
    """ใช้ร่วมกันทั้งปุ่มในหน้าแดชบอร์ดและปุ่มกดจากข้อความ Telegram — คืน (ok, display_name)"""
    with db(commit=True) as cur:
        cur.execute(
            "UPDATE dashboard_users SET status = 'approved', approved_at = %s "
            "WHERE id = %s AND status = 'pending' "
            "RETURNING display_name, username",
            (datetime.now(timezone.utc), user_id),
        )
        row = cur.fetchone()
    if not row:
        return False, None
    return True, row["display_name"] or row["username"]


def reject_pending_user(user_id):
    """ใช้ร่วมกันทั้งปุ่มในหน้าแดชบอร์ดและปุ่มกดจากข้อความ Telegram — คืน (ok, display_name)"""
    with db(commit=True) as cur:
        cur.execute(
            "DELETE FROM dashboard_users WHERE id = %s AND status = 'pending' "
            "RETURNING display_name, username",
            (user_id,),
        )
        row = cur.fetchone()
    if not row:
        return False, None
    return True, row["display_name"] or row["username"]


@app.route("/api/admin/approve-user", methods=["POST"])
def api_admin_approve_user():
    if not _require_admin_session():
        return jsonify({"error": "ต้องเป็นแอดมิน"}), 403
    data = request.get_json(silent=True) or {}
    ok, _ = approve_pending_user(data.get("id"))
    if not ok:
        return jsonify({"error": "ไม่พบคำขอนี้ (อาจถูกจัดการไปแล้ว)"}), 404
    return jsonify({"ok": True})


@app.route("/api/admin/reject-user", methods=["POST"])
def api_admin_reject_user():
    if not _require_admin_session():
        return jsonify({"error": "ต้องเป็นแอดมิน"}), 403
    data = request.get_json(silent=True) or {}
    ok, _ = reject_pending_user(data.get("id"))
    if not ok:
        return jsonify({"error": "ไม่พบคำขอนี้ (อาจถูกจัดการไปแล้ว)"}), 404
    return jsonify({"ok": True})


@app.route("/api/admin/users")
def api_admin_users():
    """รายชื่อคนที่อนุมัติแล้วทั้งหมด (ไม่รวมคนรออนุมัติ) ให้แอดมินเลือกตั้ง/ถอดสิทธิ์แอดมินได้"""
    if not _require_admin_session():
        return jsonify({"error": "ต้องเป็นแอดมิน"}), 403
    with db() as cur:
        cur.execute(
            "SELECT id, username, display_name, is_admin FROM dashboard_users "
            "WHERE status = 'approved' ORDER BY is_admin DESC, username"
        )
        rows = cur.fetchall()
    return jsonify({"users": rows})


@app.route("/api/admin/set-admin", methods=["POST"])
def api_admin_set_admin():
    """ตั้ง/ถอดสิทธิ์แอดมินให้คนที่อนุมัติแล้ว — ถอดสิทธิ์ตัวเองไม่ได้ กันหลุดออกจากระบบโดยไม่มีแอดมินเหลือ"""
    if not _require_admin_session():
        return jsonify({"error": "ต้องเป็นแอดมิน"}), 403
    data = request.get_json(silent=True) or {}
    user_id = data.get("id")
    is_admin = bool(data.get("is_admin"))
    if user_id == session.get("user_id") and not is_admin:
        return jsonify({"error": "ถอดสิทธิ์แอดมินตัวเองไม่ได้"}), 400
    with db(commit=True) as cur:
        cur.execute(
            "UPDATE dashboard_users SET is_admin = %s WHERE id = %s AND status = 'approved'",
            (is_admin, user_id),
        )
        if cur.rowcount == 0:
            return jsonify({"error": "ไม่พบผู้ใช้นี้"}), 404
    return jsonify({"ok": True})


@app.route("/api/admin/delete-user", methods=["POST"])
def api_admin_delete_user():
    """ลบบัญชีที่อนุมัติแล้วทิ้งถาวร (เช่น บัญชีทดสอบ/บัญชีที่ไม่ใช้แล้ว) — ลบตัวเองไม่ได้ กันหลุดออก
    จากระบบโดยไม่มีแอดมินเหลือ (เหมือน set-admin)"""
    if not _require_admin_session():
        return jsonify({"error": "ต้องเป็นแอดมิน"}), 403
    data = request.get_json(silent=True) or {}
    user_id = data.get("id")
    if user_id == session.get("user_id"):
        return jsonify({"error": "ลบบัญชีตัวเองไม่ได้"}), 400
    with db(commit=True) as cur:
        cur.execute(
            "DELETE FROM dashboard_users WHERE id = %s AND status = 'approved'",
            (user_id,),
        )
        if cur.rowcount == 0:
            return jsonify({"error": "ไม่พบผู้ใช้นี้"}), 404
    return jsonify({"ok": True})


@app.route("/api/admin/active-viewers")
def api_admin_active_viewers():
    """คนที่ล็อกอินแล้วกำลังเปิดหน้าแดชบอร์ด/พรีวิวอยู่ตอนนี้จริง (อ่านจาก SSE connection ที่เปิดค้างไว้
    ใน _viewer_identity — ไม่ใช่แค่จำนวนรวมแบบ badge 'กำลังชมอยู่' เฉยๆ)"""
    if not _require_admin_session():
        return jsonify({"error": "ต้องเป็นแอดมิน"}), 403
    with _snapshot_cv:
        total = len(_viewers)
        identities = list(_viewer_identity.values())

    grouped = {}
    for username, display_name in identities:
        g = grouped.setdefault(username, {"username": username, "display_name": display_name, "devices": 0})
        g["devices"] += 1
    viewers = sorted(grouped.values(), key=lambda v: v["display_name"])
    return jsonify({"viewers": viewers, "anonymous_count": max(0, total - len(identities))})


@app.route("/api/shift-calendar", methods=["GET"])
def get_shift_calendar():
    """ตารางกะรายวันของทั้งเดือน (D=เช้า, N=ดึก, X=หยุด) แยกตามหมวดหมู่ — เป็นตารางอ้างอิง
    ยังไม่ผูกกับ logic เช็คชื่อ/รอบ (shift_assignments.shift ยังเป็นตัวกำหนดกะปัจจุบันเหมือนเดิม)"""
    now_bkk = datetime.now(BANGKOK_TZ)
    try:
        year = int(request.args.get("year") or now_bkk.year)
        month = int(request.args.get("month") or now_bkk.month)
    except ValueError:
        return jsonify({"error": "year/month ต้องเป็นตัวเลข"}), 400
    if not (1 <= month <= 12):
        return jsonify({"error": "month ต้องอยู่ระหว่าง 1-12"}), 400

    days_in_month = calendar.monthrange(year, month)[1]
    first_day = f"{year:04d}-{month:02d}-01"
    last_day = f"{year:04d}-{month:02d}-{days_in_month:02d}"

    with db() as cur:
        cur.execute(
            "SELECT username, shift FROM shift_assignments WHERE 1=1" + EXCLUDE_SQL + " ORDER BY username",
            EXCLUDE_PARAMS,
        )
        assignments = cur.fetchall()
        cur.execute(
            "SELECT username, day, code FROM shift_calendar WHERE day BETWEEN %s AND %s",
            (first_day, last_day),
        )
        cal_rows = cur.fetchall()

    days_by_user = defaultdict(dict)
    for r in cal_rows:
        days_by_user[r["username"]][r["day"].day] = r["code"]

    people = [
        {
            "username": a["username"],
            "shift": a["shift"],
            "category": get_category(a["username"]),
            "days": days_by_user.get(a["username"], {}),
        }
        for a in assignments
    ]

    return jsonify({
        "year": year, "month": month, "days_in_month": days_in_month,
        "people": people, "categories": CATEGORIES,
    })


@app.route("/api/shift-calendar", methods=["POST"])
def set_shift_calendar_day():
    if not _admin_code_ok():
        return jsonify({"error": "รหัสแอดมินไม่ถูกต้อง"}), 403

    data = request.get_json(silent=True) or {}
    username = (data.get("username") or "").strip()
    day = (data.get("day") or "").strip()
    code = data.get("code")
    if code is not None:
        code = str(code).strip().upper()

    if not username or not re.match(r"^\d{4}-\d{2}-\d{2}$", day):
        return jsonify({"error": "ต้องระบุ username และ day รูปแบบ YYYY-MM-DD"}), 400
    if code is not None and not SHIFT_CODE_RE.match(code):
        return jsonify({"error": "code ต้องเป็นตัวอักษร A-Z ยาว 1-4 ตัว (เช่น D, N, X, PN) หรือค่าว่าง (ล้างค่า)"}), 400

    with db(commit=True) as cur:
        if code is None:
            cur.execute(
                "DELETE FROM shift_calendar WHERE username = %s AND day = %s",
                (username, day),
            )
        else:
            cur.execute(
                """
                INSERT INTO shift_calendar (username, day, code)
                VALUES (%s, %s, %s)
                ON CONFLICT (username, day) DO UPDATE SET code = EXCLUDED.code
                """,
                (username, day, code),
            )
    invalidate_calendar_cache()
    return jsonify({"ok": True})


@app.route("/api/shift-calendar/import", methods=["POST"])
def import_shift_calendar_csv():
    """นำเข้าตารางกะจาก CSV ต้นทาง (คอลัมน์แรก=ชื่อสั้น ตามด้วยโค้ดวันที่ 1..N) — จับคู่ชื่อสั้นกับ
    username ใน shift_assignments โดยเทียบกับท่อนกลาง (PREFIX-ชื่อ-เว็บ) ชื่อที่หาคู่ไม่เจอจะข้ามไปเฉยๆ
    (ไม่ได้ล็อกรายชื่อที่ยกเว้นไว้ตายตัวอีกต่อไป — ใครไม่อยู่ใน shift_assignments ก็ไม่ถูกนำเข้าเองอยู่แล้ว)
    เขียนเป็นชุดเล็กๆ (ไม่ใช่ transaction เดียวยาวๆ) กันถือ connection นานจนแอปจริงต่อ DB ไม่ได้"""
    if not _admin_code_ok():
        return jsonify({"error": "รหัสแอดมินไม่ถูกต้อง"}), 403

    try:
        year = int(request.form.get("year", ""))
        month = int(request.form.get("month", ""))
    except ValueError:
        return jsonify({"error": "ต้องระบุ year และ month"}), 400
    if not (1 <= month <= 12):
        return jsonify({"error": "month ต้องอยู่ระหว่าง 1-12"}), 400

    file = request.files.get("file")
    if not file or not file.filename:
        return jsonify({"error": "ต้องแนบไฟล์ CSV"}), 400

    try:
        raw = file.read().decode("utf-8-sig", errors="replace")
    except Exception as e:
        return jsonify({"error": f"อ่านไฟล์ไม่สำเร็จ: {e}"}), 400

    rows = list(csv.reader(io.StringIO(raw)))
    if not rows:
        return jsonify({"error": "ไฟล์ว่างเปล่า"}), 400

    # หาคอลัมน์ "1" (วันที่ 1) จากหัวตารางเอง ไม่ hardcode ตำแหน่ง — ไฟล์ export จริงมีคอลัมน์เมทาดาต้า
    # (แผนก/กะ/เว็บ) ปนอยู่ก่อนคอลัมน์วันที่ ถ้า hardcode ไว้แล้ววันถัดมาเปลี่ยนจำนวนคอลัมน์เมทาดาต้า
    # จะได้โค้ดผิดวันแบบเงียบๆ (เลื่อนวันไปทั้งตาราง) โดยไม่มี error ให้เห็นเลย
    try:
        day1_idx = rows[0].index("1")
    except ValueError:
        return jsonify({"error": "หาคอลัมน์วันที่ '1' ในหัวตารางไม่เจอ (รูปแบบไฟล์เปลี่ยนไปหรือเปล่า?)"}), 400
    rows = rows[1:]  # ข้ามหัวตาราง

    days_in_month = calendar.monthrange(year, month)[1]

    with db() as cur:
        cur.execute("SELECT username FROM shift_assignments")
        all_usernames = [r["username"] for r in cur.fetchall()]

    by_short = {}
    for u in all_usernames:
        parts = u.split("-")
        short = parts[1].strip().upper() if len(parts) > 1 else u.upper()
        by_short.setdefault(short, []).append(u)

    matched_names = 0
    unmatched = []
    skipped_cells = 0
    rows_to_upsert = []

    for row in rows:
        if not row or not row[0].strip():
            continue
        name = row[0].strip()
        usernames = by_short.get(name.upper())
        if not usernames:
            unmatched.append(name)
            continue
        matched_names += 1
        day_codes = row[day1_idx:day1_idx + days_in_month]
        for i, raw_code in enumerate(day_codes, start=1):
            code = (raw_code or "").strip().upper()
            if not code:
                continue
            if not SHIFT_CODE_RE.match(code):
                skipped_cells += 1
                continue
            date_str = f"{year:04d}-{month:02d}-{i:02d}"
            for u in usernames:
                rows_to_upsert.append((u, date_str, code))

    BATCH_SIZE = 200
    for start in range(0, len(rows_to_upsert), BATCH_SIZE):
        batch = rows_to_upsert[start:start + BATCH_SIZE]
        with db(commit=True) as cur:
            for u, date_str, code in batch:
                cur.execute(
                    """
                    INSERT INTO shift_calendar (username, day, code)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (username, day) DO UPDATE SET code = EXCLUDED.code
                    """,
                    (u, date_str, code),
                )

    invalidate_calendar_cache()
    return jsonify({
        "matched_names": matched_names,
        "unmatched": unmatched,
        "cells_imported": len(rows_to_upsert),
        "cells_skipped": skipped_cells,
    })


@app.route("/api/shift-calendar/<path:username>", methods=["DELETE"])
def delete_shift_calendar_person(username):
    """ลบคนนี้ออกจากตารางกะรายเดือนทั้งหมด (ทุกเดือน) และออกจาก shift_assignments (roster) ไปด้วย —
    ถ้ากลับมากดสถานะใหม่ทาง Telegram จะขึ้นทะเบียนอัตโนมัติเป็น 'ยังไม่เลือกกะ' ใหม่ตามปกติ"""
    if not _admin_code_ok():
        return jsonify({"error": "รหัสแอดมินไม่ถูกต้อง"}), 403

    with db(commit=True) as cur:
        cur.execute("DELETE FROM shift_calendar WHERE username = %s", (username,))
        cur.execute("DELETE FROM shift_assignments WHERE username = %s", (username,))
    invalidate_shift_cache()
    invalidate_calendar_cache()
    return jsonify({"ok": True})


@app.route("/api/manual-checkin", methods=["POST"])
def manual_checkin():
    if not _require_admin_session():
        return jsonify({"error": "ต้องเป็นแอดมิน"}), 403
    data = request.get_json(silent=True) or {}
    user_id = str(data.get("user_id") or "").strip()
    round_num = data.get("round")  # 1, 2 หรือ 3
    shift_override = data.get("shift")
    if shift_override not in ("เช้า", "ดึก"):
        shift_override = None

    if not user_id or round_num not in (1, 2, 3):
        return jsonify({"error": "ต้องระบุ user_id และ round (1, 2 หรือ 3)"}), 400

    now = datetime.now(timezone.utc)
    # เดิมไม่รับค่ากะที่หน้าจอเลือกอยู่ ทำให้กดในโหมด "เช้า" ตอนกลางคืนแล้วไปลงรอบดึก
    round1_label, round2_label, round3_label = get_current_shift_rounds(now, override=shift_override)
    target_label = {1: round1_label, 2: round2_label, 3: round3_label}[round_num]
    # period_start ต้องยึดตามกะที่กำลังดูอยู่ด้วย ไม่งั้นเช็คว่า announced_at เก่ากว่ากะปัจจุบันผิด
    # แล้วไปเขียนทับเวลาประกาศของกะที่ไม่ใช่กะปัจจุบันจริง จนคนละกะเช็คชื่อจริงมาเกาะรอบผิด
    period_start = get_period_start(now, override=shift_override)

    with db(commit=True) as cur:
        # บังคับลำดับ 1 -> 2 -> 3 เท่านั้น — รอบหลังจะเช็คชื่อ (มือหรืออัตโนมัติ) ไม่ได้
        # จนกว่ารอบก่อนหน้าจะถูกประกาศจริงในกะนี้ก่อน ไม่ว่าผู้ประกาศ (เช่น CHECKACCBOT) จะส่งข้อความสลับลำดับมาก็ตาม
        prior_labels = [round1_label, round2_label, round3_label][: round_num - 1]
        if prior_labels:
            cur.execute(
                "SELECT round_label, announced_at FROM round_status WHERE round_label = ANY(%s)",
                (prior_labels,),
            )
            announced = {r["round_label"]: r["announced_at"] for r in cur.fetchall()}
            missing = [lbl for lbl in prior_labels if not announced.get(lbl) or announced[lbl] < period_start]
            if missing:
                return jsonify({"error": f"ยังไม่ได้ประกาศรอบก่อนหน้า ({', '.join(missing)}) เช็คชื่อรอบนี้ก่อนไม่ได้"}), 400

        # ป้ายรอบใช้ซ้ำทุกวัน แถวเดิมจากเมื่อวานจึงมีอยู่เสมอ
        # ถ้า announced_at เก่ากว่ากะปัจจุบัน ต้องอัปเดตเป็นตอนนี้ ไม่งั้นกดแล้วไม่ขึ้นสีเขียว
        cur.execute("SELECT announced_at FROM round_status WHERE round_label = %s", (target_label,))
        row = cur.fetchone()
        if not row or not row["announced_at"] or row["announced_at"] < period_start:
            cur.execute(
                """
                INSERT INTO round_status (round_label, announced_at)
                VALUES (%s, %s)
                ON CONFLICT (round_label) DO UPDATE SET announced_at = EXCLUDED.announced_at
                """,
                (target_label, now),
            )

        cur.execute(
            """
            INSERT INTO checkin_log (user_id, round_label, checked_at)
            VALUES (%s, %s, %s)
            ON CONFLICT (user_id, round_label) DO UPDATE SET checked_at = EXCLUDED.checked_at
            """,
            (user_id, target_label, now),
        )
    return jsonify({"ok": True})


@app.route("/api/manual-checkin", methods=["DELETE"])
def undo_manual_checkin():
    """ลบเช็คชื่อรอบนี้ทิ้ง (กดเช็คชื่อผิด/พลาด) — ลบเฉพาะแถวของรอบนั้นจริงๆ
    ถ้ารอบหลังเช็คชื่อไว้แล้ว หน้าจอจะยังขึ้นเขียวต่อจากการไล่ย้อนรอบหลัง (ของปกติ ไม่ใช่บั๊ก)"""
    if not _require_admin_session():
        return jsonify({"error": "ต้องเป็นแอดมิน"}), 403
    data = request.get_json(silent=True) or {}
    user_id = str(data.get("user_id") or "").strip()
    round_num = data.get("round")
    shift_override = data.get("shift")
    if shift_override not in ("เช้า", "ดึก"):
        shift_override = None

    if not user_id or round_num not in (1, 2, 3):
        return jsonify({"error": "ต้องระบุ user_id และ round (1, 2 หรือ 3)"}), 400

    now = datetime.now(timezone.utc)
    round1_label, round2_label, round3_label = get_current_shift_rounds(now, override=shift_override)
    target_label = {1: round1_label, 2: round2_label, 3: round3_label}[round_num]

    with db(commit=True) as cur:
        cur.execute(
            "DELETE FROM checkin_log WHERE user_id = %s AND round_label = %s",
            (user_id, target_label),
        )
    return jsonify({"ok": True})


@app.route("/api/reset-status", methods=["POST"])
def reset_status():
    """รีเซ็ตสถานะคนหนึ่งให้เป็น "กลับที่นั่ง" ทันที — ใช้ตอนมีคนค้างเกินเวลานานแต่ไม่ได้อยู่จริง
    (ลืมกดกลับที่นั่ง/ไม่อยู่หน้าจอ)"""
    if not _require_admin_session():
        return jsonify({"error": "ต้องเป็นแอดมิน"}), 403
    data = request.get_json(silent=True) or {}
    user_id = str(data.get("user_id") or "").strip()
    if not user_id:
        return jsonify({"error": "ต้องระบุ user_id"}), 400

    with db(commit=True) as cur:
        cur.execute(
            "UPDATE current_status SET status = 'กลับที่นั่ง', since = %s WHERE user_id = %s",
            (datetime.now(timezone.utc), user_id),
        )
        if cur.rowcount == 0:
            return jsonify({"error": "ไม่พบคนนี้ในระบบ"}), 404
    request_refresh()
    return jsonify({"ok": True})


@app.route("/api/status")
@app.route("/api/preview-status")
def api_status():
    shift_override = request.args.get("shift")
    if shift_override not in ("เช้า", "ดึก"):
        shift_override = None
    return jsonify(build_status_payload(shift_override))


@app.route("/api/activity-detail")
def api_activity_detail():
    """รายละเอียดรายคนของกิจกรรมหนึ่ง (กี่ครั้ง/รวมกี่วินาที) ในรอบกะปัจจุบัน — ใช้ตอนกดดูการ์ดสรุปด้านบน"""
    activity = (request.args.get("activity") or "").strip()
    category = (request.args.get("category") or "ทั้งหมด").strip() or "ทั้งหมด"
    shift_override = request.args.get("shift")
    if shift_override not in ("เช้า", "ดึก"):
        shift_override = None
    if not activity:
        return jsonify({"error": "ต้องระบุ activity"}), 400

    with db() as cur:
        result = build_activity_detail(cur, activity, category, shift_override)
    return jsonify(result)


@app.route("/api/tts-voices")
def api_tts_voices():
    """เครื่องมือช่วยหา voice_id ที่บัญชีนี้ใช้ผ่าน API ได้จริง (เสียง Library ต้องแพ็กเสียเท่านั้นถึงใช้ผ่าน API ได้)
    ไม่โชว์ค่า ELEVENLABS_API_KEY ออกไปเลย เอาไว้เช็คชั่วคราวตอนตั้งค่าเสียง"""
    if not _admin_code_ok():
        return jsonify({"error": "รหัสแอดมินไม่ถูกต้อง"}), 403
    if not ELEVENLABS_API_KEY:
        return jsonify({"error": "ยังไม่ได้ตั้งค่า ELEVENLABS_API_KEY"}), 503

    try:
        resp = requests.get(
            "https://api.elevenlabs.io/v2/voices",
            headers={"xi-api-key": ELEVENLABS_API_KEY},
            timeout=15,
        )
    except requests.RequestException as e:
        return jsonify({"error": f"เรียก ElevenLabs ไม่สำเร็จ: {e}"}), 502

    if not resp.ok:
        return jsonify({"error": f"ElevenLabs ตอบผิดพลาด ({resp.status_code}): {resp.text[:300]}"}), 502

    data = resp.json()
    voices = [
        {
            "voice_id": v.get("voice_id"),
            "name": v.get("name"),
            "category": v.get("category"),
        }
        for v in data.get("voices", [])
    ]
    return jsonify({"voices": voices})


@app.route("/api/tts")
def api_tts():
    """เสียงเตือนเกินเวลา ผ่าน ElevenLabs — สร้างข้อความเองฝั่งเซิร์ฟเวอร์เสมอ (ไม่รับข้อความอิสระจาก
    ผู้ใช้) กัน endpoint นี้ถูกใช้ยิงข้อความอะไรก็ได้จนเปลือง credit ของ ElevenLabs"""
    if not ELEVENLABS_API_KEY:
        return jsonify({"error": "ยังไม่ได้ตั้งค่า ELEVENLABS_API_KEY"}), 503

    username = (request.args.get("username") or "").strip()[:100]
    activity = (request.args.get("activity") or "").strip()
    already_over = request.args.get("already_over") == "1"

    if not username or activity not in ACTIVITIES:
        return jsonify({"error": "ต้องระบุ username และ activity ที่รู้จัก"}), 400

    parts = username.split("-")
    prefix_th = spell_prefix_thai(parts[0] if parts else "")
    name_th = name_to_thai(parts[1] if len(parts) > 1 else "")
    lead = f"{prefix_th} {name_th}".strip()

    if already_over:
        text = f"{lead} เกินเวลาสำหรับ{activity}นี้แล้ว กรุณากลับที่นั่งโดยเร็วที่สุด"
    else:
        text = f"{lead} จะเกินเวลาสำหรับ{activity}นี้แล้ว กรุณากลับที่นั่งโดยเร็วที่สุด"

    try:
        resp = requests.post(
            f"https://api.elevenlabs.io/v1/text-to-speech/{ELEVENLABS_VOICE_ID}",
            headers={"xi-api-key": ELEVENLABS_API_KEY, "Content-Type": "application/json"},
            json={"text": text, "model_id": "eleven_multilingual_v2"},
            timeout=15,
        )
    except requests.RequestException as e:
        return jsonify({"error": f"เรียก ElevenLabs ไม่สำเร็จ: {e}"}), 502

    if not resp.ok:
        return jsonify({"error": f"ElevenLabs ตอบผิดพลาด ({resp.status_code}): {resp.text[:200]}"}), 502

    return Response(resp.content, mimetype="audio/mpeg")


# ===== สถิติรายกะ — ใช้โดยโปรแกรมกระดิ่งทอง ฝั่งพนักงาน/แอดมิน =====
# ระบบของเจ้าของบอทรีเซ็ตโควตา 2 รอบต่อวัน (08:00-20:00 และ 20:00-08:00) สถิติฝั่งเราจึงนับตามรอบกะ
# ให้ตรงกัน — และกะดึกไม่ถูกหั่นครึ่งเหมือนตอนที่เคยตัดรอบตอนตี 2
ZERO_TIME = {"minute": 0, "second": 0, "microsecond": 0}
THAI_MONTHS = ["ม.ค.", "ก.พ.", "มี.ค.", "เม.ย.", "พ.ค.", "มิ.ย.",
               "ก.ค.", "ส.ค.", "ก.ย.", "ต.ค.", "พ.ย.", "ธ.ค."]


def shift_window(day=None, shift=None):
    """คืน (เริ่ม UTC, จบ UTC, ข้อมูลกะ) ของรอบกะ — ไม่ระบุอะไรเลย = กะที่กำลังทำงานอยู่ตอนนี้"""
    if day:
        d = datetime.strptime(day, "%Y-%m-%d").date()
        which = shift if shift in ("เช้า", "ดึก") else "เช้า"
        start_bkk = (datetime.combine(d, datetime.min.time(), tzinfo=BANGKOK_TZ)
                     + timedelta(hours=SHIFT_DAY_HOUR if which == "เช้า" else SHIFT_NIGHT_HOUR))
    else:
        now_bkk = datetime.now(BANGKOK_TZ)
        if now_bkk.hour < SHIFT_DAY_HOUR:       # ก่อน 08:00 = ยังอยู่ในกะดึกที่เริ่มเมื่อวานสองทุ่ม
            start_bkk = (now_bkk - timedelta(days=1)).replace(hour=SHIFT_NIGHT_HOUR, **ZERO_TIME)
            which = "ดึก"
        elif now_bkk.hour < SHIFT_NIGHT_HOUR:   # 08:00-19:59 = กะเช้า
            start_bkk = now_bkk.replace(hour=SHIFT_DAY_HOUR, **ZERO_TIME)
            which = "เช้า"
        else:                                    # 20:00 เป็นต้นไป = กะดึกของคืนนี้
            start_bkk = now_bkk.replace(hour=SHIFT_NIGHT_HOUR, **ZERO_TIME)
            which = "ดึก"
    end_bkk = start_bkk + timedelta(hours=SHIFT_LENGTH_HOURS)
    info = {
        "day": start_bkk.date().isoformat(),
        "shift": which,
        "shift_label": f"กะ{which} {start_bkk:%H:%M}-{end_bkk:%H:%M}",
        "day_short": f"{start_bkk.day} {THAI_MONTHS[start_bkk.month - 1]}",
        "reset_hour": start_bkk.hour,  # โปรแกรมรุ่นเก่าอ่านค่านี้ไปแสดงเวลารีเซ็ต
    }
    return start_bkk.astimezone(timezone.utc), end_bkk.astimezone(timezone.utc), info


def _empty_stat():
    return {"count": 0, "seconds": 0, "over_count": 0, "over_seconds": 0}


def build_daily_stats(cur, day=None, shift=None):
    """สรุปต่อคนว่ากะนี้ออกไปกิจกรรมไหนกี่ครั้ง รวมกี่วินาที และเกินเวลากี่ครั้ง

    กติกาที่ใช้ (ตั้งใจให้ตรงกับที่คนเข้าใจ ไม่ใช่ที่ SQL ทำง่าย):
    - "กี่ครั้ง" นับตอนที่ *เริ่มออก* ในกะนี้ — คนที่ออกตั้งแต่กะก่อนแล้วเพิ่งกลับ ไม่ถูกนับซ้ำ
    - "กี่วินาที" นับเฉพาะส่วนที่อยู่ในกะนี้ — ครึ่งที่ล้ำมาจากกะก่อนเป็นของกะก่อน
    - "เกินเวลา" ตัดสินจากความยาวจริงของรอบนั้นทั้งรอบ ไม่ใช่เฉพาะส่วนที่อยู่ในกะนี้
    - รอบที่ยังไม่กดกลับที่นั่ง นับเวลาถึง 'ตอนนี้' และรายงานแยกไว้ที่ current ด้วย"""
    start, end, info = shift_window(day, shift)
    now = datetime.now(timezone.utc)
    cap = min(now, end)  # กะนี้ยังไม่จบ — นับได้แค่ถึงตอนนี้

    cur.execute(
        """
        SELECT user_id, username, activity, timestamp FROM status_log
        WHERE timestamp >= %s AND timestamp < %s
        """ + EXCLUDE_SQL + """
        ORDER BY user_id, timestamp ASC
        """,
        (start, end) + EXCLUDE_PARAMS,
    )
    rows = cur.fetchall()

    # คนที่ออกไปตั้งแต่ก่อนรอบวันนี้เริ่ม แล้วยังไม่กดกลับที่นั่ง — เวลาส่วนที่ล้ำเข้ามาในวันนี้ต้องนับด้วย
    cur.execute(
        """
        SELECT DISTINCT ON (user_id) user_id, username, activity, timestamp FROM status_log
        WHERE timestamp < %s
        """ + EXCLUDE_SQL + """
        ORDER BY user_id, timestamp DESC
        """,
        (start,) + EXCLUDE_PARAMS,
    )
    carried = {r["user_id"]: r for r in cur.fetchall() if r["activity"] != AT_SEAT}

    by_user = defaultdict(list)
    for r in rows:
        by_user[r["user_id"]].append(r)

    people = {}

    def rec_for(uid, name):
        rec = people.get(uid)
        if rec is None:
            rec = people[uid] = {
                "user_id": uid, "username": name or "", "category": get_category(name or ""),
                "activities": {a: _empty_stat() for a in ACTIVITIES},
                "total_count": 0, "total_seconds": 0,
                "over_count": 0, "over_seconds": 0, "current": None,
            }
        if name and name != rec["username"]:
            rec["username"] = name
            rec["category"] = get_category(name)
        return rec

    def close_session(rec, activity, began, ended):
        """ปิดรอบหนึ่งแล้วบวกเข้าสถิติ — began คือเวลาที่ออกจริง (อาจอยู่ก่อนต้นวัน)"""
        full = int((ended - began).total_seconds())
        inside = int((ended - max(began, start)).total_seconds())
        if full < 0 or inside <= 0:
            return
        st = rec["activities"].setdefault(activity, _empty_stat())
        st["seconds"] += inside
        rec["total_seconds"] += inside
        if began >= start:  # เริ่มออกในวันนี้ถึงจะนับเป็น 1 ครั้งของวันนี้
            st["count"] += 1
            rec["total_count"] += 1
        limit = OVERTIME_LIMITS.get(activity)
        if limit and full > limit:
            over = full - limit
            st["over_count"] += 1
            st["over_seconds"] += over
            rec["over_count"] += 1
            rec["over_seconds"] += over

    for uid in set(by_user) | set(carried):
        head = carried.get(uid)
        name = (head or {}).get("username") or ""
        open_act = (head or {}).get("activity")
        open_since = (head or {}).get("timestamp")
        rec = rec_for(uid, name)

        for r in by_user.get(uid, []):
            rec = rec_for(uid, r["username"])
            if open_act:
                close_session(rec, open_act, open_since, r["timestamp"])
            if r["activity"] == AT_SEAT:
                open_act, open_since = None, None
            else:
                open_act, open_since = r["activity"], r["timestamp"]

        if open_act:
            close_session(rec, open_act, open_since, cap)
            limit = OVERTIME_LIMITS.get(open_act)
            elapsed = int((cap - open_since).total_seconds())
            rec["current"] = {
                "activity": open_act,
                "since": open_since.isoformat(),
                "seconds": max(0, elapsed),
                "limit": limit,
                "over": bool(limit and elapsed > limit),
            }

    out = dict(info)  # day / shift / shift_label / day_short / reset_hour
    out.update({
        "start": start.isoformat(),
        "end": end.isoformat(),
        "now": now.isoformat(),
        "activities": ACTIVITIES,
        "limits": {a: OVERTIME_LIMITS.get(a) for a in ACTIVITIES},
        "people": sorted(people.values(), key=lambda p: p["total_seconds"], reverse=True),
    })
    return out


_daily_cache = {}  # {(วันที่, กะ): (เวลาที่ทำ, ผลลัพธ์)} — กันหลายเครื่องยิงถี่ๆ พร้อมกันจนกิน DB
_daily_lock = threading.Lock()


@app.route("/api/daily-stats")
def api_daily_stats():
    """สถิติของทุกคนในรอบกะ (08:00-20:00 / 20:00-08:00) — กระดิ่งทองดึงไปแสดงในโปรแกรม
    ไม่ใส่พารามิเตอร์ = กะที่กำลังทำงานอยู่ / ใส่ day=YYYY-MM-DD&shift=เช้า|ดึก เพื่อขอย้อนหลัง"""
    day = (request.args.get("day") or "").strip() or None
    shift = (request.args.get("shift") or "").strip() or None
    if day and not re.match(r"^\d{4}-\d{2}-\d{2}$", day):
        return jsonify({"error": "day ต้องเป็นรูปแบบ YYYY-MM-DD"}), 400
    if shift and shift not in ("เช้า", "ดึก"):
        return jsonify({"error": "shift ต้องเป็น เช้า หรือ ดึก"}), 400

    key = (day or "", shift or "")
    now_ts = time.time()
    with _daily_lock:
        hit = _daily_cache.get(key)
        if hit and now_ts - hit[0] < DAILY_STATS_TTL:
            return jsonify(hit[1])

    try:
        with db() as cur:
            data = build_daily_stats(cur, day, shift)
    except ValueError:
        return jsonify({"error": "day ไม่ถูกต้อง"}), 400

    with _daily_lock:
        if len(_daily_cache) > 40:
            _daily_cache.clear()  # ขอย้อนหลังหลายกะจนบวมก็ล้างทิ้ง เริ่มใหม่
        _daily_cache[key] = (now_ts, data)
    return jsonify(data)


def build_activity_detail(cur, activity, category, shift_override=None):
    now = datetime.now(timezone.utc)
    period_start = get_period_start(now, override=shift_override)

    cur.execute(
        """
        SELECT user_id, username, activity, timestamp FROM status_log
        WHERE timestamp >= %s
        """ + EXCLUDE_SQL + """
        ORDER BY user_id, timestamp ASC
        """,
        (period_start,) + EXCLUDE_PARAMS,
    )
    log_rows = cur.fetchall()

    # กิจกรรมที่เริ่มก่อนต้นรอบแต่ยังไม่กดกลับที่นั่ง (ออกอยู่ตั้งแต่ก่อนรอบนี้เริ่ม) — เหมือน _build_status_payload
    cur.execute(
        """
        SELECT DISTINCT ON (user_id) user_id, username, activity FROM status_log
        WHERE timestamp < %s
        """ + EXCLUDE_SQL + """
        ORDER BY user_id, timestamp DESC
        """,
        (period_start,) + EXCLUDE_PARAMS,
    )
    carried = {
        r["user_id"]: (r["username"], r["activity"])
        for r in cur.fetchall() if r["activity"] != "กลับที่นั่ง"
    }

    user_logs = defaultdict(list)
    for r in log_rows:
        user_logs[r["user_id"]].append(r)

    stats = defaultdict(lambda: {"username": "", "count": 0, "total_seconds": 0})

    for uid in set(user_logs) | set(carried):
        log_list = user_logs.get(uid, [])
        cur_username, cur_activity, open_since = None, None, None
        if uid in carried:
            cur_username, cur_activity = carried[uid]
            open_since = period_start

        for row in log_list:
            if cur_activity == activity and open_since is not None:
                stats[uid]["username"] = cur_username
                stats[uid]["count"] += 1
                stats[uid]["total_seconds"] += int((row["timestamp"] - open_since).total_seconds())
            cur_username = row["username"]
            if row["activity"] == "กลับที่นั่ง":
                cur_activity, open_since = None, None
            else:
                cur_activity, open_since = row["activity"], row["timestamp"]

        if cur_activity == activity and open_since is not None:
            stats[uid]["username"] = cur_username
            stats[uid]["count"] += 1
            stats[uid]["total_seconds"] += int((now - open_since).total_seconds())

    people = [
        {"username": s["username"], "count": s["count"], "total_seconds": s["total_seconds"]}
        for s in stats.values()
        if category == "ทั้งหมด" or get_category(s["username"]) == category
    ]
    people.sort(key=lambda p: p["total_seconds"], reverse=True)

    return {"activity": activity, "category": category, "people": people}


def build_status_payload(shift_override=None, cur=None):
    """ถ้าส่ง cur เข้ามา จะใช้ connection เดิม (snapshot thread ใช้ตัวเดียวสร้างทั้ง 3 กะ)"""
    if cur is not None:
        return _build_status_payload(cur, shift_override)
    with db() as c:
        return _build_status_payload(c, shift_override)


def _build_status_payload(cur, shift_override=None):
    now = datetime.now(timezone.utc)
    # ต้องยึดกะที่กำลังดูอยู่ (shift_override) ไม่ใช่เวลาจริงเสมอ ไม่งั้นกดดูกะอื่นแล้วรอบที่ประกาศไปแล้วจริง
    # ของกะนั้นจะหายไปกลายเป็น "ยังไม่ประกาศ" ทันทีที่ผ่านจุดตัดรอบของเวลาจริง
    period_start = get_period_start(now, override=shift_override)
    active_since = now - timedelta(days=ACTIVE_DAYS)

    # แสดงเฉพาะคนที่ยังมีความเคลื่อนไหวภายใน ACTIVE_DAYS วัน
    # คนลาออกจะหลุดออกจากจอเองโดยไม่ต้องมาไล่ลบทีละคน
    cur.execute(
        "SELECT user_id, username, status, since FROM current_status "
        "WHERE since >= %s" + EXCLUDE_SQL,
        (active_since,) + EXCLUDE_PARAMS,
    )
    rows = cur.fetchall()

    # เวลารวมที่กดกิจกรรมทั้งหมดในรอบกะนี้ ต่อคน
    cur.execute(
        """
        SELECT user_id, activity, timestamp FROM status_log
        WHERE timestamp >= %s
        """ + EXCLUDE_SQL + """
        ORDER BY user_id, timestamp ASC
        """,
        (period_start,) + EXCLUDE_PARAMS,
    )
    log_rows = cur.fetchall()

    # กิจกรรมที่เริ่มก่อนต้นรอบแต่ยังไม่กดกลับที่นั่ง (ออกอยู่ตั้งแต่ก่อนรอบนี้เริ่ม)
    # เดิมไม่เช็คตรงนี้ ทำให้คนที่ออกไปก่อนรอบเปลี่ยนแล้วยังไม่กลับ นับเวลารวมของรอบนี้เป็น 0
    # ทั้งที่ duration_seconds (เวลาที่ออกอยู่ตอนนี้) นับถูกอยู่แล้ว
    cur.execute(
        """
        SELECT DISTINCT ON (user_id) user_id, activity FROM status_log
        WHERE timestamp < %s
        """ + EXCLUDE_SQL + """
        ORDER BY user_id, timestamp DESC
        """,
        (period_start,) + EXCLUDE_PARAMS,
    )
    carried_over = {r["user_id"] for r in cur.fetchall() if r["activity"] != "กลับที่นั่ง"}

    user_logs = defaultdict(list)
    for r in log_rows:
        user_logs[r["user_id"]].append(r)

    total_today_map = {}
    for uid in set(user_logs) | carried_over:
        log_list = user_logs.get(uid, [])
        total = 0.0
        # ถ้าออกมาตั้งแต่ก่อนต้นรอบ นับเวลาเริ่มจากต้นรอบ ไม่ใช่จากตอนที่ออกจริง (นั่นเป็นของรอบก่อนหน้า)
        out_since = period_start if uid in carried_over else None
        for row in log_list:
            if row["activity"] == "กลับที่นั่ง":
                if out_since is not None:
                    total += (row["timestamp"] - out_since).total_seconds()
                out_since = None
                continue
            if out_since is not None:
                total += (row["timestamp"] - out_since).total_seconds()
            out_since = row["timestamp"]
        if out_since is not None:
            total += (now - out_since).total_seconds()
        total_today_map[uid] = int(total)

    people = []
    for row in rows:
        since = row["since"]
        duration_seconds = int((now - since).total_seconds())
        people.append({
            "user_id": row["user_id"],
            "username": row["username"],
            "category": get_category(row["username"]),
            "status": row["status"],
            "since": since.isoformat(),
            "duration_seconds": duration_seconds,
            "total_today_seconds": total_today_map.get(row["user_id"], 0),
        })

    # นับแยกตามหมวดหมู่ (+ "ทั้งหมด" รวมทุกหมวด) เพื่อให้การ์ดสรุปตรงกับหมวดที่กำลังดูอยู่ ไม่ใช่ยอดรวมทุกหมวดตลอด
    cur.execute(
        """
        SELECT username, activity FROM status_log
        WHERE timestamp >= %s AND activity != 'กลับที่นั่ง'
        """ + EXCLUDE_SQL,
        (period_start,) + EXCLUDE_PARAMS,
    )
    summary_by_category = defaultdict(lambda: {"out_now": 0, "activity_counts_today": defaultdict(int)})
    for r in cur.fetchall():
        cat = get_category(r["username"])
        summary_by_category[cat]["activity_counts_today"][r["activity"]] += 1
        summary_by_category["ทั้งหมด"]["activity_counts_today"][r["activity"]] += 1

    for p in people:
        if p["status"] != "กลับที่นั่ง":
            summary_by_category[p["category"]]["out_now"] += 1
            summary_by_category["ทั้งหมด"]["out_now"] += 1

    summary_by_category.setdefault("ทั้งหมด", {"out_now": 0, "activity_counts_today": {}})
    summary_by_category = {
        cat: {"out_now": s["out_now"], "activity_counts_today": dict(s["activity_counts_today"])}
        for cat, s in summary_by_category.items()
    }

    # ===== ข้อมูลเช็คชื่อ (รอบที่ 1 / รอบที่ 2 / รอบที่ 3 ของกะปัจจุบัน) =====
    round1_label, round2_label, round3_label = get_current_shift_rounds(now, override=shift_override)

    cur.execute(
        "SELECT round_label, announced_at FROM round_status WHERE round_label IN (%s, %s, %s)",
        (round1_label, round2_label, round3_label),
    )
    # ตัดประกาศเก่าที่มาจากก่อนรอบกะปัจจุบันออก (เช่น ประกาศของเมื่อวาน) ถือว่ายังไม่ได้ประกาศในรอบนี้
    announced_map = {
        r["round_label"]: r["announced_at"]
        for r in cur.fetchall()
        if r["announced_at"] and r["announced_at"] >= period_start
    }

    # บังคับลำดับ 1 -> 2 -> 3 เท่านั้น — ต่อให้ผู้ประกาศ (เช่น CHECKACCBOT) ส่งข้อความรอบหลังมาก่อน
    # ก็ให้ระบบเราถือว่ารอบนั้น "ยังไม่ประกาศ" (เทา) จนกว่ารอบก่อนหน้าจะมาครบก่อน
    if round1_label not in announced_map:
        announced_map.pop(round2_label, None)
        announced_map.pop(round3_label, None)
    elif round2_label not in announced_map:
        announced_map.pop(round3_label, None)

    user_ids = [p["user_id"] for p in people]
    checkin_map = {}
    if user_ids:
        cur.execute(
            """
            SELECT user_id, round_label, checked_at FROM checkin_log
            WHERE round_label IN (%s, %s, %s) AND user_id = ANY(%s)
            """,
            (round1_label, round2_label, round3_label, user_ids),
        )
        for r in cur.fetchall():
            checkin_map[(r["user_id"], r["round_label"])] = r["checked_at"]

    def round_status_for(user_id, round_label, is_round1=False):
        announced_at = announced_map.get(round_label)
        checked_at = checkin_map.get((user_id, round_label))

        if not announced_at:
            return "gray", None
        if checked_at and checked_at >= announced_at:
            return "green", checked_at.astimezone(BANGKOK_TZ).strftime("%H:%M")
        if is_round1 and (now - announced_at) > timedelta(hours=1):
            return "holiday", None
        return "red", None

    now_bkk = now.astimezone(BANGKOK_TZ)
    if shift_override in ("เช้า", "ดึก"):
        current_shift = shift_override
    else:
        current_shift = "เช้า" if (8, 5) <= (now_bkk.hour, now_bkk.minute) < (20, 5) else "ดึก"
    # กะของแต่ละคนยึดจากตารางกะรายวัน (shift_calendar) ของ "วันนี้" เป็นหลักแล้ว แทนค่ากะคงที่เดิม
    # ใน shift_assignments — คนที่ไม่มีแถวของวันนี้ (ยังไม่ import เดือนนี้/คนใหม่) ถือว่าไม่จำกัดกะ
    today_shift_map = load_today_shift_map()
    # ช่วงเลยเที่ยงคืนของกะดึก (00:00-08:05) ปฏิทิน "วันนี้" ข้ามไปวันถัดไปแล้ว แต่กะดึกที่เริ่มเมื่อคืน
    # ยังไม่จบ — ต้องเช็คตารางกะ "เมื่อวาน" แยกต่างหากถึงจะรู้ว่าเมื่อคืนมีกะดึกจริงไหม (ตารางกะวันนี้บอกไม่ได้)
    after_midnight_in_night = current_shift == "ดึก" and now_bkk.hour < 20
    yesterday_shift_map = load_yesterday_shift_map() if after_midnight_in_night else {}

    for p in people:
        person_shift = today_shift_map.get(norm_name(p["username"]))

        if person_shift == "หยุด":
            # ตารางกะ "วันนี้" บอกว่าหยุด แต่ถ้าตอนนี้อยู่ช่วงเลยเที่ยงคืนของกะดึก ต้องเช็คว่าเมื่อคืน
            # (ตามปฏิทินจริง ไม่ใช่วันนี้) มีกะดึกไหมก่อนฟันธง เพราะกะดึกที่เริ่มเมื่อคืนทำงานข้ามเที่ยงคืน
            # มาถึงตอนนี้ได้ ทั้งที่ตารางกะของ "วันนี้" (วันถัดไป) ว่าง/เป็นวันหยุดไปแล้ว — เดิมใช้วิธีรอดูว่า
            # เช็คชื่อรอบแรกหรือยัง (รอ 1 ชม.ก่อนค่อยฟันธง) ทำให้คนที่หยุดจริงๆ ขึ้นเป็น "ต้องเช็คชื่อ" ค้าง
            # อยู่เป็นชั่วโมงก่อนจะกลายเป็นวันหยุด เปลี่ยนมาเช็คตารางกะเมื่อวานตรงๆ ให้ถูกทันทีไม่ต้องรอ
            if after_midnight_in_night and yesterday_shift_map.get(norm_name(p["username"])) == "ดึก":
                person_shift = current_shift  # เมื่อคืนมีกะดึกจริง ยังทำงานต่อเนื่องข้ามเที่ยงคืนอยู่
            else:
                p["checkin"] = {
                    "round1": {"status": "dayoff", "time": None},
                    "round2": {"status": "dayoff", "time": None},
                    "round3": {"status": "dayoff", "time": None},
                }
                continue

        if person_shift and person_shift != current_shift:
            # คนนี้ไม่ได้อยู่กะนี้ ไม่ต้องไปเช็คว่าเช็คชื่อรอบของกะนี้หรือไม่ (ไม่ใช่ภาระของเขา)
            p["checkin"] = {
                "round1": {"status": "offshift", "time": None},
                "round2": {"status": "offshift", "time": None},
                "round3": {"status": "offshift", "time": None},
            }
            continue

        r1_status, r1_time = round_status_for(p["user_id"], round1_label, is_round1=True)
        r2_status, r2_time = round_status_for(p["user_id"], round2_label)
        r3_status, r3_time = round_status_for(p["user_id"], round3_label)

        # ถ้าเช็คชื่อรอบหลังผ่านแล้ว ถือว่ารอบก่อนหน้าผ่านไปด้วยอัตโนมัติ (ไล่จากรอบท้ายสุดย้อนขึ้นไป)
        if r3_status == "green" and r2_status != "green":
            r2_status = "green"
            r2_time = r3_time
        if r2_status == "green" and r1_status != "green":
            r1_status = "green"
            r1_time = r2_time
        p["checkin"] = {
            "round1": {"status": r1_status, "time": r1_time},
            "round2": {"status": r2_status, "time": r2_time},
            "round3": {"status": r3_status, "time": r3_time},
        }

    return {
        "people": people,
        "summary_by_category": summary_by_category,
        "current_shift": current_shift,
        "is_override": shift_override is not None,
        "categories": CATEGORIES,
        "jed89_last_sync": _jed89_last_sync_at.isoformat() if _jed89_last_sync_at else None,
    }


# ===== Shared snapshot สำหรับ SSE =====
# background thread เดียว query database แล้ว cache ไว้ ทุก SSE connection อ่านร่วมกัน
# ตื่นทันทีเมื่อมีข้อความใหม่จาก Telegram (เดิมต้องรอครบรอบ 1.5 วิ + SSE poll อีก 1.5 วิ)

_snapshot_cache = {}       # {shift_key: payload_str}
_snapshot_sig_cache = {}   # {shift_key: signature_str} — ไม่รวม duration_seconds/total_today_seconds ใช้เทียบว่าเปลี่ยนจริงไหม
_snapshot_version = 0
_snapshot_cv = threading.Condition()
_wake_event = threading.Event()
_subs = defaultdict(int)   # {shift_key: จำนวนหน้าจอที่เปิดดูกะนั้นอยู่}
_subs_lock = threading.Lock()

# คนที่กำลังเปิดหน้าแดชบอร์ดอยู่ นับตาม "เบราว์เซอร์" (หน้าเว็บสร้างรหัสสุ่มเก็บใน localStorage ส่งมากับ ?vid=)
# เปิดหลายแท็บในเบราว์เซอร์เดียวกันนับเป็น 1 คน — เก็บใต้ lock ของ _snapshot_cv เพื่อให้ stream ทุกตัว
# ตื่นมาส่งตัวเลขใหม่ได้ทันทีตอนมีคนเข้า/ออก โดยไม่ต้องส่ง payload ก้อนใหญ่ซ้ำ
_VIEWER_ID_RE = re.compile(r"[A-Za-z0-9_-]{6,40}")
_viewers = defaultdict(int)  # {viewer_id: จำนวนการเชื่อมต่อของคนนั้นที่เปิดอยู่}
_viewers_version = 0

# คนที่ล็อกอินแล้ว (ไม่ใช่หน้าพรีวิว/ไม่ได้ล็อกอิน) กำลังเปิดหน้านี้อยู่ตอนไหน — ให้แอดมินดูได้ว่า
# "ใครกำลังชมอยู่" ไม่ใช่แค่ตัวเลขรวมเหมือน _viewers เฉยๆ — เก็บคู่กับ viewer_id เดียวกับข้างบน
# (1 browser = 1 viewer_id = 1 คน ต่อให้เปิดหลายแท็บ) ตอน leave เลยแค่ pop ทิ้งตาม viewer_id พอ
_viewer_identity = {}  # {viewer_id: (username, display_name)}


def _viewer_join(viewer_id, username=None, display_name=None):
    global _viewers_version
    with _snapshot_cv:
        _viewers[viewer_id] += 1
        if username:
            _viewer_identity[viewer_id] = (username, display_name or username)
        if _viewers[viewer_id] == 1:
            _viewers_version += 1
            _snapshot_cv.notify_all()


def _viewer_leave(viewer_id):
    global _viewers_version
    with _snapshot_cv:
        _viewers[viewer_id] -= 1
        if _viewers[viewer_id] <= 0:
            del _viewers[viewer_id]
            _viewer_identity.pop(viewer_id, None)
            _viewers_version += 1
            _snapshot_cv.notify_all()


def request_refresh():
    """สั่งให้ snapshot thread ทำงานรอบใหม่ทันที"""
    _wake_event.set()


def restart_watchdog():
    """ปิดโปรเซสตัวเองทุกๆ WATCHDOG_RESTART_HOURS ชม. เพื่อบังคับให้ Telethon เชื่อมต่อใหม่เป็นระยะ
    กันเคสค้างเงียบๆ แบบไม่มี error โผล่ให้เห็นเลย (เจอจริงมาแล้ว) — Railway (ON_FAILURE) จะรีสตาร์ทให้เอง
    ข้อความที่พลาดไปช่วงรีสตาร์ทสั้นๆ Telegram จะส่งย้อนมาให้เองตอนต่อกลับ (checkin_log กันเขียนทับ
    ค่าใหม่ด้วยค่าเก่าไว้แล้ว จึงไม่เสี่ยงข้อมูลเพี้ยนซ้ำแบบเมื่อก่อน)"""
    if WATCHDOG_RESTART_HOURS <= 0:
        return
    time.sleep(WATCHDOG_RESTART_HOURS * 3600)
    print(f"[watchdog] รีสตาร์ทตามกำหนด (ทุก {WATCHDOG_RESTART_HOURS} ชม.) กันบอทค้างเงียบแบบไม่มี error ให้เห็น")
    os._exit(1)


_TG_DIVIDER = "▬" * 18  # เส้นคั่นให้ข้อความแจ้งเตือนดูเป็นการ์ดชัดเจนขึ้น แทนที่จะเป็นบรรทัดเรียงแบนๆ


def _tg_escape_html(s):
    """กัน username/display_name ที่มีอักขระ &, <, > หลุดไปทำลาย HTML formatting ของข้อความ Telegram"""
    return (s or "").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def notify_admin_telegram(text, parse_mode=None, reply_markup=None):
    """ส่งข้อความแจ้งเตือนแอดมินผ่านบอทแยก (TG_BOT_TOKEN) — คนละตัวกับ TG_SESSION ที่ใช้อ่านข้อความ
    เช็คชื่อหลัก กันไม่ให้ไปเพิ่มความเสี่ยงให้ session หลักที่ล่มง่ายอยู่แล้ว เงียบๆ ถ้ายังไม่ได้ตั้งค่า
    หรือส่งไม่สำเร็จ (ไม่ให้กระทบ flow หลักที่เรียกมา เช่น การสมัครสมาชิก)"""
    if not TG_BOT_TOKEN or not ADMIN_TG_CHAT_ID:
        return
    payload = {"chat_id": ADMIN_TG_CHAT_ID, "text": text}
    if parse_mode:
        payload["parse_mode"] = parse_mode
    if reply_markup:
        payload["reply_markup"] = reply_markup
    try:
        requests.post(f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage", json=payload, timeout=10)
    except Exception as e:
        print(f"[notify-admin] ส่งแจ้งเตือน Telegram ไม่สำเร็จ: {e}")


def _tg_answer_callback(callback_query_id, text):
    """ตอบรับปุ่มที่กด (เลิกค้าง 'loading' ที่ปุ่ม + โชว์ toast สั้นๆ ให้เห็นผลลัพธ์)"""
    try:
        requests.post(
            f"https://api.telegram.org/bot{TG_BOT_TOKEN}/answerCallbackQuery",
            json={"callback_query_id": callback_query_id, "text": (text or "")[:200]},
            timeout=10,
        )
    except Exception as e:
        print(f"[tg-bot] answerCallbackQuery ไม่สำเร็จ: {e}")


def _tg_edit_message(chat_id, message_id, text):
    """แก้ข้อความเดิมให้โชว์ผลลัพธ์ที่กดไป + ลบปุ่มออก กันกดซ้ำ (ไม่ส่ง reply_markup เปล่าๆ จะคงปุ่มเดิมไว้)"""
    try:
        requests.post(
            f"https://api.telegram.org/bot{TG_BOT_TOKEN}/editMessageText",
            json={
                "chat_id": chat_id,
                "message_id": message_id,
                "text": text,
                "parse_mode": "HTML",
                "reply_markup": {"inline_keyboard": []},
            },
            timeout=10,
        )
    except Exception as e:
        print(f"[tg-bot] editMessageText ไม่สำเร็จ: {e}")


def _handle_bot_update(upd):
    if os.environ.get("DUMP_BOT_INFO"):
        msg = upd.get("message") or {}
        if msg:
            chat = msg.get("chat") or {}
            frm = msg.get("from") or {}
            print(f"[bot-info] chat_id={chat.get('id')} จาก @{frm.get('username')} ({frm.get('first_name')}): {msg.get('text')!r}")

    cq = upd.get("callback_query")
    if not cq:
        return
    msg = cq.get("message") or {}
    chat_id = str((msg.get("chat") or {}).get("id") or "")
    if not ADMIN_TG_CHAT_ID or chat_id != str(ADMIN_TG_CHAT_ID):
        _tg_answer_callback(cq.get("id"), "ไม่มีสิทธิ์")
        return

    action, _, user_id_s = (cq.get("data") or "").partition(":")
    try:
        user_id = int(user_id_s)
    except ValueError:
        _tg_answer_callback(cq.get("id"), "ข้อมูลไม่ถูกต้อง")
        return

    if action == "approve":
        ok, display = approve_pending_user(user_id)
        result = f"✅ อนุมัติ {_tg_escape_html(display)} แล้ว" if ok else "ไม่พบคำขอนี้ (อาจถูกจัดการไปแล้ว)"
    elif action == "reject":
        ok, display = reject_pending_user(user_id)
        result = f"❌ ปฏิเสธ {_tg_escape_html(display)} แล้ว" if ok else "ไม่พบคำขอนี้ (อาจถูกจัดการไปแล้ว)"
    else:
        return

    _tg_answer_callback(cq.get("id"), re.sub("<[^>]+>", "", result))
    original_text = msg.get("text") or ""
    _tg_edit_message(chat_id, msg.get("message_id"), f"{original_text}\n\n{result}")


def telegram_bot_updates_loop():
    """ฟังบอทแจ้งเตือนแอดมินตลอด (long-poll getUpdates) — จัดการปุ่มอนุมัติ/ปฏิเสธที่กดจาก Telegram
    โดยตรง เปิด DUMP_BOT_INFO ชั่วคราวเพิ่มได้ถ้าต้องหา chat_id ใหม่ (เช่น เปลี่ยนแอดมิน) ไม่ต้องรันคนละ
    loop แยก เพราะ getUpdates ของบอทเดียวกันรันพร้อมกัน 2 ตัวไม่ได้ (แย่ง offset กัน)"""
    try:
        me = requests.get(f"https://api.telegram.org/bot{TG_BOT_TOKEN}/getMe", timeout=10).json()
        print(f"[tg-bot] บอทแจ้งเตือนแอดมิน: @{(me.get('result') or {}).get('username')}")
    except Exception as e:
        print(f"[tg-bot] getMe ไม่สำเร็จ: {e}")
    offset = None
    while True:
        try:
            params = {"timeout": 25, "allowed_updates": _json.dumps(["message", "callback_query"])}
            if offset is not None:
                params["offset"] = offset
            r = requests.get(f"https://api.telegram.org/bot{TG_BOT_TOKEN}/getUpdates", params=params, timeout=30).json()
            for upd in r.get("result", []):
                offset = upd["update_id"] + 1
                try:
                    _handle_bot_update(upd)
                except Exception as e:
                    print(f"[tg-bot] handle update error: {e}")
        except Exception as e:
            print(f"[tg-bot] getUpdates ไม่สำเร็จ: {e}")
            time.sleep(5)


def _check_late_checkins_once():
    now = datetime.now(timezone.utc)
    grace = timedelta(minutes=LATE_CHECKIN_GRACE_MINUTES)
    active_since = now - timedelta(days=LATE_CHECKIN_ACTIVE_DAYS)
    round_labels = get_current_shift_rounds(now)
    round_short_names = ("รอบที่ 1", "รอบที่ 2", "รอบที่ 3")

    payload = build_status_payload()

    with db(commit=True) as cur:
        cur.execute(
            "SELECT round_label, announced_at FROM round_status WHERE round_label = ANY(%s)",
            (list(round_labels),),
        )
        announced_map = {r["round_label"]: r["announced_at"] for r in cur.fetchall() if r["announced_at"]}

        newly_late = []
        for p in payload["people"]:
            since = datetime.fromisoformat(p["since"])
            if since < active_since:
                continue
            checkin = p.get("checkin")
            if not checkin:
                continue
            for key, round_label, short_name in zip(("round1", "round2", "round3"), round_labels, round_short_names):
                if checkin[key]["status"] != "red":
                    continue
                announced_at = announced_map.get(round_label)
                if not announced_at or (now - announced_at) < grace:
                    continue
                cur.execute(
                    "SELECT announced_at FROM late_checkin_notified WHERE user_id = %s AND round_label = %s",
                    (p["user_id"], round_label),
                )
                row = cur.fetchone()
                if row and row["announced_at"] == announced_at:
                    continue  # แจ้งไปแล้วสำหรับรอบนี้ (ของวันนี้) ไม่ต้องแจ้งซ้ำทุกรอบโพลล์
                newly_late.append((p["username"], short_name))
                cur.execute(
                    """
                    INSERT INTO late_checkin_notified (user_id, round_label, announced_at, notified_at)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (user_id, round_label) DO UPDATE
                        SET announced_at = EXCLUDED.announced_at, notified_at = EXCLUDED.notified_at
                    """,
                    (p["user_id"], round_label, announced_at, now),
                )

    if not newly_late:
        return
    lines = "\n".join(f"• <b>{_tg_escape_html(u)}</b> — {r}" for u, r in newly_late)
    text = (
        f"⏰ <b>ยังไม่เช็คชื่อเกิน {LATE_CHECKIN_GRACE_MINUTES:.0f} นาที</b> ({len(newly_late)} คน)\n"
        f"{_TG_DIVIDER}\n"
        f"{lines}\n"
        f"{_TG_DIVIDER}"
    )
    notify_admin_telegram(text, parse_mode="HTML")


def late_checkin_notify_loop():
    """ทุก LATE_CHECKIN_POLL_INTERVAL วิ ไล่ดูว่ามีใครเลยเวลาเช็คชื่อรอบปัจจุบันไปเกิน
    LATE_CHECKIN_GRACE_MINUTES นาทีแล้วยังไม่เช็ค (เฉพาะคนที่ยังมีความเคลื่อนไหวภายใน
    LATE_CHECKIN_ACTIVE_DAYS วัน กันแจ้งเตือนคนลาออก/หายไปนานแล้ว) ส่งแจ้งเตือนแอดมิน 1 ครั้งต่อ
    คนต่อรอบ (กันสแปมซ้ำด้วยตาราง late_checkin_notified)"""
    while True:
        time.sleep(LATE_CHECKIN_POLL_INTERVAL)
        try:
            _check_late_checkins_once()
        except Exception as e:
            print(f"[late-checkin-notify] error: {e}")


def _comparison_signature(payload):
    """ตัด duration_seconds/total_today_seconds ออกก่อนเทียบว่า snapshot เปลี่ยนจริงไหม — สองค่านี้
    ขยับทุกวินาทีสำหรับใครก็ตามที่ออกจากที่นั่งอยู่ (เวลานับต่อ) ทั้งที่ไม่มีอะไรเปลี่ยนจริง ถ้าเทียบ
    payload ทั้งก้อนตรงๆ จะเห็นว่า 'เปลี่ยน' แทบทุกรอบ ทำให้ broadcast payload ~150KB ให้ทุกคนที่เปิด
    หน้าอยู่ทุก SNAPSHOT_INTERVAL วินาทีโดยไม่จำเป็น (หน้าเว็บนับเวลาถอยหลัง/เดินหน้าเองอยู่แล้วฝั่ง
    client ไม่ต้องรอ server ส่งมาใหม่) — egress พุ่งเพราะจุดนี้มาแล้ว"""
    def strip(p):
        pc = dict(p)
        pc.pop("duration_seconds", None)
        pc.pop("total_today_seconds", None)
        return pc
    sig = dict(payload)
    sig["people"] = [strip(p) for p in payload.get("people", [])]
    return sig


def snapshot_updater():
    global _snapshot_version
    while True:
        try:
            # สร้างเฉพาะกะที่มีคนเปิดดูอยู่จริง (None = โหมดอัตโนมัติ สร้างเสมอ)
            with _subs_lock:
                keys = {None} | {k for k, n in _subs.items() if n > 0}

            results = {}
            sigs = {}
            with db() as cur:
                for key in keys:
                    payload = _build_status_payload(cur, key)
                    results[key] = _json.dumps(payload, ensure_ascii=False, default=str)
                    sigs[key] = _json.dumps(
                        _comparison_signature(payload), ensure_ascii=False, default=str, sort_keys=True
                    )

            with _snapshot_cv:
                changed = any(_snapshot_sig_cache.get(k) != v for k, v in sigs.items())
                _snapshot_cache.update(results)
                _snapshot_sig_cache.update(sigs)
                if changed:
                    _snapshot_version += 1
                    _snapshot_cv.notify_all()
        except Exception as e:
            print(f"snapshot error: {e}")

        # ปกติรอ SNAPSHOT_INTERVAL วินาที แต่ถ้ามีข้อความใหม่เข้ามาจะตื่นทันที
        _wake_event.wait(timeout=SNAPSHOT_INTERVAL)
        _wake_event.clear()


@app.route("/api/stream")
@app.route("/api/preview-stream")
def api_stream():
    shift_override = request.args.get("shift")
    if shift_override not in ("เช้า", "ดึก"):
        shift_override = None

    # อ่าน request ตรงนี้ (ก่อนเข้า generator) เพราะใน generator ไม่มี request context แล้ว
    viewer_id = request.args.get("vid", "")
    if not _VIEWER_ID_RE.fullmatch(viewer_id):
        viewer_id = "c-" + os.urandom(8).hex()  # ไม่มีรหัสที่ใช้ได้ = นับเป็น 1 คนต่อ 1 การเชื่อมต่อ
    viewer_username = session.get("username")
    viewer_display_name = session.get("display_name")

    # payload ~150KB ต่อคนต่อครั้ง ส่งดิบๆ ให้คนเปิดหน้าค้างไว้หลายสิบคนพร้อมกันคือ egress พุ่งทันที
    # gzip ผ่าน stream ได้เพราะ SSE เป็น text stream อยู่แล้ว ใช้ Z_SYNC_FLUSH ทุก chunk กันฝั่งรับ
    # ต้องรอจนจบ stream ถึงจะ decode ได้ (เราไม่มีวัน "จบ" stream นี้จนกว่าจะตัดการเชื่อมต่อ)
    use_gzip = "gzip" in request.headers.get("Accept-Encoding", "")

    def event_stream():
        compressor = zlib.compressobj(6, zlib.DEFLATED, 16 + zlib.MAX_WBITS) if use_gzip else None

        def emit(text):
            data = text.encode("utf-8")
            return compressor.compress(data) + compressor.flush(zlib.Z_SYNC_FLUSH) if compressor else data

        with _subs_lock:
            _subs[shift_override] += 1
        _viewer_join(viewer_id, viewer_username, viewer_display_name)
        request_refresh()  # สร้าง payload ของกะนี้ทันทีถ้ายังไม่มีใน cache

        last_version = -1
        last_viewers_version = -1
        last_payload = None
        try:
            while True:
                with _snapshot_cv:
                    have_new = _snapshot_cv.wait_for(
                        lambda: _snapshot_version != last_version
                        or _viewers_version != last_viewers_version,
                        timeout=15,
                    )
                    last_version = _snapshot_version
                    payload_str = _snapshot_cache.get(shift_override)
                    viewers_changed = _viewers_version != last_viewers_version
                    last_viewers_version = _viewers_version
                    viewer_count = len(_viewers)

                if viewers_changed:
                    yield emit(f"event: viewers\ndata: {viewer_count}\n\n")
                if payload_str is not None and payload_str != last_payload:
                    yield emit(f"data: {payload_str}\n\n")
                    last_payload = payload_str
                elif not have_new:
                    yield emit(": keepalive\n\n")  # กัน proxy ตัดการเชื่อมต่อตอนไม่มีความเคลื่อนไหว
        finally:
            _viewer_leave(viewer_id)
            with _subs_lock:
                _subs[shift_override] = max(0, _subs[shift_override] - 1)

    headers = {
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
        "Connection": "keep-alive",
    }
    if use_gzip:
        headers["Content-Encoding"] = "gzip"
    return Response(event_stream(), mimetype="text/event-stream", headers=headers)


def run_flask():
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False, threaded=True)


# ===== จุดเริ่มโปรแกรม =====

if __name__ == "__main__":
    init_db()

    # รันครั้งเดียว — สร้าง/บังคับรีเซ็ตบัญชีแอดมินใน dashboard_users ให้ตรงกับที่ตั้งไว้
    # (ใช้ตอน bootstrap อัตโนมัติจาก DASH_USER/DASH_PASS ไม่ติด หรือรหัสผ่านไม่ตรงกับที่คาดไว้)
    # ตั้งค่า BOOTSTRAP_ADMIN=<username>|<password> แล้วปิดกลับหลังรันเสร็จ
    if os.environ.get("BOOTSTRAP_ADMIN"):
        try:
            _bu, _bp = os.environ["BOOTSTRAP_ADMIN"].split("|", 1)
        except Exception as e:
            print(f"[bootstrap-admin] รูปแบบ BOOTSTRAP_ADMIN ผิด (ต้องเป็น <username>|<password>): {e}")
        else:
            with db(commit=True) as cur:
                cur.execute(
                    """
                    INSERT INTO dashboard_users (username, password_hash, display_name, status, is_admin)
                    VALUES (%s, %s, %s, 'approved', TRUE)
                    ON CONFLICT (username) DO UPDATE
                        SET password_hash = EXCLUDED.password_hash, status = 'approved', is_admin = TRUE
                    """,
                    (_bu, generate_password_hash(_bp), "แอดมิน"),
                )
            print(f"[bootstrap-admin] สร้าง/อัปเดตบัญชีแอดมินแล้ว: {_bu}")

    flask_thread = threading.Thread(target=run_flask, daemon=True)
    flask_thread.start()
    print("API พร้อมใช้งานที่ http://localhost:5000/api/status")
    print(f"แสดงเฉพาะคนที่มีความเคลื่อนไหวภายใน {ACTIVE_DAYS} วันล่าสุด (ปรับที่ ACTIVE_DAYS)")
    if DASH_USER:
        print("เปิดใช้ล็อกอินเข้าแดชบอร์ดแล้ว")
    else:
        print("แดชบอร์ดเปิดให้เข้าดูได้เลย (ตั้ง DASH_USER/DASH_PASS ถ้าต้องการจำกัดสิทธิ์)")

    # background thread สร้าง snapshot สำหรับ SSE (query database ตัวเดียว)
    snapshot_thread = threading.Thread(target=snapshot_updater, daemon=True)
    snapshot_thread.start()

    if JED89_SCHEDULE_API_KEY:
        jed89_sync_thread = threading.Thread(target=jed89_schedule_sync_loop, daemon=True)
        jed89_sync_thread.start()
        print(f"ดึงตารางกะจาก ops.jed89.com อัตโนมัติทุก {JED89_SYNC_INTERVAL:.0f} วินาที")

    if WATCHDOG_RESTART_HOURS > 0:
        watchdog_thread = threading.Thread(target=restart_watchdog, daemon=True)
        watchdog_thread.start()
        print(f"ตั้งรีสตาร์ทตัวเองอัตโนมัติทุก {WATCHDOG_RESTART_HOURS} ชม. (กันบอทค้างเงียบ) — ปิดได้ด้วย WATCHDOG_RESTART_HOURS=0")

    if TG_BOT_TOKEN:
        tg_bot_thread = threading.Thread(target=telegram_bot_updates_loop, daemon=True)
        tg_bot_thread.start()
        print("[tg-bot] กำลังฟังบอทแจ้งเตือนแอดมิน (ปุ่มอนุมัติ/ปฏิเสธ) — เปิด DUMP_BOT_INFO เพิ่มได้ถ้าต้องหา chat_id ใหม่")

    if TG_BOT_TOKEN and ADMIN_TG_CHAT_ID:
        late_checkin_thread = threading.Thread(target=late_checkin_notify_loop, daemon=True)
        late_checkin_thread.start()
        print(f"แจ้งเตือนแอดมินถ้ามีคนไม่เช็คชื่อเกิน {LATE_CHECKIN_GRACE_MINUTES:.0f} นาที ทุก {LATE_CHECKIN_POLL_INTERVAL:.0f} วินาที")

    print("กำลังฟังข้อความใหม่จากกลุ่ม Telegram... (กด Ctrl+C เพื่อหยุด)")
    with client:
        if checkin_group_id:
            client.loop.create_task(pinned_announcement_poll_loop())
            print(f"โพลล์ข้อความปักหมุดในกลุ่มเช็คชื่อทุก {PINNED_POLL_INTERVAL:.0f} วินาที (สำรองกัน event ประกาศรอบหลุด)")

        if os.environ.get("DUMP_DIALOGS_ON_START"):
            async def _dump_dialogs_once():
                """รันครั้งเดียวตอนบอทเริ่ม — เช็คว่าบัญชี TG_SESSION อยู่ในแชทไหนบ้าง (ลง log)
                รันเป็น task บน loop เดียวกับที่ client ใช้อยู่แล้วโดยตรง ไม่ข้าม thread กัน
                ปัญหาเรียกจาก Flask thread ผ่าน run_coroutine_threadsafe แล้วค้าง"""
                try:
                    dialogs = await client.get_dialogs()
                    print(f"[dialogs] บัญชีนี้อยู่ใน {len(dialogs)} แชท/กลุ่ม/ช่อง:")
                    for d in dialogs:
                        kind = "กลุ่ม" if d.is_group else ("ช่อง" if d.is_channel else "แชทส่วนตัว")
                        print(f"[dialogs]   id={d.id}\t{kind}\t{d.name}")
                except Exception as e:
                    print(f"[dialogs] error: {type(e).__name__}: {e}")
            client.loop.create_task(_dump_dialogs_once())

        if os.environ.get("BACKFILL_CHECKIN_NAMES") and checkin_group_id:
            async def _backfill_checkin_names():
                """รันครั้งเดียว — ไล่ข้อความย้อนหลังในกลุ่มเช็คชื่อ แล้วเก็บชื่อ (จาก Telegram first_name
                ของผู้ส่งเอง) ของทุกคนที่ยังไม่มีแถวใน current_status เลย ย้อนช่องโหว่เดิมที่พึ่ง extract_user_ref
                (พึ่งข้อความยืนยันจากบอทอีกตัวที่ไม่เคยตอบกลับในกลุ่มนี้จริงๆ) ทำให้คนที่เช็คชื่ออย่างเดียวไม่เคย
                กดปุ่มสถานะหายไปจากแดชบอร์ด 35-70% ของแต่ละรอบ — ตั้งค่า BACKFILL_CHECKIN_NAMES=<จำนวนข้อความ>
                (หรือ 1 = ค่าเริ่มต้น 6000) แล้วปิดกลับหลังรันเสร็จ"""
                try:
                    msg_limit = int(os.environ.get("BACKFILL_CHECKIN_NAMES") or 0)
                except ValueError:
                    msg_limit = 0
                if msg_limit <= 1:
                    msg_limit = 6000
                seen, backfilled, skipped_bot, skipped_excluded = set(), 0, 0, 0
                try:
                    async for msg in client.iter_messages(checkin_group_id, limit=msg_limit):
                        sid = msg.sender_id
                        if sid is None or sid in seen:
                            continue
                        seen.add(sid)
                        try:
                            sender = await msg.get_sender()
                        except Exception:
                            continue
                        if getattr(sender, "bot", False):
                            skipped_bot += 1
                            continue
                        display_name = (getattr(sender, "first_name", "") or "").strip()
                        if not display_name or EXCLUDED_SUFFIX_RE.search(display_name):
                            skipped_excluded += 1
                            print(f"[backfill-names] skip uid={sid} name={display_name!r}")
                            continue
                        await asyncio.to_thread(ensure_known_user, display_name, str(sid), msg.date)
                        backfilled += 1
                except Exception as e:
                    print(f"[backfill-names] iter_messages error: {type(e).__name__}: {e}")
                print(f"[backfill-names] เสร็จแล้ว — เจอผู้ส่งไม่ซ้ำ {len(seen)} คน, "
                      f"เรียก ensure_known_user {backfilled} ครั้ง, ข้ามเพราะเป็นบอท {skipped_bot}, "
                      f"ข้ามเพราะชื่อ/suffix ไม่ผ่าน {skipped_excluded}")
            client.loop.create_task(_backfill_checkin_names())

        if os.environ.get("DUMP_RECENT_CHECKIN_MSGS") and checkin_group_id:
            async def _dump_recent_checkin_msgs():
                """รันครั้งเดียว — หาว่าทำไมประกาศรอบที่ 3 วันนี้ไม่ถูกตรวจจับ: ไล่ดูข้อความล่าสุดในกลุ่ม
                เช็คชื่อ ไม่สนว่าส่งโดยใคร เพื่อดูว่ามีข้อความที่ detect_round_label ควรจับได้ไหม"""
                try:
                    n = int(os.environ.get("DUMP_RECENT_CHECKIN_MSGS") or 40)
                except ValueError:
                    n = 40
                try:
                    async for msg in client.iter_messages(checkin_group_id, limit=n):
                        raw = msg.raw_text or msg.text or ""
                        if not raw.strip():
                            continue
                        label = detect_round_label(raw, msg.edit_date or msg.date)
                        print(f"[dump-msgs] date={msg.date} edit={msg.edit_date} sender={msg.sender_id} "
                              f"detect={label!r} text={raw[:200]!r}")
                except Exception as e:
                    print(f"[dump-msgs] error: {type(e).__name__}: {e}")
            client.loop.create_task(_dump_recent_checkin_msgs())

        if os.environ.get("DUMP_CHECKIN_GAP") and checkin_group_id:
            async def _dump_checkin_gap():
                """รันครั้งเดียว (อ่านอย่างเดียว ไม่เขียน DB) — เช็คว่าช่วงที่บอทต่อ Telegram ไม่ติด
                กระทบรอบเช็คชื่อ (กลุ่มเช็คชื่อ TG_GROUP_ID_CHECKIN) ไหม: ไล่ข้อความจริงในกลุ่มช่วงนั้น
                แยกเป็นข้อความประกาศรอบ กับข้อความที่น่าจะเป็นการเช็คชื่อ (รูป/แคปชั่น ไม่ใช่บอท ไม่ใช่คำสั่ง)
                แล้วเทียบกับ checkin_log ของแต่ละคนว่ามีแถวในรอบ/เวลาใกล้เคียงอยู่แล้วหรือยัง
                ตั้งค่า DUMP_CHECKIN_GAP=<start_iso>,<end_iso> (UTC) แล้วปิดกลับหลังรันเสร็จ"""
                try:
                    start_s, end_s = os.environ["DUMP_CHECKIN_GAP"].split(",")
                    start_dt = datetime.fromisoformat(start_s.strip()).replace(tzinfo=timezone.utc)
                    end_dt = datetime.fromisoformat(end_s.strip()).replace(tzinfo=timezone.utc)
                except Exception as e:
                    print(f"[dump-checkin-gap] รูปแบบ DUMP_CHECKIN_GAP ผิด (ต้องเป็น start,end แบบ ISO): {e}")
                    return

                def _round_rows():
                    with db() as cur:
                        cur.execute("SELECT round_label, announced_at FROM round_status ORDER BY announced_at DESC")
                        return cur.fetchall()

                def _checkin_rows(uid):
                    with db() as cur:
                        cur.execute(
                            "SELECT round_label, checked_at FROM checkin_log WHERE user_id=%s ORDER BY checked_at DESC LIMIT 5",
                            (uid,),
                        )
                        return cur.fetchall()

                rows = await asyncio.to_thread(_round_rows)
                print(f"[dump-checkin-gap] round_status ปัจจุบันทั้งหมด:")
                for r in rows:
                    print(f"[dump-checkin-gap]   {r['round_label']} -> ประกาศล่าสุด {r['announced_at']}")

                announcements, candidates, skipped = 0, 0, 0
                try:
                    async for msg in client.iter_messages(checkin_group_id, offset_date=end_dt + timedelta(minutes=2)):
                        when = msg.edit_date or msg.date
                        if when is None:
                            continue
                        if when.tzinfo is None:
                            when = when.replace(tzinfo=timezone.utc)
                        if when > end_dt:
                            continue
                        if when < start_dt:
                            break

                        raw = msg.raw_text or msg.text or ""
                        label = detect_round_label(raw, when)
                        if label:
                            announcements += 1
                            print(f"[dump-checkin-gap] *** ข้อความประกาศรอบ *** {when} detect={label!r} text={raw[:150]!r}")
                            continue

                        has_photo = bool(msg.photo or msg.media)
                        if not has_photo and not raw.strip():
                            continue  # ข้อความเปล่าไม่มีรูปด้วย ไม่ใช่การเช็คชื่อแน่ๆ
                        if raw.startswith("/"):
                            skipped += 1
                            continue
                        if not has_photo and len(raw) > CHECKIN_MAX_LEN:
                            skipped += 1
                            continue
                        try:
                            sender = await msg.get_sender()
                            if getattr(sender, "bot", False):
                                skipped += 1
                                continue
                        except Exception:
                            sender = None

                        candidates += 1
                        uid = str(msg.sender_id)
                        name = (getattr(sender, "first_name", "") or "") if sender else ""
                        existing = await asyncio.to_thread(_checkin_rows, uid)
                        existing_str = "; ".join(f"{e['round_label']}@{e['checked_at']}" for e in existing) or "(ไม่มีประวัติเลย)"
                        print(f"[dump-checkin-gap] เช็คชื่อ? {when} user_id={uid} name={name!r} "
                              f"has_photo={has_photo} checkin_log เดิม: {existing_str}")
                except Exception as e:
                    print(f"[dump-checkin-gap] error: {type(e).__name__}: {e}")
                print(f"[dump-checkin-gap] เสร็จแล้ว ({start_dt} ถึง {end_dt}) — ข้อความประกาศรอบ {announcements} รายการ, "
                      f"น่าจะเป็นการเช็คชื่อ {candidates} รายการ, ข้ามเพราะไม่เข้าเงื่อนไข {skipped} รายการ")
            client.loop.create_task(_dump_checkin_gap())

        if os.environ.get("BACKFILL_CHECKIN_GAP") and checkin_group_id:
            async def _backfill_checkin_gap():
                """รันครั้งเดียว (เขียน DB จริง) — คู่กับ DUMP_CHECKIN_GAP ด้านบน: ไล่ข้อความจริงในกลุ่ม
                เช็คชื่อช่วงที่บอทต่อ Telegram ไม่ติด (เจอจริง 23 ธ.ค. 2026 11:11-11:26 UTC จาก
                AuthKeyDuplicatedError — พลาดเช็คชื่อรอบที่ 3 ไปเกินร้อยคน) แล้วเรียก save_checkin()
                ตัวเดียวกับที่ live handler ใช้ปกติให้กับทุกข้อความที่น่าจะเป็นการเช็คชื่อจริง (เลือกรอบจาก
                round_status ที่ประกาศล่าสุด ณ เวลาข้อความนั้นเอง ไม่ได้เดาว่าเป็นรอบที่เท่าไหร่) ปลอดภัย
                จากการกู้ซ้ำซ้อน เพราะ save_checkin() UPSERT ด้วย ON CONFLICT (user_id, round_label) อยู่แล้ว
                ตั้งค่า BACKFILL_CHECKIN_GAP=<start_iso>,<end_iso> (UTC) แล้วปิดกลับหลังรันเสร็จ"""
                try:
                    start_s, end_s = os.environ["BACKFILL_CHECKIN_GAP"].split(",")
                    start_dt = datetime.fromisoformat(start_s.strip()).replace(tzinfo=timezone.utc)
                    end_dt = datetime.fromisoformat(end_s.strip()).replace(tzinfo=timezone.utc)
                except Exception as e:
                    print(f"[backfill-checkin-gap] รูปแบบ BACKFILL_CHECKIN_GAP ผิด (ต้องเป็น start,end แบบ ISO): {e}")
                    return

                def _round_and_exists(uid, now):
                    period_start = get_period_start(now)
                    with db() as cur:
                        cur.execute(
                            "SELECT round_label FROM round_status WHERE announced_at >= %s "
                            "ORDER BY announced_at DESC LIMIT 1",
                            (period_start,),
                        )
                        row = cur.fetchone()
                        if not row:
                            return None, False
                        current_round = row["round_label"]
                        cur.execute(
                            "SELECT 1 FROM checkin_log WHERE user_id=%s AND round_label=%s",
                            (uid, current_round),
                        )
                        return current_round, bool(cur.fetchone())

                found = applied = 0
                try:
                    async for msg in client.iter_messages(checkin_group_id, offset_date=end_dt + timedelta(minutes=2)):
                        when = msg.edit_date or msg.date
                        if when is None:
                            continue
                        if when.tzinfo is None:
                            when = when.replace(tzinfo=timezone.utc)
                        if when > end_dt:
                            continue
                        if when < start_dt:
                            break

                        raw = msg.raw_text or msg.text or ""
                        if detect_round_label(raw, when):
                            continue  # ข้อความประกาศรอบ ไม่ใช่การเช็คชื่อ

                        has_photo = bool(msg.photo or msg.media)
                        if not has_photo and not raw.strip():
                            continue
                        if raw.startswith("/"):
                            continue
                        if not has_photo and len(raw) > CHECKIN_MAX_LEN:
                            continue
                        try:
                            sender = await msg.get_sender()
                            if getattr(sender, "bot", False):
                                continue
                        except Exception:
                            sender = None

                        found += 1
                        uid = str(msg.sender_id)
                        display_name = (getattr(sender, "first_name", "") or "") if sender else ""
                        if display_name and not EXCLUDED_SUFFIX_RE.search(display_name):
                            await asyncio.to_thread(ensure_known_user, display_name, uid, when)

                        current_round, already = await asyncio.to_thread(_round_and_exists, uid, when)
                        await asyncio.to_thread(save_checkin, uid, when)
                        if not already:
                            applied += 1
                        print(f"[backfill-checkin-gap] {when} user_id={uid} name={display_name!r} "
                              f"-> {current_round} ({'กู้คืนแล้ว' if not already else 'มีอยู่แล้ว'})")
                except Exception as e:
                    print(f"[backfill-checkin-gap] error: {type(e).__name__}: {e}")
                request_refresh()
                print(f"[backfill-checkin-gap] เสร็จแล้ว ({start_dt} ถึง {end_dt}) — เจอข้อความที่น่าจะเป็นการเช็คชื่อ "
                      f"{found} รายการ, กู้คืนเข้า DB {applied} รายการ")
            client.loop.create_task(_backfill_checkin_gap())

        if os.environ.get("BACKFILL_STATUS_GAP") and group_id:
            async def _backfill_status_gap():
                """รันครั้งเดียว — กู้ข้อความยืนยันสถานะ (กลุ่มหลัก TG_GROUP_ID: กดไปไหน/กลับที่นั่ง) ที่หลุด
                ไปตอนบอทต่อ Telegram ไม่ติดช่วงหนึ่ง (เราไม่ได้เปิด catch_up ตอน connect ใหม่ ข้อความที่พลาด
                ไปเลยไม่ถูกเล่นซ้ำเองอัตโนมัติ) มาใส่ status_log/current_status ย้อนหลัง โดยไล่ประวัติข้อความ
                จริงจาก Telegram (ข้อความยืนยันยังอยู่ที่นั่นเสมอ ต่อให้ตอนนั้นบอทไม่ได้ต่ออยู่ก็ตาม)
                ตั้งค่า BACKFILL_STATUS_GAP=<start_iso>,<end_iso> (เวลา UTC ไม่ใส่ timezone เช่น
                2026-12-14T15:35:00,2026-12-14T16:19:00) แล้วปิดกลับหลังรันเสร็จ
                กันเขียนทับสถานะจริงที่ใหม่กว่า: UPDATE current_status เฉพาะตอนเวลาที่กู้มาใหม่กว่าเท่านั้น
                กันกู้ซ้ำซ้อน: เช็ค status_log (user_id, timestamp, activity) ที่ตรงกันเป๊ะก่อนเขียนทุกครั้ง"""
                try:
                    start_s, end_s = os.environ["BACKFILL_STATUS_GAP"].split(",")
                    start_dt = datetime.fromisoformat(start_s.strip()).replace(tzinfo=timezone.utc)
                    end_dt = datetime.fromisoformat(end_s.strip()).replace(tzinfo=timezone.utc)
                except Exception as e:
                    print(f"[backfill-status-gap] รูปแบบ BACKFILL_STATUS_GAP ผิด (ต้องเป็น start,end แบบ ISO): {e}")
                    return

                def _apply(data, when):
                    with db(commit=True) as cur:
                        cur.execute(
                            "SELECT 1 FROM status_log WHERE user_id=%s AND timestamp=%s AND activity=%s",
                            (data["user_id"], when, data["activity"]),
                        )
                        if cur.fetchone():
                            return "ซ้ำเดิม (ข้าม)"
                        cur.execute(
                            "INSERT INTO status_log (user_id, username, activity, timestamp, raw_text) VALUES (%s, %s, %s, %s, %s)",
                            (data["user_id"], data["username"], data["activity"], when, data["raw"]),
                        )
                        cur.execute(
                            """
                            INSERT INTO current_status (user_id, username, status, since)
                            VALUES (%s, %s, %s, %s)
                            ON CONFLICT (user_id) DO UPDATE SET
                                username = EXCLUDED.username,
                                status = EXCLUDED.status,
                                since = EXCLUDED.since
                            WHERE EXCLUDED.since > current_status.since
                            """,
                            (data["user_id"], data["username"], data["activity"], when),
                        )
                        return "กู้คืนแล้ว"

                found = applied = 0
                try:
                    async for msg in client.iter_messages(group_id, offset_date=end_dt + timedelta(minutes=2)):
                        when = msg.edit_date or msg.date
                        if when is None:
                            continue
                        if when.tzinfo is None:
                            when = when.replace(tzinfo=timezone.utc)
                        if when > end_dt:
                            continue
                        if when < start_dt:
                            break
                        text = msg.raw_text or msg.text or ""
                        if not text:
                            continue
                        data = parse_message(text)
                        if not data:
                            continue
                        found += 1
                        result = await asyncio.to_thread(_apply, data, when)
                        if result == "กู้คืนแล้ว":
                            applied += 1
                        print(f"[backfill-status-gap] {when} {data['username']} -> {data['activity']} ({result})")
                except Exception as e:
                    print(f"[backfill-status-gap] error: {type(e).__name__}: {e}")
                request_refresh()
                print(f"[backfill-status-gap] เสร็จแล้ว ({start_dt} ถึง {end_dt}) — เจอข้อความยืนยันที่ parse ได้ {found} รายการ, กู้คืนเข้า DB {applied} รายการ")
            client.loop.create_task(_backfill_status_gap())

        if os.environ.get("FIX_ROUND_ANNOUNCED_AT"):
            async def _fix_round_announced_at():
                """รันครั้งเดียว — round_status.announced_at ปกติขยับไปข้างหน้าได้ทางเดียว (save_round_announcement
                กันไม่ให้ค่าเก่ากว่าทับค่าใหม่กว่า) แต่ถ้าแอดมินแก้ไขข้อความประกาศเดิมซ้ำ (เช่นรอบเดียวกัน ไม่ใช่
                รอบใหม่จริง) เวลาจะถูกดันไปข้างหน้าทั้งที่ไม่ควร ทำให้คนที่เช็คชื่อไปแล้วถูกต้องในช่วงก่อนหน้า
                (checked_at < announced_at ใหม่) กลายเป็น "แดง" บนแดชบอร์ดทั้งที่ checkin_log ของเขาถูกต้องอยู่แล้ว
                (ยืนยันเกิดจริง 15 ธ.ค. 2026: กะเช้ารอบที่ 1 ประกาศจริงครั้งเดียวตอน 09:03 แต่ข้อความเดิมถูกแก้ไข/
                ตรวจพบซ้ำตอน 09:38 ดันเวลาไปข้างหน้า ทำให้คนที่เช็คชื่อ 09:03-09:38 (70+ คน) ขึ้นแดงหมด)
                เครื่องมือนี้เซ็ต announced_at ตรงๆ ไม่มีเงื่อนไขกันเวลาถอยหลัง เพราะเป็นการแก้ไขค่าผิดโดยเจตนา
                ตั้งค่า FIX_ROUND_ANNOUNCED_AT=<key>|<iso_time> โดย key คือ เช้า1/เช้า2/เช้า3/ดึก1/ดึก2/ดึก3
                แล้วปิดกลับหลังรันเสร็จ"""
                key_map = {
                    "เช้า1": ROUND_LABELS[0], "เช้า2": ROUND_LABELS[1], "เช้า3": ROUND_LABELS[2],
                    "ดึก1": ROUND_LABELS[3], "ดึก2": ROUND_LABELS[4], "ดึก3": ROUND_LABELS[5],
                }
                try:
                    key, iso_time = os.environ["FIX_ROUND_ANNOUNCED_AT"].split("|")
                    round_label = key_map[key.strip()]
                    new_dt = datetime.fromisoformat(iso_time.strip()).replace(tzinfo=timezone.utc)
                except Exception as e:
                    print(f"[fix-round-announced-at] รูปแบบ FIX_ROUND_ANNOUNCED_AT ผิด "
                          f"(ต้องเป็น <เช้า1/เช้า2/เช้า3/ดึก1/ดึก2/ดึก3>|<iso_time>): {e}")
                    return

                # เอา message_id ของข้อความที่ปักหมุดอยู่ตอนนี้มาเก็บเป็น source_message_id ด้วย
                # ไม่งั้น pinned-poll จะไม่รู้ว่าข้อความนี้ถูกจัดการแล้ว แล้วดันเวลากลับไปข้างหน้าเหมือนเดิม
                pinned_msg_id = None
                try:
                    if checkin_group_id:
                        async for m in client.iter_messages(
                            checkin_group_id, limit=1, filter=InputMessagesFilterPinned()
                        ):
                            pinned_msg_id = m.id
                            break
                except Exception:
                    pass

                def _apply():
                    with db(commit=True) as cur:
                        cur.execute("SELECT announced_at FROM round_status WHERE round_label=%s", (round_label,))
                        row = cur.fetchone()
                        before = row["announced_at"] if row else None
                        cur.execute(
                            """
                            INSERT INTO round_status (round_label, announced_at, source_message_id) VALUES (%s, %s, %s)
                            ON CONFLICT (round_label) DO UPDATE
                                SET announced_at = EXCLUDED.announced_at,
                                    source_message_id = EXCLUDED.source_message_id
                            """,
                            (round_label, new_dt, pinned_msg_id),
                        )
                        return before

                before = await asyncio.to_thread(_apply)
                request_refresh()
                print(f"[fix-round-announced-at] {round_label}: announced_at {before} -> {new_dt} "
                      f"(source_message_id -> {pinned_msg_id})")
            client.loop.create_task(_fix_round_announced_at())

        if os.environ.get("DUMP_ACTIVE_SESSIONS"):
            async def _dump_active_sessions():
                """อ่านอย่างเดียว — ไล่ดูว่ามี session อื่นล็อกอินบัญชีเดียวกับบอทอยู่ไหม (เผื่อเป็นสาเหตุที่
                เจอ AuthKeyDuplicatedError วันที่ 15 ธ.ค. 2026 — session ถูกใช้จาก 2 IP พร้อมกัน)"""
                from telethon.tl.functions.account import GetAuthorizationsRequest
                try:
                    result = await client(GetAuthorizationsRequest())
                    print(f"[active-sessions] พบทั้งหมด {len(result.authorizations)} session")
                    for a in result.authorizations:
                        print(
                            f"[active-sessions] current={a.current} device={a.device_model!r} "
                            f"platform={a.platform} app={a.app_name} {a.app_version} "
                            f"ip={a.ip} ประเทศ={a.country} สร้างเมื่อ={a.date_created} "
                            f"ใช้งานล่าสุด={a.date_active}"
                        )
                except Exception as e:
                    print(f"[active-sessions] error: {type(e).__name__}: {e}")
            client.loop.create_task(_dump_active_sessions())

        if os.environ.get("KICK_OTHER_SESSIONS"):
            async def _kick_other_sessions():
                """ตัดการเชื่อมต่อ session อื่นทั้งหมดที่ล็อกอินบัญชีเดียวกับบอทอยู่ ยกเว้น session
                ปัจจุบันที่บอทใช้งานอยู่ — ใช้ครั้งเดียวหลังพบว่ามีเครื่องอื่นรันโค้ดเดียวกันนี้แล้วใช้
                TG_SESSION ซ้อนกัน จนเกิด AuthKeyDuplicatedError เมื่อ 15 ธ.ค. 2026 ไม่กระทบ session
                ปัจจุบันที่กำลังรันอยู่นี้เลย (ข้าม current ไว้เสมอ)"""
                from telethon.tl.functions.account import GetAuthorizationsRequest, ResetAuthorizationRequest
                try:
                    result = await client(GetAuthorizationsRequest())
                    kicked = 0
                    for a in result.authorizations:
                        if a.current:
                            continue
                        try:
                            await client(ResetAuthorizationRequest(hash=a.hash))
                            kicked += 1
                            print(f"[kick-other-sessions] เตะ device={a.device_model!r} app={a.app_name} "
                                  f"ประเทศ={a.country} ออกแล้ว")
                        except Exception as e:
                            print(f"[kick-other-sessions] เตะ device={a.device_model!r} ไม่สำเร็จ: "
                                  f"{type(e).__name__}: {e}")
                    print(f"[kick-other-sessions] เสร็จสิ้น เตะออกทั้งหมด {kicked} session")
                except Exception as e:
                    print(f"[kick-other-sessions] error: {type(e).__name__}: {e}")
            client.loop.create_task(_kick_other_sessions())
        client.run_until_disconnected()

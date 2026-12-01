import asyncio
import datetime
import json
import os
import sqlite3
import urllib.error
import urllib.request
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

from fastapi import FastAPI, Form, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, RedirectResponse
from pydantic import BaseModel, Field

TZ = ZoneInfo("Asia/Bangkok")
DB_PATH = os.getenv("DB_PATH", "stock.db")
LINE_CHANNEL_ACCESS_TOKEN = os.getenv(
    "LINE_CHANNEL_ACCESS_TOKEN", "d4whG+qumfe348XBLrgNYAk+Cxi3BC5GLIjjT5szLvTI1cjPIS3kaFbg+LY8HSJbsqPCqt7R4e7E7UFI0g4R9KbAc6CRMoiGsg7EtE74LEhT+15dmegFBqCCdqNRXDLYkRHXLBCTuWqRRBvpWRnBrgdB04t89/1O/w1cDnyilFU="
)
LINE_TARGET_ID = os.getenv("LINE_TARGET_ID", "Ubfeca6d3fbc43508857d673bee90e58")

ALERT_HOUR = 6
ALERT_MINUTE = 0
CHECK_INTERVAL_SECONDS = 20

last_sent_date: Optional[str] = None
scheduler_task: Optional[asyncio.Task] = None


def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    conn = get_conn()
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS items (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                sku TEXT UNIQUE NOT NULL,
                name TEXT NOT NULL,
                balance REAL NOT NULL DEFAULT 0,
                expiry_date TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS lots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                sku TEXT NOT NULL,
                lot_label TEXT NOT NULL DEFAULT 'ของเดิม',
                expiry_date TEXT NOT NULL,
                balance REAL NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS movements (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                sku TEXT NOT NULL,
                item_name TEXT NOT NULL,
                action_type TEXT NOT NULL,
                lot_source TEXT NOT NULL,
                qty REAL NOT NULL,
                expiry_date TEXT,
                requester TEXT NOT NULL DEFAULT '-',
                checker TEXT NOT NULL DEFAULT '-',
                note TEXT DEFAULT '',
                created_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS daily_checks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                check_date TEXT NOT NULL,
                sku TEXT NOT NULL,
                item_name TEXT NOT NULL,
                system_balance REAL NOT NULL DEFAULT 0,
                counted_balance REAL NOT NULL DEFAULT 0,
                check_status TEXT NOT NULL DEFAULT 'ตรงยอด',
                checker TEXT NOT NULL DEFAULT '-',
                note TEXT DEFAULT '',
                checked_at TEXT NOT NULL
            )
            """
        )
        conn.commit()
    finally:
        conn.close()


def parse_iso_date(date_str: Optional[str]) -> Optional[datetime.date]:
    if not date_str:
        return None
    clean = str(date_str).strip()[:10]
    try:
        return datetime.date.fromisoformat(clean)
    except ValueError:
        return None


def sync_item_from_lots(
    conn: sqlite3.Connection,
    sku: str,
    fallback_name: Optional[str] = None,
) -> None:
    item_row = conn.execute("SELECT name, expiry_date FROM items WHERE sku = ?", (sku,)).fetchone()
    name = fallback_name or (item_row["name"] if item_row else sku)
    default_exp = item_row["expiry_date"] if item_row else datetime.datetime.now(TZ).date().isoformat()

    lot_rows = conn.execute(
        "SELECT lot_label, expiry_date, balance FROM lots WHERE sku = ? ORDER BY expiry_date ASC, id ASC",
        (sku,),
    ).fetchall()

    if not lot_rows:
        conn.execute(
            """
            INSERT INTO items (sku, name, balance, expiry_date)
            VALUES (?, ?, 0, ?)
            ON CONFLICT(sku) DO UPDATE SET
                name = excluded.name,
                balance = 0
            """,
            (sku, name, default_exp),
        )
        return

    total_bal = sum(float(r["balance"]) for r in lot_rows if float(r["balance"]) > 0)
    active_lots = [r for r in lot_rows if float(r["balance"]) > 0]
    chosen_exp = active_lots[0]["expiry_date"] if active_lots else lot_rows[-1]["expiry_date"]

    conn.execute(
        """
        INSERT INTO items (sku, name, balance, expiry_date)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(sku) DO UPDATE SET
            name = excluded.name,
            balance = excluded.balance,
            expiry_date = excluded.expiry_date
        """,
        (sku, name, round(total_bal, 4), chosen_exp),
    )


def get_expiring_items(target_today: Optional[datetime.date] = None) -> Dict[str, List[Dict[str, Any]]]:
    today = target_today or datetime.datetime.now(TZ).date()
    conn = get_conn()
    try:
        rows = conn.execute(
            """
            SELECT l.id, l.sku, COALESCE(i.name, l.sku) AS name,
                   l.lot_label, l.balance, l.expiry_date
            FROM lots l
            LEFT JOIN items i ON i.sku = l.sku
            WHERE l.balance > 0
            ORDER BY l.expiry_date ASC, l.id ASC
            """
        ).fetchall()
    finally:
        conn.close()

    expired_today: List[Dict[str, Any]] = []
    in_three_days: List[Dict[str, Any]] = []

    for row in rows:
        exp = parse_iso_date(row["expiry_date"])
        if not exp:
            continue
        days_left = (exp - today).days
        item_data = {
            "id": row["id"],
            "sku": row["sku"],
            "name": row["name"],
            "lot_label": row["lot_label"],
            "balance": float(row["balance"]),
            "expiry_date": exp.isoformat(),
            "days_left": days_left,
        }
        if days_left == 0:
            expired_today.append(item_data)
        elif days_left == 3:
            in_three_days.append(item_data)

    return {
        "today": today.isoformat(),
        "expired_today": expired_today,
        "in_three_days": in_three_days,
    }


def get_all_items_with_lots(target_today: Optional[datetime.date] = None) -> List[Dict[str, Any]]:
    today = target_today or datetime.datetime.now(TZ).date()
    today_str = today.isoformat()
    conn = get_conn()
    try:
        item_rows = conn.execute(
            "SELECT id, sku, name, balance, expiry_date FROM items ORDER BY expiry_date ASC, id ASC"
        ).fetchall()
        lot_rows = conn.execute(
            "SELECT id, sku, lot_label, expiry_date, balance FROM lots ORDER BY expiry_date ASC, id ASC"
        ).fetchall()
        today_checks = conn.execute(
            """
            SELECT sku, checker, counted_balance, check_status, checked_at
            FROM daily_checks
            WHERE check_date = ?
            ORDER BY id DESC
            """,
            (today_str,),
        ).fetchall()
    finally:
        conn.close()

    latest_check_by_sku: Dict[str, Dict[str, Any]] = {}
    for cr in today_checks:
        if cr["sku"] not in latest_check_by_sku:
            latest_check_by_sku[cr["sku"]] = dict(cr)

    lots_by_sku: Dict[str, List[Dict[str, Any]]] = {}
    for lr in lot_rows:
        exp = parse_iso_date(lr["expiry_date"])
        d_left = (exp - today).days if exp else None
        lots_by_sku.setdefault(lr["sku"], []).append(
            {
                "id": lr["id"],
                "sku": lr["sku"],
                "lot_label": lr["lot_label"],
                "expiry_date": exp.isoformat() if exp else str(lr["expiry_date"]),
                "balance": float(lr["balance"]),
                "days_left": d_left,
            }
        )

    result: List[Dict[str, Any]] = []
    for row in item_rows:
        sku = row["sku"]
        sku_lots = lots_by_sku.get(sku, [])
        exp = parse_iso_date(row["expiry_date"])
        days_left = (exp - today).days if exp else None
        result.append(
            {
                "id": row["id"],
                "sku": sku,
                "name": row["name"],
                "balance": float(row["balance"]),
                "expiry_date": exp.isoformat() if exp else str(row["expiry_date"]),
                "days_left": days_left,
                "lots": sku_lots,
                "today_check": latest_check_by_sku.get(sku),
            }
        )
    return result


def get_recent_movements(limit: int = 25) -> List[Dict[str, Any]]:
    conn = get_conn()
    try:
        rows = conn.execute(
            """
            SELECT id, sku, item_name, action_type, lot_source,
                   qty, expiry_date, requester, checker, note, created_at
            FROM movements
            ORDER BY id DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
    finally:
        conn.close()
    return [dict(r) for r in rows]


def get_recent_daily_checks(limit: int = 30) -> List[Dict[str, Any]]:
    conn = get_conn()
    try:
        rows = conn.execute(
            """
            SELECT id, check_date, sku, item_name,
                   system_balance, counted_balance, check_status, checker, note, checked_at
            FROM daily_checks
            ORDER BY id DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
    finally:
        conn.close()
    return [dict(r) for r in rows]


def build_line_message(data: Dict[str, List[Dict[str, Any]]]) -> Optional[str]:
    expired_today = data["expired_today"]
    in_three_days = data["in_three_days"]
    if not expired_today and not in_three_days:
        return None

    lines: List[str] = [f"แจ้งเตือนวันหมดอายุสินค้า ({data['today']})"]

    if expired_today:
        lines.append("\n[หมดอายุวันนี้]")
        for item in expired_today:
            lines.append(
                f"- {item['name']} ({item['sku']}) [{item['lot_label']}] คงเหลือ {item['balance']:g} | หมดอายุ {item['expiry_date']}"
            )

    if in_three_days:
        lines.append("\n[เหลืออีก 3 วันจะหมดอายุ]")
        for item in in_three_days:
            lines.append(
                f"- {item['name']} ({item['sku']}) [{item['lot_label']}] คงเหลือ {item['balance']:g} | หมดอายุ {item['expiry_date']}"
            )

    return "\n".join(lines)


def send_line_push_sync(message: str) -> Dict[str, Any]:
    if not LINE_CHANNEL_ACCESS_TOKEN or LINE_CHANNEL_ACCESS_TOKEN == "YOUR_LINE_CHANNEL_ACCESS_TOKEN":
        return {"ok": False, "error": "LINE_CHANNEL_ACCESS_TOKEN is not configured"}

    payload = {
        "to": LINE_TARGET_ID,
        "messages": [{"type": "text", "text": message}],
    }
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        "https://api.line.me/v2/bot/message/push",
        data=body,
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {LINE_CHANNEL_ACCESS_TOKEN}",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return {"ok": True, "status_code": resp.status, "body": resp.read().decode("utf-8", errors="ignore")}
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", errors="ignore")
        return {"ok": False, "status_code": exc.code, "error": err_body}
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


async def run_expiry_check_and_notify(force: bool = False) -> Dict[str, Any]:
    global last_sent_date
    now = datetime.datetime.now(TZ)
    today_str = now.date().isoformat()
    data = get_expiring_items(now.date())
    message = build_line_message(data)

    if not message:
        return {
            "sent": False,
            "reason": "no_expiring_items",
            "message": "ไม่มีสินค้าที่หมดอายุวันนี้หรือเหลืออีก 3 วัน",
            "data": data,
        }

    if not force and last_sent_date == today_str:
        return {
            "sent": False,
            "reason": "already_sent_today",
            "message": "ส่งแจ้งเตือนของวันนี้ไปแล้ว",
            "data": data,
        }

    result = await asyncio.to_thread(send_line_push_sync, message)
    if result.get("ok"):
        last_sent_date = today_str
        return {
            "sent": True,
            "message": "ส่งแจ้งเตือนเข้า LINE สำเร็จ",
            "line_response": result,
            "data": data,
        }

    return {
        "sent": False,
        "reason": "line_api_error",
        "message": "ส่งแจ้งเตือนไม่สำเร็จ",
        "line_response": result,
        "data": data,
    }


async def scheduler_loop() -> None:
    while True:
        try:
            now = datetime.datetime.now(TZ)
            if (now.hour, now.minute) >= (ALERT_HOUR, ALERT_MINUTE):
                await run_expiry_check_and_notify(force=False)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            print(f"[Scheduler Error] {exc}")
        await asyncio.sleep(CHECK_INTERVAL_SECONDS)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global scheduler_task
    init_db()
    scheduler_task = asyncio.create_task(scheduler_loop())
    try:
        yield
    finally:
        if scheduler_task:
            scheduler_task.cancel()
            try:
                await scheduler_task
            except asyncio.CancelledError:
                pass


app = FastAPI(title="Stock Expiry Alert API", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


class ItemCreate(BaseModel):
    sku: str = Field(..., min_length=1)
    name: str = Field(..., min_length=1)
    balance: float = Field(default=0, ge=0)
    expiry_date: str = Field(..., description="YYYY-MM-DD")


@app.get("/")
def root_redirect():
    return RedirectResponse(url="/stock")


@app.get("/health")
def health_check():
    now = datetime.datetime.now(TZ)
    return {
        "status": "ok",
        "now_bangkok": now.isoformat(),
        "alert_time": f"{ALERT_HOUR:02d}:{ALERT_MINUTE:02d}",
        "last_sent_date": last_sent_date,
        "line_target_id": LINE_TARGET_ID,
        "token_configured": bool(
            LINE_CHANNEL_ACCESS_TOKEN and LINE_CHANNEL_ACCESS_TOKEN != "YOUR_LINE_CHANNEL_ACCESS_TOKEN"
        ),
    }


@app.get("/api/items")
def api_list_items():
    return {
        "items": get_all_items_with_lots(),
        "movements": get_recent_movements(25),
        "daily_checks": get_recent_daily_checks(30),
    }


@app.post("/api/items")
def api_upsert_item(item: ItemCreate):
    exp = parse_iso_date(item.expiry_date)
    if not exp:
        raise HTTPException(status_code=400, detail="รูปแบบวันหมดอายุต้องเป็น YYYY-MM-DD")

    sku_clean = item.sku.strip()
    name_clean = item.name.strip()
    now_str = datetime.datetime.now(TZ).strftime("%Y-%m-%d %H:%M:%S")
    bal_clean = max(0.0, float(item.balance))

    conn = get_conn()
    try:
        existing_lot = conn.execute(
            "SELECT id FROM lots WHERE sku = ? AND expiry_date = ? ORDER BY id ASC LIMIT 1",
            (sku_clean, exp.isoformat()),
        ).fetchone()
        if existing_lot:
            conn.execute(
                "UPDATE lots SET balance = ? WHERE id = ?",
                (bal_clean, existing_lot["id"]),
            )
        else:
            conn.execute(
                "INSERT INTO lots (sku, lot_label, expiry_date, balance, created_at) VALUES (?, 'ของเดิม', ?, ?, ?)",
                (sku_clean, exp.isoformat(), bal_clean, now_str),
            )
        sync_item_from_lots(conn, sku_clean, name_clean)
        conn.commit()
    finally:
        conn.close()

    return {
        "ok": True,
        "sku": sku_clean,
        "name": name_clean,
        "balance": bal_clean,
        "expiry_date": exp.isoformat(),
    }


@app.delete("/api/items/{sku}")
def api_delete_item(sku: str):
    conn = get_conn()
    try:
        conn.execute("DELETE FROM lots WHERE sku = ?", (sku,))
        cur = conn.execute("DELETE FROM items WHERE sku = ?", (sku,))
        conn.commit()
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="ไม่พบสินค้านี้")
    finally:
        conn.close()
    return {"ok": True, "deleted_sku": sku}


@app.post("/stock/save")
def stock_save_form(
    sku: str = Form(...),
    name: str = Form(...),
    balance: float = Form(...),
    expiry_date: str = Form(...),
    requester: str = Form("-"),
    checker: str = Form("-"),
):
    exp = parse_iso_date(expiry_date)
    if not exp:
        return RedirectResponse(url="/stock?err=date", status_code=303)

    sku_clean = sku.strip()
    name_clean = name.strip()
    req_clean = requester.strip() or "-"
    chk_clean = checker.strip() or "-"
    bal_clean = max(0.0, float(balance))
    now_str = datetime.datetime.now(TZ).strftime("%Y-%m-%d %H:%M:%S")

    if not sku_clean or not name_clean:
        return RedirectResponse(url="/stock?err=empty", status_code=303)

    conn = get_conn()
    try:
        existing_lot = conn.execute(
            "SELECT id, lot_label FROM lots WHERE sku = ? AND expiry_date = ? ORDER BY id ASC LIMIT 1",
            (sku_clean, exp.isoformat()),
        ).fetchone()
        if existing_lot:
            conn.execute(
                "UPDATE lots SET balance = ? WHERE id = ?",
                (bal_clean, existing_lot["id"]),
            )
            lot_label_used = existing_lot["lot_label"]
        else:
            has_any_lot = conn.execute("SELECT id FROM lots WHERE sku = ? LIMIT 1", (sku_clean,)).fetchone()
            lot_label_used = "เบิกล็อตใหม่" if has_any_lot else "ของเดิม"
            conn.execute(
                "INSERT INTO lots (sku, lot_label, expiry_date, balance, created_at) VALUES (?, ?, ?, ?, ?)",
                (sku_clean, lot_label_used, exp.isoformat(), bal_clean, now_str),
            )

        sync_item_from_lots(conn, sku_clean, name_clean)
        conn.execute(
            """
            INSERT INTO movements (sku, item_name, action_type, lot_source, qty, expiry_date, requester, checker, note, created_at)
            VALUES (?, ?, 'บันทึก/ตั้งยอด', ?, ?, ?, ?, ?, 'บันทึกจากฟอร์มหลัก', ?)
            """,
            (sku_clean, name_clean, lot_label_used, bal_clean, exp.isoformat(), req_clean, chk_clean, now_str),
        )
        conn.commit()
    finally:
        conn.close()

    return RedirectResponse(url="/stock?saved=1", status_code=303)


@app.post("/stock/adjust")
def stock_adjust_form(
    sku: str = Form(...),
    action: str = Form(...),
    qty: float = Form(...),
    lot_mode: str = Form("old"),
    new_expiry_date: str = Form(""),
    requester: str = Form(""),
    checker: str = Form(""),
):
    if qty <= 0:
        return RedirectResponse(url="/stock?err=qty", status_code=303)

    req_clean = requester.strip() or "-"
    chk_clean = checker.strip() or "-"
    now_str = datetime.datetime.now(TZ).strftime("%Y-%m-%d %H:%M:%S")
    qty_val = float(qty)

    conn = get_conn()
    try:
        item_row = conn.execute(
            "SELECT name, balance, expiry_date FROM items WHERE sku = ?",
            (sku,),
        ).fetchone()
        if not item_row:
            return RedirectResponse(url="/stock?err=notfound", status_code=303)

        item_name = item_row["name"]
        lot_rows = conn.execute(
            "SELECT id, lot_label, expiry_date, balance FROM lots WHERE sku = ? ORDER BY expiry_date ASC, id ASC",
            (sku,),
        ).fetchall()

        if not lot_rows:
            conn.execute(
                "INSERT INTO lots (sku, lot_label, expiry_date, balance, created_at) VALUES (?, 'ของเดิม', ?, ?, ?)",
                (sku, item_row["expiry_date"], float(item_row["balance"]), now_str),
            )
            lot_rows = conn.execute(
                "SELECT id, lot_label, expiry_date, balance FROM lots WHERE sku = ? ORDER BY expiry_date ASC, id ASC",
                (sku,),
            ).fetchall()

        if action == "use":
            remaining = qty_val
            used_lots: List[str] = []
            for lr in lot_rows:
                l_bal = float(lr["balance"])
                if l_bal <= 0 or remaining <= 0:
                    continue
                take = min(l_bal, remaining)
                conn.execute("UPDATE lots SET balance = ? WHERE id = ?", (round(l_bal - take, 4), lr["id"]))
                remaining = round(remaining - take, 4)
                used_lots.append(f"{lr['lot_label']} ({lr['expiry_date']})")

            if remaining > 0 and lot_rows:
                last_lr = lot_rows[-1]
                conn.execute(
                    "UPDATE lots SET balance = ? WHERE id = ?",
                    (max(0.0, round(float(last_lr["balance"]) - remaining, 4)), last_lr["id"]),
                )

            lot_desc = ", ".join(dict.fromkeys(used_lots)) if used_lots else "ของเดิม"
            exp_for_log = lot_rows[0]["expiry_date"] if lot_rows else item_row["expiry_date"]
            action_label = "เบิกใช้"

        elif action == "add":
            if lot_mode == "new":
                exp_new = parse_iso_date(new_expiry_date) or parse_iso_date(item_row["expiry_date"]) or datetime.datetime.now(TZ).date()
                exp_iso = exp_new.isoformat()
                matched = conn.execute(
                    "SELECT id, balance FROM lots WHERE sku = ? AND expiry_date = ? AND lot_label = 'เบิกล็อตใหม่' ORDER BY id ASC LIMIT 1",
                    (sku, exp_iso),
                ).fetchone()
                if matched:
                    conn.execute(
                        "UPDATE lots SET balance = ? WHERE id = ?",
                        (round(float(matched["balance"]) + qty_val, 4), matched["id"]),
                    )
                else:
                    conn.execute(
                        "INSERT INTO lots (sku, lot_label, expiry_date, balance, created_at) VALUES (?, 'เบิกล็อตใหม่', ?, ?, ?)",
                        (sku, exp_iso, qty_val, now_str),
                    )
                lot_desc = f"เบิกล็อตใหม่ (หมดอายุ {exp_iso})"
                exp_for_log = exp_iso
                action_label = "เบิกล็อตใหม่"
            else:
                target_lot = lot_rows[0]
                conn.execute(
                    "UPDATE lots SET balance = ? WHERE id = ?",
                    (round(float(target_lot["balance"]) + qty_val, 4), target_lot["id"]),
                )
                lot_desc = f"ของเดิม (หมดอายุ {target_lot['expiry_date']})"
                exp_for_log = target_lot["expiry_date"]
                action_label = "เบิกเพิ่ม"

        elif action == "return":
            if lot_mode == "new" and parse_iso_date(new_expiry_date):
                exp_iso = parse_iso_date(new_expiry_date).isoformat()
                matched = conn.execute(
                    "SELECT id, balance FROM lots WHERE sku = ? AND expiry_date = ? ORDER BY id ASC LIMIT 1",
                    (sku, exp_iso),
                ).fetchone()
                if matched:
                    conn.execute(
                        "UPDATE lots SET balance = ? WHERE id = ?",
                        (round(float(matched["balance"]) + qty_val, 4), matched["id"]),
                    )
                else:
                    conn.execute(
                        "INSERT INTO lots (sku, lot_label, expiry_date, balance, created_at) VALUES (?, 'เบิกล็อตใหม่', ?, ?, ?)",
                        (sku, exp_iso, qty_val, now_str),
                    )
                lot_desc = f"ล็อตหมดอายุ {exp_iso}"
                exp_for_log = exp_iso
            else:
                target_lot = lot_rows[0]
                conn.execute(
                    "UPDATE lots SET balance = ? WHERE id = ?",
                    (round(float(target_lot["balance"]) + qty_val, 4), target_lot["id"]),
                )
                lot_desc = f"ของเดิม (หมดอายุ {target_lot['expiry_date']})"
                exp_for_log = target_lot["expiry_date"]
            action_label = "ส่งคืน"
        else:
            return RedirectResponse(url="/stock?err=action", status_code=303)

        sync_item_from_lots(conn, sku, item_name)
        conn.execute(
            """
            INSERT INTO movements (sku, item_name, action_type, lot_source, qty, expiry_date, requester, checker, note, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', ?)
            """,
            (sku, item_name, action_label, lot_desc, qty_val, exp_for_log, req_clean, chk_clean, now_str),
        )
        conn.commit()
    finally:
        conn.close()

    return RedirectResponse(url=f"/stock?moved={action}", status_code=303)


@app.post("/stock/check-daily")
def stock_check_daily_form(
    sku: str = Form(...),
    counted_balance: float = Form(...),
    checker: str = Form(...),
    note: str = Form(""),
    check_date: str = Form(""),
):
    chk_clean = checker.strip()
    sku_clean = sku.strip()
    note_clean = note.strip()
    now_dt = datetime.datetime.now(TZ)
    c_date = parse_iso_date(check_date) or now_dt.date()
    checked_at_str = now_dt.strftime("%Y-%m-%d %H:%M:%S")
    cnt_val = max(0.0, float(counted_balance))

    if not sku_clean or not chk_clean:
        return RedirectResponse(url="/stock?err=checker", status_code=303)

    conn = get_conn()
    try:
        item_row = conn.execute(
            "SELECT name, balance FROM items WHERE sku = ?",
            (sku_clean,),
        ).fetchone()
        if not item_row:
            return RedirectResponse(url="/stock?err=notfound", status_code=303)

        sys_bal = float(item_row["balance"])
        status_label = "ตรงยอด" if abs(cnt_val - sys_bal) < 1e-6 else f"ต่าง {cnt_val - sys_bal:+g}"

        conn.execute(
            """
            INSERT INTO daily_checks (check_date, sku, item_name, system_balance, counted_balance, check_status, checker, note, checked_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                c_date.isoformat(),
                sku_clean,
                item_row["name"],
                sys_bal,
                cnt_val,
                status_label,
                chk_clean,
                note_clean,
                checked_at_str,
            ),
        )
        conn.commit()
    finally:
        conn.close()

    return RedirectResponse(url="/stock?checked=1", status_code=303)


@app.post("/stock/delete")
def stock_delete_form(sku: str = Form(...)):
    conn = get_conn()
    try:
        conn.execute("DELETE FROM lots WHERE sku = ?", (sku,))
        conn.execute("DELETE FROM items WHERE sku = ?", (sku,))
        conn.commit()
    finally:
        conn.close()
    return RedirectResponse(url="/stock?deleted=1", status_code=303)


@app.get("/stock", response_class=HTMLResponse)
def stock_page(request: Request):
    today = datetime.datetime.now(TZ).date()
    plus3 = (today + datetime.timedelta(days=3)).isoformat()
    today_iso = today.isoformat()
    items = get_all_items_with_lots(today)
    movements = get_recent_movements(25)
    daily_checks = get_recent_daily_checks(30)

    saved = request.query_params.get("saved")
    deleted = request.query_params.get("deleted")
    moved = request.query_params.get("moved")
    checked = request.query_params.get("checked")
    err = request.query_params.get("err")

    banner = ""
    if saved:
        banner = '<div class="alert ok">บันทึก/แก้ไขข้อมูลสินค้าและล็อตเรียบร้อยแล้ว</div>'
    elif checked:
        banner = '<div class="alert ok">บันทึกการตรวจนับสต็อกประจำวันและรายชื่อผู้เช็คของเรียบร้อยแล้ว</div>'
    elif moved == "use":
        banner = '<div class="alert warn">บันทึก "เบิกใช้" พร้อมผู้เบิก/ผู้เช็คของเรียบร้อยแล้ว</div>'
    elif moved == "add":
        banner = '<div class="alert ok">บันทึก "เบิกเพิ่ม / เบิกล็อตใหม่" พร้อมผู้เบิก/ผู้เช็คของเรียบร้อยแล้ว</div>'
    elif moved == "return":
        banner = '<div class="alert ok">บันทึก "ส่งคืน" พร้อมผู้เบิก/ผู้เช็คของเรียบร้อยแล้ว</div>'
    elif deleted:
        banner = '<div class="alert warn">ลบรายการสินค้าเรียบร้อยแล้ว</div>'
    elif err == "date":
        banner = '<div class="alert err">กรุณาเลือกวันหมดอายุให้ถูกต้อง</div>'
    elif err == "empty":
        banner = '<div class="alert err">กรุณากรอกรหัสสินค้า (SKU) และชื่อสินค้าให้ครบ</div>'
    elif err == "qty":
        banner = '<div class="alert err">จำนวนต้องมากกว่า 0</div>'
    elif err == "checker":
        banner = '<div class="alert err">กรุณาเลือกสินค้าและระบุ "ผู้เช็คของ" ก่อนบันทึกการตรวจนับรายวัน</div>'
    elif err in ("notfound", "action"):
        banner = '<div class="alert err">ไม่พบรายการสินค้าหรือคำสั่งทำรายการไม่ถูกต้อง</div>'

    sku_options_html = '<option value="">-- เลือกสินค้า --</option>'
    for it in items:
        sku_options_html += f'<option value="{it["sku"]}">{it["sku"]} - {it["name"]} (คงเหลือ {it["balance"]:g})</option>'

    rows_html = ""
    for it in items:
        d_left = it["days_left"]
        if d_left is None:
            badge = '<span class="badge">ไม่ระบุวัน</span>'
        elif d_left == 0:
            badge = '<span class="badge danger">หมดอายุวันนี้</span>'
        elif d_left == 3:
            badge = '<span class="badge warn">เหลืออีก 3 วัน</span>'
        elif d_left < 0:
            badge = f'<span class="badge muted">เลยกำหนด ({abs(d_left)} วัน)</span>'
        else:
            badge = f'<span class="badge ok">เหลือ {d_left} วัน</span>'

        tc = it["today_check"]
        if tc:
            chk_badge = f'<div class="chk-done">เช็ควันนี้แล้วโดย: <strong>{tc["checker"]}</strong> ({tc["check_status"]})<br><span class="sub-time">{tc["checked_at"]}</span></div>'
        else:
            chk_badge = '<div class="chk-pending">ยังไม่เช็คของวันนี้</div>'

        lot_lines = []
        for l in it["lots"]:
            if l["balance"] > 0 or len(it["lots"]) == 1:
                ld = l["days_left"]
                l_tag = ""
                if ld == 0:
                    l_tag = ' <strong style="color:#991b1b;">(หมดอายุวันนี้!)</strong>'
                elif ld == 3:
                    l_tag = ' <strong style="color:#92400e;">(เหลือ 3 วัน!)</strong>'
                lot_lines.append(
                    f'<div class="lot-chip">{l["lot_label"]}: <strong>{l["balance"]:g}</strong> | หมดอายุ {l["expiry_date"]}{l_tag}</div>'
                )
        lot_html = "".join(lot_lines) if lot_lines else f'<div>หมดอายุ {it["expiry_date"]}</div>'

        sku_js = json.dumps(it["sku"])
        name_js = json.dumps(it["name"])
        bal_js = json.dumps(it["balance"])
        exp_js = json.dumps(it["expiry_date"])

        rows_html += f"""
        <tr>
            <td><strong>{it['sku']}</strong></td>
            <td>{it['name']}</td>
            <td class="num"><strong>{it['balance']:g}</strong></td>
            <td>{lot_html}</td>
            <td>{badge}<br>{chk_badge}</td>
            <td>
                <form method="post" action="/stock/adjust" class="adj-box">
                    <input type="hidden" name="sku" value="{it['sku']}" />
                    <div class="adj-row">
                        <select name="lot_mode" class="sel-in" onchange="toggleNewExp(this)">
                            <option value="old">ของเดิม</option>
                            <option value="new">เบิกล็อตใหม่</option>
                        </select>
                        <input type="date" name="new_expiry_date" value="{plus3}" class="exp-in" style="display:none;" title="วันหมดอายุล็อตใหม่" />
                        <input type="number" name="qty" step="any" min="0.01" value="1" class="qty-in" required />
                    </div>
                    <div class="adj-row">
                        <input type="text" name="requester" placeholder="ผู้เบิก" class="who-in" />
                        <input type="text" name="checker" placeholder="ผู้เช็คของ" class="who-in" />
                    </div>
                    <div class="adj-row">
                        <button type="submit" name="action" value="use" class="btn-use">เบิกใช้</button>
                        <button type="submit" name="action" value="add" class="btn-add">เบิกเพิ่ม/ล็อตใหม่</button>
                        <button type="submit" name="action" value="return" class="btn-ret">ส่งคืน</button>
                    </div>
                </form>
            </td>
            <td class="act-cell">
                <button type="button" class="btn-check" onclick='prefillCheck({sku_js}, {bal_js})'>เช็คของ</button>
                <button type="button" class="btn-edit" onclick='editItem({sku_js}, {name_js}, {bal_js}, {exp_js})'>แก้ไข</button>
                <form method="post" action="/stock/delete" style="display:inline;" onsubmit="return confirm('ลบสินค้า {it['sku']} ใช่ไหม?');">
                    <input type="hidden" name="sku" value="{it['sku']}" />
                    <button type="submit" class="btn-del">ลบ</button>
                </form>
            </td>
        </tr>
        """

    if not rows_html:
        rows_html = '<tr><td colspan="7" class="empty">ยังไม่มีสินค้าในระบบ กรอกฟอร์มด้านบนเพื่อเพิ่มสินค้าได้เลย</td></tr>'

    mov_rows_html = ""
    for m in movements:
        mov_rows_html += f"""
        <tr>
            <td>{m['created_at']}</td>
            <td><strong>{m['sku']}</strong> - {m['item_name']}</td>
            <td><strong>{m['action_type']}</strong></td>
            <td>{m['lot_source']}</td>
            <td class="num"><strong>{float(m['qty']):g}</strong></td>
            <td>{m['expiry_date'] or '-'}</td>
            <td>{m['requester']}</td>
            <td>{m['checker']}</td>
        </tr>
        """

    if not mov_rows_html:
        mov_rows_html = '<tr><td colspan="8" class="empty">ยังไม่มีประวัติการเบิก / ล็อตใหม่ / ส่งคืน</td></tr>'

    chk_rows_html = ""
    for c in daily_checks:
        chk_rows_html += f"""
        <tr>
            <td>{c['check_date']} <span class="sub-time">({c['checked_at'][11:]})</span></td>
            <td><strong>{c['sku']}</strong> - {c['item_name']}</td>
            <td class="num">{float(c['system_balance']):g}</td>
            <td class="num"><strong>{float(c['counted_balance']):g}</strong></td>
            <td>{c['check_status']}</td>
            <td><strong>{c['checker']}</strong></td>
            <td>{c['note'] or '-'}</td>
        </tr>
        """

    if not chk_rows_html:
        chk_rows_html = '<tr><td colspan="7" class="empty">ยังไม่มีประวัติการตรวจนับสต็อกรายวัน</td></tr>'

    items_lookup_json = json.dumps(
        [
            {
                "sku": it["sku"],
                "name": it["name"],
                "balance": it["balance"],
                "expiry_date": it["expiry_date"],
            }
            for it in items
        ],
        ensure_ascii=False,
    )

    html = f"""<!DOCTYPE html>
<html lang="th">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>Stock Management</title>
<style>
  body {{ font-family: Tahoma, Arial, sans-serif; background: #f4f6f9; margin: 0; padding: 20px; color: #1f2937; }}
  .wrap {{ max-width: 1280px; margin: 0 auto; }}
  .top {{ display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 12px; margin-bottom: 14px; }}
  h1 {{ margin: 0; font-size: 22px; }}
  h2 {{ margin: 0 0 12px 0; font-size: 17px; }}
  .links a {{ margin-left: 12px; color: #2563eb; text-decoration: none; font-size: 14px; }}
  .links a:hover {{ text-decoration: underline; }}
  .card {{ background: #fff; border-radius: 10px; padding: 18px; box-shadow: 0 1px 4px rgba(0,0,0,0.08); margin-bottom: 18px; }}
  .grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(185px, 1fr)); gap: 12px; }}
  label {{ display: block; font-size: 13px; margin-bottom: 4px; color: #374151; }}
  input, select {{ width: 100%; box-sizing: border-box; padding: 7px 9px; border: 1px solid #cbd5e1; border-radius: 6px; font-size: 13px; }}
  .actions {{ margin-top: 12px; display: flex; gap: 8px; flex-wrap: wrap; align-items: center; }}
  button {{ cursor: pointer; border: none; border-radius: 6px; padding: 8px 14px; font-size: 13px; }}
  .btn-primary {{ background: #16a34a; color: #fff; font-weight: bold; }}
  .btn-secondary {{ background: #e5e7eb; color: #111827; font-size: 12px; padding: 5px 10px; }}
  .adj-box {{ display: flex; flex-direction: column; gap: 5px; min-width: 240px; }}
  .adj-row {{ display: flex; gap: 5px; align-items: center; flex-wrap: wrap; }}
  .sel-in {{ width: 112px; padding: 4px 6px; font-size: 12px; }}
  .exp-in {{ width: 126px; padding: 4px 6px; font-size: 12px; }}
  .qty-in {{ width: 66px; padding: 4px 6px; font-size: 12px; }}
  .who-in {{ width: 106px; padding: 4px 6px; font-size: 12px; }}
  .btn-use {{ background: #f59e0b; color: #fff; font-size: 12px; padding: 5px 8px; font-weight: bold; }}
  .btn-add {{ background: #2563eb; color: #fff; font-size: 12px; padding: 5px 8px; font-weight: bold; }}
  .btn-ret {{ background: #0d9488; color: #fff; font-size: 12px; padding: 5px 8px; font-weight: bold; }}
  .act-cell {{ white-space: nowrap; }}
  .btn-check {{ background: #0284c7; color: #fff; font-size: 12px; padding: 5px 9px; font-weight: bold; margin-right: 4px; }}
  .btn-edit {{ background: #6366f1; color: #fff; font-size: 12px; padding: 5px 9px; font-weight: bold; margin-right: 4px; }}
  .btn-del {{ background: #ef4444; color: #fff; font-size: 12px; padding: 5px 9px; font-weight: bold; }}
  .lot-chip {{ font-size: 12px; background: #f8fafc; border: 1px solid #e2e8f0; border-radius: 5px; padding: 3px 6px; margin-bottom: 3px; }}
  .chk-done {{ margin-top: 5px; font-size: 12px; color: #166534; background: #f0fdf4; padding: 3px 6px; border-radius: 5px; }}
  .chk-pending {{ margin-top: 5px; font-size: 12px; color: #6b7280; }}
  .sub-time {{ font-size: 11px; color: #6b7280; }}
  table {{ width: 100%; border-collapse: collapse; }}
  th, td {{ padding: 9px; border-bottom: 1px solid #e5e7eb; text-align: left; font-size: 13px; vertical-align: top; }}
  th {{ background: #f8fafc; }}
  td.num, th.num {{ text-align: right; }}
  .empty {{ text-align: center; color: #6b7280; padding: 20px; }}
  .badge {{ padding: 3px 8px; border-radius: 999px; font-size: 12px; display: inline-block; }}
  .badge.danger {{ background: #fee2e2; color: #991b1b; font-weight: bold; }}
  .badge.warn {{ background: #fef3c7; color: #92400e; font-weight: bold; }}
  .badge.ok {{ background: #dcfce7; color: #166534; }}
  .badge.muted {{ background: #f3f4f6; color: #4b5563; }}
  .alert {{ padding: 10px 14px; border-radius: 8px; margin-bottom: 12px; font-size: 14px; }}
  .alert.ok {{ background: #dcfce7; color: #166534; }}
  .alert.warn {{ background: #fef3c7; color: #92400e; }}
  .alert.err {{ background: #fee2e2; color: #991b1b; }}
  .hint {{ font-size: 12px; color: #6b7280; margin-top: 8px; }}
</style>
</head>
<body>
<div class="wrap">
  <div class="top">
    <h1>Stock Management</h1>
    <div class="links">
      <a href="/health">เช็กสถานะ (/health)</a>
      <a href="/docs">หน้าทดสอบ API (/docs)</a>
    </div>
  </div>
  {banner}

  <div class="card">
    <form method="post" action="/stock/save" id="stockForm">
      <div class="grid">
        <div>
          <label for="sku">Lot no.</label>
          <input id="sku" name="sku" type="text" placeholder="เช่น 001 หรือ MILK-01" required />
        </div>
        <div>
          <label for="name">Name</label>
          <input id="name" name="name" type="text" placeholder="เช่น นมสดพาสเจอร์ไรส์" required />
        </div>
        <div>
          <label for="balance">จำนวนคงเหลือ (ต้องมากกว่า 0 ถึงจะแจ้งเตือน)</label>
          <input id="balance" name="balance" type="number" step="any" min="0" value="1" required />
        </div>
        <div>
          <label for="expiry_date">วันหมดอายุ (YYYY-MM-DD)</label>
          <input id="expiry_date" name="expiry_date" type="date" value="{plus3}" required />
        </div>
        <div>
          <label for="requester">ผู้เบิก</label>
          <input id="requester" name="requester" type="text" placeholder="ระบุชื่อผู้เบิก" />
        </div>
        <div>
          <label for="checker">ผู้เช็คของ</label>
          <input id="checker" name="checker" type="text" placeholder="ระบุชื่อผู้เช็คของ" />
        </div>
      </div>
      <div class="actions">
        <button type="submit" class="btn-primary">บันทึกสินค้า</button>
        <button type="button" class="btn-secondary" onclick="document.getElementById('expiry_date').value='{today_iso}'">ตั้งหมดอายุวันนี้ ({today_iso})</button>
        <button type="button" class="btn-secondary" onclick="document.getElementById('expiry_date').value='{plus3}'">ตั้งเหลืออีก 3 วัน ({plus3})</button>
        <button type="button" class="btn-secondary" onclick="resetForm()">ล้างฟอร์ม</button>
      </div>
      <div class="hint">* ระบบแจ้งเตือน LINE ทุกวันเวลา 06:00 น. (สินค้าที่คงเหลือ &gt; 0 และหมดอายุวันนี้ หรือเหลืออีก 3 วัน)</div>
    </form>
  </div>

  <div class="card">
    <h2>ตรวจนับสต็อกประจำวัน (กรณีไม่มีการเบิกเพิ่มหรือส่งคืน แต่เช็คของและบันทึกผู้เช็ค)</h2>
    <form method="post" action="/stock/check-daily" id="dailyCheckForm">
      <div class="grid">
        <div>
          <label for="chk_sku">Name</label>
          <select id="chk_sku" name="sku" onchange="onSkuSelectChange()" required>
            {sku_options_html}
          </select>
        </div>
        <div>
          <label for="chk_counted">ยอดที่เช็คพบจริง</label>
          <input id="chk_counted" name="counted_balance" type="number" step="any" min="0" value="0" required />
        </div>
        <div>
          <label for="chk_checker">ผู้เช็คของ *</label>
          <input id="chk_checker" name="checker" type="text" placeholder="ระบุชื่อผู้เช็คของ" required />
        </div>
        <div>
          <label for="chk_date">วันที่เช็ค</label>
          <input id="chk_date" name="check_date" type="date" value="{today_iso}" />
        </div>
        <div>
          <label for="chk_note">หมายเหตุ</label>
          <input id="chk_note" name="note" type="text" placeholder="เช่น เช็คประจำวัน ครบถ้วน" />
        </div>
      </div>
      <div class="actions">
        <button type="submit" class="btn-primary">บันทึกการเช็คของวันนี้</button>
      </div>
    </form>
  </div>

  <div class="card">
    <h2>รายการ</h2>
    <table>
      <thead>
        <tr>
          <th>Lot no.</th>
          <th>Name</th>
          <th class="num">คงเหลือรวม</th>
          <th>รายละเอียดล็อต / วันหมดอายุ</th>
          <th>แจ้งเตือน &amp; การเช็ควันนี้</th>
          <th>เบิกใช้ / เบิกเพิ่ม-ล็อตใหม่ / ส่งคืน</th>
          <th>จัดการ</th>
        </tr>
      </thead>
      <tbody>
        {rows_html}
      </tbody>
    </table>
  </div>

  <div class="card">
    <h2>ประวัติการตรวจนับสต็อกรายวัน (บันทึกผู้เช็คของ)</h2>
    <table>
      <thead>
        <tr>
          <th>วันที่เช็ค (เวลา)</th>
          <th>Name</th>
          <th class="num">ยอดในระบบ</th>
          <th class="num">ยอดที่เช็คได้</th>
          <th>ผลตรวจนับ</th>
          <th>ผู้เช็คของ</th>
          <th>หมายเหตุ</th>
        </tr>
      </thead>
      <tbody>
        {chk_rows_html}
      </tbody>
    </table>
  </div>

  <div class="card">
    <h2>ประวัติการเบิกใช้ / เบิกล็อตใหม่ / ส่งคืน (ผู้เบิก &amp; ผู้เช็คของ)</h2>
    <table>
      <thead>
        <tr>
          <th>วัน-เวลา</th>
          <th>Name</th>
          <th>รายการ</th>
          <th>ล็อต / อ้างอิง</th>
          <th class="num">จำนวน</th>
          <th>วันหมดอายุ</th>
          <th>ผู้เบิก</th>
          <th>ผู้เช็คของ</th>
        </tr>
      </thead>
      <tbody>
        {mov_rows_html}
      </tbody>
    </table>
  </div>
</div>
<script>
const ITEMS_DATA = {items_lookup_json};

function toggleNewExp(sel) {{
  var form = sel.closest('form');
  var expIn = form.querySelector('input[name="new_expiry_date"]');
  if (sel.value === 'new') {{
    expIn.style.display = 'inline-block';
  }} else {{
    expIn.style.display = 'none';
  }}
}}

function editItem(sku, name, balance, expiryDate) {{
  document.getElementById('sku').value = sku;
  document.getElementById('name').value = name;
  document.getElementById('balance').value = balance;
  document.getElementById('expiry_date').value = expiryDate;
  document.getElementById('stockForm').scrollIntoView({{ behavior: 'smooth' }});
  document.getElementById('name').focus();
}}

function prefillCheck(sku, balance) {{
  document.getElementById('chk_sku').value = sku;
  document.getElementById('chk_counted').value = balance;
  document.getElementById('dailyCheckForm').scrollIntoView({{ behavior: 'smooth' }});
  document.getElementById('chk_checker').focus();
}}

function onSkuSelectChange() {{
  var skuVal = document.getElementById('chk_sku').value;
  var found = ITEMS_DATA.find(function(x) {{ return x.sku === skuVal; }});
  if (found) {{
    document.getElementById('chk_counted').value = found.balance;
  }}
}}

(function initFromScanUrl() {{
  var params = new URLSearchParams(window.location.search);
  var checkSku = params.get('check_sku');
  if (checkSku) {{
    var sel = document.getElementById('chk_sku');
    if (sel) {{
      sel.value = checkSku;
      onSkuSelectChange();
      var form = document.getElementById('dailyCheckForm');
      if (form) {{
        form.scrollIntoView({{ behavior: 'smooth' }});
      }}
      var checkerInput = document.getElementById('chk_checker');
      if (checkerInput) {{
        checkerInput.focus();
      }}
    }}
  }}
}})();

function resetForm() {{
  document.getElementById('sku').value = '';
  document.getElementById('name').value = '';
  document.getElementById('balance').value = '1';
  document.getElementById('expiry_date').value = '{plus3}';
  document.getElementById('requester').value = '';
  document.getElementById('checker').value = '';
}}
</script>
</body>
</html>"""
    return HTMLResponse(content=html)


@app.post("/test-expiry-alert")
async def test_expiry_alert():
    return await run_expiry_check_and_notify(force=True)

@app.post("/webhook")
async def line_webhook(request: Request):
    body = await request.json()
    print("LINE_WEBHOOK_BODY:", body, flush=True)
    for event in body.get("events", []):
        source = event.get("source", {})
        if "groupId" in source:
            print("FOUND_GROUP_ID:", source["groupId"], flush=True)
    return {"status": "ok"}

import html
from aiogram.types import InlineKeyboardMarkup as K, InlineKeyboardButton as B
from aiogram.utils.keyboard import InlineKeyboardBuilder

def esc(s): return html.escape(str(s or ""))

def menu():
    kb = InlineKeyboardBuilder()
    kb.button(text="📡 Firebase Panel", callback_data="src:list")
    kb.button(text="📱 Devices", callback_data="dev:0")
    kb.button(text="⚡ Bulk Aadhaar", callback_data="bulk:aadhaar")
    kb.button(text="🏦 Bulk LIC Check", callback_data="bulk:lic")
    kb.button(text="📤 Export CSV", callback_data="exp")
    kb.adjust(2, 2, 1)
    return kb.as_markup()

def src_card(s, health="?"):
    kb = InlineKeyboardBuilder()
    kb.button(text="✅ Activate", callback_data=f"src:use:{s['id']}")
    kb.button(text="🔍 Probe", callback_data=f"src:probe:{s['id']}")
    kb.button(text="🗑 Delete", callback_data=f"src:del:{s['id']}")
    kb.adjust(2, 1)
    return (f"📡 <b>Source #{s['id']}</b>\n<code>{esc(s['url'])}</code>\n"
            f"🔑 auth: {'yes' if s['token'] else 'no'} · health: {health}"), kb.as_markup()

def dev_card(d, active_src, idx):
    st = {"new": "🆕", "ok": "✅", "fail": "❌", "expire": "⌛"}.get(d["aadhaar_status"], "•")
    lic = {"new": "—", "ok": "🟢 LOGIN OK", "fail": "🔴 NO LOGIN",
           "error": "⚠️ ERR", "captcha_fail": "🧩 CAPTCHA"}.get(d["lic_status"], d["lic_status"])
    body = (f"🆔 <code>{esc(d['did'])}</code>\n"
            f"📱 <code>{esc(d['phone'] or '—')}</code>\n"
            f"🔑 OTP: <code>{esc(d['otp'] or '—')}</code>\n"
            f"{st} aadhaar: {d['aadhaar_status']}\n"
            f"👤 {esc(d['name'] or '—')}\n"
            f"🆔 {esc(d['aadhaar_no'] or '—')}\n"
            f"🎂 {esc(d['dob'] or '—')}\n"
            f"🏦 LIC: {lic}")
    kb = InlineKeyboardBuilder()
    kb.button(text="🔓 Aadhaar Fetch", callback_data=f"dev:dl:{active_src}:{d['did']}")
    kb.button(text="🏦 LIC Check", callback_data=f"dev:lic:{active_src}:{d['did']}")
    kb.button(text="⬅️ List", callback_data=f"dev:{max(idx-1,0)}")
    kb.button(text="➡️", callback_data=f"dev:{idx+1}")
    kb.adjust(2, 2)
    return body, kb.as_markup()

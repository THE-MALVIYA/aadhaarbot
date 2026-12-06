import asyncio
from playwright.async_api import async_playwright
import config

LOGIN = "https://ebiz.licindia.in/D2CPM/#Login"
SEL = {"user": ["#userId", "input[name='userId']", "input[placeholder*='User' i]"],
       "pass": ["#password", "input[name='password']", "input[type='password']"],
       "dob":  ["#dob", "input[name='dob']", "input[placeholder*='DOB' i]"]}

async def _fill(page, keys, value):
    for k in keys:
        try:
            el = page.locator(k).first
            if await el.count():
                await el.fill(value); return True
        except Exception: pass
    return False

async def check(mobile, dob, captcha_solver=None):
    """returns (status, note) ; status: ok | fail | captcha_fail | error"""
    async with async_playwright() as p:
        b = await p.chromium.launch(headless=config.LIC_HEADLESS)
        pg = await (await b.new_context()).new_page()
        try:
            await pg.goto(LOGIN, timeout=60000)
            await pg.wait_for_timeout(2500)
            if not await _fill(pg, SEL["user"], mobile): return "error", "userid field missing"
            if not await _fill(pg, SEL["pass"], mobile): return "error", "password field missing"
            if not await _fill(pg, SEL["dob"], dob):    return "error", "dob field missing"
            shot = await pg.screenshot()
            if captcha_solver:
                cap = await captcha_solver(shot)
                if cap: await _fill(pg, ["#captcha", "input[name='captcha']", "input[placeholder*='aptcha' i]"], cap)
            await pg.keyboard.press("Enter")
            await pg.wait_for_timeout(6000)
            body = (await pg.inner_text("body")).lower()
            if any(w in body for w in ("invalid", "incorrect", "not match", "wrong")):
                return "fail", body[:120].replace("\n", " ")
            if any(w in body for w in ("logout", "policy", "dashboard", "premium")):
                return "ok", "logged in"
            return "fail", "no session marker"
        except Exception as e:
            return "error", str(e)[:120]
        finally:
            await b.close()

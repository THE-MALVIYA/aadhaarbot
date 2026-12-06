import asyncio, json, re, aiohttp

PHONE_RX = re.compile(r"^[6-9]\d{9}$")
OTP_RX   = re.compile(r"^\d{4,8}$")

class FirebaseSource:
    def __init__(self, url, token=None):
        self.url, self.token = url.rstrip("/"), token

    def _params(self, **extra):
        p = dict(extra)
        if self.token: p["auth"] = self.token
        return p

    async def validate(self):
        try:
            async with aiohttp.ClientSession() as s:
                async with s.get(f"{self.url}/.json", params=self._params(shallow="true", limitToFirst="5"),
                                 timeout=aiohttp.ClientTimeout(total=25)) as r:
                    if r.status != 200:
                        return False, f"HTTP {r.status}"
                    await r.json(content_type=None)
                    return True, "connected"
        except Exception as e:
            return False, str(e)[:120]

    async def snapshot(self):
        async with aiohttp.ClientSession() as s:
            async with s.get(f"{self.url}/.json", params=self._params(),
                             timeout=aiohttp.ClientTimeout(total=60)) as r:
                if r.status != 200: raise RuntimeError(f"HTTP {r.status}")
                return await r.json(content_type=None) or {}

    async def stream(self, on_event):
        backoff = 3
        while True:
            try:
                async with aiohttp.ClientSession() as s:
                    async with s.get(f"{self.url}/.json", params=self._params(),
                                     headers={"Accept": "text/event-stream"},
                                     timeout=aiohttp.ClientTimeout(total=None, sock_read=180)) as r:
                        if r.status != 200: raise RuntimeError(f"HTTP {r.status}")
                        backoff, ev = 3, None
                        async for raw in r.content:
                            line = raw.decode("utf-8", "ignore").strip()
                            if line.startswith("event:"):
                                ev = line[6:].strip()
                            elif line.startswith("data:"):
                                try: payload = json.loads(line[5:])
                                except Exception: continue
                                if payload is None: continue
                                await on_event(ev, payload.get("path", "/"), payload.get("data"))
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(backoff); backoff = min(backoff * 2, 60)

def detect_map(root: dict):
    phones, otps = {}, {}
    for dev in root.values():
        if not isinstance(dev, dict): continue
        for k, v in dev.items():
            sv = str(v).strip()
            if PHONE_RX.match(sv): phones[k] = phones.get(k, 0) + 1
            elif OTP_RX.match(sv): otps[k] = otps.get(k, 0) + 1
    if not phones: return None
    pk = max(phones, key=phones.get)
    otps.pop(pk, None)
    ok = max(otps, key=otps.get) if otps else None
    return {"phone": pk, "otp": ok}

def extract(rec: dict, mapping: dict):
    if not isinstance(rec, dict): return None, None
    ph = rec.get(mapping.get("phone") or "")
    ot = rec.get(mapping.get("otp") or "")
    ph = str(ph).strip() if ph is not None else None
    ot = str(ot).strip() if ot is not None else None
    return (ph if ph and PHONE_RX.match(ph) else None,
            ot if ot and OTP_RX.match(ot) else None)

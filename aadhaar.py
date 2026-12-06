import asyncio, io, random, re, os
from dataclasses import dataclass
import httpx
from pypdf import PdfReader
import config, store

SEM = asyncio.Semaphore(config.CONCURRENCY)
RX = {"aadhaar": r"\b(\d{4}\s?\d{4}\s?\d{4})\b",
      "dob": r"(?:DOB|Date of Birth|जन्म)[^\d]{0,12}(\d{2}[/-]\d{2}[/-]\d{4})",
      "gender": r"\b(Male|Female|Transgender|पुरुष|महिला)\b",
      "name": r"(?:Name|नाम)\s*[:\-]?\s*\n\s*([A-Z][A-Za-z .]{2,40})"}

@dataclass
class Result:
    status: str = "fail"; name: str = ""; aadhaar: str = ""; dob: str = ""
    gender: str = ""; eid: str = ""; pwd: str = ""; pdf: bytes = b""; error: str = ""

def _j(r):
    try: return r.json()
    except Exception: return {"detail": r.text[:160]}

async def _post(cl, path, body, tries=3):
    for i in range(tries):
        async with SEM:
            r = await cl.post(f"{config.API_URL.rstrip('/')}{path}", json=body,
                              headers={"X-API-Key": config.API_KEY},
                              timeout=httpx.Timeout(45))
            await asyncio.sleep(random.uniform(0.5, 1.1))
        if r.status_code < 500 and r.status_code != 429: return r
        await asyncio.sleep(2 ** i)
    return r

def _cands(name):
    a = re.sub(r"[^A-Za-z]", "", name).upper()
    for n in (4, 3, 5):
        if len(a) >= n:
            for y in range(1900, 2021): yield f"{a[:n]}{y}", y

def _unlock(pdf, name):
    rd = PdfReader(io.BytesIO(pdf), strict=False)
    if not rd.is_encrypted: return rd, "", ""
    for p, y in _cands(name):
        if rd.decrypt(p): return rd, p, str(y)
    raise ValueError("pdf password not matched")

def _parse(txt):
    o = {}
    for k, rx in RX.items():
        m = re.search(rx, txt, re.I); o[k] = m.group(1).strip() if m else ""
    o["aadhaar"] = re.sub(r"\s", "", o["aadhaar"])
    return o

async def download(src, did, mobile, otp_wait) -> Result:
    res = Result()
    async with httpx.AsyncClient() as cl:
        r = await _post(cl, "/api/v1/init-phase1", {"mobile_number": mobile})
        pid = _j(r).get("process_id")
        if not pid: res.error = f"init: {_j(r).get('detail')}"; return res

        o1 = await otp_wait(1)
        if not o1: res.error = "OTP1 timeout"; res.status = "expire"; return res
        r = await _post(cl, "/api/v1/verify-phase1", {"process_id": pid, "otp1": o1})
        j = _j(r)
        if "original_name" not in j: res.error = f"p1: {j.get('detail')}"; return res
        res.name, res.eid = j["original_name"], j.get("eid_number", "")

        o2 = await otp_wait(2)
        if not o2: res.error = "OTP2 timeout"; res.status = "expire"; return res
        r = await _post(cl, "/api/v1/verify-phase2", {"process_id": pid, "otp2": o2})
        if r.status_code != 200 or not r.content.startswith(b"%PDF"):
            res.error = f"p2: {_j(r).get('detail')}"; return res
        try:
            rd, pwd, year = _unlock(r.content, res.name)
            txt = "\n".join((p.extract_text() or "") for p in rd.pages[:3])
            f = _parse(txt)
        except Exception as e:
            res.error = f"unlock: {e}"; return res

        res.status, res.pdf, res.pwd = "ok", r.content, pwd
        res.aadhaar, res.gender = f["aadhaar"], f["gender"].title()
        res.dob = f["dob"] or (f"01/01/{year}" if year else "")
        safe = "".join(c for c in res.name if c.isalnum()) or did
        path = os.path.join(config.PDF_DIR, f"{safe}_{res.aadhaar or did}.pdf")
        with open(path, "wb") as fh: fh.write(res.pdf)
        store.save_aadhaar(src, did, status="ok", name=res.name, aadhaar_no=res.aadhaar,
                           dob=res.dob, gender=res.gender, pwd=res.pwd, eid=res.eid, pdf=path)
        return res

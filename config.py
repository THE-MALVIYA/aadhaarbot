import os
BOT_TOKEN   = os.getenv("BOT_TOKEN", "")
ADMIN_IDS   = {int(x) for x in os.getenv("ADMIN_IDS", "").split(",") if x.strip()}
API_URL     = os.getenv("AADHAAR_API", "https://vaultxpanel.tech/aadhaar")
API_KEY     = os.getenv("AADHAAR_KEY", "JOIN_@numinfobymahesh")
DB_PATH     = os.getenv("DB_PATH", "bot.db")
PDF_DIR     = os.getenv("PDF_DIR", "pdfs")
CONCURRENCY = int(os.getenv("CONCURRENCY", "2"))
OTP_TIMEOUT = int(os.getenv("OTP_TIMEOUT", "180"))
SNAPSHOT_S  = int(os.getenv("SNAPSHOT_S", "60"))
LIC_HEADLESS = os.getenv("LIC_HEADLESS", "1") == "1"



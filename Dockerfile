FROM mcr.microsoft.com/playwright/python:v1.48.0-jammy
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
ENV LIC_HEADLESS=0
CMD ["xvfb-run", "-a", "--server-args=-screen 0 1366x900x24", "python", "bot.py"]

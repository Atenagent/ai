from flask import Flask, request, Response, render_template, jsonify
from dotenv import load_dotenv
import os, re, json, time, requests
from google import genai

# ---------- LOAD ENV ----------
load_dotenv()
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY")
ALPHA_API_KEY = os.getenv("ALPHA_API_KEY")
GOOGLE_API_KEY = os.getenv("GOOGLE_API_KEY")
SPREADSHEET_ID = os.getenv("SPREADSHEET_ID")

if not GEMINI_API_KEY:
    raise ValueError("GEMINI_API_KEY not set")

client = genai.Client(api_key=GEMINI_API_KEY)
app = Flask(__name__, template_folder="templates")
chat_history = []

# ---------- FOREX HELPERS ----------
def get_forex_rate(base, quote):
    base, quote = base.upper(), quote.upper()
    if ALPHA_API_KEY:
        try:
            r = requests.get(
                "https://www.alphavantage.co/query",
                params={"function":"CURRENCY_EXCHANGE_RATE","from_currency":base,"to_currency":quote,"apikey":ALPHA_API_KEY},
                timeout=10
            ).json()
            rate = r.get("Realtime Currency Exchange Rate", {}).get("5. Exchange Rate")
            if rate: return float(rate)
        except: pass
    try:
        r = requests.get(f"https://api.exchangerate.host/convert?from={base}&to={quote}", timeout=8).json()
        return float(r.get("result")) if r.get("result") else None
    except: return None

def get_historical_series(base, quote, days=30):
    try:
        end = time.strftime("%Y-%m-%d")
        start_ts = time.time() - days*86400
        start = time.strftime("%Y-%m-%d", time.localtime(start_ts))
        r = requests.get(f"https://api.exchangerate.host/timeseries?start_date={start}&end_date={end}&base={base}&symbols={quote}", timeout=10).json()
        if r.get("success"):
            rates = r.get("rates", {})
            dates = sorted(rates.keys())
            series = [{"date": d, "rate": rates[d].get(quote)} for d in dates]
            return series
    except: pass
    return []

def compute_sma(values, window=5):
    sm = []
    for i in range(len(values)):
        if i+1<window: sm.append(None)
        else: sm.append(sum(values[i+1-window:i+1])/window)
    return sm

def get_google_sheet_data(spreadsheet_id, range_name="Sheet1!A1:B10"):
    url = f"https://sheets.googleapis.com/v4/spreadsheets/{spreadsheet_id}/values/{range_name}?key={GOOGLE_API_KEY}"
    try:
        r = requests.get(url, timeout=10).json()
        return r.get("values", [])
    except: return []

# ---------- SSE CHAT ----------
@app.route("/stream_chat_sse")
def stream_chat_sse():
    message = request.args.get("message", "").strip()
    if not message:
        return jsonify({"chunk":"Please type a message."})

    chat_history.append({"role":"user","content":message})

    pairs = re.findall(r'\b([A-Z]{3,4})/([A-Z]{3,4})\b', message.upper())
    chart_payload = []
    forex_reply_lines = []

    for base, quote in pairs:
        rate = get_forex_rate(base, quote)
        forex_reply_lines.append(f"{base}/{quote}: {rate:.6f}" if rate else f"{base}/{quote}: N/A")
        if re.search(r'\b(chart|plot|history|graph)\b', message.lower()):
            series = get_historical_series(base, quote, days=60)
            if series:
                dates = [p["date"] for p in series]
                rates = [p["rate"] for p in series]
                sma = compute_sma([r for r in rates])
                chart_payload.append({"pair":f"{base}/{quote}","dates":dates,"rates":rates,"sma":sma})

    forex_reply = "\n".join(forex_reply_lines) if forex_reply_lines else ""
    sheet_data = get_google_sheet_data(SPREADSHEET_ID)
    sheet_text = "\n".join([", ".join(row) for row in sheet_data]) if sheet_data else "No extra sheet data."

    messages = [{"role":"system","content":"You are a professional Forex assistant."}] + chat_history
    if forex_reply:
        messages.append({"role":"system","content":f"Real-time rates:\n{forex_reply}"})
    messages.append({"role":"system","content":f"Google Sheet Data:\n{sheet_text}"})

    def generate():
        bot_accum = ""
        try:
            # FIXED: Gemini 1.5 streaming
            stream = client.responses.stream(
                model="gemini-1.5",
                input=messages
            )
            for chunk in stream:
                if hasattr(chunk, 'output_text') and chunk.output_text:
                    bot_accum += chunk.output_text
                    payload = {"chunk": chunk.output_text}
                    if chart_payload: payload["chart"] = chart_payload
                    yield f"data: {json.dumps(payload)}\n\n"
            chat_history.append({"role":"assistant","content":bot_accum})
        except Exception as e:
            yield f"data: {json.dumps({'chunk': f'(Error) {e}'})}\n\n"

    return Response(generate(), mimetype="text/event-stream")

# ---------- MINI CHART ----------
@app.route("/get_historical_series")
def mini_series():
    base = request.args.get("base", "EUR")
    quote = request.args.get("quote", "USD")
    days = int(request.args.get("days", 5))
    series = get_historical_series(base, quote, days)
    dates = [p["date"] for p in series]
    rates = [p["rate"] for p in series]
    sma = compute_sma([r for r in rates])
    return jsonify({"dates": dates, "rates": rates, "sma": sma})

# ---------- HOMEPAGE ----------
@app.route("/")
def index():
    return render_template("chat.html")

if __name__=="__main__":
    app.run(debug=True, threaded=True)

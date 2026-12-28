import time, json, os, threading, requests
from websocket import WebSocketApp
import pandas as pd, numpy as np, ta
from datetime import datetime
from io import BytesIO
from dotenv import load_dotenv
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
import telebot

load_dotenv()

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")
POCKET_SSID = os.getenv("POCKET_SSID")
POCKET_UID = int(os.getenv("POCKET_UID", "0"))
ASSET = os.getenv("ASSET", "EURUSD")

TIMEFRAME = 60
MIN_CANDLES = 60
MIN_RSI = 28
MAX_RSI = 72
VOLUME_MULTIPLIER = 2.0
EMA_FAST = 9
EMA_SLOW = 21

bot = telebot.TeleBot(TELEGRAM_BOT_TOKEN)

@bot.message_handler(commands=['start'])
def start_cmd(message):
    bot.reply_to(message, "✅ Bot is WORKING!\n\n📊 Asset: " + ASSET + "\n🔌 Pocket Option: Connected\n🤖 Signals: ON\n\nWait for next CALL / PUT signal. E go come with chart.")

@bot.message_handler(commands=['status'])
def status_cmd(message):
    bot.reply_to(message, f"🟢 Bot is running\nAsset: {ASSET}\nCandles collected: {len(signal_bot.df) if signal_bot else 0}")

def telegram_polling():
    print("[*] Telegram polling started...")
    while True:
        try:
            bot.polling(none_stop=True, interval=2, timeout=20)
        except Exception as e:
            print(f"[!] Telegram polling error: {e}")
            time.sleep(5)

class PocketOptionSignalBot:
    def __init__(self):
        self.ws_url = "wss://ws.po.trade/socket.io/?EIO=3&transport=websocket"
        self.ws = None
        self.df = pd.DataFrame(columns=["open", "high", "low", "close", "volume", "timestamp"])
        self.last_signal_time = 0
        self.signal_cooldown = 90
        self.authenticated = False

    def resolve_ip(self, hostname):
        # Bypass Seyori blocked DNS, use Cloudflare DNS over HTTPS
        try:
            r = requests.get(f"https://1.1.1.1/dns-query?name={hostname}&type=A", headers={"Accept": "application/dns-json"}, timeout=10)
            data = r.json()
            ip = data["Answer"][0]["data"]
            print(f"[+] Resolved {hostname} -> {ip} via Cloudflare DNS")
            return ip
        except Exception as e:
            print(f"[!] DNS resolve failed, trying Google DNS: {e}")
            try:
                r = requests.get(f"https://dns.google/resolve?name={hostname}&type=A", timeout=10)
                ip = r.json()["Answer"][0]["data"]
                print(f"[+] Resolved {hostname} -> {ip} via Google DNS")
                return ip
            except Exception as e2:
                print(f"[!] All DNS failed: {e2}")
                return hostname

    def start_websocket(self):
        print("[*] Connecting to Pocket Option with SSID...")
        ip = self.resolve_ip("ws.po.trade")
        ws_url_ip = f"wss://{ip}/socket.io/?EIO=3&transport=websocket"
        print(f"[*] Connecting to {ws_url_ip} with Host: ws.po.trade")
        self.ws = WebSocketApp(
            ws_url_ip,
            header=["Host: ws.po.trade", "Origin: https://po.trade"],
            on_open=self.on_open,
            on_message=self.on_message,
            on_error=self.on_error,
            on_close=self.on_close
        )
        self.ws.run_forever(ping_interval=25, ping_timeout=10, sslopt={"server_hostname": "ws.po.trade", "cert_reqs": 2})

    def on_open(self, ws):
        print("[+] WebSocket opened. Sending auth...")
        ws.send('40')
        time.sleep(1)
        auth_msg = f'42["auth",{{"session":"{POCKET_SSID}","isDemo":0,"uid":{POCKET_UID},"platformId":1}}]'
        ws.send(auth_msg)
        print("[*] Auth sent, waiting for success...")

    def on_message(self, ws, message):
        try:
            if 'auth' in message and '"success"' in message:
                print(f"[+] AUTH RESPONSE: {message[:200]}")
                if not self.authenticated:
                    self.authenticated = True
                    print("[+] ✅ SUCCESSFULLY LOGGED INTO POCKET OPTION ACCOUNT")
                    self.send_telegram(f"✅ <b>SUCCESS! Connected to Pocket Option Account</b>\n\n🔐 Login: <b>Authenticated with SSID</b>\n📊 Asset: <b>{ASSET}</b>\n📈 Feed: <b>Live Real Account Feed</b>\n\n🤖 Bot is now analysing candles...\nSend /start to check bot.")
                    time.sleep(1)
                    ws.send(f'42["candles/subscribe",{{"name":"{ASSET}","timeframe":{TIMEFRAME}}}]')
                    print(f"[+] Subscribed to {ASSET}")
                return
            if '"profile"' in message and not self.authenticated:
                self.authenticated = True
                print("[+] ✅ PROFILE RECEIVED - AUTH SUCCESS")
                self.send_telegram(f"✅ <b>SUCCESS! Connected to Pocket Option Account</b>\n\n📊 Asset: <b>{ASSET}</b>\n🤖 Bot is analysing now...")
                ws.send(f'42["candles/subscribe",{{"name":"{ASSET}","timeframe":{TIMEFRAME}}}]')
                return
            if not message.startswith('42["candles/tick"'):
                return
            data = json.loads(message[2:])[1]
            candle = data.get("candle")
            if not candle:
                return
            ts = datetime.fromtimestamp(candle["at"])
            new_row = {"timestamp": ts, "open": float(candle["open"]), "high": float(candle["high"]), "low": float(candle["low"]), "close": float(candle["close"]), "volume": float(candle.get("volume", 0))}
            self.df = pd.concat([self.df, pd.DataFrame([new_row])], ignore_index=True)
            self.df = self.df.tail(150).reset_index(drop=True)
            print(f"[+] Candle {ts.strftime('%H:%M:%S')} | Close: {new_row['close']:.5f} | Total: {len(self.df)}")
            self.check_signal()
        except Exception as e:
            print(f"[!] Message error: {e}")

    def create_chart(self, signal_type):
        df = self.df.tail(50).copy()
        if len(df) < 20:
            return None
        fig, ax = plt.subplots(figsize=(10, 5), facecolor='#0e1117')
        ax.set_facecolor('#0e1117')
        ax.plot(df["timestamp"], df["close"], color='#00d4ff', linewidth=1.8, label='Price')
        if "ema_fast" in df.columns:
            ax.plot(df["timestamp"], df["ema_fast"], color='#00ff88', linewidth=1.3, label=f'EMA {EMA_FAST}')
        if "ema_slow" in df.columns:
            ax.plot(df["timestamp"], df["ema_slow"], color='#ff6b6b', linewidth=1.3, label=f'EMA {EMA_SLOW}')
        last = df.iloc[-1]
        color = '#00ff88' if signal_type == "CALL" else '#ff4444'
        ax.scatter(last["timestamp"], last["close"], color=color, s=140, zorder=5, edgecolors='white', linewidth=1.5)
        ax.set_title(f"{ASSET} | {signal_type} | {TIMEFRAME}s", color='white', fontsize=14, pad=10)
        ax.tick_params(colors='white')
        ax.legend(loc='upper left', facecolor='#1a1a1a', edgecolor='none', labelcolor='white')
        ax.grid(True, alpha=0.25, color='gray')
        ax.xaxis.set_major_formatter(mdates.DateFormatter('%H:%M'))
        plt.xticks(rotation=30)
        plt.tight_layout()
        buf = BytesIO()
        plt.savefig(buf, format='png', dpi=130, facecolor=fig.get_facecolor())
        buf.seek(0)
        plt.close(fig)
        return buf

    def check_signal(self):
        if len(self.df) < MIN_CANDLES:
            return
        now = time.time()
        if now - self.last_signal_time < self.signal_cooldown:
            return
        df = self.df.copy()
        close = df["close"]
        df["ema_fast"] = ta.trend.EMAIndicator(close, window=EMA_FAST).ema_indicator()
        df["ema_slow"] = ta.trend.EMAIndicator(close, window=EMA_SLOW).ema_indicator()
        df["rsi"] = ta.momentum.RSIIndicator(close, window=14).rsi()
        df["macd"] = ta.trend.MACD(close).macd()
        df["macd_signal"] = ta.trend.MACD(close).macd_signal()
        bb = ta.volatility.BollingerBands(close, window=20, window_dev=2)
        df["bb_high"] = bb.bollinger_hband()
        df["bb_low"] = bb.bollinger_lband()
        df["vol_sma"] = df["volume"].rolling(20).mean()
        self.df = df
        latest = df.iloc[-1]
        prev = df.iloc[-2]
        rsi = latest["rsi"]
        vol_spike = latest["volume"] > latest["vol_sma"] * VOLUME_MULTIPLIER
        ema_bull = latest["ema_fast"] > latest["ema_slow"]
        ema_bear = latest["ema_fast"] < latest["ema_slow"]
        macd_bull = latest["macd"] > latest["macd_signal"]
        macd_bear = latest["macd"] < latest["macd_signal"]
        bullish_engulf = (prev["close"] < prev["open"] and latest["close"] > latest["open"] and latest["close"] > prev["open"] and latest["open"] < prev["close"])
        bearish_engulf = (prev["close"] > prev["open"] and latest["close"] < latest["open"] and latest["close"] < prev["open"] and latest["open"] > prev["close"])
        near_lower_bb = latest["close"] <= latest["bb_low"] * 1.002
        near_upper_bb = latest["close"] >= latest["bb_high"] * 0.998
        if (bullish_engulf and rsi < MIN_RSI and ema_bull and macd_bull and vol_spike and near_lower_bb):
            caption = f"🟢 <b>CALL SIGNAL</b>\n\nAsset: <b>{ASSET}</b>\nTime: {latest['timestamp'].strftime('%Y-%m-%d %H:%M:%S')}\nPrice: <b>{latest['close']:.5f}</b>\nRSI: {rsi:.1f}\n\n⏱ <b>Expiry: 1-5 min</b>"
            self.send_telegram_photo(caption, self.create_chart("CALL"))
            self.last_signal_time = now
        elif (bearish_engulf and rsi > MAX_RSI and ema_bear and macd_bear and vol_spike and near_upper_bb):
            caption = f"🔴 <b>PUT SIGNAL</b>\n\nAsset: <b>{ASSET}</b>\nTime: {latest['timestamp'].strftime('%Y-%m-%d %H:%M:%S')}\nPrice: <b>{latest['close']:.5f}</b>\nRSI: {rsi:.1f}\n\n⏱ <b>Expiry: 1-5 min</b>"
            self.send_telegram_photo(caption, self.create_chart("PUT"))
            self.last_signal_time = now

    def send_telegram(self, text):
        try:
            bot.send_message(TELEGRAM_CHAT_ID, text, parse_mode="HTML")
        except Exception as e:
            print(f"[!] Telegram failed: {e}")

    def send_telegram_photo(self, caption, photo_buf):
        if photo_buf is None:
            self.send_telegram(caption)
            return
        try:
            bot.send_photo(TELEGRAM_CHAT_ID, photo_buf, caption=caption, parse_mode="HTML")
        except Exception as e:
            print(f"[!] Photo failed: {e}")
            self.send_telegram(caption)

    def on_error(self, ws, error):
        print(f"[!] WebSocket error: {error}")

    def on_close(self, ws, close_status_code, close_msg):
        print(f"[-] Closed. Reconnecting in 12s...")
        self.authenticated = False
        time.sleep(12)
        self.start_websocket()

signal_bot = PocketOptionSignalBot()

if __name__ == "__main__":
    print("🚀 Pocket Option Signal Bot - SSID AUTH - STARTING")
    t = threading.Thread(target=telegram_polling, daemon=True)
    t.start()
    signal_bot.start_websocket()
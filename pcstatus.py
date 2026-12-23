"""
pcstatus.py – skickar temperaturer och andra sensorvärden från din Windows-dator
till Spotify-skärmen.

Så funkar det:
  LibreHardwareMonitor (med "Remote web server" påslagen) läser sensorerna.
  Det här skriptet hämtar värdena från http://localhost:8085/data.json varje sekund
  och gör dem tillgängliga för skärmen på två sätt (välj på skärmen under Datorstatus):
    - Lokalt nätverk: skärmen hämtar direkt från datorn, t.ex. http://192.168.1.10:8086
    - Internet: värdena skickas krypterat (TLS) via en MQTT-tjänst.
  Båda skyddas av din hemliga kopplingsnyckel.

Kräver: Python 3.8+ och  pip install paho-mqtt

Första gången: kör  python pcstatus.py  i ett terminalfönster och klistra in
kopplingsnyckeln från skärmen (⋮ → Datorstatus…). Nyckeln sparas i pcstatus.key
bredvid skriptet, så efter det kan skriptet startas utan fönster med pythonw.
"""

import json
import os
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import re
import socket
import sys
import time
import urllib.error
import urllib.request
import uuid

try:
    from paho.mqtt import client as mqtt
except ImportError:
    print("Paketet paho-mqtt saknas. Installera det med:  pip install paho-mqtt")
    sys.exit(1)

# ---------- Inställningar ----------
LHM_URL = "http://localhost:8085/data.json"   # LibreHardwareMonitors webbserver
LHM_USER = ""                                 # fyll i om du slagit på inloggning i LHM
LHM_PASSWORD = ""
BROKER_HOST = "broker.hivemq.com"             # samma tjänst som skärmen använder
BROKER_PORT = 8883                            # 8883 = MQTT över TLS (krypterat)
USE_TLS = True
USE_MQTT = True                               # skicka via internet (MQTT). Sätt False om du bara kör lokalt
LOCAL_SERVER = True                           # låt skärmen hämta direkt från datorn på hemnätverket
LOCAL_PORT = 8086                             # porten för det (skärmen behöver samma)
INTERVAL = 1                                  # sekunder mellan uppdateringar av valda värden
CATALOG_INTERVAL = 120                        # sekunder mellan uppdateringar av hela sensorlistan
# -----------------------------------

HERE = os.path.dirname(os.path.abspath(__file__))
KEY_FILE = os.path.join(HERE, "pcstatus.key")
KEY_RE = re.compile(r"^[a-z0-9]{16,64}$")

# Vilken sorts hårdvara en nod är, utifrån LibreHardwareMonitors ikon
CATEGORIES = {
    "cpu": "CPU", "nvidia": "GPU", "ati": "GPU", "amd": "GPU", "intel": "GPU", "gpu": "GPU",
    "ram": "RAM", "hdd": "Disk", "nic": "Nätverk", "mainboard": "Moderkort",
    "battery": "Batteri", "chip": "Moderkort", "psu": "Nätagg", "cooler": "Kylning",
}
# Ikoner som LibreHardwareMonitor använder för grupper ("Temperatures", "Load" …), inte hårdvara
GROUP_ICONS = {
    "temperature", "load", "clock", "fan", "voltage", "power", "data", "factor", "level",
    "control", "throughput", "energy", "noise", "current", "timing", "humidity", "computer",
}
# Ett tal, ev. med tusentalsavgränsare (mellanslag) och decimaltecken (punkt eller komma)
NUMBER = re.compile(r"-?\d{1,3}(?:[ \u00a0\u202f]\d{3})+(?:[.,]\d+)?|-?[\d.,]*\d")


def log(*a):
    # pythonw har inget fönster att skriva till, så tysta utskrifter där
    if sys.stdout is not None:
        try:
            print(time.strftime("%H:%M:%S"), *a, flush=True)
        except Exception:
            pass


def load_key():
    if len(sys.argv) > 1 and KEY_RE.match(sys.argv[1].strip().lower()):
        key = sys.argv[1].strip().lower()
    elif os.path.exists(KEY_FILE):
        with open(KEY_FILE, encoding="utf-8") as f:
            key = f.read().strip().lower()
    else:
        if sys.stdin is None:
            sys.exit(1)  # startad utan fönster och ingen nyckel sparad
        key = input("Klistra in kopplingsnyckeln från skärmen (⋮ → Datorstatus…): ").strip().lower()
    if not KEY_RE.match(key):
        log("Det där ser inte ut som en kopplingsnyckel (16–64 tecken, a–z och 0–9).")
        sys.exit(1)
    with open(KEY_FILE, "w", encoding="utf-8") as f:
        f.write(key)
    return key


def category(image_url, text):
    name = os.path.splitext(os.path.basename(image_url or ""))[0].lower()
    if name in CATEGORIES:
        return CATEGORIES[name]
    low = (text or "").lower()
    if any(w in low for w in ("geforce", "radeon", "rtx", "gtx", "arc ")):
        return "GPU"
    return text or "Övrigt"


def parse_value(raw):
    """'52,3 °C' -> (52.3, '°C')"""
    if not isinstance(raw, str):
        return None, ""
    m = NUMBER.search(raw)
    if not m:
        return None, ""
    txt = re.sub(r"[ \u00a0\u202f]", "", m.group(0))
    if "," in txt and "." in txt:          # 4,549.8 eller 4.549,8: sista tecknet är decimaltecknet
        dec = "," if txt.rfind(",") > txt.rfind(".") else "."
        txt = txt.replace("." if dec == "," else ",", "").replace(",", ".")
    else:
        txt = txt.replace(",", ".")
    try:
        num = float(txt)
    except ValueError:
        return None, ""
    unit = (raw[:m.start()] + raw[m.end():]).strip()
    return num, unit


def collect(node, hw=None, cat=None, out=None):
    """Går igenom LibreHardwareMonitors träd och plockar ut alla sensorer."""
    if out is None:
        out = []
    image = node.get("ImageURL") or ""
    icon = os.path.splitext(os.path.basename(image))[0].lower()
    # En hårdvarunod har en egen ikon (cpu.png, nvidia.png …) eller ett HardwareId
    if not node.get("Type") and (node.get("HardwareId") or ("images_icon/" in image and icon not in GROUP_ICONS)):
        hw = node.get("Text") or hw
        cat = category(image, hw)
    is_sensor = bool(node.get("SensorId")) or (
        bool(node.get("Type")) and node.get("Value") not in (None, "") and not node.get("Children"))
    if is_sensor:
        v, u = parse_value(node.get("Value"))
        if v is not None:
            out.append({
                "id": node.get("SensorId") or f"{hw}/{node.get('Type')}/{node.get('Text')}",
                "hw": hw or "",
                "cat": cat or "",
                "name": node.get("Text") or "",
                "type": node.get("Type"),
                "v": round(v, 2),
                "u": u,
            })
    for child in node.get("Children") or []:
        collect(child, hw, cat, out)
    return out


def read_lhm():
    req = urllib.request.Request(LHM_URL)
    if LHM_USER:
        import base64
        token = base64.b64encode(f"{LHM_USER}:{LHM_PASSWORD}".encode()).decode()
        req.add_header("Authorization", "Basic " + token)
    with urllib.request.urlopen(req, timeout=5) as r:
        return collect(json.loads(r.read().decode("utf-8-sig")))


def make_client(key, state):
    cid = "pcstatus-" + uuid.uuid4().hex[:10]
    try:
        c = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id=cid)
    except AttributeError:  # paho-mqtt 1.x
        c = mqtt.Client(client_id=cid)
    base = f"spotifyskarm/{key}/"
    status = base + "status"
    c.will_set(status, "offline", qos=1, retain=True)
    if USE_TLS:
        c.tls_set()
    c.reconnect_delay_set(min_delay=2, max_delay=60)

    def on_connect(client, userdata, flags, reason, properties=None):
        log("Ansluten till", BROKER_HOST)
        client.publish(status, state.get("status", "online"), qos=1, retain=True)
        # Skärmen berättar vilka värden den vill ha (sel) och ber ibland om hela listan (req)
        client.subscribe([(base + "sel", 1), (base + "req", 0)])
        state["want_all"] = True

    def on_message(client, userdata, msg):
        if msg.topic.endswith("/sel"):
            try:
                ids = json.loads(msg.payload.decode("utf-8"))
                state["sel"] = set(i for i in ids if isinstance(i, str)) if isinstance(ids, list) else None
                log(f"Skärmen vill ha {len(state['sel'] or [])} värden.")
            except ValueError:
                pass
        elif msg.topic.endswith("/req"):
            state["want_all"] = True

    c.on_message = on_message

    def on_disconnect(client, userdata, *args):
        log("Tappade anslutningen, försöker igen …")

    c.on_connect = on_connect
    c.on_disconnect = on_disconnect
    c.connect_async(BROKER_HOST, BROKER_PORT, keepalive=30)
    c.loop_start()
    return c


def set_status(client, key, state, value):
    if state.get("status") != value:
        state["status"] = value
        if client:
            client.publish(f"spotifyskarm/{key}/status", value, qos=1, retain=True)


def lan_ip():
    """Datorns adress på hemnätverket (skickar inget, frågar bara Windows vilken väg som används)."""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("192.168.0.1", 9))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except OSError:
        return "datorns-ip"


def start_local_server(key, state, host):
    """En liten webbserver som skärmen kan hämta värden från på hemnätverket."""

    class Handler(BaseHTTPRequestHandler):
        def _headers(self, code, ctype="application/json; charset=utf-8"):
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Cache-Control", "no-store")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "*")
            self.send_header("Access-Control-Allow-Private-Network", "true")
            self.end_headers()

        def do_OPTIONS(self):
            self._headers(204)

        def do_GET(self):
            url = urllib.parse.urlparse(self.path)
            q = urllib.parse.parse_qs(url.query)
            if url.path == "/":
                self._headers(200, "text/plain; charset=utf-8")
                self.wfile.write("Datorstatus körs.".encode("utf-8"))
                return
            if q.get("key", [""])[0] != key:
                self._headers(403)
                self.wfile.write(b'{"error":"key"}')
                return
            sensors = state.get("sensors") or []
            if url.path == "/all":
                chosen = sensors
            elif url.path == "/pc":
                ids = None
                if q.get("sel"):
                    try:
                        ids = set(json.loads(q["sel"][0]))
                    except ValueError:
                        ids = None
                chosen = [x for x in sensors if x["id"] in ids] if ids is not None else \
                         [x for x in sensors if x["type"] == "Temperature"]
            else:
                self._headers(404)
                return
            body = json.dumps({"t": state.get("t", 0), "host": host, "status": state.get("status", "online"),
                               "s": chosen}, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            self._headers(200)
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    try:
        srv = ThreadingHTTPServer(("0.0.0.0", LOCAL_PORT), Handler)
    except OSError as e:
        log(f"Kunde inte starta den lokala servern på port {LOCAL_PORT}:", e)
        return
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    log(f"Lokalt nätverk: skriv  {lan_ip()}:{LOCAL_PORT}  som datorns adress på skärmen.")
    log("Om Windows frågar om brandväggen: tillåt Python på privata nätverk.")


def main():
    key = load_key()
    topic = f"spotifyskarm/{key}/pc"
    topic_all = f"spotifyskarm/{key}/all"
    host = socket.gethostname()
    state = {"status": "online", "sel": None, "want_all": True}
    last_all = 0
    client = make_client(key, state) if USE_MQTT else None
    log("Kopplingsnyckel:", key[:4] + "…" + key[-4:], "(ska stämma med skärmen)")
    if LOCAL_SERVER:
        start_local_server(key, state, host)
    log("Skickar sensorvärden var", INTERVAL, "s. Avsluta med Ctrl+C.")
    warned = None
    first = True
    while True:
        start = time.time()
        try:
            sensors = read_lhm()
            if not sensors:
                raise ValueError("data.json innehöll inga sensorer")
            now = int(time.time())
            state["sensors"], state["t"] = sensors, now      # för den lokala servern
            if not client:
                set_status(client, key, state, "online")
                if first or warned:
                    log(f"Läser {len(sensors)} sensorvärden.")
                    first, warned = False, None
                time.sleep(max(0.2, INTERVAL - (time.time() - start)))
                continue
            # Hela listan (för inställningarna på skärmen) bara ibland eller när skärmen ber om den
            if state.get("want_all") or time.time() - last_all > CATALOG_INTERVAL:
                state["want_all"] = False
                last_all = time.time()
                client.publish(topic_all, json.dumps({"t": now, "host": host, "s": sensors},
                               ensure_ascii=False, separators=(",", ":")), qos=0, retain=True)
            # Valda värden var tredje sekund. Innan skärmen valt något: alla temperaturer.
            sel = state.get("sel")
            chosen = [x for x in sensors if x["id"] in sel] if sel is not None else \
                     [x for x in sensors if x["type"] == "Temperature"]
            client.publish(topic, json.dumps({"t": now, "host": host, "s": chosen},
                           ensure_ascii=False, separators=(",", ":")), qos=0, retain=True)
            set_status(client, key, state, "online")
            if first or warned:
                log(f"Skickar {len(sensors)} sensorvärden till skärmen.")
                first, warned = False, None
        except (urllib.error.URLError, OSError) as e:
            set_status(client, key, state, "nolhm")
            if warned != "lhm":
                log("Får inget svar från LibreHardwareMonitor på", LHM_URL,
                    "– kör programmet, och är Options → Remote web server → Run påslaget?", f"({e})")
                warned = "lhm"
        except Exception as e:  # oväntat fel: logga och fortsätt i stället för att stanna
            set_status(client, key, state, "nolhm")
            if warned != "err":
                log("Oväntat fel när sensorerna lästes:", repr(e))
                warned = "err"
        time.sleep(max(0.5, INTERVAL - (time.time() - start)))


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log("Avslutar.")

"""
pcstatus.py – skickar temperaturer och andra sensorvärden från din Windows-dator
till Spotify-skärmen.

Så funkar det:
  LibreHardwareMonitor (med "Remote web server" påslagen) läser sensorerna.
  Det här skriptet hämtar värdena från http://localhost:8085/data.json var tredje
  sekund och skickar dem krypterat (TLS) till en MQTT-tjänst. Skärmen lyssnar på
  samma kanal. Kanalen bestäms av din hemliga kopplingsnyckel.

Kräver: Python 3.8+ och  pip install paho-mqtt

Första gången: kör  python pcstatus.py  i ett terminalfönster och klistra in
kopplingsnyckeln från skärmen (⋮ → Datorstatus…). Nyckeln sparas i pcstatus.key
bredvid skriptet, så efter det kan skriptet startas utan fönster med pythonw.
"""

import json
import os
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
INTERVAL = 3                                  # sekunder mellan uppdateringar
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
    status = f"spotifyskarm/{key}/status"
    c.will_set(status, "offline", qos=1, retain=True)
    if USE_TLS:
        c.tls_set()
    c.reconnect_delay_set(min_delay=2, max_delay=60)

    def on_connect(client, userdata, flags, reason, properties=None):
        log("Ansluten till", BROKER_HOST)
        client.publish(status, state.get("status", "online"), qos=1, retain=True)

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
        client.publish(f"spotifyskarm/{key}/status", value, qos=1, retain=True)


def main():
    key = load_key()
    topic = f"spotifyskarm/{key}/pc"
    host = socket.gethostname()
    state = {"status": "online"}
    client = make_client(key, state)
    log("Kopplingsnyckel:", key[:4] + "…" + key[-4:], "(ska stämma med skärmen)")
    log("Skickar sensorvärden var", INTERVAL, "s. Avsluta med Ctrl+C.")
    warned = None
    first = True
    while True:
        start = time.time()
        try:
            sensors = read_lhm()
            if not sensors:
                raise ValueError("data.json innehöll inga sensorer")
            payload = json.dumps({"t": int(time.time()), "host": host, "s": sensors},
                                 ensure_ascii=False, separators=(",", ":"))
            client.publish(topic, payload, qos=0, retain=True)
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

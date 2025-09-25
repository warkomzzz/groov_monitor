#!/usr/bin/env python3
import json, time, math, signal, sys, argparse
from datetime import datetime, timezone
try:
    # Python 3.9+
    from zoneinfo import ZoneInfo
except Exception:  # pragma: no cover
    ZoneInfo = None
from typing import Any, Dict, List
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import subprocess, shlex, re
from pymongo import MongoClient, ASCENDING, DESCENDING
from pymongo.errors import PyMongoError
from urllib3.exceptions import InsecureRequestWarning
requests.packages.urllib3.disable_warnings(category=InsecureRequestWarning)

STOP = False
def handle_signal(signum, frame):
    global STOP
    STOP = True
for s in (signal.SIGINT, signal.SIGTERM):
    signal.signal(s, handle_signal)

def load_cfg(path="config.json"):
    with open(path, "r", encoding="utf-8") as fh:
        return json.load(fh)

def ensure_indexes(coll, ttl_days: int):
    coll.create_index(
        [("device_ip", ASCENDING), ("endpoint", ASCENDING), ("name", ASCENDING), ("ts", DESCENDING)],
        name="by_device_ep_name_ts"
    )
    if ttl_days and ttl_days > 0:
        seconds = int(ttl_days * 86400)
        coll.create_index("ts", name="ts_ttl", expireAfterSeconds=seconds)

def as_bool(v: Any):
    if isinstance(v, bool): return v, v
    if isinstance(v, str):
        low = v.strip().lower()
        if low in ("true","1","on","si","sí"): return True, v
        if low in ("false","0","off","no"): return False, v
    return None, v

def as_float_or_nan(v: Any):
    if isinstance(v,(int,float)):
        if isinstance(v,float) and (math.isnan(v) or v!=v): return None,v,True
        return float(v),v,False
    if isinstance(v,str):
        if v.strip().lower()=="nan": return None,v,True
        try: return float(v),v,False
        except: return None,v,False
    return None,v,False

def fetch_one(ip, api_key, endpoint, timeout=6, session: requests.Session=None):
    # Soporta endpoints bajo ios/* (analogInputs/digitalInputs) y bajo vars/* (p.ej. vars/floats)
    if str(endpoint).startswith("vars/"):
        url=f"https://{ip}/pac/device/strategy/{endpoint}"
    else:
        url=f"https://{ip}/pac/device/strategy/ios/{endpoint}"
    sess = session or requests
    r=sess.get(url,headers={"apiKey":api_key},verify=False,timeout=timeout)
    r.raise_for_status()
    data=r.json()
    if not isinstance(data,list):
        raise ValueError(f"Respuesta inesperada {ip} {endpoint}")
    return data

def fetch_modpoll_values(modpoll_path: str, ip: str, unit_id: int=2, port: int=502,
                         start: int=1, count: int=8, dtype: str="4:float", timeout: int=6):
    """
    Ejecuta modpoll y regresa un dict {index:int -> value:float} basado en la salida.
    Espera líneas del tipo: "[3]: 1.2345".
    """
    cmd = [modpoll_path, "-m","tcp","-a",str(unit_id),"-r",str(start),"-c",str(count),"-t",dtype,"-1","-p",str(port), ip]
    try:
        cp = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    except Exception as e:
        raise RuntimeError(f"modpoll fallo: {e}")
    if cp.returncode != 0:
        raise RuntimeError(f"modpoll rc={cp.returncode} stderr={cp.stderr.strip()}")
    out = cp.stdout
    res = {}
    for line in out.splitlines():
        m = re.match(r"^\[(\d+)\]\s*:\s*([-+]?\d+(?:\.\d+)?)", line.strip())
        if m:
            idx = int(m.group(1)); val = float(m.group(2))
            res[idx] = val
    return res

def main():
    parser=argparse.ArgumentParser(description="Groov -> Mongo collector")
    parser.add_argument("--once", action="store_true", help="Ejecuta una sola iteración y sale")
    parser.add_argument("--ip", dest="only_ip", help="Filtra por una IP específica")
    parser.add_argument("--config", default="config.json", help="Ruta a config.json (default: ./config.json)")
    args=parser.parse_args()

    cfg=load_cfg(args.config)
    devices=cfg["devices"]
    disabled_names = set(cfg.get("disabled_names", []))
    if args.only_ip:
        devices=[d for d in devices if d.get("ip")==args.only_ip]
        if not devices:
            print(f"[ERROR] No se encontró el dispositivo {args.only_ip} en config.json")
            return 2
    client=MongoClient(cfg["mongo"]["uri"],appname="groov-collector")
    try:
        _=client.admin.command("ping")
    except Exception as e:
        print(f"[ERROR] No se pudo conectar/ping a MongoDB {cfg['mongo']['uri']}: {e}")
        return 2
    coll=client[cfg["mongo"]["db"]][cfg["mongo"]["collection"]]
    ensure_indexes(coll,int(cfg["mongo"].get("ttl_days",0)))
    period=float(cfg.get("sample_period_s",2.0))
    tz_name=str(cfg.get("timezone","UTC"))
    if ZoneInfo is None and tz_name.upper() != "UTC":
        print(f"[WARN] zoneinfo no disponible; se usará UTC")
        tz = timezone.utc
    else:
        try:
            tz = timezone.utc if tz_name.upper()=="UTC" else ZoneInfo(tz_name)
        except Exception:
            print(f"[WARN] Zona horaria inválida '{tz_name}', usando UTC")
            tz = timezone.utc
    ips=", ".join([d.get("ip","?") for d in devices])
    print(f"[OK] Config: {args.config}; dispositivos: [{ips}]")
    print(f"[OK] Conectado a MongoDB en {cfg['mongo']['uri']}, db={cfg['mongo']['db']}, coll={cfg['mongo']['collection']}")

    # Reutilizamos una sesión HTTP con reintentos para continuidad.
    session = requests.Session()
    retry = Retry(total=3, backoff_factor=0.5, status_forcelist=[500,502,503,504],
                  allowed_methods=["GET"], raise_on_status=False)
    adapter = HTTPAdapter(max_retries=retry, pool_maxsize=10)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    while not STOP:
        t0=time.monotonic()
        # Timestamp en UTC con zona horaria explícita (recomendado) y hora local como ISO para visualización.
        # PyMongo acepta datetime aware en UTC y lo almacena en BSON como UTC.
        ts_utc=datetime.now(timezone.utc)
        ts_local_iso=datetime.now(tz).isoformat()
        bulk=[]
        fetched_by_ip={}
        for dev in devices:
            for ep in dev.get("endpoints",["analogInputs","digitalInputs"]):
                try: items=fetch_one(dev["ip"],dev["api_key"],ep, session=session)
                except Exception as e:
                    print(f"[WARN] Falló lectura {dev['ip']} {ep}: {e}"); continue
                fetched_by_ip.setdefault(dev["ip"],0)
                fetched_by_ip[dev["ip"]]+=len(items)
                for it in items:
                    name=it.get("name","")
                    if name in disabled_names:
                        continue
                    raw=it.get("value",None)
                    doc={
                        "ts": ts_utc,                 # UTC naive para TTL/ordenamiento
                        "ts_local": ts_local_iso,     # Hora local ISO8601 (string)
                        "tz": tz_name,
                        "device_ip":dev["ip"],
                        "endpoint":ep,
                        "name":name,
                    }
                    if ep=="digitalInputs":
                        val,raw2=as_bool(raw); doc.update({"value":val,"raw_value":raw2,"type":"digital"})
                    else:
                        val,raw2,isnan=as_float_or_nan(raw); doc.update({"value":val,"raw_value":raw2,"is_nan":isnan,"type":"analog"})
                    bulk.append(doc)

        # MODBUS: prensas hidráulicas
        modpoll_cfg = cfg.get("modpoll", {})
        mod_path = str(modpoll_cfg.get("path","/home/ingelsa/modpoll/x86_64-linux-gnu/modpoll"))
        mod_defaults = {
            "unit_id": int(modpoll_cfg.get("unit_id", 2)),
            "port": int(modpoll_cfg.get("port", 502)),
            "start": int(modpoll_cfg.get("start", 1)),
            "count": int(modpoll_cfg.get("count", 8)),
            "dtype": str(modpoll_cfg.get("dtype", "4:float")),
        }
        for press in cfg.get("modbus_presses", []):
            ip = press.get("ip"); press_name = press.get("name", ip or "prensa")
            try:
                vals = fetch_modpoll_values(
                    mod_path,
                    ip,
                    unit_id=int(press.get("unit_id", mod_defaults["unit_id"])),
                    port=int(press.get("port", mod_defaults["port"])),
                    start=int(press.get("start", mod_defaults["start"])),
                    count=int(press.get("count", mod_defaults["count"])),
                    dtype=str(press.get("dtype", mod_defaults["dtype"]))
                )
            except Exception as e:
                print(f"[WARN] modpoll {ip} ({press_name}) fallo: {e}"); continue
            # indices -> nombres
            idx_map = press.get("indices", {3:"PRESION_ALIMENTACION",5:"PRESION_PROCESOS",7:"PRESION_HIDRAULICA"})
            for i_key, label in idx_map.items():
                try:
                    i = int(i_key)
                except Exception:
                    continue
                if i not in vals: continue
                name = f"{press_name}_{label}"
                if name in disabled_names:
                    continue
                val = float(vals[i])
                doc = {
                    "ts": ts_utc,
                    "ts_local": ts_local_iso,
                    "tz": tz_name,
                    "device_ip": ip,
                    "endpoint": "modbus/press",
                    "name": name,
                    "value": val,
                    "raw_value": val,
                    "is_nan": False,
                    "type": "analog",
                }
                bulk.append(doc)

        # MODBUS: dispositivos de registros sueltos (p.ej., RILES_PARSHALL)
        for devr in cfg.get("modbus_devices", []):
            ip = devr.get("ip"); dev_name = devr.get("name", ip or "modbus")
            regs = devr.get("regs", {})  # {"40":"NIVEL", ...}
            unit_id = int(devr.get("unit_id", mod_defaults["unit_id"]))
            port = int(devr.get("port", mod_defaults["port"]))
            dtype = str(devr.get("dtype", mod_defaults["dtype"]))
            for reg_str, label in regs.items():
                try:
                    reg = int(reg_str)
                except Exception:
                    continue
                try:
                    vals = fetch_modpoll_values(mod_path, ip, unit_id=unit_id, port=port,
                                                start=reg, count=2, dtype=dtype)
                except Exception as e:
                    print(f"[WARN] modpoll {ip} ({dev_name}) reg {reg} fallo: {e}"); continue
                if reg not in vals:
                    # Algunos modpoll pueden devolver índice relativo (0). Si no llega el reg exacto, usa el único valor.
                    if len(vals)==1:
                        val = list(vals.values())[0]
                    else:
                        print(f"[WARN] modpoll {ip} ({dev_name}) sin valor para reg {reg}"); continue
                else:
                    val = vals[reg]
                name = f"{dev_name}_{label}"
                if name in disabled_names:
                    continue
                doc = {
                    "ts": ts_utc,
                    "ts_local": ts_local_iso,
                    "tz": tz_name,
                    "device_ip": ip,
                    "endpoint": "modbus/device",
                    "name": name,
                    "value": float(val),
                    "raw_value": float(val),
                    "is_nan": False,
                    "type": "analog",
                }
                bulk.append(doc)
        if bulk:
            try:
                coll.insert_many(bulk,ordered=False)
                details=", ".join([f"{ip}:{cnt}" for ip,cnt in fetched_by_ip.items()]) or "sin detalles"
                print(f"[OK] Insertados {len(bulk)} docs ({details}) @ local={ts_local_iso} utc={ts_utc.isoformat()}")
            except PyMongoError as e:
                print(f"[ERROR] insert_many (PyMongo): {e}")
            except Exception as e:
                print(f"[ERROR] insert_many (Exception): {e}")
        else:
            details=", ".join([f"{ip}:{cnt}" for ip,cnt in fetched_by_ip.items()]) or "sin lecturas"
            print(f"[INFO] No se insertó nada en este ciclo ({details}) @ local={ts_local_iso}")
        elapsed=time.monotonic()-t0; sleep_s=period-elapsed
        if args.once:
            break
        if sleep_s>0: time.sleep(sleep_s)
    print("[INFO] Saliendo limpio.")

if __name__=="__main__": main()

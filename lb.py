# lb.py
# HA TCP LB: ACTIVE forwards requests to backend servers, STANDBY replies with a small JSON
# Requires env:
#   LB_IP (pod IP or 0.0.0.0)
#   PEER_IP (peer LB IP)
#   LB_ROLE (optional: "active"|"standby")
#   SERVER_LIST (comma separated backend IP or IP:port)
#   SERVER_PORT (default 9090)
# Ports: CONTROL_PORT (UDP), SYNC_PORT (CONTROL+1 TCP), HEALTH_PORT (CONTROL+2 TCP), DATA LB_PORT
import os, socket, threading, time, json

# --- config ---
LB_IP = os.getenv("LB_IP", "0.0.0.0")
PEER_IP = os.getenv("PEER_IP", None)
LB_ROLE = os.getenv("LB_ROLE", "").lower()
LB_NAME = os.getenv("LB_NAME", "lb")
LB_PORT = int(os.getenv("LB_PORT", "8080"))
CONTROL_PORT = int(os.getenv("CONTROL_PORT", "5555"))
SYNC_PORT = CONTROL_PORT + 1
HEALTH_PORT = CONTROL_PORT + 2
SERVER_LIST = os.getenv("SERVER_LIST", "")
SERVER_PORT = int(os.getenv("SERVER_PORT", "9090"))
HEARTBEAT_INTERVAL = float(os.getenv("HEARTBEAT_INTERVAL", "0.25"))
FAILOVER_TIMEOUT = float(os.getenv("FAILOVER_TIMEOUT", "3.0"))
STATE_SYNC_INTERVAL = float(os.getenv("STATE_SYNC_INTERVAL", "0.5"))
RECV_SIZE = 4096

def log(*a, **k):
    print("[LB:{}]".format(LB_NAME), *a, **k, flush=True)

# parse backend servers (allow IP or IP:port)
'''
SERVERS = []
for entry in SERVER_LIST.split(","):
    entry = entry.strip()
    if not entry:
        continue
    if ":" in entry:
        ip, p = entry.rsplit(":", 1)
        SERVERS.append((ip.strip(), int(p)))
    else:
        SERVERS.append((entry, SERVER_PORT))
if not SERVERS:
    raise RuntimeError("No backend servers configured (SERVER_LIST)")
'''
# SERVER_LIST = 
# shared state
current_state = "INIT"     # INIT, STANDBY, ACTIVE
state_lock = threading.Lock()
peer_last_seen = 0.0
peer_state = "UNKNOWN"
promote_epoch = 0
epoch_lock = threading.Lock()
session_map = {}           # client_id -> {backend, ts}
session_lock = threading.Lock()

backend_conns = {}         # "ip:port" -> socket
backend_conns_lock = threading.Lock()
backend_locks = {}         # "ip:port" -> threading.Lock

def set_state(s):
    global current_state
    with state_lock:
        if current_state != s:
            log("FSM {} -> {}".format(current_state, s))
            current_state = s

def now():
    return time.time()

def make_socket():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except:
        pass
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    return s

def get_backend_conn(ip, port):
    key = f"{ip}:{port}"
    with backend_conns_lock:
        sock = backend_conns.get(key)
        if sock:
            try:
                if sock.fileno() >= 0:
                    return sock, backend_locks[key]
            except:
                pass
        # create new
        try:
            s = make_socket()
            s.settimeout(3)
            s.connect((ip, port))
            s.settimeout(None)
            backend_conns[key] = s
            backend_locks[key] = threading.Lock()
            log("Connected backend", key)
            return s, backend_locks[key]
        except Exception as e:
            # ensure closed
            try: s.close()
            except: pass
            raise

def choose_server(client_id, seq):
    idx = abs(hash(f"{client_id}{seq}")) % len(SERVERS)
    return SERVERS[idx]

# ---- Data plane
def handle_client(conn, addr):
    try:
        conn.settimeout(60)
        log("Client connected", addr)
        while True:
            try:
                data = conn.recv(RECV_SIZE)
            except socket.timeout:
                log("Client timeout", addr)
                break
            if not data:
                break
            msg = data.decode(errors="ignore").strip()
            if not msg:
                continue
            # INIT handshake: client can send "<CLIENTID>|INIT"
            if msg.endswith("INIT"):
                client_id = msg.split("|",1)[0]
                with session_lock:
                    session_map.setdefault(client_id, {"backend": None, "ts": now()})
                conn.sendall(b"INIT_ACK\n")
                continue

            # if standby: reply with small JSON so client can detect and failover. Do not forward.
            with state_lock:
                st = current_state
            if st != "ACTIVE":
                info = {"mode":"STANDBY", "peer": LB_NAME, "peer_last_seen": peer_last_seen}
                try:
                    conn.sendall((json.dumps(info) + "\n").encode())
                except:
                    pass
                # do not forward
                continue

            # ACTIVE: forward to backend
            parts = msg.split("|", 2)
            if len(parts) < 2:
                try: conn.sendall(b"ERROR: malformed\n")
                except: pass
                continue
            client_id, seq = parts[0], parts[1]
            ip, port = choose_server(client_id, seq)
            server_key = f"{ip}:{port}"
            try:
                sock, lock = get_backend_conn(ip, port)
                with lock:
                    sock.sendall(data)
                    reply = sock.recv(RECV_SIZE)
                with session_lock:
                    session_map[client_id] = {"backend": server_key, "ts": now()}
                try:
                    conn.sendall(reply)
                except:
                    pass
            except Exception as e:
                log("Backend error", server_key, e)
                try:
                    conn.sendall(b"ERROR: backend failure\n")
                except:
                    pass
    except Exception as e:
        log("Client handler exception", e)
    finally:
        try: conn.close()
        except: pass
        log("Closed client", addr)

def data_plane():
    s = make_socket()
    s.bind((LB_IP, LB_PORT))
    s.listen(200)
    log("[DATA] listening on {}:{}".format(LB_IP, LB_PORT))
    while True:
        try:
            conn, addr = s.accept()
            threading.Thread(target=handle_client, args=(conn, addr), daemon=True).start()
        except Exception:
            continue

# ---- heartbeat & sync
def heartbeat_sender():
    if not PEER_IP:
        log("No PEER_IP - heartbeat disabled")
        return
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    while True:
        with state_lock:
            st = current_state
        payload = {"name":LB_NAME, "state":st, "epoch": promote_epoch, "ts": now()}
        try:
            sock.sendto(json.dumps(payload).encode(), (PEER_IP, CONTROL_PORT))
        except:
            pass
        time.sleep(HEARTBEAT_INTERVAL)

def heartbeat_listener():
    global peer_last_seen, peer_state
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("0.0.0.0", CONTROL_PORT))
    log(f"[CTRL] Heartbeat listener on 0.0.0.0:{CONTROL_PORT}")
    while True:
        try:
            data, addr = sock.recvfrom(2048)
            p = json.loads(data.decode())
            peer_last_seen = now()
            peer_state = p.get("state", "UNKNOWN")
            # tie-break when both ACTIVE
            if peer_state == "ACTIVE":
                with state_lock:
                    if current_state == "ACTIVE" and LB_NAME > p.get("name",""):
                        log("Tie-break demote")
                        set_state("STANDBY")
            # fencing by epoch
            peer_epoch = p.get("epoch", 0)
            with epoch_lock:
                own = promote_epoch
            if peer_epoch > own and current_state == "ACTIVE":
                log("Peer has higher epoch -> demote")
                set_state("STANDBY")
        except Exception:
            continue

def sync_sender():
    if not PEER_IP:
        return
    while True:
        with state_lock:
            st = current_state
        if st == "ACTIVE":
            try:
                s = make_socket()
                s.settimeout(1.0)
                s.connect((PEER_IP, SYNC_PORT))
                with session_lock:
                    payload = {"type":"snapshot", "sessions": session_map, "epoch": promote_epoch, "ts": now()}
                s.sendall(json.dumps(payload).encode())
                try:
                    ack = s.recv(64)
                except:
                    pass
                s.close()
            except:
                pass
        time.sleep(STATE_SYNC_INTERVAL)

def sync_listener():
    s = make_socket()
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind(("0.0.0.0", SYNC_PORT))
    s.listen(5)
    log(f"[CTRL] Sync listener on 0.0.0.0:{SYNC_PORT}")
    while True:
        try:
            conn, addr = s.accept()
            data = conn.recv(65536)
            if not data:
                conn.close(); continue
            obj = json.loads(data.decode())
            if obj.get("type") == "snapshot":
                incoming = obj.get("sessions", {})
                incoming_epoch = obj.get("epoch", 0)
                with epoch_lock:
                    local_epoch = promote_epoch
                if incoming_epoch >= local_epoch:
                    with session_lock:
                        for k, meta in incoming.items():
                            try:
                                ts = float(meta.get("ts",0))
                            except:
                                ts = 0
                            cur = session_map.get(k)
                            if (cur is None) or (ts >= cur.get("ts",0)):
                                session_map[k] = meta
                    try:
                        conn.sendall(b"OK")
                    except:
                        pass
                else:
                    try:
                        conn.sendall(b"IGNORE")
                    except:
                        pass
            else:
                try: conn.sendall(b"ERR")
                except: pass
            conn.close()
        except Exception:
            continue

# health endpoint
def health_listener():
    s = make_socket()
    s.bind((LB_IP, HEALTH_PORT))
    s.listen(5)
    log(f"[HEALTH] listening on {LB_IP}:{HEALTH_PORT}")
    while True:
        try:
            conn, addr = s.accept()
            with state_lock:
                st = current_state
            if st == "ACTIVE":
                conn.sendall(b"ACTIVE\n")
            else:
                # return standby json
                info = {"mode":"STANDBY", "peer": LB_NAME, "peer_last_seen": peer_last_seen}
                try:
                    conn.sendall((json.dumps(info)+"\n").encode())
                except:
                    pass
            conn.close()
        except:
            continue

def fsm_monitor():
    global promote_epoch
    # initial role decision:
    if LB_ROLE == "active":
        set_state("ACTIVE")
    elif LB_ROLE == "standby":
        set_state("STANDBY")
    else:
        # deterministic by IP ordering if PEER_IP available, else start STANDBY
        if PEER_IP:
            try:
                if LB_IP and PEER_IP and LB_IP < PEER_IP:
                    set_state("ACTIVE")
                else:
                    set_state("STANDBY")
            except:
                set_state("STANDBY")
        else:
            set_state("STANDBY")
    log("Starting as", current_state)

    grace_period = FAILOVER_TIMEOUT * 2
    start_time = now()
    while True:
        t = now()
        elapsed = t - start_time
        # if peer heartbeat expired -> promote
        if peer_last_seen and (t - peer_last_seen) > FAILOVER_TIMEOUT:
            with state_lock:
                st = current_state
            if st == "STANDBY":
                with epoch_lock:
                    promote_epoch += 1
                log("Peer heartbeat lost -> promoting to ACTIVE (epoch={})".format(promote_epoch))
                set_state("ACTIVE")
        elif (not peer_last_seen) and elapsed > grace_period:
            # no peer heartbeat ever received and enough time elapsed -> optionally promote
            with state_lock:
                st = current_state
            if st == "STANDBY":
                if not PEER_IP:
                    log("No peer configured; staying STANDBY")
                else:
                    with epoch_lock:
                        promote_epoch += 1
                    log("No peer heartbeat after grace -> promoting to ACTIVE (epoch={})".format(promote_epoch))
                    set_state("ACTIVE")
        time.sleep(0.25)

def session_cleaner():
    while True:
        now_ts = now()
        with session_lock:
            for k, meta in list(session_map.items()):
                if now_ts - meta.get("ts",0) > 300:
                    del session_map[k]
        time.sleep(60)

def main():
    log("Starting LB", "role env:", LB_ROLE, "peer:", PEER_IP, "backends:", SERVERS)
    threading.Thread(target=data_plane, daemon=True).start()
    threading.Thread(target=heartbeat_listener, daemon=True).start()
    threading.Thread(target=health_listener, daemon=True).start()
    threading.Thread(target=sync_listener, daemon=True).start()
    threading.Thread(target=fsm_monitor, daemon=True).start()
    threading.Thread(target=heartbeat_sender, daemon=True).start()
    threading.Thread(target=sync_sender, daemon=True).start()
    threading.Thread(target=session_cleaner, daemon=True).start()
    while True:
        time.sleep(1)

if __name__ == "__main__":
    main()
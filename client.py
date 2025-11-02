# root@kubernetesLBnode:/home/aditya/new_k8_manifests/prod_csp/testing-active-passive-lb/dual-connection-client-LB# cat client.py
# client.py
# Connects to two LB IPs concurrently. Uses INIT handshake to detect ACTIVE.
# On send failure or STANDBY JSON reply it fails over to the other LB and continues sending requests.

import socket, os, time, uuid, json, threading
import logging, os
from logging.handlers import RotatingFileHandler
import queue
LB_IPS = [ip.strip() for ip in os.getenv("LB_IPS", "192.168.100.100,192.168.100.101").split(",")]
LB_PORT = int(os.getenv("LB_PORT", "8080"))
CLIENT_ID = os.getenv("CLIENT_ID", f"C{uuid.uuid4().hex[:6]}")
TOTAL_REQ = int(os.getenv("TOTAL_REQ", "200"))
REQ_DELAY = float(os.getenv("REQ_DELAY", "0.25"))
RECV_SIZE = 4096
CONNECT_TIMEOUT = 2.5


os.makedirs("logs", exist_ok=True)
client_id = os.getenv("CLIENT_ID", "client")
logfile = f"logs/{client_id}.log"

handler = RotatingFileHandler(logfile, maxBytes=2_000_000, backupCount=2)
formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
handler.setFormatter(formatter)

logger = logging.getLogger("ClientLogger")
logger.setLevel(logging.DEBUG)
logger.addHandler(handler)

# Also log to console
console = logging.StreamHandler()
console.setFormatter(formatter)
logger.addHandler(console)

def log(msg, level="info"):
    getattr(logger, level)(msg)

def make_conn(ip):
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(CONNECT_TIMEOUT)
        s.connect((ip, LB_PORT))
        s.settimeout(2.0)
        print(f"[CLIENT {CLIENT_ID}] Connected to {ip}:{LB_PORT}", flush=True)
        return s
    except Exception as e:
        print(f"[CLIENT {CLIENT_ID}] Fail connect {ip}: {e}", flush=True)
        return None

def connect_to_lbs():
    # attempt to connect to all LBs
    while True:
        # retry until at least one LB connects 
        try:
            # store connections in a dict 
            conns = {}
            for ip in LB_IPS:
                s = make_conn(ip)
                if s:
                    conns[ip] = s
                    print(f"[CLIENT] Connected to LB {ip}", flush=True)
                # check if we have any connections then break infinite loop for retrying again
            if conns:
                print(f"[CLIENT] Connected to {len(conns)} LB ", flush=True)
                break
            # if no connections, retry every 5 seconds
            else:
                print("Sleeping for 5 seconds before retrying connections...")
                time.sleep(5)

        except Exception as e:
            print(f"Exception during connection attempts: {e}")
    return conns

# INIT handshake to determine ACTIVE/STANDBY LB 
def init_conn(sock):
    try:
        init_msg = f"{CLIENT_ID}|INIT"
        sock.sendall(init_msg.encode())
        resp = sock.recv(RECV_SIZE).decode(errors="ignore").strip()
        return resp
    except Exception as e:
        print(f"[CLIENT {CLIENT_ID}] INIT conn error: {e}", flush=True)
        return None

def is_standby_reply(resp):
    if not resp:
        return False
    try:
        obj = json.loads(resp)
        if obj.get("mode") == "STANDBY":
            return True
    except:
        pass
    return False

# threaded send function 
def send_thread(conn_state):
    sock = conn_state["sock"]
    send_q = conn_state["send_q"]
    ip = conn_state.get("ip", "?")

    print(f"[SEND] Thread started for {ip}", flush=True)

    while conn_state["alive"]:
        try:
            # Block until there’s a message (timeout lets us recheck alive flag)
            msg = send_q.get(timeout=0.5)
        except queue.Empty:
            continue

        # Graceful shutdown signal
        if msg is None:
            print(f"[SEND] Exit signal received for {ip}", flush=True)
            break

        try:
            sock.sendall(msg.encode())
            print(f"[SEND] Sent -> {ip}: {msg}", flush=True)
        except Exception as e:
            print(f"[SEND] Error sending to {ip}: {e}", flush=True)
            conn_state["alive"] = False
            break

    print(f"[SEND] Thread ending for {ip}", flush=True)

# threaded recv function
def recv_thread(conn_state):
    sock = conn_state["sock"]
    ip = conn_state.get("ip", "?")

    print(f"[RECV] Thread started for {ip}", flush=True)
    sock.settimeout(2.0)

    while conn_state["alive"]:
        try:
            data = sock.recv(RECV_SIZE)
            if not data:
                # Socket closed gracefully by remote side
                print(f"[RECV] Connection closed by {ip}", flush=True)
                conn_state["alive"] = False
                break

            resp = data.decode(errors="ignore").strip()
            print(f"[RECV] From {ip}: {resp}", flush=True)

            # You can add logic here to handle standby/active responses
            # e.g., if is_standby_reply(resp): conn_state["alive"] = False

        except socket.timeout:
            # No data, just continue waiting
            continue
        except Exception as e:
            print(f"[RECV] Error from {ip}: {e}", flush=True)
            conn_state["alive"] = False
            break

    print(f"[RECV] Thread ending for {ip}", flush=True)

def find_active_lb(conns):
    active_ip = None
    for ip, s in list(conns.items()):
        resp = init_conn(s)
        if resp and ("ACTIVE" in resp or not is_standby_reply(resp)):
            # if LB responded with INIT_ACK (not standby) treat as candidate
            if resp.strip() == "INIT_ACK" or ("ACTIVE" in resp) or not is_standby_reply(resp):
                # We still need to verify this LB is active by asking it a health call or a simple send later
                active_ip = ip
                break
    # if we still don't have active, prefer first connected ip
    if not active_ip:
        active_ip = next(iter(conns.keys()))
    return active_ip

def dual_connection(conns, active_ip, active_sock):
    # one queue per active connection
    send_q = queue.Queue()

    # Prepare threaded connection state and start threads after determining active LB 
    conn_state = {
        "sock": active_sock,
        "alive": True,
        "send_q": send_q,
        "ip": active_ip
    }
    # Start send and recv threads for the active connection 
    send_t = threading.Thread(target=send_thread, args=(conn_state,))
    recv_t = threading.Thread(target=recv_thread, args=(conn_state,))
    send_t.start()
    recv_t.start()
    
    #start sending requests and handle failover if needed 
    for seq in range(1, TOTAL_REQ + 1):
        msg = f"{CLIENT_ID}|{seq}|hello"
        if not active_sock:
            print("[CLIENT] Active socket missing - trying to recover", flush=True)
            # try other connections
            other_sock = None
            for ip,sock in conns.items():
                if sock and other_sock is not active_sock:
                    other_sock = sock; active_ip = ip; active_sock = sock; break
            if not active_sock:
                print("[CLIENT] No LB sockets available, exiting", flush=True); break

        try:
            # return conns, active_ip, active_sock
            # resp = send_and_recv(active_sock, msg)
            resp = send_thread(conn_state) and recv_thread(conn_state) 
            # if standy reply arrived, or malformed -> failover
            if is_standby_reply(resp) or resp.startswith("ERROR:"):
                print(f"[CLIENT] Got standby/error reply from {active_ip}: {resp} -> failing over", flush=True)
                # attempt failover to others
                switched = False
                for ip, sock in conns.items():
                    if ip == active_ip: continue
                    try:
                        # ensure it's connected, if not re-connect
                        if sock is None:
                            s2 = make_conn(ip)
                            if s2:
                                conns[ip] = s2
                                sock = s2
                        if not sock: continue
                        # send init if needed
                        try:
                            sock.sendall(msg.encode())
                            r2 = sock.recv(RECV_SIZE).decode(errors="ignore").strip()
                            if not is_standby_reply(r2):
                                active_sock = sock
                                active_ip = ip
                                switched = True
                                print(f"[CLIENT] Switched to {ip}", flush=True)
                                break
                        except Exception:
                            continue
                    except Exception:
                        continue
                if not switched:
                    print("[CLIENT] Failover failed - stopping", flush=True)
                    break
            else:
                print(f"[CLIENT] Sent->{active_ip}: {msg} | Reply: {resp}", flush=True)
        except Exception as e:
            print(f"[CLIENT] Send error to {active_ip}: {e} -> attempting failover", flush=True)
            try:
                active_sock.close()
            except:
                pass
            active_sock = None
            # try others
            new_sock = None
            for ip in LB_IPS:
                if ip == active_ip:
                    continue
                s = conns.get(ip)
                if s is None:
                    s = make_conn(ip)
                    if s:
                        conns[ip] = s
                if s:
                    # test with INIT
                    try:
                        s.sendall(f"{CLIENT_ID}|INIT".encode())
                        r = s.recv(RECV_SIZE).decode(errors="ignore").strip()
                        if not is_standby_reply(r):
                            new_sock = s
                            active_ip = ip
                            break
                    except Exception:
                        continue
            if new_sock:
                active_sock = new_sock
                print(f"[CLIENT] Recovered to {active_ip}", flush=True)
            else:
                print("[CLIENT] No LB recovered, exiting", flush=True)
                break
        time.sleep(REQ_DELAY)

    # cleanup
    for s in conns.values():
        try: s.close()
        except: pass
    print("[CLIENT] Done", flush=True)

    return conn_state

def main():
    # connect to all LBs and store connections in a dict 
    conns = connect_to_lbs()
    #send INIT handshake to each connected LB and detect which reports ACTIVE
    active_ip = find_active_lb(conns)  
    # get the active socket     
    active_sock = conns.get(active_ip)
    conn_state = dual_connection(conns, active_ip, active_sock)
    seq = 1

    while conn_state["alive"]:
        msg = f"{CLIENT_ID}|{seq}|hello"
        conn_state["send_q"].put(msg)
        seq += 1
        time.sleep(REQ_DELAY)

    print("[MAIN] Connection ended, triggering failover or shutdown.")

if __name__ == "__main__":
    main()
#!/usr/bin/env python3
# client_phase1.py — Phase 1.1 scaffold: single-LB, queue, sender + receiver threads

import os, socket, time, uuid, threading, queue, logging

# config
LB_IPS = [ip.strip() for ip in os.getenv("LB_IPS", "127.0.0.1").split(",")]
LB_PORT = int(os.getenv("LB_PORT", "8080"))
CLIENT_ID = os.getenv("CLIENT_ID", f"C{uuid.uuid4().hex[:6]}")
TOTAL_REQ = int(os.getenv("TOTAL_REQ", "100"))
REQ_DELAY = float(os.getenv("REQ_DELAY", "0.05"))
CONNECT_TIMEOUT = float(os.getenv("CONNECT_TIMEOUT", "2.0"))
RECV_SIZE = int(os.getenv("RECV_SIZE", "4096"))
LOGFILE = os.getenv("LOGFILE", "logs/phase1_client.log")

# logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s",
                    handlers=[logging.FileHandler(LOGFILE), logging.StreamHandler()])
log = logging.getLogger("phase1")

# queue and control flags
send_q = queue.Queue()
stop_event = threading.Event()

def make_socket(ip):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(CONNECT_TIMEOUT)
    s.connect((ip, LB_PORT))
    s.settimeout(2.0)
    return s

def send_thread_fn(sock):
    """Pull messages from send_q and send to sock"""
    while not stop_event.is_set():
        try:
            msg = send_q.get(timeout=0.5)
        except queue.Empty:
            continue
        try:
            if not msg.endswith("\n"):
                msg = msg + "\n"
            sock.sendall(msg.encode())
            log.info(f"SENT -> {msg.strip()}")
            send_q.task_done()
        except Exception as e:
            log.error("Send failed: %s", e)
            # on failure stop and let main handle cleanup/reconnect
            stop_event.set()
            break
    log.info("sender exiting")

def recv_thread_fn(sock):
    """Continuously read lines from sock and log them"""
    buf = b""
    while not stop_event.is_set():
        try:
            data = sock.recv(RECV_SIZE)
            if not data:
                log.warning("recv: connection closed by peer")
                stop_event.set()
                break
            buf += data
            while b"\n" in buf:
                line, _, buf = buf.partition(b"\n")
                line = line.decode(errors="ignore").strip()
                log.info(f"RECV <- {line}")
        except socket.timeout:
            continue
        except Exception as e:
            log.error("recv failed: %s", e)
            stop_event.set()
            break
    log.info("receiver exiting")

def main():
    ip = LB_IPS[0]  # single LB for phase1
    log.info(f"Connecting to LB {ip}:{LB_PORT} as {CLIENT_ID}")
    sock = None
    try:
        sock = make_socket(ip)
    except Exception as e:
        log.error("Initial connect failed: %s", e)
        return

    # start threads
    t_send = threading.Thread(target=send_thread_fn, args=(sock,), daemon=True)
    t_recv = threading.Thread(target=recv_thread_fn, args=(sock,), daemon=True)
    t_send.start(); t_recv.start()

    # producer loop: enqueue messages
    for seq in range(1, TOTAL_REQ + 1):
        msg = f"{CLIENT_ID}|{seq}|hello"
        send_q.put(msg)
        time.sleep(REQ_DELAY)

    # wait until queue drained
    send_q.join()
    log.info("All messages enqueued and sent (or queued). Shutting down.")
    stop_event.set()
    try:
        sock.close()
    except:
        pass
    t_send.join(timeout=1.0)
    t_recv.join(timeout=1.0)
    log.info("client finished")

if __name__ == "__main__":
    main()

import socket
import threading
import os
# export SERVER_PORT=9090
HOST = "0.0.0.0"
PORT = int(os.getenv("SERVER_PORT", "9090"))
SERVER_NAME = os.getenv("SERVER_NAME", "ServerX")

def handle_conn(conn, addr):
    try:
        print(f"[{SERVER_NAME}] New connection {addr}", flush=True)
        while True:
            data = conn.recv(4096)
            if not data:
                break
            msg = data.decode().strip()
            print(f"[{SERVER_NAME}] Received from {addr}: {msg}", flush=True)

            # Reply with ACK
            reply = f"ACK from {SERVER_NAME}: {msg}"
            conn.sendall(reply.encode())
    except Exception as e:
        print(f"[{SERVER_NAME}] Error: {e}", flush=True)
    finally:
        conn.close()
        print(f"[{SERVER_NAME}] Closed connection {addr}", flush=True)

def main():
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((HOST, PORT))
    sock.listen(200)
    print(f"[{SERVER_NAME}] Listening on {HOST}:{PORT}", flush=True)

    while True:
        conn, addr = sock.accept()
        threading.Thread(target=handle_conn, args=(conn, addr), daemon=True).start()

if __name__ == "__main__":
    main()
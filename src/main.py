import socket
import threading

store = {}

def parse_resp(data):
    text = data.decode()
    parts = text.split("\r\n")
    result = []
    for part in parts:
        if not part:
            continue
        if part.startswith("*"):
            continue
        if part.startswith("$"):
            continue
        result.append(part)
    print(result)
    return result

def handle_connection(connection):
    while True:
        data = connection.recv(1024)
        if not data:
            break
        res = parse_resp(data)
        if res[0] == "PING":
            connection.sendall(b"+PONG\r\n")
        elif res[0] == "ECHO":
            message = res[1]
            response = f"${len(message)}\r\n{message}\r\n"
            connection.sendall(response.encode())
        elif res[0] == "SET":
            key = res[1]
            value = res[2]
            store[key] = value
            if(len(res) > 3):
                if(res[3] == "EX"):
                    expiration_time = int(res[4])
                    threading.Timer(expiration_time, lambda: store.pop(key, None)).start()
                elif(res[3] == "PX"):
                    expiration_time = int(res[4]) / 1000
                    threading.Timer(expiration_time, lambda: store.pop(key, None)).start()
            connection.sendall(b"+OK\r\n")
        elif res[0] == "GET":
            key = res[1]
            value = store.get(key)
            if value is not None:
                response = f"${len(value)}\r\n{value}\r\n"
                connection.sendall(response.encode())
            else:
                connection.sendall(b"$-1\r\n")
        else:
            connection.sendall(f"-ERR unknown command: {res[0]}\r\n".encode())

def main():
    with socket.create_server(("localhost", 6379)) as server_socket:
        while True:
            connection, address = server_socket.accept()
            threading.Thread(target=handle_connection, args=(connection,)).start()

if __name__ == "__main__":
    main()

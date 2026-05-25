import socket
import threading

store = {}
waiting_connections = {}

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
        elif res[0] == "RPUSH":
            key = res[1]
            value = res[2]
            if key not in store:
                store[key] = []
            for i in range(2, len(res)):
                store[key].append(res[i])
            connection.sendall(f":{len(store[key])}\r\n".encode())
            if key in waiting_connections and len(waiting_connections[key])>0:
                conn = waiting_connections[key].pop(0)
                conn.sendall(f"*2\r\n${len(key)}\r\n{key}\r\n${len(value)}\r\n{value}\r\n".encode())
                store[key].pop(0)
        elif res[0] == "LRANGE":
            key = res[1]
            start = int(res[2])
            stop = int(res[3])
            if key not in store:
                connection.sendall(b"*0\r\n")
            else:
                if start < 0:
                    start = len(store[key]) + start
                if stop < 0:
                    stop = len(store[key]) + stop
                start = max(start, 0)
                stop = min(stop, len(store[key]) - 1)
                values = store[key][start:stop + 1]
                response = f"*{len(values)}\r\n"
                for value in values:
                    response += f"${len(value)}\r\n{value}\r\n"
                connection.sendall(response.encode())
        elif res[0] == "LPUSH":
            key = res[1]
            value = res[2]
            if key not in store:
                store[key] = []
            for i in range(2, len(res)):
                store[key].insert(0, res[i])
            connection.sendall(f":{len(store[key])}\r\n".encode())
        elif res[0] == "GET":
            key = res[1]
            value = store.get(key)
            if value is not None:
                response = f"${len(value)}\r\n{value}\r\n"
                connection.sendall(response.encode())
            else:
                connection.sendall(b"$-1\r\n")
        elif res[0] == "LLEN":
            key = res[1]
            if key not in store:
                connection.sendall(b":0\r\n")
            else:
                connection.sendall(f":{len(store[key])}\r\n".encode())
        elif res[0] == "LPOP":
            key = res[1]
            if key not in store or len(store[key])==0:
                connection.sendall(b"$-1\r\n")
                continue
            if len(res)>2:
                num = int(res[2])
                res = []
                for i in range(min(num, len(store[key]))):
                    value = store[key].pop(0)
                    res.append(f"${len(value)}\r\n{value}\r\n")
                response = f"*{len(res)}\r\n" + "".join(res)
                connection.sendall(response.encode())
            else:
                value = store[key].pop(0)
                connection.sendall(f"${len(value)}\r\n{value}\r\n".encode())
        elif res[0]=="BLPOP":
            key=res[1]
            block_time = 0
            if key in store and len(store[key])>0:
                val = store[key].pop(0)
                res = (f"*2\r\n${len(key)}\r\n{key}\r\n${len(val)}\r\n{val}\r\n")
                connection.sendall(res.encode())
            else:
                if key not in waiting_connections:
                    waiting_connections[key] = []
                waiting_connections[key].append(connection)
                block_time=float(res[2])
                def timeout_handler():
                    if connection in waiting_connections[key]:
                        waiting_connections[key].remove(connection)
                        connection.sendall(f"*-1\r\n".encode())
                if block_time>0:
                    threading.Timer(block_time, timeout_handler).start()
        else:
            connection.sendall(f"-ERR unknown command: {res[0]}\r\n".encode())

def main():
    with socket.create_server(("localhost", 6379)) as server_socket:
        while True:
            connection, address = server_socket.accept()
            threading.Thread(target=handle_connection, args=(connection,)).start()

if __name__ == "__main__":
    main()

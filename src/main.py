import socket
import threading
import time

store = {}
waiting_connections = {}
stream = {}
waiting_xread = {}

def parse_stream_id(id_, is_end=False):
    if id_ == "-":
        return (-1,-1)
    if id_ == "+":
        return (999999999,999999999)
    if "-" not in id_:
        if is_end:
            return (int(id_), 999999999)
        return (int(id_), 0)
    t, s = id_.split("-")
    return (int(t), int(s))

def parse_resp(data):
    text = data.decode()
    parts = text.split("\r\n")
    result = []
    for part in parts:
        if not part:
            continue
        if part.startswith("*") and len(part) > 1:
            continue
        if part.startswith("$") and len(part) > 1:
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
        elif res[0]=="TYPE":
            key = res[1]
            if key not in store and key not in stream:
                connection.sendall(f"+none\r\n".encode())
            elif key in store:
                value = store[key]
                if isinstance(value, str):
                    connection.sendall(f"+string\r\n".encode())
                if isinstance(value, list):
                    connection.sendall(f"+list\r\n".encode())
            elif key in stream:
                connection.sendall(f"+stream\r\n".encode())
        elif res[0] == "XADD":
            key = res[1]
            id_ = res[2]
            if id_ == "*":
                if key not in stream:
                    stream[key] = []
                unix_time = int(time.time()*1000)
                seqnum = 0
                if len(stream[key]) > 0:
                    last_entry = stream[key][-1]["id"]
                    last_timepart, last_seqnum = last_entry.split("-")
                    seqnum = int(last_seqnum) + 1
                id_ = f"{unix_time}-{seqnum}"
            if id_.endswith("-*"):
                timepart = int(id_.split("-")[0])
                if key not in stream:
                    stream[key] = []
                seqnum = 0
                if timepart == 0:
                    seqnum = 1
                if len(stream[key]) > 0:
                    last_entry = stream[key][-1]["id"]
                    last_timepart, last_seqnum = last_entry.split("-")
                    last_timepart = int(last_timepart)
                    last_seqnum = int(last_seqnum)
                    if last_timepart == timepart:
                        seqnum = last_seqnum + 1
                id_ = f"{timepart}-{seqnum}"
            timepart, seqnum = id_.split("-")
            timepart = int(timepart)
            seqnum = int(seqnum)
            if timepart == 0 and seqnum <= 0:
                connection.sendall(
                    b"-ERR The ID specified in XADD must be greater than 0-0\r\n"
                )
                continue
            if key not in stream:
                stream[key] = []
            if len(stream[key]) > 0:
                last_entry = stream[key][-1]["id"]
                last_timepart, last_seqnum = last_entry.split("-")
                last_timepart = int(last_timepart)
                last_seqnum = int(last_seqnum)
                if last_timepart > timepart:
                    connection.sendall(
                        b"-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n"
                    )
                    continue
                if last_timepart == timepart and last_seqnum >= seqnum:
                    connection.sendall(
                        b"-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n"
                    )
                    continue
            stream[key].append({
                "id": id_, 
                "fields": res[3:]
            })
            if key in waiting_xread:
                for conn, start_id in waiting_xread[key][:]:
                    start_t, start_s = parse_stream_id(start_id)
                    curr_t, curr_s = parse_stream_id(id_)
                    if (curr_t, curr_s) > (start_t, start_s):
                        response = (
                            f"*1\r\n"
                            f"*2\r\n"
                            f"${len(key)}\r\n{key}\r\n"
                            f"*1\r\n"
                            f"*2\r\n"
                            f"${len(id_)}\r\n{id_}\r\n"
                            f"*{len(res[3:])}\r\n"
                        )
                        for field in res[3:]:
                            response += (
                                f"${len(field)}\r\n"
                                f"{field}\r\n"
                            )
                        conn.sendall(response.encode())
                        waiting_xread[key].remove(
                            (conn, start_id)
                        )
            connection.sendall(
                f"${len(id_)}\r\n{id_}\r\n".encode()
            )
        elif res[0] == "XRANGE":
            key = res[1]
            start = res[2]
            end = res[3]
            if key not in stream:
                connection.sendall(b"*0\r\n")
                continue
            start_t, start_s = parse_stream_id(start)
            end_t, end_s = parse_stream_id(end, True)
            matches = []
            for entry in stream[key]:
                t,s = parse_stream_id(entry["id"])
                if (t,s) >= (start_t, start_s) and (t,s) <= (end_t, end_s):
                    matches.append(entry)
            response = f"*{len(matches)}\r\n"
            for entry in matches:
                entry_id = entry["id"]
                fields = entry["fields"]
                response += "*2\r\n"
                response += f"${len(entry_id)}\r\n{entry_id}\r\n"
                response += f"*{len(fields)}\r\n"
                for field in fields:
                    response += f"${len(field)}\r\n{field}\r\n"
            connection.sendall(response.encode())
        elif res[0] == "XREAD":
            if res[1].upper() == "BLOCK":
                block_time = int(res[2])
                keys = [res[4]]
                ids = [res[5]]
                for i in range(len(ids)):
                    if ids[i] == "$":
                        key = keys[i]
                        if key in stream and len(stream[key]) > 0:
                            ids[i] = stream[key][-1]["id"]
                        else:
                            ids[i] = "0-0"
                is_blocking = True
            else:
                n = (len(res)-2) // 2
                keys = res[2:2+n]
                ids = res[2+n:]
                is_blocking = False
            all_matches = []
            for key, start in zip(keys, ids):
                matches = []
                start_t, start_s = parse_stream_id(start)
                if key in stream:
                    for entry in stream[key]:
                        t, s = parse_stream_id(entry["id"])
                        if (t, s) > (start_t, start_s):
                            matches.append(entry)
                all_matches.append((key, matches))
            if is_blocking:
                has_data = any(len(matches) > 0 for _, matches in all_matches)
                if not has_data:
                    key = keys[0]
                    start_id = ids[0]
                    if key not in waiting_xread:
                        waiting_xread[key] = []
                    waiting_xread[key].append(
                        (connection, start_id)
                    )
                    def timeout_handler():
                        if key in waiting_xread:
                            for conn, sid in waiting_xread[key][:]:
                                if conn == connection:
                                    waiting_xread[key].remove(
                                        (conn, sid)
                                    )
                                    connection.sendall(
                                        b"*-1\r\n"
                                    )
                                    break
                    if block_time > 0:    
                        threading.Timer(
                            block_time / 1000,
                            timeout_handler
                        ).start()
                    continue    
            response = f"*{len(all_matches)}\r\n"
            for key, matches in all_matches:
                response += "*2\r\n"
                response += f"${len(key)}\r\n{key}\r\n"
                response += f"*{len(matches)}\r\n"
                for entry in matches:
                    entry_id = entry["id"]
                    fields = entry["fields"]
                    response += "*2\r\n"
                    response += f"${len(entry_id)}\r\n{entry_id}\r\n"
                    response += f"*{len(fields)}\r\n"
                    for field in fields:
                        response += f"${len(field)}\r\n{field}\r\n"
            connection.sendall(response.encode())
        else:
            connection.sendall(f"-ERR unknown command: {res[0]}\r\n".encode())

def main():
    with socket.create_server(("localhost", 6379)) as server_socket:
        while True:
            connection, address = server_socket.accept()
            threading.Thread(target=handle_connection, args=(connection,)).start()

if __name__ == "__main__":
    main()

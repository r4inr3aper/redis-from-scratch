import socket
import threading
import time


HOST = "localhost"
PORT = 6379


def send_command(client, command, title):
    print(f"\n--- {title} ---")

    client.sendall(command)

    response = client.recv(4096)

    print(response.decode())


# ----------------------------
# BASIC LIST TESTS
# ----------------------------

client = socket.socket()
client.connect((HOST, PORT))


send_command(
    client,
    b"*3\r\n$5\r\nLPUSH\r\n$6\r\nmylist\r\n$1\r\na\r\n",
    "LPUSH mylist a"
)

send_command(
    client,
    b"*3\r\n$5\r\nLPUSH\r\n$6\r\nmylist\r\n$1\r\nb\r\n",
    "LPUSH mylist b"
)

send_command(
    client,
    b"*3\r\n$5\r\nLPUSH\r\n$6\r\nmylist\r\n$1\r\nc\r\n",
    "LPUSH mylist c"
)

send_command(
    client,
    b"*4\r\n$6\r\nLRANGE\r\n$6\r\nmylist\r\n$1\r\n0\r\n$2\r\n-1\r\n",
    "LRANGE mylist 0 -1"
)

send_command(
    client,
    b"*2\r\n$4\r\nLLEN\r\n$6\r\nmylist\r\n",
    "LLEN mylist"
)

send_command(
    client,
    b"*2\r\n$4\r\nLPOP\r\n$6\r\nmylist\r\n",
    "LPOP mylist"
)

send_command(
    client,
    b"*4\r\n$6\r\nLRANGE\r\n$6\r\nmylist\r\n$1\r\n0\r\n$2\r\n-1\r\n",
    "LRANGE mylist 0 -1 after pop"
)

client.close()


# ----------------------------
# BLPOP TEST
# ----------------------------

def blpop_client():
    client = socket.socket()
    client.connect((HOST, PORT))

    print("\n--- BLPOP waitinglist 0 ---")

    client.sendall(
        b"*3\r\n$5\r\nBLPOP\r\n$11\r\nwaitinglist\r\n$1\r\n0\r\n"
    )

    response = client.recv(4096)

    print("BLPOP RESPONSE:")
    print(response.decode())

    client.close()


# start blocking client
threading.Thread(target=blpop_client).start()


# wait 2 sec before pushing
time.sleep(2)


producer = socket.socket()
producer.connect((HOST, PORT))

print("\n--- RPUSH waitinglist mango ---")

producer.sendall(
    b"*3\r\n$5\r\nRPUSH\r\n$11\r\nwaitinglist\r\n$5\r\nmango\r\n"
)

response = producer.recv(4096)

print("RPUSH RESPONSE:")
print(response.decode())

producer.close()
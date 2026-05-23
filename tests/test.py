import socket

client = socket.socket()

client.connect(("localhost", 6379))

client.sendall(b"*3\r\n$3\r\nSET\r\n$5\r\nhello\r\n$5\r\nworld\r\n")

response = client.recv(1024).decode()

print(response)

client.sendall(b"*2\r\n$3\r\nGET\r\n$5\r\nhello\r\n")

response = client.recv(1024).decode()

print(response)
import os
import sys
import socket
import threading

# Ensure the app/ directory is on the path so sibling modules
# (connection, commands, resp, store) are importable when this
# script is launched from any working directory (e.g. by Codecrafters).
sys.path.insert(0, os.path.dirname(__file__))

from connection import handle_connection


def main():
    server_socket = socket.create_server(("localhost", 6379))
    with server_socket:
        while True:
            connection, _address = server_socket.accept()
            threading.Thread(
                target=handle_connection,
                args=(connection,),
                daemon=True,
            ).start()


if __name__ == "__main__":
    main()

import json
import os
import socket
import time

# This script can be used to simulate streaming data from prerecorded data located in a folder "data"
# in the parent directory.
# For this, a TCP socket server is started that listens for incoming connections.
# When a client connects, the files are sent in order of their file name.

DELAY_MS = 1000  # delay between two data stream elements


def list_files(root_dir):
    files = []
    for item in os.listdir(root_dir):
        dir_path = os.path.join(root_dir, item)
        if not os.path.isdir(dir_path):
            continue

        for file in os.listdir(dir_path):
            file_path = os.path.join(dir_path, file)
            if os.path.isdir(file_path):
                continue
            with open(file_path, 'r') as f:
                files.append((file, json.load(f)))
    files.sort(key=lambda x: x[0])
    return files


def stream_files(conn: socket.socket, directory: str):
    try:
        files_with_content = list_files(directory)
        for name, content in files_with_content:
            conn.sendall((json.dumps(content) + '\n').encode('utf-8'))
            print("Sent file:", name)
            time.sleep(DELAY_MS / 1000)
    except Exception as e:
        print("Error occurred while sending data:", e)


def main():
    directory = '../data'
    host = '127.0.0.1'
    port = 12345

    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.bind((host, port))
    server_socket.listen(1)

    print(f"Server listening on {host}:{port}")

    while True:
        conn, addr = server_socket.accept()
        print(f"Connected to {addr}")
        stream_files(conn, directory)
        conn.close()


if __name__ == "__main__":
    main()

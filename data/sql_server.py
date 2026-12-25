#!/usr/bin/env python3
"""
Local SQLite service: UTF-8 SQL requests and ASCII responses, each NUL-delimited.
Each client thread owns one SQLite connection, including its explicit transactions.
"""

import base64
from pathlib import Path
import socket
import sqlite3
import sys
import threading


SERVER_NAME = "STOMP_PYTHON_SQL_SERVER"  # DO NOT CHANGE!
DB_FILE = "stomp_server.db"              # DO NOT CHANGE!

# Launching from another directory must not create a second, empty credential store.
DB_PATH = Path(__file__).resolve().with_name(DB_FILE)


def recv_null_terminated(sock: socket.socket, pending: bytearray):
    """Return one UTF-8 request, retaining subsequent bytes; None means EOF."""
    while b"\0" not in pending:
        chunk = sock.recv(1024)
        if not chunk:
            if pending:
                raise EOFError("Connection ended before the request terminator")
            return None
        pending.extend(chunk)
    end = pending.index(0)
    message = bytes(pending[:end])
    del pending[:end + 1]
    return message.decode("utf-8")


def connect_database():
    # Each handler owns its connection. SQLite serializes concurrent writers.
    # Autocommit handles single statements; BEGIN/COMMIT permit multi-request
    # transactions on the same TCP connection. No transaction spans clients.
    connection = sqlite3.connect(str(DB_PATH), isolation_level=None, timeout=5.0)
    # Enforcement is per connection, not a property persisted in the database file.
    connection.execute("PRAGMA foreign_keys = ON")
    return connection


def init_database():
    connection = connect_database()
    try:
        connection.execute("BEGIN")
        connection.execute("""
            CREATE TABLE IF NOT EXISTS users (
                username TEXT PRIMARY KEY NOT NULL,
                password TEXT NOT NULL,
                registration_date TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """)
        connection.execute("""
            CREATE TABLE IF NOT EXISTS login_history (
                session_id TEXT PRIMARY KEY NOT NULL,
                username TEXT NOT NULL REFERENCES users(username),
                login_time TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                logout_time TEXT
            )
        """)
        connection.commit()
    except sqlite3.Error:
        connection.rollback()
        raise
    finally:
        connection.close()


def encode_text(value: str) -> str:
    return base64.b64encode(value.encode("utf-8")).decode("ascii")


def error_response(kind: str, message: str) -> str:
    return "ERROR|" + kind + "|" + encode_text(message)


def execute_sql(sql: str, connection=None) -> str:
    """Execute one statement; explicit transactions require a shared connection.

    Responses (ASCII, followed by one NUL on the wire):
      SUCCESS|affected_rows
      RESULT|column_count|row_count|base64_column_names...|row_major_cells...
      ERROR|SQL_or_PROTOCOL|base64_message
    Cells are N for NULL, T + base64(UTF-8 text), or B + base64(blob).
    Non-NULL scalar numbers are returned as text. Empty text is just T.
    Any SQL error rolls back the connection's entire open transaction.
    """
    own_connection = connection is None
    try:
        if own_connection:
            connection = connect_database()
        if not sql.strip():
            raise sqlite3.OperationalError("Empty SQL request")
        cursor = connection.execute(sql)
        try:
            if cursor.description is None:
                return "SUCCESS|" + str(max(cursor.rowcount, 0))
            rows = cursor.fetchall()
            fields = ["RESULT", str(len(cursor.description)), str(len(rows))]
            fields.extend(encode_text(column[0]) for column in cursor.description)
            for row in rows:
                for value in row:
                    if value is None:
                        fields.append("N")
                    elif isinstance(value, bytes):
                        fields.append("B" + base64.b64encode(value).decode("ascii"))
                    else:
                        fields.append("T" + encode_text(str(value)))
            return "|".join(fields)
        finally:
            cursor.close()
    except (sqlite3.Error, sqlite3.Warning) as error:
        if connection is not None:
            connection.rollback()
        return error_response("SQL", str(error))
    finally:
        if own_connection and connection is not None:
            connection.close()


def execute_sql_command(sql_command: str, connection=None) -> str:
    return execute_sql(sql_command, connection)


def execute_sql_query(sql_query: str, connection=None) -> str:
    return execute_sql(sql_query, connection)


def handle_client(client_socket: socket.socket, addr):
    print(f"[{SERVER_NAME}] Client connected from {addr}")

    connection = None
    try:
        connection = connect_database()
        pending = bytearray()
        while True:
            try:
                message = recv_null_terminated(client_socket, pending)
            except UnicodeDecodeError:
                connection.rollback()
                response = error_response("PROTOCOL", "Request is not valid UTF-8")
                client_socket.sendall(response.encode("ascii") + b"\0")
                continue
            if message is None:
                break

            # Do not print SQL: registration requests contain credentials.
            response = execute_sql_command(message, connection)
            client_socket.sendall(response.encode("ascii") + b"\0")

    except Exception as e:
        print(f"[{SERVER_NAME}] Error handling client {addr}: {e}")
    finally:
        try:
            if connection is not None:
                # An unfinished explicit transaction must not survive its client.
                try:
                    connection.rollback()
                finally:
                    connection.close()
        finally:
            try:
                client_socket.close()
            except Exception:
                pass
            print(f"[{SERVER_NAME}] Client {addr} disconnected")


def start_server(host="127.0.0.1", port=7778):
    init_database()
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    try:
        server_socket.bind((host, port))
        server_socket.listen(5)
        print(f"[{SERVER_NAME}] Server started on {host}:{port}")
        print(f"[{SERVER_NAME}] Waiting for connections...")

        while True:
            client_socket, addr = server_socket.accept()
            t = threading.Thread(
                target=handle_client,
                args=(client_socket, addr),
                daemon=True
            )
            t.start()

    except KeyboardInterrupt:
        print(f"\n[{SERVER_NAME}] Shutting down server...")
    finally:
        try:
            server_socket.close()
        except Exception:
            pass


if __name__ == "__main__":
    port = 7778
    if len(sys.argv) > 1:
        raw_port = sys.argv[1].strip()
        try:
            port = int(raw_port)
        except ValueError:
            print(f"Invalid port '{raw_port}', falling back to default {port}")

    start_server(port=port)

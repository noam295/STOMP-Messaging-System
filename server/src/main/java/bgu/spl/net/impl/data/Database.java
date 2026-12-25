package bgu.spl.net.impl.data;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

/** SQLite gateway. Credentials and history live in SQL; active sessions live in the protocol. */
public class Database {
    private final String sqlHost = System.getProperty("stomp.sql.host", "127.0.0.1");
    private final int sqlPort = Integer.getInteger("stomp.sql.port", 7778);
    // Allow Python's five-second SQLite busy timeout to return an explicit SQL error.
    private final int connectTimeout = Integer.getInteger("stomp.sql.connectTimeoutMillis", 2000);
    private final int readTimeout = Integer.getInteger("stomp.sql.readTimeoutMillis", 8000);

    private Database() {
        if (connectTimeout <= 0 || readTimeout <= 0) {
            throw new IllegalArgumentException("SQL timeouts must be positive");
        }
    }

    public static Database getInstance() {
        return Instance.instance;
    }

    /** Reject known bad credentials before claiming a pending Java session. */
    public boolean canAuthenticate(String username, String password) throws IOException {
        SqlResult user = executeSQL("SELECT password FROM users WHERE username=" + literal(username));
        user.requireColumns("password");
        if (user.rows.length > 1) throw new IOException("SQL returned duplicate users");
        return user.rows.length == 0 || user.text(0, 0).equals(password);
    }

    /** Registration and first history insertion must both commit or neither may persist. */
    public LoginStatus login(String username, String password, String sessionId) throws IOException {
        // Python owns one SQLite connection per TCP client: keep this socket through COMMIT.
        try (SqlConnection sql = new SqlConnection()) {
            boolean committed = false;
            try {
                sql.command("BEGIN IMMEDIATE", 0);
                SqlResult user = sql.request("SELECT password FROM users WHERE username=" + literal(username));
                user.requireColumns("password");
                if (user.rows.length > 1) throw new IOException("SQL returned duplicate users");
                boolean newUser = user.rows.length == 0;
                if (!newUser && !user.text(0, 0).equals(password)) {
                    return LoginStatus.WRONG_PASSWORD;
                }
                if (newUser) {
                    sql.command("INSERT INTO users(username,password) VALUES (" +
                            literal(username) + "," + literal(password) + ")", 1);
                }
                sql.command("INSERT INTO login_history(session_id,username) VALUES (" +
                        literal(sessionId) + "," + literal(username) + ")", 1);
                // Only an acknowledged COMMIT allows the protocol to send CONNECTED.
                sql.command("COMMIT", 0);
                committed = true;
                return newUser ? LoginStatus.ADDED_NEW_USER : LoginStatus.LOGGED_IN_SUCCESSFULLY;
            } finally {
                if (!committed) sql.rollbackQuietly();
            }
        }
    }

    /** Idempotent, exact-session update; never select a replacement session by username. */
    public void logout(String sessionId) throws IOException {
        SqlResult result = executeSQL("UPDATE login_history SET logout_time=CURRENT_TIMESTAMP " +
                "WHERE session_id=" + literal(sessionId) + " AND logout_time IS NULL");
        if (result.rows != null || result.affectedRows > 1) {
            throw new IOException("Invalid SQL logout response");
        }
    }

    private SqlResult executeSQL(String sql) throws IOException {
        try (SqlConnection connection = new SqlConnection()) {
            return connection.request(sql);
        }
    }

    private static String literal(String value) throws IOException {
        if (value == null || value.indexOf('\0') >= 0) {
            throw new IOException("SQL text must be non-null and contain no NUL");
        }
        return "'" + value.replace("'", "''") + "'";
    }

    /** One SQL snapshot, including registered users without a login-history row. */
    public void printReport() throws IOException {
        SqlResult result = executeSQL("SELECT u.username,u.registration_date,h.session_id," +
                "h.login_time,h.logout_time FROM users u LEFT JOIN login_history h " +
                "ON u.username=h.username ORDER BY u.username,h.login_time,h.session_id");
        result.requireColumns("username", "registration_date", "session_id", "login_time", "logout_time");
        System.out.println("SERVER REPORT (SQL; timestamps in UTC)");
        if (result.rows.length == 0) System.out.println("No users registered");
        String previousUser = null;
        for (int row = 0; row < result.rows.length; row++) {
            String username = result.text(row, 0);
            if (!username.equals(previousUser)) {
                System.out.println("User: " + username + " | Registered: " + result.text(row, 1));
                previousUser = username;
            }
            if (result.rows[row][2] == null) {
                System.out.println("  No login history");
            } else {
                String logout = result.rows[row][4] == null ? "not recorded" : result.text(row, 4);
                System.out.println("  Session: " + result.text(row, 2) +
                        " | Login: " + result.text(row, 3) + " | Logout: " + logout);
            }
        }
    }

    /** Run from server/: mvn exec:java -Dexec.mainClass=bgu.spl.net.impl.data.Database */
    public static void main(String[] args) throws IOException {
        getInstance().printReport();
    }

    private final class SqlConnection implements AutoCloseable {
        private final Socket socket = new Socket();
        private final InputStream input;
        private final OutputStream output;
        private boolean usable = true;

        SqlConnection() throws IOException {
            try {
                socket.connect(new InetSocketAddress(sqlHost, sqlPort), connectTimeout);
                socket.setSoTimeout(readTimeout);
                input = socket.getInputStream();
                output = socket.getOutputStream();
            } catch (IOException | RuntimeException error) {
                try { socket.close(); } catch (IOException closeError) { error.addSuppressed(closeError); }
                throw error;
            }
        }

        SqlResult request(String sql) throws IOException {
            if (!usable) throw new IOException("SQL connection is unusable");
            try {
                if (sql.indexOf('\0') >= 0) throw new IOException("NUL inside SQL request");
                // Send the terminator with the statement. Separate tiny writes can
                // incur delayed ACK/Nagle waits while a transaction holds its lock.
                output.write((sql + '\0').getBytes(StandardCharsets.UTF_8));
                output.flush();
                ByteArrayOutputStream response = new ByteArrayOutputStream();
                int next;
                while ((next = input.read()) != 0) {
                    if (next == -1) throw new EOFException("SQL response ended before NUL");
                    if (next > 127) throw new IOException("Non-ASCII SQL response");
                    response.write(next);
                }
                return decodeResponse(new String(response.toByteArray(), StandardCharsets.US_ASCII));
            } catch (IOException error) {
                usable = false;
                throw error;
            }
        }

        void command(String sql, long expectedRows) throws IOException {
            SqlResult result = request(sql);
            if (result.rows != null || result.affectedRows != expectedRows) {
                throw new IOException("Unexpected SQL command result");
            }
        }

        void rollbackQuietly() {
            // A malformed/truncated reply makes further request/reply matching unsafe.
            // Closing that socket also makes Python roll back its open transaction.
            if (usable) {
                try { command("ROLLBACK", 0); } catch (IOException ignored) { }
            }
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }

    private static SqlResult decodeResponse(String response) throws IOException {
        String[] fields = response.split("\\|", -1);
        if (fields.length == 2 && fields[0].equals("SUCCESS")) {
            return new SqlResult(number(fields[1]), null, null);
        }
        if (fields.length == 3 && fields[0].equals("ERROR") &&
                (fields[1].equals("SQL") || fields[1].equals("PROTOCOL"))) {
            throw new IOException("SQL service " + fields[1] + " error: " + text(fields[2]));
        }
        if (fields.length < 3 || !fields[0].equals("RESULT")) {
            throw new IOException("Malformed SQL response");
        }
        long columnCount = number(fields[1]);
        long rowCount = number(fields[2]);
        if (columnCount == 0 || columnCount > fields.length || rowCount > fields.length ||
                3 + columnCount + columnCount * rowCount != fields.length) {
            throw new IOException("Invalid SQL result dimensions");
        }
        int columns = (int) columnCount;
        int rows = (int) rowCount;
        String[] names = new String[columns];
        for (int column = 0; column < columns; column++) names[column] = text(fields[3 + column]);
        Object[][] values = new Object[rows][columns];
        int index = 3 + columns;
        for (int row = 0; row < rows; row++) {
            for (int column = 0; column < columns; column++) {
                String cell = fields[index++];
                if (cell.equals("N")) values[row][column] = null;
                else if (cell.startsWith("T")) values[row][column] = text(cell.substring(1));
                else if (cell.startsWith("B")) values[row][column] = binary(cell.substring(1));
                else throw new IOException("Invalid SQL cell type");
            }
        }
        return new SqlResult(0, names, values);
    }

    private static long number(String value) throws IOException {
        if (!value.matches("[0-9]+")) throw new IOException("Invalid SQL count");
        try { return Long.parseLong(value); }
        catch (NumberFormatException error) { throw new IOException("SQL count is too large", error); }
    }

    private static byte[] binary(String value) throws IOException {
        try {
            byte[] bytes = Base64.getDecoder().decode(value);
            if (!Base64.getEncoder().encodeToString(bytes).equals(value)) {
                throw new IOException("Noncanonical Base64 in SQL response");
            }
            return bytes;
        } catch (IllegalArgumentException error) {
            throw new IOException("Invalid Base64 in SQL response", error);
        }
    }

    private static String text(String value) throws IOException {
        try {
            return StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(binary(value))).toString();
        } catch (CharacterCodingException error) {
            throw new IOException("Invalid UTF-8 in SQL response", error);
        }
    }

    private static final class SqlResult {
        final long affectedRows;
        final String[] columns;
        final Object[][] rows;

        SqlResult(long affectedRows, String[] columns, Object[][] rows) {
            this.affectedRows = affectedRows;
            this.columns = columns;
            this.rows = rows;
        }

        void requireColumns(String... expected) throws IOException {
            if (!java.util.Arrays.equals(columns, expected)) {
                throw new IOException("Unexpected SQL result columns");
            }
        }

        String text(int row, int column) throws IOException {
            Object value = rows[row][column];
            if (!(value instanceof String)) throw new IOException("Expected non-null SQL text");
            return (String) value;
        }
    }

    private static class Instance {
        static final Database instance = new Database();
    }
}

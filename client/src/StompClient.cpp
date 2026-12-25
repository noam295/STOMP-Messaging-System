#include <stdlib.h>
#include "../include/ConnectionHandler.h"
#include "../include/StompProtocol.h"
#include <thread>
#include <vector>
#include <sstream>
#include <memory>
#include <cerrno>
#include <fcntl.h>
#include <poll.h>
#include <unistd.h>

// Login endpoints and credentials are whitespace-delimited keyboard tokens.
std::vector<std::string> split(const std::string& s, char delimiter) {
    std::vector<std::string> tokens;
    std::string token;
    std::istringstream tokenStream(s);
    while (std::getline(tokenStream, token, delimiter)) {
        tokens.push_back(token);
    }
    return tokens;
}

namespace {
// Socket termination wakes the keyboard owner even during a partial stdin line.
enum class KeyboardEvent { Line, Wake, End };

void notifyKeyboard(int fd) {
    const char notice = 1;
    while (::write(fd, &notice, 1) < 0 && errno == EINTR) {}
    // A full nonblocking pipe already contains a notification.
}

void drainNotifications(int fd) {
    char notices[64];
    while (true) {
        ssize_t count = ::read(fd, notices, sizeof(notices));
        if (count > 0 || (count < 0 && errno == EINTR)) continue;
        break;
    }
}

KeyboardEvent readKeyboard(int wakeFd, std::string& pending, bool& ended,
                           std::string& line, bool awaitingLogoutReceipt) {
    while (true) {
        size_t newline = pending.find('\n');
        if (newline != std::string::npos) {
            line = pending.substr(0, newline);
            pending.erase(0, newline + 1);
            if (!line.empty() && line.back() == '\r') line.pop_back();
            return KeyboardEvent::Line;
        }
        if (ended && !pending.empty()) {
            line.swap(pending);
            return KeyboardEvent::Line;
        }
        if (ended && !awaitingLogoutReceipt) return KeyboardEvent::End;
        // After stdin EOF, only a terminal session notification can finish pending logout.
        pollfd inputs[2] = {{ended ? -1 : STDIN_FILENO, POLLIN, 0}, {wakeFd, POLLIN, 0}};
        int ready = ::poll(inputs, 2, -1); // Event driven: no timeout or periodic wakeups.
        if (ready < 0 && errno == EINTR) continue;
        if (ready < 0) return KeyboardEvent::End;
        if (inputs[1].revents & POLLIN) {
            drainNotifications(wakeFd);
            return KeyboardEvent::Wake;
        }
        if (inputs[0].revents & (POLLIN | POLLHUP | POLLERR | POLLNVAL)) {
            char buffer[1024];
            ssize_t count = ::read(STDIN_FILENO, buffer, sizeof(buffer));
            if (count > 0) pending.append(buffer, count);
            else if (count == 0 || errno != EINTR) ended = true;
        }
    }
}

void prompt() {
    std::cout << "Client is disconnected. Please login using: login {host:port} {username} {password}" << std::endl;
}
}

int main(int argc, char *argv[]) {
    // A nonblocking pipe lets poll() observe both stdin and socket-thread completion.
    int wakeup[2];
    if (::pipe(wakeup) < 0) {
        std::cerr << "Could not create keyboard notification pipe." << std::endl;
        return 1;
    }
    for (int fd : wakeup) {
        int flags = ::fcntl(fd, F_GETFL, 0);
        if (flags < 0 || ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
            ::close(wakeup[0]);
            ::close(wakeup[1]);
            return 1;
        }
    }

    StompProtocol protocol;
    std::unique_ptr<ConnectionHandler> connection;
    std::thread socketThread;
    std::string pendingInput;
    bool inputEnded = false;
    int exitCode = 0;

    auto finishSession = [&]() {
        // Only this thread sends, shuts down, and closes the socket.
        // Interrupt blocking receive, join its owner, then destroy the shared socket.
        connection->shutdown();
        if (socketThread.joinable()) socketThread.join();
        bool acknowledged = protocol.isLogoutAcknowledged();
        connection->close();
        connection.reset();
        protocol.resetSession();
        pendingInput.clear(); // Discard unfinished input from the old session.
        drainNotifications(wakeup[0]);
        std::cout << (acknowledged ? "Logged out." : "Disconnected from server.") << std::endl;
        prompt();
    };

    prompt();
    try {
        while (true) {
            if (connection && !protocol.isSessionActive()) finishSession();
            std::string line;
            KeyboardEvent event = readKeyboard(wakeup[0], pendingInput, inputEnded, line,
                protocol.getState() == StompProtocol::SessionState::Disconnecting);
            if (event == KeyboardEvent::Wake) continue;
            if (event == KeyboardEvent::End) break;
            if (connection && !protocol.isSessionActive()) finishSession();
            if (!connection) {
                std::vector<std::string> args = split(line, ' ');
                if (args.size() != 4 || args[0] != "login") {
                    std::cout << "Invalid command. usage: login {host:port} {username} {password}" << std::endl;
                    continue;
                }
                size_t colon = args[1].find(':');
                int port = 0;
                try {
                    if (colon == std::string::npos || colon == 0) throw std::invalid_argument("endpoint");
                    size_t consumed;
                    std::string portText = args[1].substr(colon + 1);
                    port = std::stoi(portText, &consumed);
                    if (consumed != portText.size() || port < 1 || port > 65535) throw std::invalid_argument("port");
                } catch (const std::exception&) {
                    std::cerr << "Invalid host:port format." << std::endl;
                    continue;
                }
                auto frames = protocol.processKeyboardCommand(line);
                connection.reset(new ConnectionHandler(args[1].substr(0, colon), static_cast<short>(port)));
                if (!connection->connect() || frames.empty() || !connection->sendFrameAscii(frames[0], '\0')) {
                    std::cerr << "Could not connect to server " << args[1] << std::endl;
                    connection.reset();
                    protocol.resetSession();
                    prompt();
                    continue;
                }
                // This pointer remains valid until finishSession() joins this reader.
                ConnectionHandler* current = connection.get();
                socketThread = std::thread([&, current]() {
                    try {
                        while (protocol.isSessionActive()) {
                            std::string response;
                            if (!current->getFrameAscii(response, '\0')) break;
                            if (!protocol.processServerFrame(response)) break;
                        }
                    } catch (const std::exception& error) {
                        std::cerr << "Session ended: " << error.what() << std::endl;
                    }
                    protocol.terminateSession();
                    notifyKeyboard(wakeup[1]);
                });
                continue;
            }

            std::istringstream commandLine(line);
            std::string command;
            commandLine >> command;
            // Never start a new connection while the previous reader still exists.
            if (command == "login") {
                std::cout << (protocol.isConnected()
                    ? "The client is already logged in, log out before trying again"
                    : "A session transition is already in progress.") << std::endl;
                continue;
            }
            auto frames = protocol.processKeyboardCommand(line);
            for (const std::string& frame : frames) {
                if (!protocol.isSessionActive()) break;
                if (!connection->sendFrameAscii(frame, '\0')) {
                    protocol.terminateSession();
                    break;
                }
            }
        }
    } catch (const std::exception& error) {
        std::cerr << "Client error: " << error.what() << std::endl;
        exitCode = 1;
    }
    if (connection) {
        protocol.terminateSession();
        finishSession();
    }
    ::close(wakeup[0]);
    ::close(wakeup[1]);
    return exitCode;
}

#pragma once

#include "../include/event.h" // For the Event class
#include <string>
#include <vector>
#include <map>
#include <mutex>
#include <atomic>


class StompProtocol {
public:
    enum class SessionState { Disconnected, Connecting, Connected, Disconnecting };

private:
    // --- State Management ---
    // Both threads observe transitions: only Connected accepts application commands.
    std::atomic<SessionState> state;
    // Receiver latches the matching receipt; keyboard owner reads it before reset after join.
    std::atomic<bool> logoutAcknowledged;
    std::string username;             // Stores the current username (used for the "user" header in SEND frames)

    // --- ID Counters ---
    int subscriptionIdCounter;      // Running counter for SUBSCRIBE id
    int receiptIdCounter;           // Running counter for receipt-id

    // --- Data Structures (Maps) ---

    /**
     * Mapping: Game Name (String) -> Subscription ID (Int)
     * Purpose: when the user issues 'exit game', we need to know the ID that was sent
     * in the original SUBSCRIBE frame in order to send it in the UNSUBSCRIBE frame.
     */
    std::map<std::string, int> activeSubscriptions;

    /**
     * Mapping: Receipt ID (Int) -> Pending Action (String/Command)
     * Purpose: manage pending actions. When we send a request that requires confirmation
     * (Join / Exit / Logout), we store here what should be done when the receipt arrives
     * (e.g., "print that we have joined").
     */
    std::map<int, std::string> pendingReceipts;

    /**
     * Mapping: Game Name -> (User Name -> List of Events)
     * History is isolated by game and reporter, including reports saved before self-echo.
     * The server does not keep history, so the client must keep it in memory
     * in order to implement the 'summary' command.
     */
    std::map<std::string, std::map<std::string, std::vector<Event>>> receivedEvents;

    // Count locally saved bodies awaiting their server echo (guarded by mtx).
    std::map<std::string, std::map<std::string, size_t>> pendingOwnReports;

    // --- Thread Safety ---
    /**
     * Mutex to synchronize access between the thread that reads from the keyboard (Main)
     * and the thread that reads from the socket (SocketThread).
     * Both access the maps (e.g., Main adds to pendingReceipts, SocketThread removes from it).
     */
    std::mutex mtx;

    // --- Private Helper Methods (Frame Generation) ---
    // Frames omit their NUL terminator; ConnectionHandler appends it exactly once.

    std::string generateConnectFrame(std::string host, std::string login, std::string passcode);
    std::string generateSubscribeFrame(std::string destination, int id, int receipt);
    std::string generateUnsubscribeFrame(std::string destination, int id, int receipt);
    std::string generateSendFrame(std::string destination, Event& event);
    std::string generateDisconnectFrame(int receipt);

    // Helper function to parse the body of a MESSAGE frame and convert it into an Event object
    Event parseMessageBodyToEvent(std::string body , std::string& reportingUser);

    // Copy the relevant history under mtx, then sort and write without holding it.
    void saveGameSummary(const std::string& game_name, const std::string& user_name, const std::string& file_path);

public:
    StompProtocol();
    // A mutex-owning session cannot be copied; member destructors release its storage.
    ~StompProtocol() = default;
    StompProtocol(const StompProtocol&) = delete;
    StompProtocol& operator=(const StompProtocol&) = delete;

    // --- Main Logic Methods ---

    /**
     * Processes a command received from the user (keyboard).
     * Returns a vector of strings to send (because a single 'report' command may generate multiple frames).
     * This is where the receipt-id is generated and stored in the map.
     */
    std::vector<std::string> processKeyboardCommand(std::string commandLine);

    /**
     * Processes a frame received from the server (via the ConnectionHandler).
     * Handles CONNECTED, MESSAGE, RECEIPT, ERROR.
     * Returns false if the connection should be closed (e.g., after successful logout or on error).
     */
    bool processServerFrame(std::string frame);

    // --- Getters / Setters ---
    bool isConnected() const;
    bool isSessionActive() const;
    SessionState getState() const;
    bool isLogoutAcknowledged() const;
    void terminateSession();
    // Called by the keyboard owner only after the socket thread has been joined.
    // Keep counters increasing so old receipt IDs cannot match a new session.
    void resetSession();
    void setUsername(std::string username);
};
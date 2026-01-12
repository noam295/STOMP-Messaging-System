#pragma once

#include "../include/event.h" // For the Event class
#include <string>
#include <vector>
#include <map>
#include <mutex>
#include <atomic>


class StompProtocol {
private:
    // --- State Management ---
    std::atomic<bool> shouldTerminate;// Becomes true when an error is received or after a successful logout
                                      // uses atomic to ensure thread safe without lock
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
     * Purpose: store the history of reports received from the server.
     * The server does not keep history, so the client must keep it in memory
     * in order to implement the 'summary' command.
     */
    std::map<std::string, std::map<std::string, std::vector<Event>>> receivedEvents; 

    // --- Thread Safety ---
    /**
     * Mutex to synchronize access between the thread that reads from the keyboard (Main)
     * and the thread that reads from the socket (SocketThread).
     * Both access the maps (e.g., Main adds to pendingReceipts, SocketThread removes from it).
     */
    std::mutex mtx;

    // --- Private Helper Methods (Frame Generation) ---
    // These functions generate strings according to the STOMP frame format (pages 13-16)

    std::string generateConnectFrame(std::string host, std::string login, std::string passcode);
    std::string generateSubscribeFrame(std::string destination, int id, int receipt);
    std::string generateUnsubscribeFrame(std::string destination, int id, int receipt); // destination is mainly needed for internal tracking logic if used
    std::string generateSendFrame(std::string destination, Event& event);
    std::string generateDisconnectFrame(int receipt);

    // Helper function to parse the body of a MESSAGE frame and convert it into an Event object
    Event parseMessageBodyToEvent(std::string body , std::string& reportingUser);

    //Helper func to summary all the event to a given game name to a given file path - locks the memory
    void saveGameSummary(const std::string& game_name, const std::string& user_name, const std::string& file_path);

public:
    // Constructor
    StompProtocol();
    /**
     * ---  Rule of 3:  ---
     * We use the default destructor since it will call the
     * default destructor of all the members
     * The copy constructor and copy assignment operator are deleted
     * because a class containing a mutex cannot be safely copied.
     */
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
    void setUsername(std::string username);
};
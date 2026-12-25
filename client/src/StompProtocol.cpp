#include "../include/StompProtocol.h"
#include <iostream>
#include <sstream>
#include <fstream>
#include <limits>
#include <stdexcept>
#include <algorithm>
#include <utility>

StompProtocol::StompProtocol()
    : state(SessionState::Disconnected),
      logoutAcknowledged(false),
      username(""),
      subscriptionIdCounter(1),
      receiptIdCounter(1),
      activeSubscriptions(),
      pendingReceipts(),
      receivedEvents(),
      pendingOwnReports(),
      mtx()
{}

bool StompProtocol::isConnected() const {
    return state.load() == SessionState::Connected;
}

bool StompProtocol::isSessionActive() const {
    return state.load() != SessionState::Disconnected;
}

StompProtocol::SessionState StompProtocol::getState() const {
    return state.load();
}

bool StompProtocol::isLogoutAcknowledged() const {
    return logoutAcknowledged.load();
}

void StompProtocol::terminateSession() {
    state.store(SessionState::Disconnected);
}

void StompProtocol::resetSession() {
    std::lock_guard<std::mutex> lock(mtx);
    username.clear();
    activeSubscriptions.clear();
    pendingReceipts.clear();
    receivedEvents.clear();
    pendingOwnReports.clear();
    logoutAcknowledged.store(false);
    state.store(SessionState::Disconnected);
}

void StompProtocol::setUsername(std::string username) {
    this->username = username;
}

// Frame construction leaves transport boundaries to ConnectionHandler.

std::string StompProtocol::generateConnectFrame(std::string host, std::string login, std::string passcode) {
    std::stringstream ss;
    ss << "CONNECT" << "\n";
    ss << "accept-version:1.2" << "\n";
    ss << "host:" << host << "\n";
    ss << "login:" << login << "\n";
    ss << "passcode:" << passcode << "\n";
    ss << "\n";
    return ss.str();
}

std::string StompProtocol::generateSubscribeFrame(std::string destination, int id, int receipt) {
    std::stringstream ss;
    ss << "SUBSCRIBE" << "\n";
    ss << "destination:/" << destination << "\n";
    ss << "id:" << id << "\n";
    ss << "receipt:" << receipt << "\n";
    ss << "\n";
    return ss.str();
}

std::string StompProtocol::generateUnsubscribeFrame(std::string destination, int id, int receipt) {
    std::stringstream ss;
    ss << "UNSUBSCRIBE" << "\n";
    ss << "id:" << id << "\n";
    ss << "receipt:" << receipt << "\n";
    ss << "\n";
    return ss.str();
}

std::string StompProtocol::generateDisconnectFrame(int receipt) {
    std::stringstream ss;
    ss << "DISCONNECT" << "\n";
    ss << "receipt:" << receipt << "\n";
    ss << "\n";
    return ss.str();
}


std::string StompProtocol::generateSendFrame(std::string destination, Event& event) {
    std::stringstream body;
    // Event metadata is line-based; the description may contain arbitrary newlines.
    body << "user: " << username << "\n";
    body << "team a: " << event.get_team_a_name() << "\n";
    body << "team b: " << event.get_team_b_name() << "\n";
    body << "event name: " << event.get_name() << "\n";
    body << "time: " << event.get_time() << "\n";

    body << "general game updates:\n";
    for (const auto& pair : event.get_game_updates()) {
        body << pair.first << ": " << pair.second << "\n";
    }

    body << "team a updates:\n";
    for (const auto& pair : event.get_team_a_updates()) {
        body << pair.first << ": " << pair.second << "\n";
    }

    body << "team b updates:\n";
    for (const auto& pair : event.get_team_b_updates()) {
        body << pair.first << ": " << pair.second << "\n";
    }

    body << "description:\n" << event.get_discription();

    std::stringstream frame;
    frame << "SEND" << "\n";
    frame << "destination:/" << destination << "\n";
    frame << "\n";
    frame << body.str() << "\n";

    return frame.str();
}

std::vector<std::string> StompProtocol::processKeyboardCommand(std::string commandLine) {
    std::vector<std::string> framesToSend;
    std::stringstream ss(commandLine);
    std::string command;
    ss >> command;
    // --- LOGIN ---
    if (command == "login") {
        SessionState current = state.load();
        if (current == SessionState::Connected) {
            std::cout << "The client is already logged in, log out before trying again" << std::endl;
            return framesToSend;
        }
        if (current != SessionState::Disconnected) {
            std::cout << "A session transition is already in progress." << std::endl;
            return framesToSend;
        }
        // Login creates a pending session; CONNECTED completes it.
        std::string hostPort, username, password;

        if (ss >> hostPort >> username >> password) {
            this->username = username;
            state.store(SessionState::Connecting);
            // Build a frame without its transport terminator.
            framesToSend.push_back(generateConnectFrame("stomp.cs.bgu.ac.il", username, password));
        } else {
            std::cout << "Error: Invalid login arguments." << std::endl;
        }
    }

    // --- JOIN (SUBSCRIBE) ---
    else if (!isConnected()) {
        if (!command.empty()) std::cout << "Wait for an established connection before sending commands." << std::endl;
    }

    else if (command == "join") {
        // expecting: join {game_name}
        std::string game_name;
        if (ss >> game_name) {
            // Shared maps are also updated by the receiver.
            std::lock_guard<std::mutex> lock(mtx);

            // Keep one local subscription per game.
            if (activeSubscriptions.count(game_name)) {
                std::cout << "Already subscribed to " << game_name << std::endl;
            } else {
                // Counters continue across sessions to reject stale receipts.
                int subId = subscriptionIdCounter++;
                int receiptId = receiptIdCounter++;

                // Remember the ID required by a later UNSUBSCRIBE.
                activeSubscriptions[game_name] = subId;
                // Announce success only after the matching receipt.
                pendingReceipts[receiptId] = "Joined channel " + game_name;

                // Build a frame without its transport terminator.
                framesToSend.push_back(generateSubscribeFrame(game_name, subId, receiptId));
            }
        }
        else {
            std::cout << "Error: Missing game name." << std::endl;
        }
    }

    // --- EXIT (UNSUBSCRIBE) ---
    else if (command == "exit") {
        // expecting: exit {game_name}
        std::string game_name;

        if (ss >> game_name) {
            // Shared maps are also updated by the receiver.
            std::lock_guard<std::mutex> lock(mtx);

            // Only local subscriptions have an ID that can be removed.
            if (activeSubscriptions.count(game_name) == 0) {
                std::cout << "Error: Not subscribed to " << game_name << std::endl;
            } else {

                int subId = activeSubscriptions[game_name];
                int receiptId = receiptIdCounter++;

                // Remove locally before publication can queue another report for this game.
                activeSubscriptions.erase(game_name);

                // Record the action until its exact receipt arrives.
                pendingReceipts[receiptId] = "Exited channel " + game_name;
                // Build a frame without its transport terminator.
                framesToSend.push_back(generateUnsubscribeFrame(game_name, subId, receiptId));
            }
        }
        else {
            std::cout << "Error: Missing game name." << std::endl;
        }
    }

    // --- LOGOUT (DISCONNECT) ---
    else if (command == "logout") {
        // Shared maps are also updated by the receiver.
        std::lock_guard<std::mutex> lock(mtx);
        SessionState expected = SessionState::Connected;
        if (!state.compare_exchange_strong(expected, SessionState::Disconnecting)) return framesToSend;

        int receiptId = receiptIdCounter++;

        // Record the action until its exact receipt arrives.
        pendingReceipts[receiptId] = "DISCONNECT";
        // Build a frame without its transport terminator.
        framesToSend.push_back(generateDisconnectFrame(receiptId));
    }

    // --- REPORT (SEND) ---
    else if (command == "report") {
        // expecting: report {file_path}
        std::string file_path;
        if (std::getline(ss >> std::ws, file_path) && !file_path.empty()) {
          try {
            names_and_events parsedData = parseEventsFile(file_path);

            // Both publication and subscription use the same team-derived game name.
            std::string game_name = parsedData.team_a_name + "_" + parsedData.team_b_name;

            {
                std::lock_guard<std::mutex> lock(mtx);
                if (!isConnected()) return framesToSend;
                if (!activeSubscriptions.count(game_name)) {
                    std::cout << "Error: User is not subscribed to " << game_name << ". Cannot send report." << std::endl;
                    return framesToSend;
                }
                // Save before publication. Match each server echo once, without
                // deduplicating repeated reports or another user's equal events.
                for (Event& event : parsedData.events) {
                    std::string frame = generateSendFrame(game_name, event);
                    std::string body = frame.substr(frame.find("\n\n") + 2);
                    std::string reporter;
                    // Use the same body representation as MESSAGE reception so
                    // existing summary whitespace remains unchanged.
                    Event stored = parseMessageBodyToEvent(body, reporter);
                    receivedEvents[game_name][username].push_back(stored);
                    ++pendingOwnReports[game_name][body];
                    framesToSend.push_back(frame);
                }
            }
            std::cout << "Report sent for game: " << game_name << std::endl;
          } catch (const std::exception& error) {
            std::cerr << "Error reading report: " << error.what() << std::endl;
          }
        } else {
            std::cerr << "Error: Invalid report arguments." << std::endl;
        }
    }

    // --- SUMMARY ---
    else if (command == "summary") {
        // The remaining text is a path, so spaces are preserved.
        std::string game_name, user_name, file_path;
        if ((ss >> game_name >> user_name) && std::getline(ss >> std::ws, file_path) && !file_path.empty()) {
            saveGameSummary(game_name, user_name, file_path);
        }
    }
    return framesToSend;
}
Event StompProtocol::parseMessageBodyToEvent(std::string body, std::string& reportingUser) {
    std::map<std::string, std::string> metadata;
    std::string description;
    std::map<std::string, std::string> general_updates;
    std::map<std::string, std::string> team_a_updates;
    std::map<std::string, std::string> team_b_updates;

    std::stringstream ss(body);
    std::string line;
    int section = 0; // metadata, general updates, team A, team B, description

    while (std::getline(ss, line)) {
        if (!line.empty() && line.back() == '\r') line.pop_back();
        if (line.empty()) continue;
        int next = line == "general game updates:" ? 1 : line == "team a updates:" ? 2 :
                   line == "team b updates:" ? 3 : line == "description:" ? 4 : 0;
        if (next != 0) {
            if (next != section + 1) throw std::invalid_argument("missing or reordered event sections");
            section = next;
        }
        if (section == 4) {
            // Everything after this line is description text, including blank lines.
            std::getline(ss, description, '\0');
            break;
        }
        if (next != 0) continue;

        size_t colon = line.find(':');
        if (colon == std::string::npos || colon == 0 || line.find('\r') != std::string::npos)
            throw std::invalid_argument("malformed event field");
        std::string key = line.substr(0, colon);
        std::string value = line.substr(colon + 1);
        if (!value.empty() && value.front() == ' ') value.erase(0, 1);
        if (section == 0) {
            if (!metadata.emplace(key, value).second) throw std::invalid_argument("duplicate event metadata");
        } else if (section == 1) general_updates[key] = value;
        else if (section == 2) team_a_updates[key] = value;
        else team_b_updates[key] = value;
    }
    if (section != 4) throw std::invalid_argument("missing event description section");
    for (const std::string& key : {"user", "team a", "team b", "event name", "time"})
        if (!metadata.count(key) || metadata.at(key).empty()) throw std::invalid_argument("missing event metadata: " + key);
    const std::string& timestamp = metadata.at("time");
    if (timestamp.find_first_not_of("0123456789") != std::string::npos)
        throw std::invalid_argument("invalid event time");
    unsigned long long time = std::stoull(timestamp);
    if (time > static_cast<unsigned long long>(std::numeric_limits<int>::max()))
        throw std::invalid_argument("event time out of range");
    reportingUser = metadata.at("user");
    return Event(metadata.at("team a"), metadata.at("team b"), metadata.at("event name"),
                 static_cast<int>(time), general_updates, team_a_updates, team_b_updates, description);
}

bool StompProtocol::processServerFrame(std::string frame) {
    if (!isSessionActive()) return false;

    auto invalidFrame = [this](const std::string& reason) {
        std::cerr << "Error: Invalid STOMP server frame: " << reason << std::endl;
        terminateSession();
        return false;
    };
    std::stringstream ss(frame);
    std::string command;
    while (std::getline(ss, command)) {
        if (!command.empty() && command.back() == '\r') command.pop_back();
        if (!command.empty()) break;
    }
    if (command.empty() || command.find('\r') != std::string::npos) {
        return invalidFrame("missing or invalid command");
    }

    // parse the headers
    std::map<std::string, std::string> headers;
    std::string line;
    bool hasSeparator = false;
    while (std::getline(ss, line)) {
        if (!line.empty() && line.back() == '\r') line.pop_back();
        if (line.empty()) {
            hasSeparator = true;
            break;
        }
        size_t colonPos = line.find(':');
        if (colonPos == std::string::npos || colonPos == 0 || line.find('\r') != std::string::npos) {
            return invalidFrame("malformed header");
        }
        headers.emplace(line.substr(0, colonPos), line.substr(colonPos + 1));
    }
    if (!hasSeparator) return invalidFrame("missing header/body separator");

    // extract the body of the frame
    std::string body;
    std::getline(ss, body, '\0');

    auto hasHeader = [&headers](const std::string& name) {
        return headers.count(name) && !headers.at(name).empty();
    };
    if (command == "CONNECTED") {
        if (!hasHeader("version") || headers["version"] != "1.2" || !body.empty()) {
            return invalidFrame("CONNECTED requires version:1.2 and an empty body");
        }
    } else if (command == "MESSAGE") {
        if (!hasHeader("destination") || !hasHeader("subscription") || !hasHeader("message-id")) {
            return invalidFrame("MESSAGE is missing a required header");
        }
    } else if (command == "RECEIPT") {
        if (!hasHeader("receipt-id") || !body.empty()) {
            return invalidFrame("RECEIPT requires receipt-id and an empty body");
        }
    } else if (command != "ERROR") {
        return invalidFrame("unsupported server command");
    }

    if (getState() == SessionState::Connecting && command != "CONNECTED" && command != "ERROR") {
        return invalidFrame("expected CONNECTED before other server frames");
    }


    // --- CONNECTED ---
    if (command == "CONNECTED") {
        SessionState expected = SessionState::Connecting;
        if (!state.compare_exchange_strong(expected, SessionState::Connected)) {
            return invalidFrame("unexpected CONNECTED");
        }
        std::cout << "Login successful" << std::endl;
    }

    // --- ERROR ---
    else if (command == "ERROR") {
        std::cout << "Error received from server: " << headers["message"] << std::endl;
        if (!body.empty()) std::cout << body << std::endl;
        terminateSession();
        return false;
    }
    // --- RECEIPT ---
    else if (command == "RECEIPT") {
        // Unrelated and duplicate receipts must not complete an operation.
        if (headers.count("receipt-id")) {
            try{
                int receiptId = std::stoi(headers["receipt-id"]);
                // Receipts must match the exact identifier sent by this client.
                if (std::to_string(receiptId) != headers["receipt-id"]) return true;
                // The keyboard thread also adds pending receipts.
                std::lock_guard<std::mutex> lock(mtx);

                if (pendingReceipts.count(receiptId)) {
                    std::string action = pendingReceipts[receiptId];
                    // Only the matching DISCONNECT receipt acknowledges logout.
                    if (action == "DISCONNECT") {
                        logoutAcknowledged.store(true);
                        terminateSession();
                        pendingReceipts.erase(receiptId);
                        return false;
                    }
                    // Complete only the action associated with this exact receipt.
                    std::cout << action << std::endl;
                    pendingReceipts.erase(receiptId);
                }
            }catch(const std::exception& e){
                std::cerr << "Error parsing receipt-id: " << headers["receipt-id"] << std::endl;
            }
        }
    }

    // --- MESSAGE ---
    else if (command == "MESSAGE") {
        std::string destination = headers["destination"];

        // Assignment destinations are /{game_name}; remove only the leading slash.
        if (destination.size() < 2 || destination.front() != '/') {
            return invalidFrame("MESSAGE destination must start with '/' followed by a game name");
        }
        destination.erase(0, 1);
        std::string reportingUser;
        try {
          Event event = parseMessageBodyToEvent(body, reportingUser);
        // Match each local occurrence once; repeated reports remain distinct events.
        {
            std::lock_guard<std::mutex> lock(mtx);
            bool ownEcho = false;
            auto game = pendingOwnReports.find(destination);
            if (reportingUser == username && game != pendingOwnReports.end()) {
                auto echo = game->second.find(body);
                if (echo != game->second.end()) {
                    ownEcho = true;
                    if (--echo->second == 0) game->second.erase(echo);
                    if (game->second.empty()) pendingOwnReports.erase(game);
                }
            }
            if (!ownEcho) receivedEvents[destination][reportingUser].push_back(event);
        }
        std::cout << "Received message from " << reportingUser << ":" << std::endl;
        std::cout << event.get_discription() << std::endl;
        } catch (const std::exception& error) {
            // Bad event content must not create a default event or end the session.
            std::cerr << "Ignoring malformed event report: " << error.what() << std::endl;
        }
    }

    return true;
}

void StompProtocol::saveGameSummary(const std::string& game_name, const std::string& user_name, const std::string& file_path) {
    std::vector<Event> events;
    bool exists = false;

    // Snapshot first so file I/O never blocks incoming event storage.
    {
        std::lock_guard<std::mutex> lock(mtx);
        // Copy only this game/reporter pair.
        if (receivedEvents.count(game_name) && receivedEvents[game_name].count(user_name)) {
            events = receivedEvents[game_name][user_name];
            exists = true;
        }
    }

    if (!exists || events.empty()) {
        std::cout << "Error: No events found for user " << user_name << " in game " << game_name << std::endl;
        return;
    }

    // Determine halves before sorting: timestamps alone cannot distinguish
    // first-half stoppage time from the beginning of the second half.
    // A false marker marks the boundary; true starts a first-half sequence.
    // Keeping this metadata outside Event leaves report storage and wire bodies unchanged.
    enum class Period { FirstHalf, Halftime, SecondHalf };
    std::vector<std::pair<Period, const Event*>> ordered;
    ordered.reserve(events.size());
    Period currentPeriod = Period::FirstHalf;
    for (const auto& event : events) {
        auto marker = event.get_game_updates().find("before halftime");
        Period period = currentPeriod;
        if (marker != event.get_game_updates().end()) {
            if (marker->second == "true") {
                period = currentPeriod = Period::FirstHalf;
            } else if (marker->second == "false") {
                period = Period::Halftime;
                currentPeriod = Period::SecondHalf;
            } else {
                std::cout << "Error: Invalid before halftime value in game " << game_name << std::endl;
                return;
            }
        }
        ordered.emplace_back(period, &event);
    }
    std::stable_sort(ordered.begin(), ordered.end(),
        [](const std::pair<Period, const Event*>& a, const std::pair<Period, const Event*>& b) {
            if (a.first != b.first) return a.first < b.first;
            return a.second->get_time() < b.second->get_time();
        });

    // Chronological overwrite keeps the latest value; maps emit statistics alphabetically.
    std::map<std::string, std::string> general_stats;
    std::map<std::string, std::string> team_a_stats;
    std::map<std::string, std::string> team_b_stats;

    std::string team_a_name = events[0].get_team_a_name();
    std::string team_b_name = events[0].get_team_b_name();

    for (const auto& entry : ordered) {
        const Event& event = *entry.second;
        for (const auto& pair : event.get_game_updates()) general_stats[pair.first] = pair.second;
        for (const auto& pair : event.get_team_a_updates()) team_a_stats[pair.first] = pair.second;
        for (const auto& pair : event.get_team_b_updates()) team_b_stats[pair.first] = pair.second;
    }

    std::ofstream file(file_path, std::ios::trunc);
    if (!file.is_open()) {
        std::cout << "Error: Could not open file " << file_path << std::endl;
        return;
    }

    file << team_a_name << " vs " << team_b_name << "\n";
    file << "Game stats:\n";

    file << "General stats:\n";
    for (const auto& pair : general_stats) file << pair.first << ": " << pair.second << "\n";

    file << "\n" << team_a_name << " stats:\n";
    for (const auto& pair : team_a_stats) file << pair.first << ": " << pair.second << "\n";

    file << "\n" << team_b_name << " stats:\n";
    for (const auto& pair : team_b_stats) file << pair.first << ": " << pair.second << "\n";

    file << "\nGame event reports:\n";
    for (const auto& entry : ordered) {
        const Event& event = *entry.second;
        file << event.get_time() << " - " << event.get_name() << ":\n\n";
        const std::string& description = event.get_discription();
        file << description;
        if (description.empty() || description.back() != '\n') file << '\n';
        file << "\n\n";
    }

    file.close();
    if (!file) {
        std::cout << "Error: Could not write file " << file_path << std::endl;
        return;
    }
    std::cout << "Summary created successfully at " << file_path << std::endl;
}

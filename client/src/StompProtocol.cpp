#include "../include/StompProtocol.h"
#include <iostream>
#include <sstream>
#include <fstream>

// --- Constructor ---
StompProtocol::StompProtocol() 
    : shouldTerminate(false), 
      username(""), 
      subscriptionIdCounter(1),  
      receiptIdCounter(1), 
      activeSubscriptions(), 
      pendingReceipts(), 
      receivedEvents(),
      mtx() 
{}

// --- Getters / Setters ---
bool StompProtocol::isConnected() const {
    return !shouldTerminate;
}

void StompProtocol::setUsername(std::string username) {
    this->username = username;
}

// --- Frame Generators  ---

std::string StompProtocol::generateConnectFrame(std::string host, std::string login, std::string passcode) {
    std::stringstream ss;
    ss << "CONNECT" << "\n";
    ss << "accept-version:1.2" << "\n";
    ss << "host:" << host << "\n"; 
    ss << "login:" << login << "\n";
    ss << "passcode:" << passcode << "\n";
    ss << "\n"; 
    ss << '\0'; 
    return ss.str();
}

std::string StompProtocol::generateSubscribeFrame(std::string destination, int id, int receipt) {
    std::stringstream ss;
    ss << "SUBSCRIBE" << "\n";
    ss << "destination:/" << destination << "\n"; 
    ss << "id:" << id << "\n";
    ss << "receipt:" << receipt << "\n";
    ss << "\n";
    ss << '\0';
    return ss.str();
}

std::string StompProtocol::generateUnsubscribeFrame(std::string destination, int id, int receipt) {
    std::stringstream ss;
    ss << "UNSUBSCRIBE" << "\n";
    ss << "id:" << id << "\n";
    ss << "receipt:" << receipt << "\n";
    ss << "\n";
    ss << '\0';
    return ss.str();
}

std::string StompProtocol::generateDisconnectFrame(int receipt) {
    std::stringstream ss;
    ss << "DISCONNECT" << "\n";
    ss << "receipt:" << receipt << "\n";
    ss << "\n";
    ss << '\0';
    return ss.str();
}


std::string StompProtocol::generateSendFrame(std::string destination, Event& event) {
    std::stringstream body;
    // בניית הגוף לפי הפורמט שהשרת וה-Parser שלנו מצפים לו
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
    frame << body.str() << "\n"; // גוף ההודעה
    frame << '\0';
    
    return frame.str();
}

std::vector<std::string> StompProtocol::processKeyboardCommand(std::string commandLine) {
    std::vector<std::string> framesToSend; //the frame we send back
    std::stringstream ss(commandLine);
    std::string command;
    ss >> command;
    // --- LOGIN ---
    if (command == "login") {
        //expecting this format: login {host:port} {username} {password}
        std::string hostPort, username, password;
        //checks valid input
        if (ss >> hostPort >> username >> password) {
            //i think we need to lock
            this->username = username;
            //uses the helper metod to generate the Frame
            framesToSend.push_back(generateConnectFrame(hostPort, username, password));
        } else {
            std::cout << "Error: Invalid login arguments." << std::endl;
        }
    }

    // --- JOIN (SUBSCRIBE) ---
    else if (command == "join") {
        // expecting: join {game_name}
        std::string game_name;
        if (ss >> game_name) {
            //lock before acceessing to the maps
            std::lock_guard<std::mutex> lock(mtx);

            //if we allready subscribed
            if (activeSubscriptions.count(game_name)) {
                std::cout << "Already subscribed to " << game_name << std::endl;
            } else {
                //generate new Id's
                int subId = subscriptionIdCounter++;
                int receiptId = receiptIdCounter++;

                //saves game name -> subId
                activeSubscriptions[game_name] = subId;
                //saves the message to the time we recive a receipt
                pendingReceipts[receiptId] = "Joined channel " + game_name;

                //uses the helper metod to generate the Frame
                framesToSend.push_back(generateSubscribeFrame(game_name, subId, receiptId));
            }
        }//the lock is released automatically
        else {
            std::cout << "Error: Missing game name." << std::endl;
        } //the lock is released automatically
    }

    // --- EXIT (UNSUBSCRIBE) ---
    else if (command == "exit") {
        // expecting: exit {game_name}
        std::string game_name;
        //validate the input
        if (ss >> game_name) {
            //lock before acceessing to the maps
            std::lock_guard<std::mutex> lock(mtx);

            //checks if we subscribe to the chanel
            if (activeSubscriptions.count(game_name) == 0) {
                std::cout << "Error: Not subscribed to " << game_name << std::endl;
            } else {
                //gets the Id & generate receipt Id
                int subId = activeSubscriptions[game_name];
                int receiptId = receiptIdCounter++;

                // removes the game from the subscriptions - ensures we wont send another report frame
                activeSubscriptions.erase(game_name);
                
                //update the action for this receipt
                pendingReceipts[receiptId] = "Exited channel " + game_name;
                //uses the helper metod to generate the Frame
                framesToSend.push_back(generateUnsubscribeFrame(game_name, subId, receiptId));
            }
        }//the lock is released automatically
        else {
            std::cout << "Error: Missing game name." << std::endl;
        }
    }

    // --- LOGOUT (DISCONNECT) ---
    else if (command == "logout") {
        //lock before acceessing to the maps
        std::lock_guard<std::mutex> lock(mtx);
        //generate new receipt Id
        int receiptId = receiptIdCounter++;

        //update the action for this receipt
        pendingReceipts[receiptId] = "DISCONNECT";
        //uses the helper metod to generate the Frame
        framesToSend.push_back(generateDisconnectFrame(receiptId));
    }

    // --- REPORT (SEND) ---
    else if (command == "report") {
        // expecting: report {file_path}
        std::string file_path;
        if (ss >> file_path) {
            //parse the file to report using 
            names_and_events parsedData = parseEventsFile(file_path);

            //assembling the game name
            std::string game_name = parsedData.team_a_name + "_" + parsedData.team_b_name;

            bool isSubscribed = false;
            //using this block to use the lock efficiently
            {
                std::lock_guard<std::mutex> lock(mtx);
                if (activeSubscriptions.count(game_name)) {
                    isSubscribed = true;
                }
            } //the lock is released automatically

            if (!isSubscribed) {
                std::cout << "Error: User is not subscribed to " << game_name << ". Cannot send report." << std::endl;
            } else {
                //for every event generate a frame and put it in the vector
                for (Event& event : parsedData.events) {
                    framesToSend.push_back(generateSendFrame(game_name, event));
                }
                std::cout << "Report sent for game: " << game_name << std::endl; // אופציונלי
            }
        }
    }

    // --- SUMMARY ---                  !!!!!!implemet later!!!!
    else if (command == "summary") {
        // פורמט: summary {game_name} {user} {file}
        std::string game_name, user_name, file_path;
        if (ss >> game_name >> user_name >> file_path) {
            saveGameSummary(game_name, user_name, file_path); // void func , modify the file in the received path
        }
    }
    return framesToSend;
}
//צריך לערוך את הפונקציה הזאת!!!!!!
Event StompProtocol::parseMessageBodyToEvent(std::string body, std::string& reportingUser) {
    // משתנים זמניים ליצירת האירוע
    std::string team_a_name, team_b_name, event_name, description;
    int time = 0;
    std::map<std::string, std::string> general_updates;
    std::map<std::string, std::string> team_a_updates;
    std::map<std::string, std::string> team_b_updates;

    std::stringstream ss(body);
    std::string line;
    std::string current_section = ""; // כדי לדעת לאיזה מפה להכניס עדכונים

    while (std::getline(ss, line)) {
        // הסרת \r אם קיים (חשוב במערכות הפעלה שונות)
        if (!line.empty() && line.back() == '\r') line.pop_back(); 
        if (line.empty()) continue;

        // זיהוי שדות ראשיים
        if (line.find("user: ") == 0) {
            reportingUser = line.substr(6);
        } else if (line.find("team a: ") == 0) {
            team_a_name = line.substr(8);
        } else if (line.find("team b: ") == 0) {
            team_b_name = line.substr(8);
        } else if (line.find("event name: ") == 0) {
            event_name = line.substr(12);
        } else if (line.find("time: ") == 0) {
            time = std::stoi(line.substr(6));
        } 
        // זיהוי כותרות של מקטעים (Sections)
        else if (line == "general game updates:") {
            current_section = "general";
        } else if (line == "team a updates:") {
            current_section = "team_a";
        } else if (line == "team b updates:") {
            current_section = "team_b";
        } else if (line == "description:") {
            current_section = "description";
        } 
        // עיבוד תוכן לפי המקטע הנוכחי
        else {
            if (current_section == "description") {
                // התיאור יכול להיות מספר שורות, נוסיף אותן
                description += line + "\n";
            } else {
                // זהו עדכון סטטיסטי (Key: Value)
                size_t colonPos = line.find(':');
                if (colonPos != std::string::npos) {
                    std::string key = line.substr(0, colonPos);
                    std::string value = line.substr(colonPos + 1);
                    // ניקוי רווח בהתחלה אם יש (אופציונלי)
                    if (!value.empty() && value[0] == ' ') value = value.substr(1);

                    if (current_section == "general") general_updates[key] = value;
                    else if (current_section == "team_a") team_a_updates[key] = value;
                    else if (current_section == "team_b") team_b_updates[key] = value;
                }
            }
        }
    }
    
    // החזרת אובייקט Event מוכן
    return Event(team_a_name, team_b_name, event_name, time, general_updates, team_a_updates, team_b_updates, description);
}

bool StompProtocol::processServerFrame(std::string frame) {
    std::stringstream ss(frame);
    std::string command;
    std::getline(ss, command); 
    if (!command.empty() && command.back() == '\r') command.pop_back();

    // parse the headers
    std::map<std::string, std::string> headers;
    std::string line;
    while (std::getline(ss, line) && !line.empty() && line != "\r") {
        if (!line.empty() && line.back() == '\r') line.pop_back();
        size_t colonPos = line.find(':');
        if (colonPos != std::string::npos) {
            headers[line.substr(0, colonPos)] = line.substr(colonPos + 1);
        }
    }

    // extract the body of the frame
    std::string body;
    char c;
    while (ss.get(c) && c != '\0') {
        body += c;
    }

    //from here for the command received in the frame:

    // --- CONNECTED ---
    if (command == "CONNECTED") {
        std::cout << "Login successful" << std::endl;
    }

    // --- ERROR ---
    else if (command == "ERROR") {
        std::cout << "Error received from server: " << headers["message"] << std::endl;
        if (!body.empty()) std::cout << body << std::endl; //prints the error if it isnt null
        shouldTerminate = true; //raise flag 
        return false;//should terminate
    }
    // --- RECEIPT ---
    else if (command == "RECEIPT") {
        //if we have this receipt id
        if (headers.count("receipt-id")) {
            int receiptId = std::stoi(headers["receipt-id"]);
            //lock before accessing the memory
            std::lock_guard<std::mutex> lock(mtx);
            
            if (pendingReceipts.count(receiptId)) {
                std::string action = pendingReceipts[receiptId];
                //if the action was disconnected raise the flag
                if (action == "DISCONNECT") {
                    shouldTerminate = true;
                    pendingReceipts.erase(receiptId);
                    return false; //should terminate
                }
                //print the action שהוגדרה כשנוצרה הקבלה הזו
                std::cout << action << std::endl;
                pendingReceipts.erase(receiptId);
            }
        }
    }

    // --- MESSAGE ---
    else if (command == "MESSAGE") {
        std::string destination = headers["destination"];
        
        // removes the "topic/" from the frame
        size_t lastSlash = destination.rfind('/');
        if (lastSlash != std::string::npos) destination = destination.substr(lastSlash + 1);
        //using the helper method 
        std::string reportingUser;
        Event event = parseMessageBodyToEvent(body, reportingUser);
        //this block to lock and unlock safely - write to the memory the event
        {
            std::lock_guard<std::mutex> lock(mtx);
            //if the reporter is new will automatically creates it 
            receivedEvents[destination][reportingUser].push_back(event);
        }
    }

    return true; //keep listening to the server
}

void StompProtocol::saveGameSummary(const std::string& game_name, const std::string& user_name, const std::string& file_path) {
    std::vector<Event> events;
    bool exists = false;
    
    //this block to lock and unlock safely
    {
        std::lock_guard<std::mutex> lock(mtx);
        //Retrieval of the relevant event from memory
        if (receivedEvents.count(game_name) && receivedEvents[game_name].count(user_name)) {
            events = receivedEvents[game_name][user_name];
            exists = true;
        }
    }

    if (!exists || events.empty()) {
        std::cout << "Error: No events found for user " << user_name << " in game " << game_name << std::endl;
        return;
    }

    //calcilate the stats using a map (מסדר אותם לפי הא׳ב׳ אוטמטית)
    std::map<std::string, std::string> general_stats;
    std::map<std::string, std::string> team_a_stats;
    std::map<std::string, std::string> team_b_stats;
    
    std::string team_a_name = events[0].get_team_a_name();
    std::string team_b_name = events[0].get_team_b_name();

    for (const auto& event : events) {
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
    file << "Game stats :\n";
    
    file << "General stats :\n";
    for (const auto& pair : general_stats) file << pair.first << ": " << pair.second << "\n";

    file << team_a_name << " stats :\n";
    for (const auto& pair : team_a_stats) file << pair.first << ": " << pair.second << "\n";

    file << team_b_name << " stats :\n";
    for (const auto& pair : team_b_stats) file << pair.first << ": " << pair.second << "\n";

    file << "Game event reports :\n";
    for (const auto& event : events) {
        file << event.get_time() << " - " << event.get_name() << ":\n\n";
        file << event.get_discription() << "\n\n\n";
    }

    file.close();
    std::cout << "Summary created successfully at " << file_path << std::endl;
}

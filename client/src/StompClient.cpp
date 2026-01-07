#include <stdlib.h>
#include "../include/ConnectionHandler.h"
#include "../include/StompProtocol.h"

//helper method to split the string inserted in args
std::vector<std::string> split(const std::string& s, char delimiter) {
    std::vector<std::string> tokens;
    std::string token;
    std::istringstream tokenStream(s);
    while (std::getline(tokenStream, token, delimiter)) {
        tokens.push_back(token);
    }
    return tokens;
}

int main(int argc, char *argv[]) { 

	while (true){
        std::cout << "Client is disconnected. Please login using: login {host:port} {username} {password}" << std::endl;
        const short bufsize = 1024;
        char buf[bufsize];
        std::cin.getline(buf, bufsize);
        std::string line(buf);
        std::vector<std::string> args = split(line, ' ');
        // validate the input
        if (args.size() != 4 || args[0] != "login") {
            std::cout << "Invalid command. usage: login {host:port} {username} {password}" << std::endl;
            continue; //run the while again
        }
        std::string hostPort = args[1];
        size_t colon_pos = hostPort.find(':');
        if(colon_pos == std::string::npos){
            std::cerr << "[StompClient]: ErrorInvalid host:port format! Missing ':' character." << std::endl;
            continue;
        }
        std::string host = hostPort.substr(0, colon_pos);
        short port = (short)stoi(hostPort.substr(colon_pos+1));
        //two variables for the stmpprotocol will be used later
        std::string username = args[2];
        std::string password = args[3];

        ConnectionHandler connectionHandler(host,port);
        if(!connectionHandler.connect()){
            std::cout << "Could not connect to server " << host << ":" << port << std::endl;
            continue; //run the while again
        }

        StompProtocol protocol;

        //need to be changed after implementation of the StompProtocol
        std::string loginFrame = "CONNECT\naccept-version:1.2\nhost:stomp.cs.bgu.ac.il\nlogin:" + args[2] + "\npasscode:" + args[3] + "\n\n\0";
        //change after implementation
        // std::string loginFrame = protocol.getLoginFrame(username, password);
        // if (!connectionHandler.sendFrameAscii(loginFrame, '\0')) {
        //      std::cout << "Failed to send login frame." << std::endl;
        //      continue;
        // }

        connectionHandler.sendFrameAscii(loginFrame, '\0');
        //socket thread - listening to server messages
        std::thread socketThread ([&connectionHandler , &protocol](){
            while(true){
                std::string response;
                if(!connectionHandler.getFrameAscii(response , '\0')){
                    std::cout << "Disconnected from server." << std::endl;
                    break;
                }
                std::cout << "Server Message:\n" << response << std::endl;

                if(response.find("RECEIPT")!= std::string::npos && response.find("receipt-id:logout") != std::string::npos){
                    std::cout << " received logout receipt.. logging out." << std::endl; //need to add a message
                    connectionHandler.close();
                    break;
                }
                if (response.find("ERROR") != std::string::npos) {
                    std::cout << " received error message from server." << std::endl; //need to add a massage
                    connectionHandler.close();
                    break;
                }

            }
        });
        //main thread - user input
        while (true){
            std::cin.getline(buf, bufsize);
            std::string commandLine(buf);

            if(commandLine == "logout"){
                std::string disconnectFrame = "DISCONNECT\nreceipt:logout\n\n\0";
                connectionHandler.sendFrameAscii(disconnectFrame, '\0');
                //waits for the other thread to finish
                socketThread.join(); 
                std::cout << "Logged out successfully." << std::endl;
                break;
            }
            if(!connectionHandler.sendLine(commandLine)){
                std::cout << "Connection closed by server." << std::endl;
                //waits for the other thread to finish
                if(socketThread.joinable()) socketThread.join();
                break;
            }
        }

        return 0;

    }
}


// std::thread socketThread([&connectionHandler, &protocol]() {
//             while (!protocol.shouldTerminate()) { // [WISHFUL] בדיקה אם צריך לסיים
//                 std::string answer;
                
//                 // קריאה חוסמת מהשרת
//                 if (!connectionHandler.getFrameAscii(answer, '\0')) {
//                     std::cout << "Disconnected from server (Socket Error)." << std::endl;
//                     protocol.setTerminate(true); // עדכון הפרוטוקול שהחיבור נפל
//                     break;
//                 }
                
//                 // [WISHFUL] העברת ההודעה לפרוטוקול לעיבוד
//                 // הפרוטוקול יחליט אם להדפיס למסך, לשמור סטטיסטיקה, או לסמן יציאה
//                 protocol.processServerFrame(answer);
//             }
//         });

//         // 5. לולאת Input (Thread ראשי)
//         while (!protocol.shouldTerminate()) {
//             std::cin.getline(buf, bufsize);
//             std::string commandLine(buf);

//             // [WISHFUL] העברת הפקודה לפרוטוקול לעיבוד
//             // הפרוטוקול יחזיר מחרוזת Frame מוכנה לשליחה, או מחרוזת ריקה אם אין מה לשלוח
//             std::string frameToSend = protocol.processInput(commandLine);
            
//             if (!frameToSend.empty()) {
//                 if (!connectionHandler.sendFrameAscii(frameToSend, '\0')) {
//                     std::cout << "Error sending message to server." << std::endl;
//                     protocol.setTerminate(true);
//                     break;
//                 }
//             }
            
//             // הערה: אם המשתמש עשה logout, הפרוטוקול יחזיר את ה-Frame של DISCONNECT
//             // אנחנו נשלח אותו, ואז נחכה בסיבוב הבא של הלולאה עד ש-socketThread
//             // יקבל את ה-RECEIPT ויעדכן את shouldTerminate ל-true.
//         }

//         // המתנה לסגירת ה-Thread השני
//         if (socketThread.joinable()) {
//             socketThread.join();
//         }
        
//         // סגירת החיבור הפיזי (למקרה שלא נסגר כבר)
//         connectionHandler.close();

//     } // סוף ה-Scope, ה-Destructor של connectionHandler נקרא

//     return 0;
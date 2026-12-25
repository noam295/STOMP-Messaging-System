CXX ?= g++
CPPFLAGS ?= -Iinclude
CXXFLAGS ?= -Wall -Weffc++ -g -std=c++11
LDLIBS ?= -lboost_system -pthread
OBJECTS := bin/ConnectionHandler.o bin/StompProtocol.o bin/event.o bin/StompClient.o

.PHONY: all StompWCIClient clean
all: bin/StompWCIClient

# Named alias also supports editor tasks and an explicit make StompWCIClient.
StompWCIClient: bin/StompWCIClient

bin/StompWCIClient: $(OBJECTS)
	$(CXX) $(LDFLAGS) -o $@ $(OBJECTS) $(LDLIBS)

# Create the output directory on a fresh clone; generated dependencies track headers.
bin/%.o: src/%.cpp | bin
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -MMD -MP -c -o $@ $<

bin:
	mkdir -p bin

-include $(OBJECTS:.o=.d)

clean:
	$(RM) $(OBJECTS) $(OBJECTS:.o=.d) bin/StompWCIClient

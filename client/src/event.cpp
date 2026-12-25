#include "../include/event.h"
#include "../include/json.hpp"
#include <iostream>
#include <fstream>
#include <string>
#include <map>
#include <vector>
#include <sstream>
#include <limits>
#include <stdexcept>
using json = nlohmann::json;

Event::Event(std::string team_a_name, std::string team_b_name, std::string name, int time,
             std::map<std::string, std::string> game_updates, std::map<std::string, std::string> team_a_updates,
             std::map<std::string, std::string> team_b_updates, std::string discription)
    : team_a_name(team_a_name), team_b_name(team_b_name), name(name),
      time(time), game_updates(game_updates), team_a_updates(team_a_updates),
      team_b_updates(team_b_updates), description(discription)
{
}

Event::~Event()
{
}

const std::string &Event::get_team_a_name() const
{
    return this->team_a_name;
}

const std::string &Event::get_team_b_name() const
{
    return this->team_b_name;
}

const std::string &Event::get_name() const
{
    return this->name;
}

int Event::get_time() const
{
    return this->time;
}

const std::map<std::string, std::string> &Event::get_game_updates() const
{
    return this->game_updates;
}

const std::map<std::string, std::string> &Event::get_team_a_updates() const
{
    return this->team_a_updates;
}

const std::map<std::string, std::string> &Event::get_team_b_updates() const
{
    return this->team_b_updates;
}

const std::string &Event::get_discription() const
{
    return this->description;
}

// Retained legacy constructor; active MESSAGE parsing lives in StompProtocol.
Event::Event(const std::string &frame_body) : team_a_name(""), team_b_name(""), name(""), time(0), game_updates(), team_a_updates(), team_b_updates(), description("")
{
}

names_and_events parseEventsFile(std::string json_path)
{
    std::ifstream f(json_path);
    if (!f.is_open()) throw std::runtime_error("Cannot open report file: " + json_path);
    json data = json::parse(f);

    // Metadata and statistics occupy single lines in the assignment's event body.
    auto singleLine = [](const json& value, bool allowEmpty) {
        if (!value.is_string()) throw std::runtime_error("Expected a string in report data");
        std::string text = value.get<std::string>();
        if ((!allowEmpty && text.empty()) || text.find_first_of("\r\n") != std::string::npos ||
            text.find('\0') != std::string::npos)
            throw std::runtime_error("Invalid single-line report field");
        return text;
    };
    auto updates = [&singleLine](const json& values) {
        if (!values.is_object()) throw std::runtime_error("Report updates must be objects");
        std::map<std::string, std::string> result;
        for (auto& update : values.items()) {
            std::string key = singleLine(json(update.key()), false);
            if (key.find(':') != std::string::npos)
                throw std::runtime_error("Report statistic names cannot contain ':'");
            const json& value = update.value();
            if (!value.is_string() && !value.is_boolean() && !value.is_number())
                throw std::runtime_error("Report statistics must be strings, booleans or numbers");
            result[key] = singleLine(value.is_string() ? value : json(value.dump()), true);
        }
        return result;
    };
    std::string team_a_name = singleLine(data.at("team a"), false);
    std::string team_b_name = singleLine(data.at("team b"), false);
    const json& reportEvents = data.at("events");
    if (!reportEvents.is_array()) throw std::runtime_error("Report events must be an array");

    // Validate the full file before publication so a malformed later event sends nothing.
    std::vector<Event> events;
    for (const auto &event : reportEvents)
    {
        std::string name = singleLine(event.at("event name"), false);
        const json& timestamp = event.at("time");
        if (!timestamp.is_number_integer() || timestamp < 0 || timestamp > std::numeric_limits<int>::max())
            throw std::runtime_error("Report time must be a nonnegative integer in range");
        int time = timestamp.get<int>();
        const json& text = event.at("description");
        if (!text.is_string()) throw std::runtime_error("Report description must be a string");
        std::string description = text.get<std::string>();
        if (description.find('\0') != std::string::npos)
            throw std::runtime_error("Report description cannot contain a NUL byte");
        std::map<std::string, std::string> game_updates = updates(event.at("general game updates"));
        std::map<std::string, std::string> team_a_updates = updates(event.at("team a updates"));
        std::map<std::string, std::string> team_b_updates = updates(event.at("team b updates"));

        events.push_back(Event(team_a_name, team_b_name, name, time, game_updates, team_a_updates, team_b_updates, description));
    }
    names_and_events events_and_names{team_a_name, team_b_name, events};

    return events_and_names;
}

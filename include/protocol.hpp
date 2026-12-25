#pragma once

#include <cctype>
#include <cstddef>
#include <exception>
#include <string>
#include <string_view>

#include "kv_store.hpp"

namespace kv::protocol {

inline constexpr std::size_t kMaxKeyBytes = 4096;

enum class CommandType {
    Ping,
    Set,
    Get,
    Del,
    Exists,
    Stats,
    ReplSet,
    ReplDel,
    Dump,
    Quit,
    Invalid
};

struct Command {
    CommandType type = CommandType::Invalid;
    std::string key;
    std::string value;
    std::string error;
};

struct ExecResult {
    std::string response;
    bool close_connection = false;
};

inline bool is_valid_key(std::string_view key) noexcept {
    if (key.empty() || key.size() > kMaxKeyBytes) {
        return false;
    }
    for (unsigned char ch : key) {
        if (std::isspace(ch) != 0 || ch < 0x20 || ch == 0x7f) {
            return false;
        }
    }
    return true;
}

inline bool is_valid_value(std::string_view value) noexcept {
    for (unsigned char ch : value) {
        if (ch == '\r' || ch == '\n' || ch == '\0') {
            return false;
        }
    }
    return true;
}

inline Command make_error(std::string msg) {
    Command cmd;
    cmd.type = CommandType::Invalid;
    cmd.error = std::move(msg);
    return cmd;
}

inline Command parse_command(std::string_view raw_line) {
    while (!raw_line.empty() && (raw_line.back() == '\r' || raw_line.back() == '\n')) {
        raw_line.remove_suffix(1);
    }
    if (raw_line.empty()) {
        return make_error("empty command");
    }

    const std::size_t first_space = raw_line.find(' ');
    const std::string_view verb =
        (first_space == std::string_view::npos) ? raw_line : raw_line.substr(0, first_space);
    const std::string_view rest =
        (first_space == std::string_view::npos) ? std::string_view{} : raw_line.substr(first_space + 1);

    auto require_no_args = [&](CommandType type, std::string_view usage) -> Command {
        if (first_space != std::string_view::npos) {
            return make_error("usage: " + std::string(usage));
        }
        Command cmd;
        cmd.type = type;
        return cmd;
    };

    auto require_single_key = [&](CommandType type, std::string_view usage) -> Command {
        if (first_space == std::string_view::npos || !is_valid_key(rest)) {
            return make_error("usage: " + std::string(usage));
        }
        Command cmd;
        cmd.type = type;
        cmd.key = std::string(rest);
        return cmd;
    };

    if (verb == "PING") {
        return require_no_args(CommandType::Ping, "PING");
    }
    if (verb == "STATS") {
        return require_no_args(CommandType::Stats, "STATS");
    }
    if (verb == "DUMP") {
        return require_no_args(CommandType::Dump, "DUMP");
    }
    if (verb == "QUIT") {
        return require_no_args(CommandType::Quit, "QUIT");
    }
    if (verb == "GET") {
        return require_single_key(CommandType::Get, "GET <key>");
    }
    if (verb == "DEL") {
        return require_single_key(CommandType::Del, "DEL <key>");
    }
    if (verb == "REPL_DEL") {
        return require_single_key(CommandType::ReplDel, "REPL_DEL <key>");
    }
    if (verb == "EXISTS") {
        return require_single_key(CommandType::Exists, "EXISTS <key>");
    }
    if (verb == "SET" || verb == "REPL_SET") {
        if (first_space == std::string_view::npos) {
            return make_error("usage: " + std::string(verb) + " <key> <value>");
        }
        const std::size_t val_sep = rest.find(' ');
        if (val_sep == std::string_view::npos) {
            return make_error("usage: " + std::string(verb) + " <key> <value>");
        }
        const std::string_view key = rest.substr(0, val_sep);
        const std::string_view value = rest.substr(val_sep + 1);
        if (!is_valid_key(key)) {
            return make_error("invalid key");
        }
        if (!is_valid_value(value)) {
            return make_error("invalid value");
        }
        Command cmd;
        cmd.type = (verb == "SET") ? CommandType::Set : CommandType::ReplSet;
        cmd.key = std::string(key);
        cmd.value = std::string(value);
        return cmd;
    }

    return make_error("unknown command");
}

inline ExecResult execute_command(const Command& cmd, KVStore& store) {
    switch (cmd.type) {
        case CommandType::Ping:
            return {"PONG\n", false};
        case CommandType::Set:
        case CommandType::ReplSet:
            try {
                store.set(cmd.key, cmd.value);
                return {"OK\n", false};
            } catch (const std::exception& ex) {
                return {"ERR " + std::string(ex.what()) + "\n", false};
            }
        case CommandType::Get: {
            auto value = store.get(cmd.key);
            if (!value.has_value()) {
                return {"NOT_FOUND\n", false};
            }
            return {"VALUE " + *value + "\n", false};
        }
        case CommandType::Del:
        case CommandType::ReplDel:
            try {
                return {store.del(cmd.key) ? "DELETED\n" : "NOT_FOUND\n", false};
            } catch (const std::exception& ex) {
                return {"ERR " + std::string(ex.what()) + "\n", false};
            }
        case CommandType::Exists:
            return {store.exists(cmd.key) ? "1\n" : "0\n", false};
        case CommandType::Stats: {
            const KVStore::Stats s = store.stats();
            std::string line = "STATS keys=" + std::to_string(s.keys) +
                               " gets=" + std::to_string(s.gets) +
                               " sets=" + std::to_string(s.sets) +
                               " dels=" + std::to_string(s.dels) +
                               " hits=" + std::to_string(s.hits) +
                               " misses=" + std::to_string(s.misses) + "\n";
            return {std::move(line), false};
        }
        case CommandType::Dump: {
            const auto entries = store.dump();
            std::string out = "BEGIN_DUMP " + std::to_string(entries.size()) + "\n";
            for (const auto& [k, v] : entries) {
                out += "ENTRY ";
                out += k;
                out += ' ';
                out += v;
                out += '\n';
            }
            out += "END_DUMP\n";
            return {std::move(out), false};
        }
        case CommandType::Quit:
            return {"BYE\n", true};
        case CommandType::Invalid:
            return {"ERR " + cmd.error + "\n", false};
    }
    return {"ERR internal\n", false};
}

}  // namespace kv::protocol

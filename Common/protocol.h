#pragma once

#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#include <chrono>
#include <cstdio>
#include <ctime>
#include <fstream>
#include <mutex>
#include <sstream>
#include <string>
#include <vector>

namespace lab7 {

    constexpr const char* SERVER_IP = "127.0.0.1";
    constexpr int DEFAULT_PORT = 50707;
    constexpr const wchar_t* PIPE_NAME = L"\\\\.\\pipe\\Lab7ChatHistory";

    constexpr size_t MAX_REQ_LEN = 512;
    constexpr size_t MAX_RES_LEN = 4096;
    constexpr size_t MAX_TEXT_LEN = 80;
    constexpr size_t MAX_HISTORY_ITEMS = 20;

    inline bool is_valid_room(const std::string& room) {
        return room == "study" || room == "dev";
    }

    // Розбиття рядка протоколу за розділювачем ';' (з видаленням '\r' наприкінці)
    inline std::vector<std::string> split_fields(std::string line, char delim = ';') {
        if (!line.empty() && line.back() == '\r') {
            line.pop_back();
        }
        std::vector<std::string> parts;
        std::stringstream ss(line);
        std::string item;
        while (std::getline(ss, item, delim)) {
            parts.push_back(item);
        }
        if (!line.empty() && line.back() == delim) {
            parts.push_back("");
        }
        return parts;
    }

    // Поточний час у форматі YYYY-MM-DD HH:MM:SS.mmm
    inline std::string now_timestamp() {
        using namespace std::chrono;
        auto now = system_clock::now();
        auto ms = duration_cast<milliseconds>(now.time_since_epoch()) % 1000;
        std::time_t t = system_clock::to_time_t(now);
        std::tm tm_buf{};
        localtime_s(&tm_buf, &t);

        char buf[32];
        std::snprintf(buf, sizeof(buf), "%04d-%02d-%02d %02d:%02d:%02d.%03lld",
            tm_buf.tm_year + 1900, tm_buf.tm_mon + 1, tm_buf.tm_mday,
            tm_buf.tm_hour, tm_buf.tm_min, tm_buf.tm_sec,
            static_cast<long long>(ms.count()));
        return std::string(buf);
    }

    // Запис події у журнал процесу: timestamp;pid;role;client_id;req_or_evt_id;operation;result
    inline void log_journal(const std::string& role,
        const std::string& client_id,
        const std::string& req_or_evt_id,
        const std::string& operation,
        const std::string& result) {
        static std::mutex log_mtx;
        std::lock_guard<std::mutex> lock(log_mtx);

        DWORD pid = GetCurrentProcessId();
        std::string filename = "journal_" + role + "_" + std::to_string(pid) + ".csv";

        bool need_header = false;
        {
            std::ifstream check(filename);
            need_header = !check.good() || check.peek() == std::ifstream::traits_type::eof();
        }

        std::ofstream out(filename, std::ios::app);
        if (!out.is_open()) return;

        if (need_header) {
            out << "timestamp;pid;role;client_id;req_or_evt_id;operation;result\n";
        }
        out << now_timestamp() << ";"
            << pid << ";"
            << role << ";"
            << client_id << ";"
            << req_or_evt_id << ";"
            << operation << ";"
            << result << "\n";
    }

} // namespace lab7

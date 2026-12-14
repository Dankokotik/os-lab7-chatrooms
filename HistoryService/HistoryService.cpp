#include <deque>
#include <fstream>
#include <iostream>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "protocol.h"

namespace {

    struct HistoryEntry {
        std::string timestamp;
        std::string room;
        std::string msg_id;
        std::string sender;
        std::string text;
    };

    class HistoryStore {
    public:
        std::string save_message(const HistoryEntry& entry) {
            if (seen_msg_ids_.count(entry.msg_id) > 0) {
                lab7::log_journal("helper", entry.sender, entry.msg_id, "SAVE_" + entry.room, "ERR;DUPLICATE");
                std::cout << "[SAVE] Duplicate msg_id rejected: " << entry.msg_id << "\n";
                return "ERR;DUPLICATE";
            }

            if (!append_to_csv(entry)) {
                lab7::log_journal("helper", entry.sender, entry.msg_id, "SAVE_" + entry.room, "ERR;IO_ERROR");
                std::cerr << "[ERROR] Failed to write history.csv for msg_id=" << entry.msg_id << "\n";
                return "ERR;IO_ERROR";
            }

            seen_msg_ids_.insert(entry.msg_id);

            auto& dq = room_history_[entry.room];
            if (dq.size() >= lab7::MAX_HISTORY_ITEMS) {
                dq.pop_front();
            }
            dq.push_back(entry);

            lab7::log_journal("helper", entry.sender, entry.msg_id, "SAVE_" + entry.room, "OK");
            std::cout << "[SAVE] room=" << entry.room
                << " id=" << entry.msg_id
                << " sender=" << entry.sender << "\n";
            return "ACK;" + entry.msg_id;
        }

        std::string get_history(const std::string& room) const {
            auto it = room_history_.find(room);
            if (it == room_history_.end() || it->second.empty()) {
                lab7::log_journal("helper", "SERVER", "0", "GET_" + room, "EMPTY");
                std::cout << "[GET] room=" << room << " -> EMPTY\n";
                return "DATA;EMPTY";
            }

            const auto& dq = it->second;
            std::string payload = "DATA;";
            size_t included = 0;

            for (size_t i = 0; i < dq.size(); ++i) {
                std::string item = dq[i].msg_id + ":" + dq[i].sender + ":" + dq[i].text;
                std::string sep = (included > 0) ? "," : "";

                // Контроль максимальної довжини кадру відповіді (включно з '\n')
                if (payload.size() + sep.size() + item.size() + 1 > lab7::MAX_RES_LEN) {
                    break;
                }
                payload += sep + item;
                ++included;
            }

            lab7::log_journal("helper", "SERVER", "0", "GET_" + room, "OK_" + std::to_string(included));
            std::cout << "[GET] room=" << room << " -> " << included << " item(s)\n";
            return payload;
        }

    private:
        bool append_to_csv(const HistoryEntry& entry) const {
            const std::string filename = "history.csv";
            bool need_header = false;
            {
                std::ifstream check(filename);
                need_header = !check.good() || check.peek() == std::ifstream::traits_type::eof();
            }

            std::ofstream out(filename, std::ios::app);
            if (!out.is_open()) {
                return false;
            }

            if (need_header) {
                out << "timestamp;room;msg_id;sender;text\n";
            }
            out << entry.timestamp << ";"
                << entry.room << ";"
                << entry.msg_id << ";"
                << entry.sender << ";"
                << entry.text << "\n";
            out.flush();
            return out.good();
        }

        std::unordered_set<std::string> seen_msg_ids_;
        std::unordered_map<std::string, std::deque<HistoryEntry>> room_history_;
    };

    bool write_all(HANDLE hPipe, const std::string& line) {
        std::string payload = line;
        if (payload.empty() || payload.back() != '\n') {
            payload.push_back('\n');
        }

        size_t total_written = 0;
        while (total_written < payload.size()) {
            DWORD written = 0;
            DWORD to_write = static_cast<DWORD>(payload.size() - total_written);
            BOOL ok = WriteFile(
                hPipe,
                payload.data() + total_written,
                to_write,
                &written,
                nullptr
            );
            if (!ok || written == 0) {
                return false;
            }
            total_written += written;
        }
        return true;
    }

    std::string handle_command(const std::string& raw_line, HistoryStore& store) {
        auto parts = lab7::split_fields(raw_line, ';');
        if (parts.empty() || parts[0].empty()) {
            lab7::log_journal("helper", "SERVER", "0", "PARSE", "ERR;BAD_REQUEST");
            return "ERR;BAD_REQUEST";
        }

        const std::string& op = parts[0];

        // PROBE;<token> -> ACK;<token>
        if (op == "PROBE") {
            if (parts.size() != 2 || parts[1].empty()) {
                lab7::log_journal("helper", "SERVER", "0", "PROBE", "ERR;BAD_REQUEST");
                return "ERR;BAD_REQUEST";
            }
            const std::string& token = parts[1];
            lab7::log_journal("helper", "SERVER", token, "PROBE", "OK");
            return "ACK;" + token;
        }

        // SAVE;<timestamp>;<room>;<msg_id>;<sender>;<text> -> ACK;<msg_id> | ERR;DUPLICATE
        if (op == "SAVE") {
            if (parts.size() != 6 ||
                parts[1].empty() || parts[2].empty() ||
                parts[3].empty() || parts[4].empty() || parts[5].empty()) {
                lab7::log_journal("helper", "SERVER", "0", "SAVE", "ERR;BAD_REQUEST");
                return "ERR;BAD_REQUEST";
            }
            if (!lab7::is_valid_room(parts[2]) || parts[5].size() > lab7::MAX_TEXT_LEN) {
                lab7::log_journal("helper", parts[4], parts[3], "SAVE_" + parts[2], "ERR;BAD_REQUEST");
                return "ERR;BAD_REQUEST";
            }

            HistoryEntry entry{ parts[1], parts[2], parts[3], parts[4], parts[5] };
            return store.save_message(entry);
        }

        // GET;<room> -> DATA;<m1>:<sender1>:<text1>,... | DATA;EMPTY
        if (op == "GET") {
            if (parts.size() != 2 || parts[1].empty() || !lab7::is_valid_room(parts[1])) {
                lab7::log_journal("helper", "SERVER", "0", "GET", "ERR;BAD_REQUEST");
                return "ERR;BAD_REQUEST";
            }
            return store.get_history(parts[1]);
        }

        lab7::log_journal("helper", "SERVER", "0", op, "ERR;UNKNOWN_OP");
        return "ERR;UNKNOWN_OP";
    }

} // namespace

int main() {
    DWORD pid = GetCurrentProcessId();
    std::cout << "=== HistoryService (Variant 6) ===\n";
    std::cout << "PID: " << pid << "\n";
    std::wcout << L"Creating Named Pipe: " << lab7::PIPE_NAME << L"\n";

    HANDLE hPipe = CreateNamedPipeW(
        lab7::PIPE_NAME,
        PIPE_ACCESS_DUPLEX,
        PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS,
        1,
        4096,
        4096,
        0,
        nullptr
    );

    if (hPipe == INVALID_HANDLE_VALUE) {
        DWORD err = GetLastError();
        std::cerr << "[ERROR] CreateNamedPipeW failed, Win32 error: " << err << "\n";
        lab7::log_journal("helper", "SYSTEM", "0", "START", "ERR_PIPE_CREATE_" + std::to_string(err));
        return 1;
    }

    lab7::log_journal("helper", "SYSTEM", "0", "START", "PIPE_READY");
    std::cout << "[OK] Pipe created. Waiting for ChatServer connection...\n";

    BOOL connected = ConnectNamedPipe(hPipe, nullptr);
    if (!connected) {
        DWORD err = GetLastError();
        if (err != ERROR_PIPE_CONNECTED) {
            std::cerr << "[ERROR] ConnectNamedPipe failed, Win32 error: " << err << "\n";
            lab7::log_journal("helper", "SYSTEM", "0", "CONNECT", "ERR_" + std::to_string(err));
            CloseHandle(hPipe);
            return 1;
        }
    }

    std::cout << "[OK] ChatServer connected.\n";
    lab7::log_journal("helper", "SERVER", "0", "CONNECT", "OK");

    HistoryStore store;
    std::string recv_buf;
    char chunk[512];
    bool running = true;

    while (running) {
        DWORD got = 0;
        BOOL ok = ReadFile(hPipe, chunk, sizeof(chunk), &got, nullptr);
        if (!ok || got == 0) {
            DWORD err = GetLastError();
            if (!ok && err != ERROR_BROKEN_PIPE) {
                std::cerr << "[WARN] ReadFile ended with Win32 error: " << err << "\n";
                lab7::log_journal("helper", "SERVER", "0", "READ", "ERR_" + std::to_string(err));
            }
            else {
                std::cout << "[INFO] ChatServer closed the pipe.\n";
                lab7::log_journal("helper", "SERVER", "0", "DISCONNECT", "BROKEN_PIPE");
            }
            break;
        }

        recv_buf.append(chunk, got);

        while (true) {
            size_t nl = recv_buf.find('\n');
            if (nl == std::string::npos) {
                if (recv_buf.size() > lab7::MAX_RES_LEN * 2) {
                    std::cerr << "[ERROR] Incoming pipe frame exceeded buffer limit.\n";
                    lab7::log_journal("helper", "SERVER", "0", "READ", "ERR_OVERFLOW");
                    running = false;
                }
                break;
            }

            std::string line = recv_buf.substr(0, nl);
            recv_buf.erase(0, nl + 1);

            std::string reply = handle_command(line, store);
            if (!write_all(hPipe, reply)) {
                DWORD err = GetLastError();
                std::cerr << "[WARN] WriteFile failed, Win32 error: " << err << "\n";
                lab7::log_journal("helper", "SERVER", "0", "WRITE", "ERR_" + std::to_string(err));
                running = false;
                break;
            }
        }
    }

    FlushFileBuffers(hPipe);
    DisconnectNamedPipe(hPipe);
    CloseHandle(hPipe);

    lab7::log_journal("helper", "SYSTEM", "0", "STOP", "CLOSED");
    std::cout << "[OK] HistoryService stopped cleanly.\n";
    return 0;
}

#include <iostream>
#include <string>
#include <vector>

#include "protocol.h"

namespace {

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

    std::string handle_command(const std::string& raw_line) {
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

            std::string reply = handle_command(line);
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

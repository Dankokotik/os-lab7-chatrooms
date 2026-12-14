#include <winsock2.h>
#include <ws2tcpip.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "../Common/protocol.h"

#pragma comment(lib, "Ws2_32.lib")

namespace {

constexpr int kRequestTimeoutMs = 10000;

std::mutex g_console_mtx;

void print_console(const std::string& msg) {
    std::lock_guard<std::mutex> lock(g_console_mtx);
    std::cout << msg << std::flush;
}

std::string trim(const std::string& s) {
    size_t start = 0;
    while (start < s.size() && std::isspace(static_cast<unsigned char>(s[start]))) {
        ++start;
    }
    size_t end = s.size();
    while (end > start && std::isspace(static_cast<unsigned char>(s[end - 1]))) {
        --end;
    }
    return s.substr(start, end - start);
}

std::string to_upper(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) {
        return static_cast<char>(std::toupper(c));
    });
    return s;
}

bool contains_forbidden_chars(const std::string& s) {
    return s.find(';') != std::string::npos ||
           s.find('\r') != std::string::npos ||
           s.find('\n') != std::string::npos;
}

struct ClientConfig {
    std::string host = lab7::SERVER_IP;
    int port = lab7::DEFAULT_PORT;
    std::string client_id;
};

void print_usage(const char* prog) {
    std::cout
        << "Usage:\n"
        << "  " << prog << " [--host 127.0.0.1] [--port 50707] --id <A|B|C>\n";
}

void print_interactive_help() {
    print_console(
        "\nAvailable commands:\n"
        "  JOIN <room>                    Join room (study | dev)\n"
        "  LEAVE <room>                   Leave room\n"
        "  SEND <msg_id> <room> <text>    Send message (1..80 chars)\n"
        "  HISTORY <room>                 Get room message history\n"
        "  PROBE <token>                  End-to-end IPC probe via HistoryService\n"
        "  RAW <frame>                    Send raw protocol frame (for T4 validation tests)\n"
        "  HELP                           Show this help\n"
        "  QUIT                           Disconnect cleanly\n"
        "  (Any other command is forwarded to server to test ERR;UNKNOWN_OP)\n\n"
    );
}

bool parse_args(int argc, char* argv[], ClientConfig& cfg) {
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--host" && i + 1 < argc) {
            cfg.host = argv[++i];
        } else if (arg == "--port" && i + 1 < argc) {
            try {
                cfg.port = std::stoi(argv[++i]);
            } catch (...) {
                std::cerr << "[ERR] Invalid --port value.\n";
                return false;
            }
            if (cfg.port <= 0 || cfg.port > 65535) {
                std::cerr << "[ERR] Port must be in range 1..65535.\n";
                return false;
            }
        } else if (arg == "--id" && i + 1 < argc) {
            cfg.client_id = argv[++i];
        } else if (arg == "--help" || arg == "-h") {
            print_usage(argv[0]);
            std::exit(0);
        } else {
            std::cerr << "[ERR] Unknown argument: " << arg << "\n";
            return false;
        }
    }
    return true;
}

SOCKET connect_tcp(const std::string& host, int port) {
    SOCKET sock = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (sock == INVALID_SOCKET) {
        std::cerr << "[ERR] socket() failed: " << WSAGetLastError() << "\n";
        return INVALID_SOCKET;
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<u_short>(port));
    if (InetPtonA(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
        std::cerr << "[ERR] Invalid IPv4 address: " << host << "\n";
        closesocket(sock);
        return INVALID_SOCKET;
    }

    if (connect(sock, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) == SOCKET_ERROR) {
        std::cerr << "[ERR] connect() to " << host << ":" << port
                  << " failed: " << WSAGetLastError() << "\n";
        closesocket(sock);
        return INVALID_SOCKET;
    }

    return sock;
}

bool send_all(SOCKET sock, const char* data, int len) {
    int total = 0;
    while (total < len) {
        int sent = send(sock, data + total, len - total, 0);
        if (sent == SOCKET_ERROR || sent == 0) {
            return false;
        }
        total += sent;
    }
    return true;
}

enum class RequestStatus {
    Ok,
    Timeout,
    Disconnected,
    FrameTooLarge
};

class ChatSessionClient {
public:
    explicit ChatSessionClient(std::string client_id)
        : client_id_(std::move(client_id)) {}

    ~ChatSessionClient() {
        close();
    }

    bool connect_and_start(const std::string& host, int port) {
        SOCKET s = connect_tcp(host, port);
        if (s == INVALID_SOCKET) {
            return false;
        }
        sock_ = s;
        connected_.store(true);
        closing_.store(false);
        reader_thread_ = std::thread(&ChatSessionClient::reader_loop, this);
        return true;
    }

    bool is_connected() const {
        return connected_.load();
    }

    int next_request_id() {
        return ++req_counter_;
    }

    RequestStatus send_request(const std::string& req_id,
                               const std::string& frame,
                               std::string& out_reply,
                               int timeout_ms = kRequestTimeoutMs) {
        std::string payload = frame;
        if (payload.empty() || payload.back() != '\n') {
            payload.push_back('\n');
        }
        if (payload.size() > lab7::MAX_REQ_LEN) {
            return RequestStatus::FrameTooLarge;
        }

        {
            std::lock_guard<std::mutex> lock(reply_mtx_);
            if (!connected_.load()) {
                return RequestStatus::Disconnected;
            }
            pending_req_id_ = req_id;
            has_reply_ = false;
            pending_reply_.clear();
        }

        {
            std::lock_guard<std::mutex> slock(send_mtx_);
            if (sock_ == INVALID_SOCKET ||
                !send_all(sock_, payload.data(), static_cast<int>(payload.size()))) {
                mark_disconnected("send failed");
                return RequestStatus::Disconnected;
            }
        }

        std::unique_lock<std::mutex> lock(reply_mtx_);
        reply_cv_.wait_for(
            lock,
            std::chrono::milliseconds(timeout_ms),
            [&]() { return has_reply_ || !connected_.load(); }
        );

        if (has_reply_) {
            out_reply = pending_reply_;
            pending_req_id_.clear();
            has_reply_ = false;
            return RequestStatus::Ok;
        }

        pending_req_id_.clear();
        if (!connected_.load()) {
            return RequestStatus::Disconnected;
        }
        return RequestStatus::Timeout;
    }

    void close() {
        closing_.store(true);
        SOCKET s = INVALID_SOCKET;
        {
            std::lock_guard<std::mutex> slock(send_mtx_);
            s = sock_;
            sock_ = INVALID_SOCKET;
        }
        if (s != INVALID_SOCKET) {
            shutdown(s, SD_BOTH);
            closesocket(s);
        }
        {
            std::lock_guard<std::mutex> lock(reply_mtx_);
            connected_.store(false);
        }
        reply_cv_.notify_all();

        if (reader_thread_.joinable()) {
            reader_thread_.join();
        }
    }

private:
    void mark_disconnected(const std::string& reason) {
        bool was_connected = connected_.exchange(false);
        reply_cv_.notify_all();
        if (was_connected && !closing_.load()) {
            lab7::log_journal("client", client_id_, "0", "DISCONNECT", reason);
            print_console("\n[!] Disconnected from server (" + reason + ").\n");
        }
    }

    void handle_event(const std::string& line) {
        auto parts = lab7::split_fields(line, ';');
        std::string evt_type = (parts.size() >= 2) ? parts[1] : "UNKNOWN";

        if (evt_type == "JOIN" && parts.size() >= 4) {
            print_console("\n[EVT] " + parts[3] + " joined room '" + parts[2] +
                          "'  (" + line + ")\n> ");
            lab7::log_journal("client", client_id_, "EVT", "JOIN_" + parts[2], parts[3]);
        } else if (evt_type == "LEAVE" && parts.size() >= 4) {
            print_console("\n[EVT] " + parts[3] + " left room '" + parts[2] +
                          "'  (" + line + ")\n> ");
            lab7::log_journal("client", client_id_, "EVT", "LEAVE_" + parts[2], parts[3]);
        } else if (evt_type == "MESSAGE" && parts.size() >= 6) {
            print_console("\n[EVT] [" + parts[2] + "] " + parts[4] +
                          " (" + parts[3] + "): " + parts[5] +
                          "  (" + line + ")\n> ");
            lab7::log_journal("client", client_id_, parts[3], "MESSAGE_" + parts[2], parts[4]);
        } else {
            print_console("\n[EVT] " + line + "\n> ");
            lab7::log_journal("client", client_id_, "EVT", evt_type, line);
        }
    }

    void handle_line(std::string line) {
        if (!line.empty() && line.back() == '\r') {
            line.pop_back();
        }
        if (line.empty()) {
            return;
        }

        if (line.rfind("EVT;", 0) == 0) {
            handle_event(line);
            return;
        }

        if (line.rfind("RES;", 0) == 0) {
            auto parts = lab7::split_fields(line, ';');
            std::string res_id = (parts.size() >= 2) ? parts[1] : "";
            bool matched = false;
            {
                std::lock_guard<std::mutex> lock(reply_mtx_);
                if (!pending_req_id_.empty() &&
                    (res_id == pending_req_id_ || res_id == "0")) {
                    pending_reply_ = line;
                    has_reply_ = true;
                    matched = true;
                }
            }
            if (matched) {
                reply_cv_.notify_all();
            } else {
                print_console("\n[RES] " + line + "\n> ");
            }
            return;
        }

        print_console("\n[SERVER] " + line + "\n> ");
    }

    void reader_loop() {
        std::string recv_buf;
        char chunk[1024];

        while (connected_.load()) {
            SOCKET s = sock_;
            if (s == INVALID_SOCKET) {
                break;
            }
            int got = recv(s, chunk, sizeof(chunk), 0);
            if (got == 0) {
                mark_disconnected("server closed connection (EOF)");
                break;
            }
            if (got == SOCKET_ERROR) {
                int err = WSAGetLastError();
                mark_disconnected("recv error " + std::to_string(err));
                break;
            }

            recv_buf.append(chunk, got);

            while (true) {
                size_t nl = recv_buf.find('\n');
                if (nl == std::string::npos) {
                    if (recv_buf.size() > lab7::MAX_RES_LEN) {
                        mark_disconnected("oversized frame");
                        return;
                    }
                    break;
                }

                std::string line = recv_buf.substr(0, nl);
                recv_buf.erase(0, nl + 1);
                if (line.size() + 1 > lab7::MAX_RES_LEN) {
                    mark_disconnected("oversized frame");
                    return;
                }
                handle_line(std::move(line));
            }
        }
    }

    std::string client_id_;
    SOCKET sock_ = INVALID_SOCKET;
    std::atomic<bool> connected_{false};
    std::atomic<bool> closing_{false};
    std::atomic<int> req_counter_{0};

    std::mutex send_mtx_;
    std::mutex reply_mtx_;
    std::condition_variable reply_cv_;
    std::string pending_req_id_;
    std::string pending_reply_;
    bool has_reply_ = false;

    std::thread reader_thread_;
};

std::string summarize_reply_for_journal(const std::string& reply) {
    auto parts = lab7::split_fields(reply, ';');
    if (parts.size() >= 3 && parts[2] == "OK") {
        return "OK";
    }
    if (parts.size() >= 4 && parts[2] == "ERR") {
        return "ERR;" + parts[3];
    }
    return reply;
}

void print_formatted_reply(const std::string& op, const std::string& reply) {
    print_console("[RES] " + reply + "\n");

    if (op == "HISTORY") {
        auto parts = lab7::split_fields(reply, ';');
        if (parts.size() >= 4 && parts[2] == "OK") {
            if (parts[3] == "EMPTY") {
                print_console("  (history is empty)\n");
            } else {
                auto items = lab7::split_fields(parts[3], ',');
                print_console("  --- Room History (" + std::to_string(items.size()) + " items) ---\n");
                for (const auto& item : items) {
                    if (!item.empty()) {
                        print_console("    " + item + "\n");
                    }
                }
            }
        }
    }
}

int run_interactive(const ClientConfig& cfg) {
    std::string client_id = cfg.client_id;
    if (client_id.empty()) {
        std::cout << "Enter client ID (e.g. A, B, C): ";
        std::getline(std::cin, client_id);
        client_id = trim(client_id);
        if (client_id.empty()) {
            std::cerr << "[ERR] Client ID cannot be empty.\n";
            return 1;
        }
    }
    if (contains_forbidden_chars(client_id)) {
        std::cerr << "[ERR] Client ID cannot contain ';', CR or LF.\n";
        return 1;
    }

    std::cout << "=== ChatClient (Variant 6: ChatRooms) ===\n";
    std::cout << "PID: " << GetCurrentProcessId()
              << " | Client ID: " << client_id
              << " | Target: " << cfg.host << ":" << cfg.port << "\n";

    ChatSessionClient client(client_id);
    if (!client.connect_and_start(cfg.host, cfg.port)) {
        return 1;
    }

    std::cout << "[OK] Connected to " << cfg.host << ":" << cfg.port << "\n";
    lab7::log_journal("client", client_id, "0", "CONNECT", "OK");

    // Step 1: Mandatory HELLO handshake
    std::string hello_id = std::to_string(client.next_request_id());
    std::string hello_reply;
    auto hello_st = client.send_request(
        hello_id,
        "REQ;" + hello_id + ";" + client_id + ";HELLO",
        hello_reply
    );
    if (hello_st != RequestStatus::Ok) {
        std::cerr << "[ERR] HELLO failed (timeout or disconnect; result unknown).\n";
        lab7::log_journal("client", client_id, hello_id, "HELLO", "FAIL");
        client.close();
        return 1;
    }

    print_console("[RES] " + hello_reply + "\n");
    auto hello_parts = lab7::split_fields(hello_reply, ';');
    if (hello_parts.size() < 3 || hello_parts[2] != "OK") {
        std::string err_code = (hello_parts.size() >= 4) ? hello_parts[3] : "UNKNOWN";
        std::cerr << "[ERR] Server rejected HELLO: " << err_code << "\n";
        lab7::log_journal("client", client_id, hello_id, "HELLO", "ERR;" + err_code);
        client.close();
        return 1;
    }
    lab7::log_journal("client", client_id, hello_id, "HELLO", "OK");
    print_interactive_help();

    // Step 2: Interactive command loop
    std::string line;
    while (client.is_connected()) {
        print_console("> ");
        if (!std::getline(std::cin, line)) {
            break;
        }
        line = trim(line);
        if (line.empty()) {
            continue;
        }
        if (!client.is_connected()) {
            print_console("[ERR] Not connected to server.\n");
            break;
        }

        std::istringstream iss(line);
        std::string cmd_raw;
        iss >> cmd_raw;
        std::string cmd = to_upper(cmd_raw);

        if (cmd == "HELP" || cmd == "?") {
            print_interactive_help();
            continue;
        }

        std::string req_id;
        std::string frame;
        std::string log_op = cmd;
        bool is_quit = false;

        if (cmd == "RAW") {
            std::string raw_rest;
            std::getline(iss, raw_rest);
            raw_rest = trim(raw_rest);
            if (raw_rest.empty()) {
                print_console("[ERR] Usage: RAW <exact_frame>\n");
                continue;
            }
            frame = raw_rest;
            auto raw_parts = lab7::split_fields(frame, ';');
            req_id = (raw_parts.size() >= 2 && raw_parts[0] == "REQ") ? raw_parts[1] : "0";
            log_op = "RAW";
        } else if (cmd == "QUIT") {
            req_id = std::to_string(client.next_request_id());
            frame = "REQ;" + req_id + ";" + client_id + ";QUIT";
            is_quit = true;
        } else if (cmd == "PROBE" || cmd == "JOIN" || cmd == "LEAVE" || cmd == "HISTORY") {
            std::string arg;
            std::getline(iss, arg);
            arg = trim(arg);
            req_id = std::to_string(client.next_request_id());
            if (arg.empty()) {
                frame = "REQ;" + req_id + ";" + client_id + ";" + cmd;
            } else {
                if (contains_forbidden_chars(arg)) {
                    print_console("[ERR] Argument cannot contain ';', CR or LF.\n");
                    continue;
                }
                frame = "REQ;" + req_id + ";" + client_id + ";" + cmd + ";" + arg;
                if (cmd != "PROBE") {
                    log_op = cmd + "_" + arg;
                }
            }
        } else if (cmd == "SEND") {
            std::string msg_id;
            std::string room;
            std::string text;
            iss >> msg_id >> room;
            std::getline(iss, text);
            text = trim(text);

            req_id = std::to_string(client.next_request_id());
            if (msg_id.empty() || room.empty()) {
                frame = "REQ;" + req_id + ";" + client_id + ";SEND";
            } else {
                if (contains_forbidden_chars(msg_id) ||
                    contains_forbidden_chars(room) ||
                    contains_forbidden_chars(text)) {
                    print_console("[ERR] Fields cannot contain ';', CR or LF.\n");
                    continue;
                }
                frame = "REQ;" + req_id + ";" + client_id + ";SEND;" +
                        msg_id + ";" + room + ";" + text;
                log_op = "SEND_" + msg_id;
            }
        } else {
            // Forward unrecognized commands so server returns ERR;UNKNOWN_OP (T4 validation)
            req_id = std::to_string(client.next_request_id());
            frame = "REQ;" + req_id + ";" + client_id + ";" + cmd;
            std::string tok;
            while (iss >> tok) {
                if (!contains_forbidden_chars(tok)) {
                    frame += ";" + tok;
                }
            }
        }

        std::string reply;
        auto st = client.send_request(req_id, frame, reply);
        if (st == RequestStatus::Ok) {
            print_formatted_reply(cmd, reply);
            lab7::log_journal("client", client_id, req_id, log_op,
                              summarize_reply_for_journal(reply));
            if (is_quit) {
                break;
            }
        } else if (st == RequestStatus::FrameTooLarge) {
            print_console("[ERR] Request exceeds maximum frame size (" +
                          std::to_string(lab7::MAX_REQ_LEN) + " bytes).\n");
            lab7::log_journal("client", client_id, req_id, log_op, "ERR;FRAME_TOO_LARGE");
        } else if (st == RequestStatus::Timeout) {
            print_console("[ERR] Request #" + req_id + " (" + cmd +
                          ") timed out after " + std::to_string(kRequestTimeoutMs / 1000) +
                          "s. Operation result is UNKNOWN.\n");
            lab7::log_journal("client", client_id, req_id, log_op, "TIMEOUT_UNKNOWN");
        } else {
            print_console("[ERR] Connection lost during request #" + req_id + " (" + cmd +
                          "). Operation result is UNKNOWN.\n");
            lab7::log_journal("client", client_id, req_id, log_op, "DISCONNECTED_UNKNOWN");
            break;
        }
    }

    client.close();
    return 0;
}

} // namespace

int main(int argc, char* argv[]) {
    ClientConfig cfg;
    if (!parse_args(argc, argv, cfg)) {
        print_usage(argv[0]);
        return 1;
    }

    WSADATA wsa{};
    int wsa_rc = WSAStartup(MAKEWORD(2, 2), &wsa);
    if (wsa_rc != 0) {
        std::cerr << "[ERR] WSAStartup failed: " << wsa_rc << "\n";
        return 1;
    }

    int rc = run_interactive(cfg);
    WSACleanup();
    return rc;
}

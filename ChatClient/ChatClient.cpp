#include <winsock2.h>
#include <ws2tcpip.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <iostream>
#include <mutex>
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
        bool done = reply_cv_.wait_for(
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
        (void)done;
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

} // namespace

int main(int argc, char* argv[]) {
    ClientConfig cfg;
    if (!parse_args(argc, argv, cfg)) {
        print_usage(argv[0]);
        return 1;
    }

    if (cfg.client_id.empty()) {
        std::cout << "Enter client ID (e.g. A, B, C): ";
        std::getline(std::cin, cfg.client_id);
        if (cfg.client_id.empty()) {
            std::cerr << "[ERR] Client ID cannot be empty.\n";
            return 1;
        }
    }

    std::cout << "=== ChatClient (Variant 6) ===\n";
    std::cout << "PID: " << GetCurrentProcessId() << " | Client ID: " << cfg.client_id << "\n";

    WSADATA wsa{};
    int wsa_rc = WSAStartup(MAKEWORD(2, 2), &wsa);
    if (wsa_rc != 0) {
        std::cerr << "[ERR] WSAStartup failed: " << wsa_rc << "\n";
        return 1;
    }

    ChatSessionClient client(cfg.client_id);
    if (!client.connect_and_start(cfg.host, cfg.port)) {
        WSACleanup();
        return 1;
    }

    std::cout << "[OK] Connected to " << cfg.host << ":" << cfg.port << "\n";
    lab7::log_journal("client", cfg.client_id, "0", "CONNECT", "OK");

    // 1. Handshake: HELLO
    std::string req_id = std::to_string(client.next_request_id());
    std::string reply;
    auto st = client.send_request(req_id, "REQ;" + req_id + ";" + cfg.client_id + ";HELLO", reply);
    if (st != RequestStatus::Ok) {
        std::cerr << "[ERR] HELLO failed (status=" << static_cast<int>(st) << ").\n";
        lab7::log_journal("client", cfg.client_id, req_id, "HELLO", "FAIL");
        client.close();
        WSACleanup();
        return 1;
    }

    std::cout << "[RES] " << reply << "\n";
    auto hello_parts = lab7::split_fields(reply, ';');
    if (hello_parts.size() < 3 || hello_parts[2] != "OK") {
        std::string err_code = (hello_parts.size() >= 4) ? hello_parts[3] : "UNKNOWN";
        std::cerr << "[ERR] Server rejected HELLO: " << err_code << "\n";
        lab7::log_journal("client", cfg.client_id, req_id, "HELLO", "ERR;" + err_code);
        client.close();
        WSACleanup();
        return 1;
    }
    lab7::log_journal("client", cfg.client_id, req_id, "HELLO", "OK");

    // 2. Basic PROBE / QUIT loop
    std::cout << "Ready. Supported: PROBE <token>, QUIT\n";
    std::string input;
    while (client.is_connected()) {
        print_console("> ");
        if (!std::getline(std::cin, input)) {
            break;
        }
        if (input.empty()) continue;

        if (input == "QUIT" || input == "quit") {
            std::string qid = std::to_string(client.next_request_id());
            std::string qrep;
            auto qst = client.send_request(qid, "REQ;" + qid + ";" + cfg.client_id + ";QUIT", qrep);
            if (qst == RequestStatus::Ok) {
                print_console("[RES] " + qrep + "\n");
                lab7::log_journal("client", cfg.client_id, qid, "QUIT", "OK");
            }
            break;
        }

        if (input.rfind("PROBE ", 0) == 0 || input.rfind("probe ", 0) == 0) {
            std::string token = input.substr(6);
            std::string pid_req = std::to_string(client.next_request_id());
            std::string prep;
            auto pst = client.send_request(
                pid_req,
                "REQ;" + pid_req + ";" + cfg.client_id + ";PROBE;" + token,
                prep
            );
            if (pst == RequestStatus::Ok) {
                print_console("[RES] " + prep + "\n");
                lab7::log_journal("client", cfg.client_id, pid_req, "PROBE", prep);
            } else if (pst == RequestStatus::Timeout) {
                print_console("[ERR] PROBE timed out (result unknown).\n");
                lab7::log_journal("client", cfg.client_id, pid_req, "PROBE", "TIMEOUT");
            } else {
                print_console("[ERR] Connection lost during PROBE (result unknown).\n");
                break;
            }
        }
    }

    client.close();
    WSACleanup();
    return 0;
}

#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>

#include <atomic>
#include <iostream>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "../Common/protocol.h"

#pragma comment(lib, "Ws2_32.lib")

// ============================================================================
// 1. Клієнт Named Pipe для зв'язку з процесом HistoryService (IPC № 2)
// ============================================================================
class HistoryPipeClient {
public:
    ~HistoryPipeClient() {
        std::lock_guard<std::mutex> lock(pipe_mtx_);
        close_unlocked();
    }

    bool connect_pipe() {
        std::lock_guard<std::mutex> lock(pipe_mtx_);
        return ensure_connected_unlocked();
    }

    // Синхронний обмін "запит -> відповідь" із серіалізацією через pipe_mtx_
    bool request(const std::string& cmd, std::string& reply) {
        std::lock_guard<std::mutex> lock(pipe_mtx_);
        if (!ensure_connected_unlocked()) {
            return false;
        }

        std::string payload = cmd + "\n";
        DWORD total_written = 0;
        while (total_written < payload.size()) {
            DWORD written = 0;
            BOOL ok = WriteFile(
                hPipe_,
                payload.data() + total_written,
                static_cast<DWORD>(payload.size() - total_written),
                &written,
                nullptr
            );
            if (!ok || written == 0) {
                close_unlocked();
                return false;
            }
            total_written += written;
        }

        // Читаємо відповідь до символу '\n'
        while (true) {
            size_t nl = recv_buf_.find('\n');
            if (nl != std::string::npos) {
                reply = recv_buf_.substr(0, nl);
                if (!reply.empty() && reply.back() == '\r') {
                    reply.pop_back();
                }
                recv_buf_.erase(0, nl + 1);
                return true;
            }

            char chunk[512];
            DWORD got = 0;
            BOOL ok = ReadFile(hPipe_, chunk, sizeof(chunk), &got, nullptr);
            if (!ok || got == 0) {
                // Помічник закрив канал або впав (ERROR_BROKEN_PIPE / EOF)
                close_unlocked();
                return false;
            }
            recv_buf_.append(chunk, got);
            if (recv_buf_.size() > lab7::MAX_RES_LEN * 2) {
                close_unlocked();
                return false;
            }
        }
    }

private:
    bool ensure_connected_unlocked() {
        if (hPipe_ != INVALID_HANDLE_VALUE) {
            return true;
        }
        hPipe_ = CreateFileW(
            lab7::PIPE_NAME,
            GENERIC_READ | GENERIC_WRITE,
            0,
            nullptr,
            OPEN_EXISTING,
            0,
            nullptr
        );
        recv_buf_.clear();
        return hPipe_ != INVALID_HANDLE_VALUE;
    }

    void close_unlocked() {
        if (hPipe_ != INVALID_HANDLE_VALUE) {
            CloseHandle(hPipe_);
            hPipe_ = INVALID_HANDLE_VALUE;
        }
        recv_buf_.clear();
    }

    HANDLE hPipe_ = INVALID_HANDLE_VALUE;
    std::mutex pipe_mtx_;
    std::string recv_buf_;
};

// ============================================================================
// 2. Сеанс підключеного TCP-клієнта
// ============================================================================
struct ClientSession {
    SOCKET sock = INVALID_SOCKET;
    std::string client_id;
    bool authenticated = false;
    std::mutex send_mtx; // Захищає запис у сокет від перемішування RES та EVT
    std::set<std::string> rooms;
};

// Потокобезпечне відправлення повного рядка в TCP-сокет
bool send_line(const std::shared_ptr<ClientSession>& session, const std::string& line) {
    std::lock_guard<std::mutex> lock(session->send_mtx);
    if (session->sock == INVALID_SOCKET) {
        return false;
    }
    std::string data = line;
    if (data.empty() || data.back() != '\n') {
        data.push_back('\n');
    }

    int total = 0;
    int len = static_cast<int>(data.size());
    while (total < len) {
        int sent = send(session->sock, data.data() + total, len - total, 0);
        if (sent == SOCKET_ERROR || sent == 0) {
            return false;
        }
        total += sent;
    }
    return true;
}

// ============================================================================
// 3. Глобальний стан сервера та обробка команд
// ============================================================================
std::mutex g_state_mtx;
std::unordered_map<std::string, std::shared_ptr<ClientSession>> g_clients;
HistoryPipeClient g_history_pipe;

bool is_positive_int(const std::string& s) {
    if (s.empty()) return false;
    for (char c : s) {
        if (c < '0' || c > '9') return false;
    }
    return s != "0";
}

void remove_client(const std::shared_ptr<ClientSession>& session) {
    std::lock_guard<std::mutex> lock(g_state_mtx);
    if (!session->client_id.empty()) {
        auto it = g_clients.find(session->client_id);
        if (it != g_clients.end() && it->second == session) {
            g_clients.erase(it);
        }
    }
    session->rooms.clear();
}

// Повертає false, якщо клієнт надіслав QUIT і сеанс треба закрити
bool process_request(const std::shared_ptr<ClientSession>& session, const std::string& raw_line) {
    auto parts = lab7::split_fields(raw_line, ';');
    // Мінімальний формат: REQ;<req_id>;<client_id>;<OP>
    if (parts.size() < 4 || parts[0] != "REQ" || !is_positive_int(parts[1]) || parts[2].empty()) {
        std::string req_id = (parts.size() >= 2 && is_positive_int(parts[1])) ? parts[1] : "0";
        send_line(session, "RES;" + req_id + ";ERR;BAD_REQUEST");
        lab7::log_journal("server", session->client_id, req_id, "PARSE", "ERR;BAD_REQUEST");
        return true;
    }

    const std::string& req_id = parts[1];
    const std::string& cid = parts[2];
    const std::string& op = parts[3];

    // Обробка HELLO
    if (op == "HELLO") {
        if (parts.size() != 4) {
            send_line(session, "RES;" + req_id + ";ERR;BAD_REQUEST");
            return true;
        }
        std::lock_guard<std::mutex> lock(g_state_mtx);
        if (session->authenticated) {
            send_line(session, "RES;" + req_id + ";ERR;BAD_STATE");
            return true;
        }
        if (g_clients.count(cid) > 0) {
            send_line(session, "RES;" + req_id + ";ERR;DUPLICATE");
            lab7::log_journal("server", cid, req_id, "HELLO", "ERR;DUPLICATE");
            return true;
        }
        session->client_id = cid;
        session->authenticated = true;
        g_clients[cid] = session;

        send_line(session, "RES;" + req_id + ";OK;HELLO");
        lab7::log_journal("server", cid, req_id, "HELLO", "OK");
        std::cout << "[+] Client connected: " << cid << "\n";
        return true;
    }

    // Усі інші команди дозволені лише після HELLO і з власним client_id
    if (!session->authenticated) {
        send_line(session, "RES;" + req_id + ";ERR;BAD_STATE");
        lab7::log_journal("server", cid, req_id, op, "ERR;BAD_STATE");
        return true;
    }
    if (cid != session->client_id) {
        send_line(session, "RES;" + req_id + ";ERR;BAD_REQUEST");
        return true;
    }

    // Обробка PROBE (наскрізна перевірка через HistoryService)
    if (op == "PROBE") {
        if (parts.size() != 5 || parts[4].empty()) {
            send_line(session, "RES;" + req_id + ";ERR;BAD_REQUEST");
            return true;
        }
        std::string pipe_reply;
        if (!g_history_pipe.request("PROBE;" + parts[4], pipe_reply) || pipe_reply != "ACK;" + parts[4]) {
            send_line(session, "RES;" + req_id + ";ERR;HELPER_ERROR");
            lab7::log_journal("server", cid, req_id, "PROBE", "ERR;HELPER_ERROR");
            return true;
        }
        send_line(session, "RES;" + req_id + ";OK;" + parts[4]);
        lab7::log_journal("server", cid, req_id, "PROBE", "OK");
        return true;
    }

    // Обробка QUIT
    if (op == "QUIT") {
        if (parts.size() != 4) {
            send_line(session, "RES;" + req_id + ";ERR;BAD_REQUEST");
            return true;
        }
        send_line(session, "RES;" + req_id + ";OK;BYE");
        lab7::log_journal("server", cid, req_id, "QUIT", "OK");
        return false;
    }

    // Команди варіанта 6 (JOIN, LEAVE, SEND, HISTORY) додамо на Кроці 2
    if (op == "JOIN" || op == "LEAVE" || op == "SEND" || op == "HISTORY") {
        send_line(session, "RES;" + req_id + ";ERR;BAD_STATE");
        return true;
    }

    send_line(session, "RES;" + req_id + ";ERR;UNKNOWN_OP");
    lab7::log_journal("server", cid, req_id, op, "ERR;UNKNOWN_OP");
    return true;
}

void handle_client_thread(SOCKET client_sock) {
    auto session = std::make_shared<ClientSession>();
    session->sock = client_sock;

    std::string recv_buf;
    char temp[1024];

    while (true) {
        int got = recv(client_sock, temp, sizeof(temp), 0);
        if (got <= 0) {
            // Клієнт закрив з'єднання (EOF) або стався розрив
            break;
        }
        recv_buf.append(temp, got);

        bool keep_alive = true;
        while (true) {
            size_t nl = recv_buf.find('\n');
            if (nl == std::string::npos) {
                if (recv_buf.size() > lab7::MAX_REQ_LEN) {
                    send_line(session, "RES;0;ERR;BAD_REQUEST");
                    keep_alive = false;
                }
                break;
            }

            std::string line = recv_buf.substr(0, nl);
            recv_buf.erase(0, nl + 1);

            if (line.size() + 1 > lab7::MAX_REQ_LEN) {
                send_line(session, "RES;0;ERR;BAD_REQUEST");
                continue;
            }

            if (!process_request(session, line)) {
                keep_alive = false;
                break;
            }
        }

        if (!keep_alive) {
            break;
        }
    }

    std::string left_id = session->client_id.empty() ? "unauthenticated" : session->client_id;
    remove_client(session);

    {
        std::lock_guard<std::mutex> lock(session->send_mtx);
        shutdown(client_sock, SD_BOTH);
        closesocket(client_sock);
        session->sock = INVALID_SOCKET;
    }

    lab7::log_journal("server", left_id, "0", "DISCONNECT", "CLOSED");
    std::cout << "[-] Client disconnected: " << left_id << "\n";
}

// ============================================================================
// 4. Точка входу
// ============================================================================
int main(int argc, char* argv[]) {
    int port = lab7::DEFAULT_PORT;
    for (int i = 1; i + 1 < argc; ++i) {
        if (std::string(argv[i]) == "--port") {
            port = std::stoi(argv[i + 1]);
        }
    }

    std::cout << "=== ChatServer (Variant 6) ===\n";
    std::cout << "PID: " << GetCurrentProcessId() << "\n";

    if (g_history_pipe.connect_pipe()) {
        std::cout << "[OK] Connected to HistoryService named pipe.\n";
    }
    else {
        std::cout << "[WARN] HistoryService pipe is not available yet (will retry on request).\n";
    }

    WSADATA wsa{};
    int wsa_rc = WSAStartup(MAKEWORD(2, 2), &wsa);
    if (wsa_rc != 0) {
        std::cerr << "WSAStartup failed: " << wsa_rc << "\n";
        return 1;
    }

    SOCKET listen_sock = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (listen_sock == INVALID_SOCKET) {
        std::cerr << "socket() failed: " << WSAGetLastError() << "\n";
        WSACleanup();
        return 1;
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<u_short>(port));
    inet_pton(AF_INET, lab7::SERVER_IP, &addr.sin_addr);

    if (bind(listen_sock, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == SOCKET_ERROR) {
        std::cerr << "bind() failed: " << WSAGetLastError() << "\n";
        closesocket(listen_sock);
        WSACleanup();
        return 1;
    }

    if (listen(listen_sock, SOMAXCONN) == SOCKET_ERROR) {
        std::cerr << "listen() failed: " << WSAGetLastError() << "\n";
        closesocket(listen_sock);
        WSACleanup();
        return 1;
    }

    std::cout << "[OK] Listening on " << lab7::SERVER_IP << ":" << port << "\n";
    lab7::log_journal("server", "SYSTEM", "0", "START", "PORT_" + std::to_string(port));

    while (true) {
        SOCKET client_sock = accept(listen_sock, nullptr, nullptr);
        if (client_sock == INVALID_SOCKET) {
            std::cerr << "accept() error: " << WSAGetLastError() << "\n";
            continue;
        }
        std::thread(handle_client_thread, client_sock).detach();
    }

    closesocket(listen_sock);
    WSACleanup();
    return 0;
}
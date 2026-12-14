#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
#include <psapi.h>

#include <atomic>
#include <cstdio>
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
#pragma comment(lib, "Psapi.lib")

// ============================================================================
// 0. Метрики продуктивності сервера для експерименту T7 (CPU та RAM)
// ============================================================================
double get_process_cpu_ms() {
    FILETIME ft_create{}, ft_exit{}, ft_kernel{}, ft_user{};
    if (!GetProcessTimes(GetCurrentProcess(), &ft_create, &ft_exit, &ft_kernel, &ft_user)) {
        return 0.0;
    }
    ULARGE_INTEGER k{}, u{};
    k.LowPart = ft_kernel.dwLowDateTime;
    k.HighPart = ft_kernel.dwHighDateTime;
    u.LowPart = ft_user.dwLowDateTime;
    u.HighPart = ft_user.dwHighDateTime;
    // FILETIME вимірюється в інтервалах по 100 нс (10 000 інтервалів = 1 мс)
    return static_cast<double>(k.QuadPart + u.QuadPart) / 10000.0;
}

size_t get_working_set_kb() {
    PROCESS_MEMORY_COUNTERS pmc{};
    if (!GetProcessMemoryInfo(GetCurrentProcess(), &pmc, sizeof(pmc))) {
        return 0;
    }
    return pmc.WorkingSetSize / 1024;
}

struct ServerMetrics {
    std::mutex mtx;
    size_t probe_count = 0;
    double batch_start_cpu_ms = 0.0;
    double batch_end_cpu_ms = 0.0;
    size_t batch_end_ram_kb = 0;
    double manual_start_cpu_ms = 0.0;

    void reset() {
        std::lock_guard<std::mutex> lock(mtx);
        probe_count = 0;
        batch_start_cpu_ms = 0.0;
        batch_end_cpu_ms = 0.0;
        batch_end_ram_kb = get_working_set_kb();
        manual_start_cpu_ms = get_process_cpu_ms();
    }

    void record_probe_start() {
        std::lock_guard<std::mutex> lock(mtx);
        if (probe_count == 0) {
            batch_start_cpu_ms = get_process_cpu_ms();
        }
    }

    void record_probe_end() {
        std::lock_guard<std::mutex> lock(mtx);
        ++probe_count;
        batch_end_cpu_ms = get_process_cpu_ms();
        batch_end_ram_kb = get_working_set_kb();
    }

    void print_and_reset(size_t active_clients) {
        std::lock_guard<std::mutex> lock(mtx);
        double now_cpu = get_process_cpu_ms();
        size_t now_ram = get_working_set_kb();
        double batch_cpu = (probe_count > 0) ? (batch_end_cpu_ms - batch_start_cpu_ms) : 0.0;
        double manual_cpu = now_cpu - manual_start_cpu_ms;

        char buf[512];
        std::snprintf(
            buf, sizeof(buf),
            "\n--- [T7 SERVER METRICS] ---\n"
            "Active clients          : %zu\n"
            "PROBE requests in batch : %zu\n"
            "CPU (1st..last PROBE)   : %.3f ms\n"
            "CPU (since last Enter)  : %.3f ms\n"
            "RAM after last PROBE    : %zu KB (WorkingSet)\n"
            "RAM current             : %zu KB (WorkingSet)\n"
            "Counters reset for next run.\n"
            "---------------------------\n",
            active_clients, probe_count, batch_cpu, manual_cpu, batch_end_ram_kb, now_ram
        );
        std::cout << buf;

        probe_count = 0;
        batch_start_cpu_ms = 0.0;
        batch_end_cpu_ms = 0.0;
        batch_end_ram_kb = now_ram;
        manual_start_cpu_ms = now_cpu;
    }
};

ServerMetrics g_metrics;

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
    std::mutex send_mtx;
    std::set<std::string> rooms;
};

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

void broadcast_event(const std::vector<std::shared_ptr<ClientSession>>& targets,
    const std::string& evt_line) {
    for (const auto& target : targets) {
        send_line(target, evt_line);
    }
}

// ============================================================================
// 3. Глобальний стан сервера та обробка команд Варіанта 6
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

std::vector<std::shared_ptr<ClientSession>> get_room_members_unlocked(
    const std::string& room,
    const std::shared_ptr<ClientSession>& exclude = nullptr) {
    std::vector<std::shared_ptr<ClientSession>> members;
    for (const auto& kv : g_clients) {
        const auto& cli = kv.second;
        if (cli != exclude && cli->rooms.count(room) > 0) {
            members.push_back(cli);
        }
    }
    return members;
}

void remove_client(const std::shared_ptr<ClientSession>& session) {
    std::vector<std::pair<std::string, std::vector<std::shared_ptr<ClientSession>>>> notifications;
    std::string cid;

    {
        std::lock_guard<std::mutex> lock(g_state_mtx);
        cid = session->client_id;
        if (!cid.empty()) {
            auto it = g_clients.find(cid);
            if (it != g_clients.end() && it->second == session) {
                g_clients.erase(it);
            }
        }

        if (!cid.empty()) {
            for (const auto& room : session->rooms) {
                auto recipients = get_room_members_unlocked(room, session);
                if (!recipients.empty()) {
                    notifications.emplace_back(room, std::move(recipients));
                }
            }
        }
        session->rooms.clear();
    }

    for (const auto& item : notifications) {
        std::string evt = "EVT;LEAVE;" + item.first + ";" + cid;
        broadcast_event(item.second, evt);
        lab7::log_journal("server", cid, "EVT", "LEAVE_" + item.first, "BROADCAST");
    }
}

bool process_request(const std::shared_ptr<ClientSession>& session, const std::string& raw_line) {
    auto parts = lab7::split_fields(raw_line, ';');
    if (parts.size() < 4 || parts[0] != "REQ" || !is_positive_int(parts[1]) || parts[2].empty()) {
        std::string req_id = (parts.size() >= 2 && is_positive_int(parts[1])) ? parts[1] : "0";
        send_line(session, "RES;" + req_id + ";ERR;BAD_REQUEST");
        lab7::log_journal("server", session->client_id, req_id, "PARSE", "ERR;BAD_REQUEST");
        return true;
    }

    const std::string& req_id = parts[1];
    const std::string& cid = parts[2];
    const std::string& op = parts[3];

    // 1. HELLO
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

    if (!session->authenticated) {
        send_line(session, "RES;" + req_id + ";ERR;BAD_STATE");
        lab7::log_journal("server", cid, req_id, op, "ERR;BAD_STATE");
        return true;
    }
    if (cid != session->client_id) {
        send_line(session, "RES;" + req_id + ";ERR;BAD_REQUEST");
        return true;
    }

    // 2. PROBE <token>
    if (op == "PROBE") {
        if (parts.size() != 5 || parts[4].empty()) {
            send_line(session, "RES;" + req_id + ";ERR;BAD_REQUEST");
            return true;
        }
        g_metrics.record_probe_start();

        std::string pipe_reply;
        if (!g_history_pipe.request("PROBE;" + parts[4], pipe_reply) || pipe_reply != "ACK;" + parts[4]) {
            send_line(session, "RES;" + req_id + ";ERR;HELPER_ERROR");
            lab7::log_journal("server", cid, req_id, "PROBE", "ERR;HELPER_ERROR");
            return true;
        }
        send_line(session, "RES;" + req_id + ";OK;" + parts[4]);
        g_metrics.record_probe_end();
        lab7::log_journal("server", cid, req_id, "PROBE", "OK");
        return true;
    }

    // 3. JOIN <room>
    if (op == "JOIN") {
        if (parts.size() != 5 || parts[4].empty()) {
            send_line(session, "RES;" + req_id + ";ERR;BAD_REQUEST");
            return true;
        }
        const std::string& room = parts[4];
        if (!lab7::is_valid_room(room)) {
            send_line(session, "RES;" + req_id + ";ERR;NOT_FOUND");
            lab7::log_journal("server", cid, req_id, "JOIN_" + room, "ERR;NOT_FOUND");
            return true;
        }

        std::vector<std::shared_ptr<ClientSession>> recipients;
        {
            std::lock_guard<std::mutex> lock(g_state_mtx);
            if (session->rooms.count(room) > 0) {
                send_line(session, "RES;" + req_id + ";ERR;DUPLICATE");
                lab7::log_journal("server", cid, req_id, "JOIN_" + room, "ERR;DUPLICATE");
                return true;
            }
            session->rooms.insert(room);
            recipients = get_room_members_unlocked(room, session);
        }

        send_line(session, "RES;" + req_id + ";OK;JOINED;" + room);
        broadcast_event(recipients, "EVT;JOIN;" + room + ";" + cid);
        lab7::log_journal("server", cid, req_id, "JOIN_" + room, "OK");
        return true;
    }

    // 4. LEAVE <room>
    if (op == "LEAVE") {
        if (parts.size() != 5 || parts[4].empty()) {
            send_line(session, "RES;" + req_id + ";ERR;BAD_REQUEST");
            return true;
        }
        const std::string& room = parts[4];
        if (!lab7::is_valid_room(room)) {
            send_line(session, "RES;" + req_id + ";ERR;NOT_FOUND");
            lab7::log_journal("server", cid, req_id, "LEAVE_" + room, "ERR;NOT_FOUND");
            return true;
        }

        std::vector<std::shared_ptr<ClientSession>> recipients;
        {
            std::lock_guard<std::mutex> lock(g_state_mtx);
            if (session->rooms.count(room) == 0) {
                send_line(session, "RES;" + req_id + ";ERR;CONFLICT");
                lab7::log_journal("server", cid, req_id, "LEAVE_" + room, "ERR;CONFLICT");
                return true;
            }
            session->rooms.erase(room);
            recipients = get_room_members_unlocked(room, session);
        }

        send_line(session, "RES;" + req_id + ";OK;LEFT;" + room);
        broadcast_event(recipients, "EVT;LEAVE;" + room + ";" + cid);
        lab7::log_journal("server", cid, req_id, "LEAVE_" + room, "OK");
        return true;
    }

    // 5. SEND <msg_id> <room> <text>
    if (op == "SEND") {
        if (parts.size() != 7 || parts[4].empty() || parts[5].empty()) {
            send_line(session, "RES;" + req_id + ";ERR;BAD_REQUEST");
            return true;
        }
        const std::string& msg_id = parts[4];
        const std::string& room = parts[5];
        const std::string& text = parts[6];

        if (text.empty() || text.size() > lab7::MAX_TEXT_LEN) {
            send_line(session, "RES;" + req_id + ";ERR;BAD_REQUEST");
            lab7::log_journal("server", cid, req_id, "SEND_" + msg_id, "ERR;BAD_REQUEST");
            return true;
        }
        if (!lab7::is_valid_room(room)) {
            send_line(session, "RES;" + req_id + ";ERR;NOT_FOUND");
            lab7::log_journal("server", cid, req_id, "SEND_" + msg_id, "ERR;NOT_FOUND");
            return true;
        }

        {
            std::lock_guard<std::mutex> lock(g_state_mtx);
            if (session->rooms.count(room) == 0) {
                send_line(session, "RES;" + req_id + ";ERR;CONFLICT");
                lab7::log_journal("server", cid, req_id, "SEND_" + msg_id, "ERR;CONFLICT");
                return true;
            }
        }

        std::string ts = lab7::now_timestamp();
        std::string pipe_cmd = "SAVE;" + ts + ";" + room + ";" + msg_id + ";" + cid + ";" + text;
        std::string pipe_reply;

        if (!g_history_pipe.request(pipe_cmd, pipe_reply)) {
            send_line(session, "RES;" + req_id + ";ERR;HELPER_ERROR");
            lab7::log_journal("server", cid, req_id, "SEND_" + msg_id, "ERR;HELPER_ERROR");
            return true;
        }
        if (pipe_reply == "ERR;DUPLICATE") {
            send_line(session, "RES;" + req_id + ";ERR;DUPLICATE");
            lab7::log_journal("server", cid, req_id, "SEND_" + msg_id, "ERR;DUPLICATE");
            return true;
        }
        if (pipe_reply != "ACK;" + msg_id) {
            send_line(session, "RES;" + req_id + ";ERR;HELPER_ERROR");
            lab7::log_journal("server", cid, req_id, "SEND_" + msg_id, "ERR;HELPER_ERROR");
            return true;
        }

        std::vector<std::shared_ptr<ClientSession>> recipients;
        {
            std::lock_guard<std::mutex> lock(g_state_mtx);
            recipients = get_room_members_unlocked(room, session);
        }

        send_line(session, "RES;" + req_id + ";OK;SENT;" + msg_id);
        broadcast_event(recipients, "EVT;MESSAGE;" + room + ";" + msg_id + ";" + cid + ";" + text);
        lab7::log_journal("server", cid, req_id, "SEND_" + msg_id, "OK");
        return true;
    }

    // 6. HISTORY <room>
    if (op == "HISTORY") {
        if (parts.size() != 5 || parts[4].empty()) {
            send_line(session, "RES;" + req_id + ";ERR;BAD_REQUEST");
            return true;
        }
        const std::string& room = parts[4];
        if (!lab7::is_valid_room(room)) {
            send_line(session, "RES;" + req_id + ";ERR;NOT_FOUND");
            lab7::log_journal("server", cid, req_id, "HISTORY_" + room, "ERR;NOT_FOUND");
            return true;
        }

        {
            std::lock_guard<std::mutex> lock(g_state_mtx);
            if (session->rooms.count(room) == 0) {
                send_line(session, "RES;" + req_id + ";ERR;CONFLICT");
                lab7::log_journal("server", cid, req_id, "HISTORY_" + room, "ERR;CONFLICT");
                return true;
            }
        }

        std::string pipe_reply;
        if (!g_history_pipe.request("GET;" + room, pipe_reply) || pipe_reply.rfind("DATA;", 0) != 0) {
            send_line(session, "RES;" + req_id + ";ERR;HELPER_ERROR");
            lab7::log_journal("server", cid, req_id, "HISTORY_" + room, "ERR;HELPER_ERROR");
            return true;
        }

        std::string history_payload = pipe_reply.substr(5);
        send_line(session, "RES;" + req_id + ";OK;" + history_payload);
        lab7::log_journal("server", cid, req_id, "HISTORY_" + room, "OK");
        return true;
    }

    // 7. QUIT
    if (op == "QUIT") {
        if (parts.size() != 4) {
            send_line(session, "RES;" + req_id + ";ERR;BAD_REQUEST");
            return true;
        }
        send_line(session, "RES;" + req_id + ";OK;BYE");
        lab7::log_journal("server", cid, req_id, "QUIT", "OK");
        return false;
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

    g_metrics.reset();

    std::cout << "=== ChatServer (Variant 6) ===\n";
    std::cout << "PID: " << GetCurrentProcessId() << "\n";
    std::cout << "Press [Enter] at any time to print T7 CPU/RAM metrics & reset counters.\n";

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

    // Окремий потік консолі для виводу CPU/RAM метрик по натисканню Enter
    std::thread([]() {
        std::string line;
        while (std::getline(std::cin, line)) {
            size_t count = 0;
            {
                std::lock_guard<std::mutex> lock(g_state_mtx);
                count = g_clients.size();
            }
            g_metrics.print_and_reset(count);
        }
        }).detach();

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
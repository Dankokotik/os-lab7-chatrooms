#include <winsock2.h>
#include <ws2tcpip.h>

#include <cstdlib>
#include <iostream>
#include <string>

#include "../Common/protocol.h"

#pragma comment(lib, "Ws2_32.lib")

namespace {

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

    SOCKET sock = connect_tcp(cfg.host, cfg.port);
    if (sock == INVALID_SOCKET) {
        WSACleanup();
        return 1;
    }

    std::cout << "[OK] Connected to " << cfg.host << ":" << cfg.port << "\n";
    lab7::log_journal("client", cfg.client_id, "0", "CONNECT", "OK");

    shutdown(sock, SD_SEND);
    closesocket(sock);
    WSACleanup();
    return 0;
}

#include <iostream>
#include <string>

#include "protocol.h"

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

    // TODO: цикл читання/обробки команд (буде додано в наступних комітах)

    DisconnectNamedPipe(hPipe);
    CloseHandle(hPipe);
    lab7::log_journal("helper", "SYSTEM", "0", "STOP", "CLOSED");
    std::cout << "[OK] HistoryService stopped cleanly.\n";
    return 0;
}

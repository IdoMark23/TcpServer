#define _CRT_SECURE_NO_WARNINGS
#define _WINSOCK_DEPRECATED_NO_WARNINGS

#include <iostream>
#include <string>
#include <vector>
#include <algorithm>
#include <ctime>
#include <cstdio>     // FILE*, fopen, fread/fwrite, etc.
#include <direct.h>   // _mkdir
using namespace std;

#pragma comment(lib, "Ws2_32.lib")
#include <winsock2.h>

// ---------------- Socket state & constants ----------------

struct SocketState {
    SOCKET id;
    int recv;            // LISTEN / RECEIVE / EMPTY
    int send;            // SEND / IDLE / EMPTY
    string inbuf;        // accumulated HTTP request bytes
    string outbuf;       // pending HTTP response bytes
    size_t out_off;      // how many bytes already sent (partial send)
    time_t lastActive;   // last activity timestamp (recv/send)
    int expectedCL;      // Content-Length: -1 invalid, 0 none, >0 expected body bytes
    size_t headersEnd;   // index after "\r\n\r\n"
};

const int MAX_SOCKETS = 60;
const int EMPTY = 0;
const int LISTEN = 1;
const int RECEIVE = 2;
const int IDLE = 3;
const int SEND = 4;

const int SERVER_PORT = 8080;       // 80 might be busy
const int TIMEOUT_SECS = 120;        // close idle connections after 2 minutes

struct SocketState sockets[MAX_SOCKETS] = { 0 };
int socketsCount = 0;

// ---------------- Declarations ----------------

bool addSocket(SOCKET id, int what);
void removeSocket(int index);
bool setNonBlocking(SOCKET s);
void acceptConnection(int index);
void receiveMessage(int index);
void sendMessage(int index);
void checkIdleConnections();

// HTTP helpers
static inline string trim(const string& s);
bool haveHeaders(const string& s, size_t& hdrEnd);
int  parseContentLength(const string& headers);
bool hasContentLengthHeader(const string& headers);
void handleHttp(int index);
void consumeAndReset(int index, int cl);
void sendResponse(int index, int code, const string& status, const string& ctype,
    const string& body, const vector<pair<string, string>>& extra = {});
void send400(int index, const string& msg);
void send403(int index, const string& msg = "Forbidden");
void send404(int index);
void send405(int index);
void send411(int index);
void send415(int index, const string& msg = "Unsupported Media Type");

// routing
void handleGETorHEAD(int index, const string& path, bool isHead, const string& rawReq);
void handlePOST(int index, const string& path, const string& body);
void handleOPTIONS(int index, const string& path);
void handleTRACE(int index, const string& rawReq);
void handlePUT(int index, const string& path);
void handleDELETE(int index, const string& path);

// uploads utils
static inline bool startsWith(const string& s, const string& pref);
static inline string toLowerStr(string s);
static const char* contentTypeForExt(const string& ext);
static bool parseUploadsTarget(const string& rawPath, string& relFile, string& fname, string& ext);

// ---------------- Main ----------------

void main()
{
    // Initialize Winsock
    WSAData wsaData;
    if (NO_ERROR != WSAStartup(MAKEWORD(2, 2), &wsaData))
    {
        cout << "Server: Error at WSAStartup()\n";
        return;
    }

    // Create a TCP listen socket
    SOCKET listenSocket = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (INVALID_SOCKET == listenSocket)
    {
        cout << "Server: Error at socket(): " << WSAGetLastError() << endl;
        WSACleanup();
        return;
    }

    // Bind to local address/port
    sockaddr_in serverService{};
    serverService.sin_family = AF_INET;
    serverService.sin_addr.s_addr = INADDR_ANY;
    serverService.sin_port = htons(SERVER_PORT);

    if (SOCKET_ERROR == bind(listenSocket, (SOCKADDR*)&serverService, sizeof(serverService)))
    {
        cout << "Server: Error at bind(): " << WSAGetLastError() << endl;
        closesocket(listenSocket);
        WSACleanup();
        return;
    }

    // Put the socket into listening state (backlog=5)
    if (SOCKET_ERROR == listen(listenSocket, 5))
    {
        cout << "Server: Error at listen(): " << WSAGetLastError() << endl;
        closesocket(listenSocket);
        WSACleanup();
        return;
    }

    // Non-blocking mode for the listen socket (assignment requires non-blocking sockets)
    if (!setNonBlocking(listenSocket))
    {
        cout << "Server: Error at ioctlsocket(): " << WSAGetLastError() << endl;
    }
    addSocket(listenSocket, LISTEN);

    // Event loop with select()
    while (true)
    {
        checkIdleConnections();

        fd_set waitRecv; FD_ZERO(&waitRecv);
        for (int i = 0; i < MAX_SOCKETS; i++)
        {
            if (sockets[i].recv == LISTEN || sockets[i].recv == RECEIVE)
                FD_SET(sockets[i].id, &waitRecv);
        }

        fd_set waitSend; FD_ZERO(&waitSend);
        for (int i = 0; i < MAX_SOCKETS; i++)
        {
            if (sockets[i].send == SEND)
                FD_SET(sockets[i].id, &waitSend);
        }

        // select waits for readable/writable sockets
        int nfd = select(0, &waitRecv, &waitSend, NULL, NULL);
        if (nfd == SOCKET_ERROR)
        {
            cout << "Server: Error at select(): " << WSAGetLastError() << endl;
            WSACleanup();
            return;
        }

        // Handle readable sockets
        for (int i = 0; i < MAX_SOCKETS && nfd > 0; i++)
        {
            if (FD_ISSET(sockets[i].id, &waitRecv))
            {
                nfd--;
                switch (sockets[i].recv)
                {
                case LISTEN:  acceptConnection(i); break;
                case RECEIVE: receiveMessage(i);   break;
                }
            }
        }

        // Handle writable sockets
        for (int i = 0; i < MAX_SOCKETS && nfd > 0; i++)
        {
            if (FD_ISSET(sockets[i].id, &waitSend))
            {
                nfd--;
                if (sockets[i].send == SEND)
                    sendMessage(i);
            }
        }
    }

    // Cleanup (never reached)
    cout << "Server: Closing Connection.\n";
    closesocket(listenSocket);
    WSACleanup();
}

// ---------------- Core socket ops ----------------

bool addSocket(SOCKET id, int what) {
    for (int i = 0; i < MAX_SOCKETS; i++) {
        if (sockets[i].recv == EMPTY) {
            sockets[i].id = id;
            sockets[i].recv = what;
            sockets[i].send = IDLE;
            sockets[i].inbuf.clear();
            sockets[i].outbuf.clear();
            sockets[i].out_off = 0;
            sockets[i].expectedCL = 0;
            sockets[i].headersEnd = string::npos;
            sockets[i].lastActive = time(nullptr);
            socketsCount++;
            return true;
        }
    }
    return false;
}

void removeSocket(int index) {
    if (sockets[index].id != INVALID_SOCKET) {
        closesocket(sockets[index].id);
    }
    sockets[index] = SocketState{};   // reset state
    sockets[index].recv = EMPTY;
    sockets[index].send = EMPTY;
    socketsCount--;
}

bool setNonBlocking(SOCKET s) {
    unsigned long flag = 1;
    return ioctlsocket(s, FIONBIO, &flag) == 0;
}

void acceptConnection(int index) {
    SOCKET id = sockets[index].id;
    sockaddr_in from{}; int fromLen = sizeof(from);

    SOCKET msgSocket = accept(id, (sockaddr*)&from, &fromLen);
    if (INVALID_SOCKET == msgSocket) {
        cout << "Server: Error at accept(): " << WSAGetLastError() << endl;
        return;
    }
    cout << "Client " << inet_ntoa(from.sin_addr) << ":" << ntohs(from.sin_port) << " connected.\n";

    // Set accepted socket non-blocking
    if (!setNonBlocking(msgSocket)) {
        cout << "Server: Error at ioctlsocket(): " << WSAGetLastError() << endl;
        closesocket(msgSocket);
        return;
    }

    if (!addSocket(msgSocket, RECEIVE)) {
        cout << "Too many connections, dropped!\n";
        closesocket(msgSocket);
    }
}

void receiveMessage(int index) {
    SOCKET s = sockets[index].id;
    char tmp[4096];
    int n = recv(s, tmp, sizeof(tmp), 0);
    if (n == SOCKET_ERROR) {
        int err = WSAGetLastError();
        // Non-blocking: if no data available right now, just return
        if (err != WSAEWOULDBLOCK) {
            cout << "recv error: " << err << endl;
            removeSocket(index);
        }
        return;
    }
    if (n == 0) {
        // Peer closed connection gracefully
        removeSocket(index);
        return;
    }

    sockets[index].lastActive = time(nullptr);
    sockets[index].inbuf.append(tmp, n);

    // Check if headers arrived (look for "\r\n\r\n"). If not, wait for more data.
    size_t hdrEnd;
    if (!haveHeaders(sockets[index].inbuf, hdrEnd)) {
        return;
    }
    sockets[index].headersEnd = hdrEnd;

    // Parse Content-Length (if present)
    string headers = sockets[index].inbuf.substr(0, hdrEnd);
    sockets[index].expectedCL = parseContentLength(headers);

    // If a body is expected, wait until the entire body arrives
    int haveBody = (int)(sockets[index].inbuf.size() - hdrEnd);
    if (sockets[index].expectedCL > 0 && haveBody < sockets[index].expectedCL) {
        return;
    }
    // If expectedCL == 0 -> no body (or zero-length body). If -1 -> invalid value.

    handleHttp(index);
}

void sendMessage(int index) {
    SOCKET s = sockets[index].id;
    const char* data = sockets[index].outbuf.data() + sockets[index].out_off;
    int toSend = (int)(sockets[index].outbuf.size() - sockets[index].out_off);
    if (toSend <= 0) {
        sockets[index].send = IDLE;
        sockets[index].outbuf.clear();
        sockets[index].out_off = 0;
        return;
    }

    int n = send(s, data, toSend, 0);
    if (n == SOCKET_ERROR) {
        int err = WSAGetLastError();
        if (err == WSAEWOULDBLOCK) {
            // Send buffer is full right now; try again when writable
            sockets[index].send = SEND;
            return;
        }
        cout << "send error: " << err << endl;
        removeSocket(index);
        return;
    }

    sockets[index].lastActive = time(nullptr); // update activity after a successful send
    sockets[index].out_off += n;

    if (sockets[index].out_off >= sockets[index].outbuf.size()) {
        // Entire response has been sent; keep the connection open (HTTP/1.1 default)
        sockets[index].send = IDLE;
        sockets[index].outbuf.clear();
        sockets[index].out_off = 0;
    }
    else {
        // More bytes remain to send – continue on next writable event
        sockets[index].send = SEND;
    }
}

void checkIdleConnections() {
    time_t now = time(nullptr);
    for (int i = 0; i < MAX_SOCKETS; i++) {
        if (sockets[i].recv != EMPTY && sockets[i].recv != LISTEN) {
            if (difftime(now, sockets[i].lastActive) > TIMEOUT_SECS) {
                cout << "Closing idle connection.\n";
                removeSocket(i);
            }
        }
    }
}

// ---------------- HTTP core ----------------

static inline string trim(const string& s) {
    size_t a = s.find_first_not_of(" \t\r\n");
    if (a == string::npos) return "";
    size_t b = s.find_last_not_of(" \t\r\n");
    return s.substr(a, b - a + 1);
}

bool haveHeaders(const string& s, size_t& hdrEnd) {
    size_t p = s.find("\r\n\r\n");
    if (p == string::npos) return false;
    hdrEnd = p + 4;
    return true;
}

int parseContentLength(const string& headers) {
    // Case-insensitive search for "Content-Length:"
    string h = headers;
    transform(h.begin(), h.end(), h.begin(), ::tolower);
    size_t p = h.find("content-length:");
    if (p == string::npos) return 0;  // no header -> treat as 0
    size_t lineEnd = h.find("\r\n", p);
    string line = headers.substr(p, (lineEnd == string::npos ? headers.size() - p : lineEnd - p));
    size_t colon = line.find(':');
    if (colon == string::npos) return -1;
    string num = trim(line.substr(colon + 1));
    try { return stoi(num); }
    catch (...) { return -1; }
}

bool hasContentLengthHeader(const string& headers) {
    string h = headers;
    transform(h.begin(), h.end(), h.begin(), ::tolower);
    return h.find("content-length:") != string::npos;
}

void sendResponse(int index, int code, const string& status, const string& ctype,
    const string& body, const vector<pair<string, string>>& extra) {
    string hdr = "HTTP/1.1 " + to_string(code) + " " + status + "\r\n";
    hdr += "Content-Type: " + ctype + "\r\n";
    hdr += "Content-Length: " + to_string(body.size()) + "\r\n";
    for (auto& kv : extra) {
        hdr += kv.first + ": " + kv.second + "\r\n";
    }
    hdr += "\r\n";

    sockets[index].outbuf = hdr + body;
    sockets[index].out_off = 0;
    sockets[index].send = SEND;
}

void send400(int index, const string& msg) { sendResponse(index, 400, "Bad Request", "text/plain", msg); }
void send403(int index, const string& msg) { sendResponse(index, 403, "Forbidden", "text/plain", msg); }
void send404(int index) { sendResponse(index, 404, "Not Found", "text/plain", "Not Found"); }
void send405(int index) { sendResponse(index, 405, "Method Not Allowed", "text/plain", "", { {"Allow","GET, HEAD, POST, PUT, DELETE, TRACE, OPTIONS"} }); }
void send411(int index) { sendResponse(index, 411, "Length Required", "text/plain", "Length Required"); }
void send415(int index, const string& msg) { sendResponse(index, 415, "Unsupported Media Type", "text/plain", msg); }

void consumeAndReset(int index, int cl) {
    size_t consumed = sockets[index].headersEnd;
    if (cl > 0) consumed += (size_t)cl;

    if (consumed < sockets[index].inbuf.size())
        sockets[index].inbuf.erase(0, consumed);
    else
        sockets[index].inbuf.clear();

    sockets[index].expectedCL = 0;
    sockets[index].headersEnd = string::npos;
}

// --- Dispatcher ---

void handleHttp(int index) {
    // Extract headers and raw request (for TRACE)
    size_t hdrEnd = sockets[index].headersEnd;
    string headers = sockets[index].inbuf.substr(0, hdrEnd);
    string rawReq = sockets[index].inbuf;

    // Request line: METHOD SP PATH SP HTTP/VERSION
    size_t lineEnd = headers.find("\r\n");
    if (lineEnd == string::npos) { send400(index, "Bad Request"); consumeAndReset(index, 0); return; }
    string reqLine = headers.substr(0, lineEnd);

    // Split into method, path, version
    string method, path, ver;
    {
        size_t a = 0;
        size_t b = reqLine.find(' ');
        if (b == string::npos) { send400(index, "Bad Request"); consumeAndReset(index, 0); return; }
        method = reqLine.substr(a, b - a);
        a = b + 1;
        b = reqLine.find(' ', a);
        if (b == string::npos) { send400(index, "Bad Request"); consumeAndReset(index, 0); return; }
        path = reqLine.substr(a, b - a);
        ver = reqLine.substr(b + 1);
    }

    // Body (if any)
    string body;
    int cl = sockets[index].expectedCL;
    if (cl > 0) {
        body = sockets[index].inbuf.substr(hdrEnd, cl);
    }

    // Require Content-Length header for POST/PUT (even if 0)
    bool hasCL = hasContentLengthHeader(headers);

    // Dispatch by method
    if (method == "GET") {
        handleGETorHEAD(index, path, false, rawReq);
    }
    else if (method == "HEAD") {
        handleGETorHEAD(index, path, true, rawReq);
    }
    else if (method == "POST") {
        if (!hasCL || cl < 0) { send411(index); consumeAndReset(index, cl); return; }
        handlePOST(index, path, body);
    }
    else if (method == "OPTIONS") {
        handleOPTIONS(index, path);
    }
    else if (method == "TRACE") {
        handleTRACE(index, rawReq);
    }
    else if (method == "PUT") {
        if (!hasCL || cl < 0) { send411(index); consumeAndReset(index, cl); return; }
        handlePUT(index, path);
    }
    else if (method == "DELETE") {
        handleDELETE(index, path);
    }
    else {
        send405(index);
    }

    // Consume processed request (headers + body if any), keep connection open
    consumeAndReset(index, cl);
}

// --- GET/HEAD ---

void handleGETorHEAD(int index, const string& path, bool isHead, const string&) {
    // "/" -> 302 redirect to /index.html
    if (path == "/") {
        string hdr =
            "HTTP/1.1 302 Found\r\n"
            "Location: /index.html\r\n"
            "Content-Length: 0\r\n"
            "\r\n";
        sockets[index].outbuf = hdr;
        sockets[index].out_off = 0;
        sockets[index].send = SEND;
        return;
    }

    // Split PATH and QUERY
    string pathOnly = path, query;
    size_t qpos = path.find('?');
    if (qpos != string::npos) {
        pathOnly = path.substr(0, qpos);
        query = path.substr(qpos + 1);
    }

    // Serve /index.html (optionally with ?lang=xx)
    if (pathOnly == "/index.html") {
        // Language handling: default "en"; only "lang=xx" is allowed
        string lang = "en";
        if (!query.empty()) {
            const string KEY = "lang=";
            if (query.rfind(KEY, 0) != 0 || query.size() != KEY.size() + 2) {
                send400(index, "Invalid query parameter. Only 'lang=xx' is allowed.");
                return;
            }
            lang = query.substr(KEY.size(), 2);
            transform(lang.begin(), lang.end(), lang.begin(), ::tolower);
            if (lang != "en" && lang != "he" && lang != "fr") {
                send400(index, "Unsupported language. Use 'en', 'he', or 'fr'.");
                return;
            }
        }

        // Relative path next to the executable: resources/<lang>/index.html
        const string base = "resources/";
        string filePath = base + lang + "/index.html";

        // Open file
        FILE* fp = fopen(filePath.c_str(), "rb");
        if (!fp) { send404(index); return; }

        // Compute file size for accurate Content-Length (same for GET and HEAD)
        fseek(fp, 0, SEEK_END);
        long fsize = ftell(fp);
        fseek(fp, 0, SEEK_SET);

        if (isHead) {
            // HEAD: same headers as GET, without the body
            string hdr =
                "HTTP/1.1 200 OK\r\n"
                "Content-Type: text/html\r\n"
                "Content-Length: " + to_string(fsize) + "\r\n"
                "\r\n";
            fclose(fp);
            sockets[index].outbuf = hdr;
            sockets[index].out_off = 0;
            sockets[index].send = SEND;
            return;
        }

        // GET: read and send the file body
        string body;
        if (fsize > 0) {
            body.resize((size_t)fsize);
            size_t nread = fread(&body[0], 1, (size_t)fsize, fp);
            if (nread != (size_t)fsize) body.resize(nread);
        }
        fclose(fp);

        sendResponse(index, 200, "OK", "text/html", body);
        return;
    }

    // Serve /uploads/<filename.ext>
    if (startsWith(pathOnly, "/uploads/")) {
        string relFile, fname, ext;
        if (!parseUploadsTarget(pathOnly, relFile, fname, ext)) {
            send415(index, "Only files in /uploads with extensions: .txt/.html/.png/.jpg/.jpeg");
            return;
        }
        const char* ctype = contentTypeForExt(ext);
        if (!ctype) { send415(index); return; }

        FILE* fp = fopen(relFile.c_str(), "rb");
        if (!fp) { send404(index); return; }

        fseek(fp, 0, SEEK_END);
        long fsize = ftell(fp);
        fseek(fp, 0, SEEK_SET);

        if (isHead) {
            string hdr =
                "HTTP/1.1 200 OK\r\n"
                "Content-Type: " + string(ctype) + "\r\n"
                "Content-Length: " + to_string(fsize) + "\r\n"
                "\r\n";
            fclose(fp);
            sockets[index].outbuf = hdr;
            sockets[index].out_off = 0;
            sockets[index].send = SEND;
            return;
        }

        string body;
        if (fsize > 0) {
            body.resize((size_t)fsize);
            size_t nread = fread(&body[0], 1, (size_t)fsize, fp);
            if (nread != (size_t)fsize) body.resize(nread);
        }
        fclose(fp);

        sendResponse(index, 200, "OK", ctype, body);
        return;
    }

    // Not found
    send404(index);
}

// --- POST / ---

void handlePOST(int index, const string& path, const string& body) {
    if (path != "/") {
        sendResponse(index, 403, "Forbidden", "text/plain", "Cannot POST to this resource");
        return;
    }
    // Requirement: print POST body to console
    cout << "[POST body] " << body << endl;

    string msg = "POST received. Bytes: " + to_string(body.size());
    sendResponse(index, 200, "OK", "text/plain", msg);
}

// --- OPTIONS ---

void handleOPTIONS(int index, const string& path) {
    (void)path;
    // Advertise allowed methods (204 No Content + Allow header)
    vector<pair<string, string>> extra = { {"Allow","GET, HEAD, POST, PUT, DELETE, TRACE, OPTIONS"} };
    sendResponse(index, 204, "No Content", "text/plain", "", extra);
}

// --- TRACE ---

void handleTRACE(int index, const string& rawReq) {
    sendResponse(index, 200, "OK", "message/http", rawReq);
}

// --- PUT /uploads/<file> ---

void handlePUT(int index, const string& path) {
    int cl = sockets[index].expectedCL; // length may be 0 (empty file) – allowed
    // Ensure target path is valid and under /uploads
    string pathOnly = path;
    size_t qpos = path.find('?');
    if (qpos != string::npos) pathOnly = path.substr(0, qpos);

    string relFile, fname, ext;
    if (!parseUploadsTarget(pathOnly, relFile, fname, ext)) {
        send415(index, "Only /uploads/<name>.(txt|html|png|jpg|jpeg) is allowed");
        return;
    }

    // Ensure uploads directory exists
    _mkdir("uploads"); // ok if already exists

    // Extract the body bytes
    size_t hdrEnd = sockets[index].headersEnd;
    string body;
    if (cl > 0) body = sockets[index].inbuf.substr(hdrEnd, (size_t)cl);

    // Detect if file existed before
    bool existed = false; { FILE* t = fopen(relFile.c_str(), "rb"); if (t) { existed = true; fclose(t); } }

    // Write file
    FILE* fp = fopen(relFile.c_str(), "wb");
    if (!fp) { sendResponse(index, 500, "Internal Server Error", "text/plain", "Failed to open file for writing"); return; }
    size_t nw = body.empty() ? 0 : fwrite(body.data(), 1, body.size(), fp);
    fclose(fp);
    if (nw != body.size()) { sendResponse(index, 500, "Internal Server Error", "text/plain", "Failed to write full file"); return; }

    if (existed) sendResponse(index, 200, "OK", "text/plain", "File replaced");
    else sendResponse(index, 201, "Created", "text/plain", "File created", { {"Location", path} });
}

// --- DELETE /uploads/<file> ---

void handleDELETE(int index, const string& path) {
    string pathOnly = path;
    size_t qpos = path.find('?');
    if (qpos != string::npos) pathOnly = path.substr(0, qpos);

    string relFile, fname, ext;
    if (!parseUploadsTarget(pathOnly, relFile, fname, ext)) {
        send415(index, "Only /uploads/<name>.(txt|html|png|jpg|jpeg) is allowed");
        return;
    }

    if (remove(relFile.c_str()) == 0) sendResponse(index, 200, "OK", "text/plain", "File deleted");
    else send404(index);
}

// ---------------- uploads helpers ----------------

static inline bool startsWith(const string& s, const string& pref) {
    return s.rfind(pref, 0) == 0;
}

static inline string toLowerStr(string s) {
    transform(s.begin(), s.end(), s.begin(), ::tolower);
    return s;
}

static const char* contentTypeForExt(const string& ext) {
    string e = toLowerStr(ext);
    if (e == "txt")  return "text/plain";
    if (e == "html") return "text/html";
    if (e == "jpg")  return "image/jpeg";
    if (e == "jpeg") return "image/jpeg";
    if (e == "png")  return "image/png";
    return nullptr;
}

// Parse and validate /uploads/<filename.ext> (no subdirs, no "..")
static bool parseUploadsTarget(const string& rawPath, string& relFile, string& fname, string& ext) {
    if (!startsWith(rawPath, "/uploads/")) return false;
    string rest = rawPath.substr(strlen("/uploads/"));
    if (rest.empty()) return false;

    // Disallow subdirectories and traversal
    if (rest.find('/') != string::npos || rest.find('\\') != string::npos) return false;
    if (rest.find("..") != string::npos) return false;

    size_t dot = rest.find_last_of('.');
    if (dot == string::npos || dot == 0 || dot == rest.size() - 1) return false;

    fname = rest.substr(0, dot);
    ext = toLowerStr(rest.substr(dot + 1));

    // Whitelist of allowed extensions
    if (!(ext == "txt" || ext == "html" || ext == "png" || ext == "jpg" || ext == "jpeg")) {
        return false;
    }

    relFile = string("uploads/") + rest; // relative to working dir
    return true;
}


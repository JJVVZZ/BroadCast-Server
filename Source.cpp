#include <boost/asio.hpp>     // Main ASIO library - all network operations
#include <iostream>           // Console output (cout, cerr)
#include <memory>             // Smart pointers (shared_ptr, enable_shared_from_this)
#include <string>             // String operations (std::string)
#include <vector>             // Client list storage
#include <algorithm>          // std::find (search in vector)
#include <thread>             // Multithreading

using namespace std;
namespace ba = boost::asio;
using tcp = ba::ip::tcp;

// ============================================================================
// SESSION CLASS - HANDLES ONE CLIENT
// ============================================================================
// Each connection gets its own Session object
// enable_shared_from_this - allows the object to manage its own lifetime
class Session : public enable_shared_from_this<Session>
{
    // ------------------------------------------------------------------------
    // PRIVATE FIELDS (session-specific data)
    // ------------------------------------------------------------------------
    tcp::socket socket_;            // Socket for communication with this client
    ba::streambuf read_buffer_;     // Incoming data buffer (accumulates read data)
    string write_buffer_;           // Outgoing data buffer (message queue)
    bool is_writing = false;        // Flag: is data being sent right now
    // Prevents launching 2 simultaneous sends

    string nickname = "Guest";      // Client nickname (default "Guest")
    // Can be changed with /nick command

// ------------------------------------------------------------------------
// STATIC FIELD (shared across all sessions)
// ------------------------------------------------------------------------
// static - means this field is ONE for ALL Session objects
// Stores all active clients (for message broadcasting)
    static vector<shared_ptr<Session>> all_clients;

public:
    // ------------------------------------------------------------------------
    // CONSTRUCTOR
    // ------------------------------------------------------------------------
    // explicit - prevents implicit type conversion
    // receives socket from accepted client and takes ownership (move)
    explicit Session(tcp::socket socket)
        : socket_(move(socket))     // initialize socket
    {
        // IMPORTANT: shared_from_this() cannot be called in constructor!
        // Because object is not fully created yet, shared_ptr doesn't exist
        // So we add client to list in start() method
    }

    // ------------------------------------------------------------------------
    // DESTRUCTOR - called when object is destroyed
    // ------------------------------------------------------------------------
    ~Session()
    {
        // Remove self from global client list
        auto it = find(all_clients.begin(), all_clients.end(), shared_from_this());
        if (it != all_clients.end())
        {
            all_clients.erase(it);   // remove from list
            cout << "Client disconnected (remaining: " << all_clients.size() << ")" << endl;

            // Notify everyone that client left the chat
            broadcast(nickname + " left the chat\n");
        }
    }

    // ------------------------------------------------------------------------
    // start() - starts the session (called after object creation)
    // ------------------------------------------------------------------------
    void start()
    {
        // Object is fully created now, we can get shared_ptr to self
        // and add to global list
        all_clients.push_back(shared_from_this());
        cout << "Client connected: " << socket_.remote_endpoint()
            << " (total clients: " << all_clients.size() << ")" << endl;

        // Send welcome message to new client
        do_write("Welcome to the chat! Your nickname: " + nickname + "\n"
            "Commands: /nick Name, /users, /exit\n");

        // Start reading messages from client
        do_read();
    }

private:
    // ------------------------------------------------------------------------
    // do_read() - asynchronous reading of data from client
    // ------------------------------------------------------------------------
    void do_read()
    {
        // shared_from_this() creates a smart pointer to self
        // Lambda captures self to prevent object deletion during read
        auto self = shared_from_this();

        // async_read_until - read asynchronously until '\n' (newline)
        // Accumulates data in read_buffer_ until newline is found
        ba::async_read_until(socket_, read_buffer_, '\n',
            [self](const boost::system::error_code& ec, size_t bytes)
            {
                // ec - error code (0 = success, otherwise error)
                // bytes - number of bytes read

                // --------------------------------------------------------------------
                // ERROR HANDLING
                // --------------------------------------------------------------------
                if (ec)
                {
                    // eof (end of file) - client closed connection
                    if (ec != ba::error::eof)
                        cerr << "Read error: " << ec.message() << "\n";
                    return;  // Exit - session ends
                }

                // --------------------------------------------------------------------
                // EXTRACT STRING FROM BUFFER
                // --------------------------------------------------------------------
                istream is(&self->read_buffer_);  // Create stream to read from buffer
                string line;
                getline(is, line);  // Read line from buffer
                // getline automatically removes read data from streambuf!

                // --------------------------------------------------------------------
                // REMOVE \r (for Windows clients)
                // --------------------------------------------------------------------
                // Windows clients often send "text\r\n"
                // Remove \r at the end if present
                if (!line.empty() && line.back() == '\r')
                    line.pop_back();

                // --------------------------------------------------------------------
                // EMPTY LINE - IGNORE AND CONTINUE READING
                // --------------------------------------------------------------------
                if (line.empty())
                {
                    self->do_read();
                    return;
                }

                // --------------------------------------------------------------------
                // LOG MESSAGE TO SERVER CONSOLE
                // --------------------------------------------------------------------
                cout << "[" << self->nickname << "] " << line << endl;

                // --------------------------------------------------------------------
                // COMMAND HANDLING
                // --------------------------------------------------------------------

                // COMMAND 1: /nick Name - change nickname
                if (line.size() >= 6 && line.substr(0, 6) == "/nick ")
                {
                    string new_nick = line.substr(6);  // take everything after "/nick "
                    if (!new_nick.empty())
                    {
                        string old = self->nickname;
                        self->nickname = new_nick;      // change nickname

                        // Confirm to client that nickname changed
                        self->do_write("Your nickname changed to: " + new_nick + "\n");

                        // Notify everyone that user changed nickname
                        self->broadcast(old + " is now " + new_nick + "\n");
                    }
                    else
                    {
                        self->do_write("Error: /nick requires a name\n");
                    }
                }

                // COMMAND 2: /users - list users in chat
                else if (line == "/users")
                {
                    string users = "Chat has " + to_string(all_clients.size()) + " users:\n";
                    for (const auto& c : all_clients)
                        users += "- " + c->nickname + "\n";
                    self->do_write(users);
                }

                // COMMAND 3: /exit or /quit - exit chat
                else if (line == "/exit" || line == "/quit")
                {
                    self->socket_.close();  // close socket
                    return;                  // exit without calling do_read()
                }

                // REGULAR MESSAGE - broadcast to everyone
                else
                {
                    self->broadcast(line + "\n");
                }

                // Continue reading next messages
                self->do_read();
            });
    }

    // ------------------------------------------------------------------------
    // do_write() - asynchronous data sending to client
    // ------------------------------------------------------------------------
    void do_write(const string& message)
    {
        auto self = shared_from_this();

        // --------------------------------------------------------------------
        // MESSAGE QUEUE LOGIC
        // --------------------------------------------------------------------
        // If sending is already in progress - add message to queue buffer
        // This prevents multiple simultaneous sends
        if (is_writing)
        {
            write_buffer_ += message;  // add to queue
            return;
        }

        // Start new send operation
        is_writing = true;
        write_buffer_ = message;       // put message in buffer

        // async_write - asynchronously send ALL data from buffer
        ba::async_write(socket_, ba::buffer(write_buffer_),
            [self](const boost::system::error_code& ec, size_t)
            {
                // Executes when data is FULLY sent
                self->is_writing = false;  // send completed

                if (ec)
                {
                    cerr << "Write error: " << ec.message() << "\n";
                    return;
                }

                // Clear send buffer
                self->write_buffer_.clear();

                // If there are more messages in queue (accumulated while sending)
                if (!self->write_buffer_.empty())
                {
                    // Send next message from queue
                    string next = move(self->write_buffer_);
                    self->do_write(next);
                }
                // If queue is empty - just exit, do_read() continues reading
            });
    }

    // ------------------------------------------------------------------------
    // broadcast() - send message to ALL clients
    // ------------------------------------------------------------------------
    void broadcast(const string& message)
    {
        // Format message: add sender's nickname
        string formatted = "[" + nickname + "] " + message;

        // Iterate through all clients
        for (const auto& client : all_clients)
        {
            // Don't send message to self (optional, can also send to self)
            if (client.get() != this)
            {
                client->do_write(formatted);  // send to each
            }
        }
    }
};

// ============================================================================
// STATIC FIELD INITIALIZATION
// ============================================================================
// Static fields must be defined outside the class
// This allocates memory for the global client list
vector<shared_ptr<Session>> Session::all_clients;

// ============================================================================
// SERVER CLASS - ACCEPTS NEW CLIENTS
// ============================================================================
class Server
{
    ba::io_context& io_;           // Reference to io_context (dispatcher)
    tcp::acceptor acceptor_;       // Acceptor - "door" that clients knock on

public:
    // ------------------------------------------------------------------------
    // CONSTRUCTOR
    // ------------------------------------------------------------------------
    Server(ba::io_context& io, short port)
        : io_(io),
        // acceptor initialization: listen on ALL IPv4 addresses on specified port
        acceptor_(io, tcp::endpoint(tcp::v4(), port))
    {
        do_accept();  // Start waiting for clients
    }

    // ------------------------------------------------------------------------
    // run() - starts server with specified number of threads
    // ------------------------------------------------------------------------
    void run(size_t thread_count = thread::hardware_concurrency())
    {
        // thread::hardware_concurrency() - number of CPU cores
        vector<thread> threads;

        // Create thread_count-1 additional threads
        // (one thread is already main, which will call io_.run())
        for (size_t i = 1; i < thread_count; ++i)
        {
            threads.emplace_back([&] { io_.run(); });
            // Each thread runs io_.run() - takes and executes handlers
        }

        // Main thread also runs io_.run()
        io_.run();

        // Wait for all additional threads to finish
        for (auto& t : threads)
            if (t.joinable()) t.join();
    }

private:
    // ------------------------------------------------------------------------
    // do_accept() - asynchronous waiting for new clients
    // ------------------------------------------------------------------------
    void do_accept()
    {
        // async_accept - asynchronously wait for connection
        acceptor_.async_accept(
            [this](const boost::system::error_code& ec, tcp::socket socket)
            {
                // This lambda executes when a NEW CLIENT connects

                if (!ec)  // If no error
                {
                    // Create new session for client and start it
                    // make_shared - creates smart pointer to Session
                    // move(socket) - pass socket to session
                    make_shared<Session>(move(socket))->start();
                }

                // Start waiting for next client again (recursion!)
                do_accept();
            });
    }
};

// ============================================================================
// MAIN FUNCTION - PROGRAM ENTRY POINT
// ============================================================================
int main()
{
    setlocale(LC_ALL, "Russian");  // Russian language support in console

    try
    {
        ba::io_context io;  // Create dispatcher (one for entire program)

        cout << "Starting chat server on port 1311...\n";

        Server server(io, 1311);  // Create server
        server.run(4);            // Run with 4 threads
    }
    catch (const exception& e)
    {
        cerr << "Critical error: " << e.what() << endl;
    }

    cout << "Server shutdown\n";
    return 0;
}
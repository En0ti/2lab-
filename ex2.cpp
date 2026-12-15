#include <utility>
#include <boost/asio.hpp>
#include <iostream>
#include <fstream>
#include <vector>
#include <string>
#include <memory>
#include <charconv>
#include <chrono>
#include <ctime>
#include <cassert>
#include <filesystem>
#include <optional>
using namespace std;
namespace asio = boost::asio;

struct Event {
    long long time;
    string line;
};

Event parse(const string& line) {
    auto end = line.find_first_of(" \t");
    if (end == string::npos) throw runtime_error("Missing message");
    long long time;
    auto r = from_chars(line.data(), line.data() + end, time);
    if (r.ec != errc{} || r.ptr != line.data() + end)
        throw runtime_error("Invalid timestamp");
    return {time, line};
}

class LogReader {
    ifstream file;
    vector<char> block;
    string pending;
    bool eof = false;
    optional<long long> previous;
public:
    string name;
    optional<Event> current;
    LogReader(string path, size_t size): file(path, ios::binary), block(size), name(path) {
        if (!file) throw runtime_error("Cannot open " + path);
    }
    size_t readBlock() {
        file.read(block.data(), block.size());
        size_t n = file.gcount();
        if (file.bad() || (file.fail() && !file.eof())) throw runtime_error("Read error");
        pending.append(block.data(), n);
        eof = file.eof();
        return n;
    }
    bool extract() {
        auto pos = pending.find('\n');
        if (pos == string::npos && !eof) return false;
        if (pending.empty()) { current.reset(); return true; }
        string line = pending.substr(0, pos);
        pending.erase(0, pos == string::npos ? pending.size() : pos + 1);
        if (!line.empty() && line.back() == '\r') line.pop_back();
        current = parse(line);
        if (previous && current->time < *previous) throw runtime_error("Unsorted file");
        previous = current->time;
        return true;
    }
};

class ReaderMode {
public:
    virtual void advance(vector<LogReader*>& readers) = 0;
    virtual ~ReaderMode() = default;
};

class SyncReader : public ReaderMode {
public:
    void advance(vector<LogReader*>& readers) override {
        for (auto r : readers) {
            try { while (!r->extract()) r->readBlock(); }
            catch (const exception& e) { throw runtime_error(r->name + ": " + e.what()); }
        }
    }
};

class AsyncReader : public ReaderMode {
    asio::thread_pool pool;
    asio::io_context io;
    size_t limit;
    asio::awaitable<void> next(LogReader& r) {
        while (!r.extract()) {
            auto result = co_await asio::co_spawn(pool, [&r]() -> asio::awaitable<size_t> {
                co_return r.readBlock();
            }, asio::use_awaitable);
            cout << "Read completed: " << r.name << " (" << result << " bytes)\n";
        }
    }
public:
    explicit AsyncReader(size_t n): pool(n), limit(n) {}
    void advance(vector<LogReader*>& readers) override {
        for (size_t i = 0; i < readers.size(); i += limit) {
            exception_ptr error;
            io.restart();
            for (size_t j = i; j < readers.size() && j-i < limit; ++j) {
                auto r = readers[j];
                asio::co_spawn(io, next(*r), [&, r](exception_ptr e) {
                    if (e && !error) {
                        try { rethrow_exception(e); }
                        catch (const exception& ex) { error = make_exception_ptr(runtime_error(r->name + ": " + ex.what())); }
                    }
                });
            }
            io.run();
            if (error) rethrow_exception(error);
        }
    }
};

class LogMerger {
public:
    size_t merge(const vector<string>& paths, const string& output, size_t block, ReaderMode& mode) {
        vector<unique_ptr<LogReader>> readers;
        vector<LogReader*> active;
        for (auto& path : paths) {
            if (filesystem::weakly_canonical(path) == filesystem::weakly_canonical(output) ||
                (filesystem::exists(output) && filesystem::equivalent(path, output)))
                throw runtime_error("Output equals input");
            readers.push_back(make_unique<LogReader>(path, block));
            active.push_back(readers.back().get());
        }
        ofstream out(output);
        if (!out) throw runtime_error("Cannot open output");
        mode.advance(active);
        size_t count = 0;
        while (true) {
            LogReader* best = nullptr;
            for (auto& r : readers)
                if (r->current && (!best || r->current->time < best->current->time)) best = r.get();
            if (!best) break;
            out << best->current->line << '\n';
            if (!out) throw runtime_error("Write error");
            ++count;
            vector<LogReader*> one{best};
            mode.advance(one);
        }
        out.close();
        if (!out) throw runtime_error("Write error");
        return count;
    }
};

int main() {
    assert(parse("12 hello").time == 12);
    bool rejected = false;
    try { parse("abc hello"); } catch (...) { rejected = true; }
    assert(rejected);
    try {
        int n, mode, threads = 1;
        size_t block;
        string output;
        cout << "Number of input files: ";
        if (!(cin >> n) || n <= 0) throw runtime_error("Invalid count");
        vector<string> paths(n);
        for (auto& p : paths) { cout << "Input file: "; getline(cin >> ws, p); }
        cout << "Output file: "; getline(cin >> ws, output);
        cout << "Block size (bytes): ";
        long long size;
        if (!(cin >> size) || size <= 0) throw runtime_error("Invalid block size");
        block = size;
        cout << "Mode (1 - sync, 2 - async): ";
        if (!(cin >> mode) || (mode != 1 && mode != 2)) throw runtime_error("Invalid mode");
        unique_ptr<ReaderMode> reader;
        if (mode == 2) {
            cout << "Maximum concurrent operations: ";
            if (!(cin >> threads) || threads <= 0) throw runtime_error("Invalid limit");
            reader = make_unique<AsyncReader>(threads);
        } else reader = make_unique<SyncReader>();
        auto start = chrono::steady_clock::now();
        auto now = chrono::system_clock::to_time_t(chrono::system_clock::now());
        cout << "Start: " << ctime(&now);
        size_t count = LogMerger().merge(paths, output, block, *reader);
        now = chrono::system_clock::to_time_t(chrono::system_clock::now());
        cout << "End: " << ctime(&now);
        cout << "Elapsed: " << chrono::duration<double>(chrono::steady_clock::now()-start).count() << " s\nEvents: " << count << '\n';
    } catch (const exception& e) { cerr << e.what() << '\n'; return 1; }
}

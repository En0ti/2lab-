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
#include <future>
#include <mutex>
#include <sstream>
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

struct Block {
    string data;
    bool eof;
};

class LogReader {
    ifstream file;
    size_t blockSize;
    string pending;
    size_t pos = 0;
    bool eof = false;
    optional<long long> previous;
public:
    string name;
    optional<Event> current;
    future<Block> nextBlock;
    LogReader(string path, size_t size): file(path, ios::binary), blockSize(size), name(path) {
        if (!file) throw runtime_error("Cannot open " + path);
    }
    Block readBlock() {
        string data(blockSize, '\0');
        file.read(data.data(), data.size());
        data.resize(file.gcount());
        if (file.bad() || (file.fail() && !file.eof())) throw runtime_error(name + ": Read error");
        return {move(data), file.eof()};
    }
    void accept(Block block) {
        pending.erase(0, pos);
        pos = 0;
        pending += block.data;
        eof = block.eof;
    }
    bool finished() const { return eof; }
    bool extract() {
        auto end = pending.find('\n', pos);
        if (end == string::npos && !eof) return false;
        if (pos == pending.size()) { current.reset(); return true; }
        string line = pending.substr(pos, end == string::npos ? end : end - pos);
        pos = end == string::npos ? pending.size() : end + 1;
        if (!line.empty() && line.back() == '\r') line.pop_back();
        try {
            current = parse(line);
            if (previous && current->time < *previous) throw runtime_error("Unsorted file");
            previous = current->time;
        } catch (const exception& e) { throw runtime_error(name + ": " + e.what()); }
        return true;
    }
};

class ReaderMode {
public:
    virtual void start(vector<LogReader*>& readers) = 0;
    virtual void advance(LogReader& reader) = 0;
    virtual void finish() {}
    virtual void report() {}
    virtual ~ReaderMode() = default;
};

class SyncReader : public ReaderMode {
public:
    void start(vector<LogReader*>& readers) override {
        for (auto r : readers) advance(*r);
    }
    void advance(LogReader& r) override {
        while (!r.extract()) r.accept(r.readBlock());
    }
};

class AsyncReader : public ReaderMode {
    asio::thread_pool pool;
    mutex guard;
    vector<pair<string, size_t>> completed;
    void schedule(LogReader& r) {
        r.nextBlock = asio::co_spawn(pool, [this, &r]() -> asio::awaitable<Block> {
            Block block = r.readBlock();
            {
                lock_guard<mutex> lock(guard);
                completed.emplace_back(r.name, block.data.size());
            }
            co_return move(block);
        }, asio::use_future);
    }
public:
    explicit AsyncReader(size_t n): pool(n) {}
    void start(vector<LogReader*>& readers) override {
        for (auto r : readers) schedule(*r);
        for (auto r : readers) advance(*r);
    }
    void advance(LogReader& r) override {
        while (!r.extract()) {
            r.accept(r.nextBlock.get());
            if (!r.finished()) schedule(r);
        }
    }
    void finish() override { pool.join(); }
    void report() override {
        ofstream log("read_completion.log");
        for (auto& [name, bytes] : completed) log << name << " " << bytes << " bytes\n";
        if (!log) throw runtime_error("Cannot write completion log");
        cout << "Read operations: " << completed.size() << '\n';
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
        try {
        mode.start(active);
        size_t count = 0;
        while (true) {
            LogReader* best = nullptr;
            for (auto& r : readers)
                if (r->current && (!best || r->current->time < best->current->time)) best = r.get();
            if (!best) break;
            out << best->current->line << '\n';
            if (!out) throw runtime_error("Write error");
            ++count;
            mode.advance(*best);
        }
        out.close();
        if (!out) throw runtime_error("Write error");
        mode.finish();
        return count;
        } catch (...) { mode.finish(); throw; }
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
        reader->report();
    } catch (const exception& e) { cerr << e.what() << '\n'; return 1; }
}

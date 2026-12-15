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
#include <algorithm>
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
    mutex guard;
    vector<pair<string, size_t>> completed;
    asio::thread_pool pool;
    void schedule(LogReader& r) {
        r.nextBlock = asio::co_spawn(pool, [this, &r]() -> asio::awaitable<Block> {
            co_await asio::post(asio::use_awaitable);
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
void addInputs(vector<string>& paths, const string& path) {
    if (filesystem::is_directory(path)) {
        vector<string> files;

        for (const auto& entry : filesystem::directory_iterator(path)) {
            if (entry.is_regular_file() && entry.path().extension() == ".txt")
                files.push_back(entry.path().string());
        }

        sort(files.begin(), files.end());

        if (files.empty())
            throw runtime_error("No log files in " + path);

        paths.insert(paths.end(), files.begin(), files.end());
    } else {
        paths.push_back(path);
    }
}

int main(int argc, char** argv) {
    try {
        vector<string> paths;
        string output;
        long long size = 0;
        int mode = 0, threads = 1;
        auto number = [](const string& value) {
            size_t end;
            long long n = stoll(value, &end);
            if (end != value.size() || n <= 0) throw runtime_error("Invalid number: " + value);
            return n;
        };
        if (argc == 1) {
            ifstream config("config2.ini");
            if (!config) throw runtime_error("Cannot open config2.ini");
            string line;
            while (getline(config, line)) {
                if (!line.empty() && line.back() == '\r') line.pop_back();
                if (line.empty() || line[0] == '#') continue;
                auto pos = line.find('=');
                if (pos == string::npos) throw runtime_error("Invalid configuration");
                string key = line.substr(0, pos), value = line.substr(pos + 1);
                if (key == "input" || key == "input_dir")
                    addInputs(paths, value);
                else if (key == "output") output = value;
                else if (key == "block_size") size = number(value);
                else if (key == "mode") { auto n = number(value); if (n > 2) throw runtime_error("Invalid mode"); mode = n; }
                else if (key == "concurrency") { auto n = number(value); if (n > 1024) throw runtime_error("Too many workers"); threads = n; }
                else throw runtime_error("Unknown key: " + key);
            }
        } else {
            if (argc < 6) throw runtime_error("Usage: ex2 output block_size mode concurrency input...");
            output = argv[1]; size = number(argv[2]);
            auto m = number(argv[3]), t = number(argv[4]);
            if (m > 2 || t > 1024) throw runtime_error("Invalid mode or concurrency");
            mode = m; threads = t;
            for (int i = 5; i < argc; ++i) addInputs(paths, argv[i]);
        }
        if (paths.empty() || output.empty() || size <= 0 || mode < 1 || mode > 2)
            throw runtime_error("Incomplete configuration");
        size_t block = size;
        unique_ptr<ReaderMode> reader;
        if (mode == 2) reader = make_unique<AsyncReader>(threads);
        else reader = make_unique<SyncReader>();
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

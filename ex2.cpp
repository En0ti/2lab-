#include <utility>
#include <algorithm>
#include <queue>
#include <deque>
#include <thread>
#include <functional>
#include <limits>
#include <cstdint>
#include <boost/asio.hpp>
#ifdef _WIN32
#include <boost/asio/windows/random_access_handle.hpp>
#endif
#include <iostream>
#include <fstream>
#include <vector>
#include <string>
#include <string_view>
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
    string_view line; // Valid until the next advance of this reader.
};

Event parse(string_view line) {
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
    string partial; // Only records spanning blocks need a separate copy.
    size_t pos = 0;
    bool eof = false;
    optional<long long> previous;
public:
    string name;
    size_t index = 0;
    size_t capacity() const { return blockSize; }
    optional<Event> current;
#ifdef _WIN32
    optional<Block> ready;
    exception_ptr error;
#else
    future<Block> nextBlock;
#endif
    LogReader(string path, size_t size): blockSize(size), name(move(path)) {}
    void open() {
        file.open(name, ios::binary);
        if (!file) throw runtime_error("Cannot open " + name);
    }
    Block readBlock() {
        string data(blockSize, '\0');
        file.read(data.data(), data.size());
        data.resize(file.gcount());
        if (file.bad() || (file.fail() && !file.eof())) throw runtime_error(name + ": Read error");
        return {move(data), file.eof()};
    }
    void accept(Block block) {
        pending = move(block.data);
        pos = 0;
        eof = block.eof;
    }
    bool finished() const { return eof; }
    bool extract() {
        if (current) {
            current.reset();
            partial.clear();
        }
        auto end = pending.find('\n', pos);
        if (end == string::npos && !eof) {
            partial.append(pending, pos, string::npos);
            return false;
        }
        if (pos == pending.size() && partial.empty()) return true;
        auto line = string_view(pending).substr(pos, end == string::npos ? end : end - pos);
        pos = end == string::npos ? pending.size() : end + 1;
        if (!partial.empty()) {
            partial += line;
            line = partial;
        }
        if (!line.empty() && line.back() == '\r') line.remove_suffix(1);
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
    virtual void write(ofstream& out, string& buffer) {
        out.write(buffer.data(), buffer.size());
        if (!out) throw runtime_error("Write error");
        buffer.clear();
    }
    virtual void finish() {}
    virtual void report() {}
    virtual ~ReaderMode() = default;
};

class SyncReader : public ReaderMode {
public:
    void start(vector<LogReader*>& readers) override {
        for (auto r : readers) { r->open(); advance(*r); }
    }
    void advance(LogReader& r) override {
        while (!r.extract()) r.accept(r.readBlock());
    }
};

class AsyncReader : public ReaderMode {
#ifdef _WIN32
    asio::io_context io;
    // Only the merge thread runs io, so the queue needs no mutex.
    using Handle = asio::windows::random_access_handle;
    vector<unique_ptr<Handle>> handles;
    vector<uint64_t> offsets;
    deque<function<void()>> pending;
    size_t limit, active = 0;
#else
    mutex guard;
    asio::thread_pool pool;
#endif
    vector<pair<size_t, size_t>> completed;
    vector<string> names;
    double waitSeconds = 0;
    asio::thread_pool writer{1};
    string writing;
    future<void> written;
#ifdef _WIN32
    void pump() {
        while (active < limit && !pending.empty()) {
            auto job = move(pending.front());
            pending.pop_front();
            ++active;
            job();
        }
    }
    asio::awaitable<Block> read(LogReader& r) {
        string data(r.capacity(), '\0');
        boost::system::error_code ec;
        auto& offset = offsets[r.index];
        size_t n = co_await asio::async_read_at(*handles[r.index], offset,
            asio::buffer(data), asio::redirect_error(asio::use_awaitable, ec));
        if (ec && ec != asio::error::eof)
            throw boost::system::system_error(ec);
        offset += n;
        data.resize(n);
        completed.emplace_back(r.index, n);
        co_return Block{move(data), ec == asio::error::eof || n == 0};
    }
#endif
    void schedule(LogReader& r) {
#ifdef _WIN32
        pending.emplace_back([this, &r] {
            asio::co_spawn(io, read(r), [this, &r](exception_ptr e, Block block) {
                r.error = e;
                r.ready.emplace(move(block));
                --active;
                pump();
            });
        });
        pump();
        // Start queued coroutines without waiting for the next block boundary.
        if (io.stopped()) io.restart();
        io.poll_one();
#else
        r.nextBlock = asio::co_spawn(pool, [this, &r]() -> asio::awaitable<Block> {
            Block block = r.readBlock();
            {
                lock_guard<mutex> lock(guard);
                completed.emplace_back(r.index, block.data.size());
            }
            co_return move(block);
        }, asio::use_future);
#endif
    }
public:
    explicit AsyncReader(size_t n)
#ifdef _WIN32
        : limit(n) {}
#else
        : pool(n) {}
#endif
    void start(vector<LogReader*>& readers) override {
        for (auto r : readers) {
            names.push_back(r->name);
#ifdef _WIN32
            auto handle = make_unique<Handle>(io);
            HANDLE h = CreateFileW(filesystem::path(r->name).wstring().c_str(), GENERIC_READ,
                FILE_SHARE_READ, nullptr, OPEN_EXISTING, FILE_FLAG_OVERLAPPED, nullptr);
            if (h == INVALID_HANDLE_VALUE) throw runtime_error("Cannot open async: " + r->name);
            boost::system::error_code ec;
            handle->assign(h, ec);
            if (ec) { CloseHandle(h); throw boost::system::system_error(ec); }
            handles.push_back(move(handle));
            offsets.push_back(0);
#else
            r->open();
#endif
        }
        for (auto r : readers) schedule(*r);
        for (auto r : readers) advance(*r);
    }
    void advance(LogReader& r) override {
        while (!r.extract()) {
            auto start = chrono::steady_clock::now();
#ifdef _WIN32
            while (!r.ready) {
                if (io.stopped()) io.restart();
                if (!io.run_one()) throw runtime_error("Missing read operation");
            }
            if (r.error) rethrow_exception(r.error);
            Block block = move(*r.ready);
            r.ready.reset();
#else
            Block block = r.nextBlock.get();
#endif
            waitSeconds += chrono::duration<double>(chrono::steady_clock::now()-start).count();
            r.accept(move(block));
            if (!r.finished()) schedule(r);
        }
    }
    void write(ofstream& out, string& buffer) override {
        // At most one buffer is being written while the merger fills the other.
        if (written.valid()) written.get();
        writing.swap(buffer);
        written = asio::post(writer, asio::use_future([this, &out] {
            ReaderMode::write(out, writing);
        }));
    }
    void finish() override {
#ifdef _WIN32
        if (io.stopped()) io.restart();
        io.run();
#else
        pool.join();
#endif
        if (written.valid()) written.get();
    }
    void report() override {
        ofstream log("read_completion.log");
        for (auto& [index, bytes] : completed) log << names[index] << " " << bytes << " bytes\n";
        if (!log) throw runtime_error("Cannot write completion log");
        cout << "Read operations: " << completed.size() << '\n';
        cout << "Read wait: " << waitSeconds << " s\n";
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
            readers.back()->index = active.size();
            active.push_back(readers.back().get());
        }
        ofstream out(output, ios::binary);
        if (!out) throw runtime_error("Cannot open output");
        size_t count = 0;
        try {
            mode.start(active);
            auto compare = [](LogReader* a, LogReader* b) {
                if (a->current->time != b->current->time) return a->current->time > b->current->time;
                return a->index > b->index;
            };
            priority_queue<LogReader*, vector<LogReader*>, decltype(compare)> queue(compare);
            for (auto r : active) if (r->current) queue.push(r);
            string buffer;
            buffer.reserve(1024 * 1024);
            while (!queue.empty()) {
                auto best = queue.top();
                queue.pop();
                buffer += best->current->line;
#ifdef _WIN32
                buffer += "\r\n";
#else
                buffer += '\n';
#endif
                if (buffer.size() >= 1024 * 1024) {
                    mode.write(out, buffer);
                }
                ++count;
                mode.advance(*best);
                if (best->current) queue.push(best);
            }
            if (!buffer.empty()) mode.write(out, buffer);
        } catch (...) { mode.finish(); throw; }
        mode.finish();
        out.close();
        if (!out) throw runtime_error("Write error");
        return count;
    }
};

void addInputs(vector<string>& paths, const string& path) {
    if (!filesystem::is_directory(path)) { paths.push_back(path); return; }
    vector<string> files;
    for (const auto& entry : filesystem::directory_iterator(path))
        if (entry.is_regular_file() && entry.path().extension() == ".txt")
            files.push_back(entry.path().string());
    sort(files.begin(), files.end());
    if (files.empty()) throw runtime_error("No log files in " + path);
    paths.insert(paths.end(), files.begin(), files.end());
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
                if (key == "input" || key == "input_dir") addInputs(paths, value);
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
        if (paths.empty() || output.empty() || size <= 0 || mode < 1 || mode > 2 || size > numeric_limits<int>::max())
            throw runtime_error("Incomplete or invalid configuration");
        if (mode == 2) {
            auto log = filesystem::weakly_canonical("read_completion.log");
            if (filesystem::weakly_canonical(output) == log) throw runtime_error("Output equals completion log");
            for (auto& path : paths) if (filesystem::weakly_canonical(path) == log) throw runtime_error("Input equals completion log");
        }
        auto start = chrono::steady_clock::now();
        auto now = chrono::system_clock::to_time_t(chrono::system_clock::now());
        unique_ptr<ReaderMode> reader;
        if (mode == 2) reader = make_unique<AsyncReader>(threads);
        else reader = make_unique<SyncReader>();
        size_t count = LogMerger().merge(paths, output, size, *reader);
        auto elapsed = chrono::duration<double>(chrono::steady_clock::now()-start).count();
        auto end = chrono::system_clock::to_time_t(chrono::system_clock::now());
        cout << "Start: " << ctime(&now);
        cout << "End: " << ctime(&end);
        cout << "Elapsed: " << elapsed << " s\nEvents: " << count << '\n';
        reader->report();
    } catch (const exception& e) { cerr << e.what() << '\n'; return 1; }
}

#include <iostream>
#include <fstream>
#include <vector>
#include <string>
#include <cmath>
#include <thread>
#include <mutex>
#include <chrono>
#include <ctime>
#include <algorithm>
#include <cassert>
#include <cstdint>
#include <stdexcept>
#include <sstream>
#include <limits>
#include <memory>
#include <array>
#include <cstdlib>
#include <charconv>
#include <iomanip>
#include <filesystem>
#include <map>

using namespace std;
const double PI = 3.141592653589793;


class Note {
private:
    int midi;
    int start;
    int duration;
    double volume;

public:
    int startMs() const { return start; }
    int durationMs() const { return duration; }
    double amplitude() const { return volume; }

    Note(int n, int s, int d, double v)
        : midi(n), start(s), duration(d), volume(v) {
        if (n < 0 || n > 127 || s < 0 || d < 0 ||
            !isfinite(v) || v < 0 || v > 1)
            throw invalid_argument("Invalid note");
    }

    double frequency() const {
        return 440 * pow(2.0, (midi - 69) / 12.0);
    }
};

vector<Note> loadNotes(const string& path) {
    ifstream file(path);
    if (!file) throw runtime_error("Cannot open notes file");
    vector<Note> notes;
    string line;
    while (getline(file, line)) {
        if (line.find_first_not_of(" \t\r") == string::npos) continue;
        istringstream input(line);
        int n, s, d;
        double v;
        string extra;
        if (!(input >> n >> s >> d >> v) || input >> extra)
            throw runtime_error("Invalid note format");
        notes.emplace_back(n, s, d, v);
    }
    if (file.bad()) throw runtime_error("Read error");
    return notes;
}


class Instrument {
protected:
    double harmonic(double f, double t, int rate, int k) const {
        return f * k < rate / 2.0 ? sin(2 * PI * f * k * t) : 0;
    }
    double envelope(double t, double d, double attack, double release) const {
        return max(0.0, min({1.0, t / attack, (d - t) / release}));
    }
public:
    virtual ~Instrument() = default;
    virtual double sound(double f, double t, double d, int rate) const = 0;
};

class Sine : public Instrument {
public:
    double sound(double f, double t, double d, int rate) const override {
        return sin(2 * PI * f * t);
    }
};

class Hybrid : public Instrument {
public:
    double sound(double f, double t, double d, int rate) const override {
        double bass = clamp((180.0 - f) / 140.0, 0.0, 1.0);
        double attack = exp(-12 * t);
        double body = 0.38 + 0.62 * exp(-2.2 * t);
        double tone = 0.58 * harmonic(f,t,rate,1)
            + (0.13 + 0.10 * attack) * harmonic(f,t,rate,2)
            + (0.08 + 0.08 * attack) * harmonic(f,t,rate,3)
            + 0.06 * attack * harmonic(f,t,rate,4)
            + 0.04 * attack * harmonic(f,t,rate,5);
        double warmth = harmonic(f,t,rate,1);
        return envelope(t,d,min(0.006,d/3 + 0.00001),min(0.065,d/3 + 0.00001))
            * body * ((1 - 0.45 * bass) * tone + 0.45 * bass * warmth);
    }
};

class Reverb {
public:
    static vector<int64_t> apply(const vector<int64_t>& input, int rate) {
        vector<int64_t> result = input;
        const double delays[] = {0.037, 0.071, 0.113, 0.173, 0.251};
        const double gains[] = {0.13, 0.10, 0.075, 0.045, 0.025};
        for (int k = 0; k < 5; ++k) {
            size_t delay = max<size_t>(1, size_t(rate * delays[k]));
            for (size_t i = delay; i < input.size(); ++i)
                result[i] += static_cast<int64_t>(input[i-delay] * gains[k]);
        }
        size_t fade = min(result.size(), size_t(rate * 0.035));
        for (size_t i = 0; i < fade; ++i)
            result[result.size()-1-i] = static_cast<int64_t>(result[result.size()-1-i] * double(i) / fade);
        return result;
    }
};

class Generator {
protected:
    void process(const vector<Note>& notes, int rate,
                 vector<int64_t>& buffer, size_t first, size_t step,
                 const Instrument& instrument, array<mutex, 256>* guard = nullptr) const {
        for (size_t i = first; i < notes.size(); i += step) {
            const Note& n = notes[i];
            size_t begin = int64_t(n.startMs()) * rate / 1000;
            size_t end = (int64_t(n.startMs()) + n.durationMs()) * rate / 1000;
            double f = n.frequency();
            const size_t blockSize = 1024;
            int64_t values[blockSize];
            for (size_t pos = begin; pos < end;) {
                size_t length = min(end - pos, blockSize - pos % blockSize);
                for (size_t k = 0; k < length; ++k) {
                    double t = double(pos + k - begin) / rate;
                    values[k] = 32767 * n.amplitude() * instrument.sound(f, t, double(end - begin - 1) / rate, rate);
                }
                if (guard) {
                    lock_guard<mutex> lock((*guard)[(pos / blockSize) % guard->size()]);
                    for (size_t k = 0; k < length; ++k)
                        buffer[pos + k] += values[k];
                } else {
                    for (size_t k = 0; k < length; ++k)
                        buffer[pos + k] += values[k];
                }
                pos += length;
            }
        }
    }

    void parallel(const vector<Note>& notes, int rate,
                  vector<int64_t>& buffer, int count, const Instrument& instrument, array<mutex, 256>* guard) const {
        if (count <= 0) throw invalid_argument("Invalid thread count");
        vector<thread> threads;
        vector<pair<chrono::steady_clock::time_point, chrono::steady_clock::time_point>> intervals(count);
        auto origin = chrono::steady_clock::now();
        try {
            for (int i = 0; i < count; ++i) {
                threads.emplace_back([&, i]() {
                    intervals[i].first = chrono::steady_clock::now();
                    process(notes, rate, buffer, i, count, instrument, guard);
                    intervals[i].second = chrono::steady_clock::now();
                });
            }
        } catch (...) {
            for (thread& t : threads) t.join();
            throw;
        }
        for (thread& t : threads) t.join();
        if (getenv("SYNTH_TRACE")) {
            for (int i = 0; i < count; ++i)
                cout << "Worker " << i << ": "
                     << chrono::duration<double>(intervals[i].first - origin).count() << " - "
                     << chrono::duration<double>(intervals[i].second - origin).count() << " s\n";
        }
    }

public:
    virtual ~Generator() = default;
    virtual void generate(const vector<Note>& notes, int rate,
                          vector<int64_t>& buffer, int count, const Instrument& instrument) const = 0;
};

class SingleThread : public Generator {
public:
    void generate(const vector<Note>& notes, int rate,
                  vector<int64_t>& buffer, int count, const Instrument& instrument) const override {
        process(notes, rate, buffer, 0, 1, instrument);
    }
};

class UnsafeThread : public Generator {
public:
    void generate(const vector<Note>& notes, int rate,
                  vector<int64_t>& buffer, int count, const Instrument& instrument) const override {

        parallel(notes, rate, buffer, count, instrument, nullptr);
    }
};

class SafeThread : public Generator {
public:
    void generate(const vector<Note>& notes, int rate,
                  vector<int64_t>& buffer, int count, const Instrument& instrument) const override {
        array<mutex, 256> guard;
        parallel(notes, rate, buffer, count, instrument, &guard);
    }
};


class Synthesizer {
private:
    vector<Note> notes_;
    int rate_;
    vector<int64_t> buffer_;

public:
    Synthesizer(const vector<Note>& notes, int rate)
        : notes_(notes), rate_(rate) {
        if (rate <= 0 || uint64_t(rate) * 2 > UINT32_MAX)
            throw invalid_argument("Invalid sample rate");
        if (notes.size() > uint64_t(INT64_MAX) / 32767)
            throw invalid_argument("Too many notes");
        int64_t end = 0;
        for (const Note& n : notes_)
            end = max(end, int64_t(n.startMs()) + n.durationMs());
        if (uint64_t(end * rate / 1000) > (UINT32_MAX - 36) / 2)
            throw invalid_argument("WAV is too large");
        buffer_.resize(end * rate / 1000);
    }

    void generate(const Generator& generator, int count, const Instrument& instrument = Sine()) {
        if (count <= 0) throw invalid_argument("Invalid thread count");
        fill(buffer_.begin(), buffer_.end(), 0);
        generator.generate(notes_, rate_, buffer_, count, instrument);
    }

    const vector<int64_t>& samples() const { return buffer_; }
    double duration() const { return double(buffer_.size()) / rate_; }
    int64_t peak() const {
        int64_t result = 0;
        for (int64_t v : buffer_) result = max(result, v < 0 ? -v : v);
        return result;
    }
};


class WavWriter {
private:
    static void writeNumber(ofstream& file, uint32_t value, int bytes) {
        for (int i = 0; i < bytes; ++i)
            file.put(static_cast<char>((value >> (8 * i)) & 255));
    }

public:
    static void save(const string& path, const vector<int64_t>& samples, int rate, bool normalize = false) {
        double factor = 1.0;
        if (normalize) {
            int64_t peak = 0;
            for (int64_t v : samples) peak = max(peak, v < 0 ? -v : v);
            if (peak > 32767) factor = 32767.0 / peak;
        }
        ofstream file(path, ios::binary);
        if (!file) throw runtime_error("Cannot create WAV");
        uint32_t size = samples.size() * 2;
        file.write("RIFF", 4);
        writeNumber(file, 36 + size, 4);
        file.write("WAVEfmt ", 8);
        writeNumber(file, 16, 4);
        writeNumber(file, 1, 2);
        writeNumber(file, 1, 2);
        writeNumber(file, rate, 4);
        writeNumber(file, uint32_t(rate) * 2, 4);
        writeNumber(file, 2, 2);
        writeNumber(file, 16, 2);
        file.write("data", 4);
        writeNumber(file, size, 4);
        for (int64_t v : samples) {
            if (factor < 1.0) v = static_cast<int64_t>(round(v * factor));
            v = clamp(v, int64_t(-32768), int64_t(32767));
            writeNumber(file, static_cast<uint16_t>(v), 2);
        }
        file.close();
        if (!file) throw runtime_error("WAV write error");
    }

};


void runTests() {
    Note n(69, 0, 100, 1);
    assert(abs(n.frequency() - 440) < 0.000001);
    Synthesizer one({n}, 8000);
    one.generate(SingleThread(), 1, Sine());
    assert(one.samples().size() == 800);
    assert(one.samples()[0] == 0);
    assert(one.peak() > 32000);
    Synthesizer two({n, n}, 8000);
    two.generate(SingleThread(), 1, Sine());
    auto expected = two.samples();
    for (size_t i = 0; i < expected.size(); ++i)
        assert(expected[i] == 2 * one.samples()[i]);
    two.generate(SafeThread(), 2, Sine());
    assert(two.samples() == expected);
    Synthesizer silence({Note(69, 10, 10, 0)}, 1000);
    silence.generate(SingleThread(), 1);
    assert(silence.samples().size() == 20 && silence.peak() == 0);
    two.generate(SingleThread(), 1);
    auto reference = two.samples();
    assert(reference.front() == 0);
    assert(two.peak() > 0);
    two.generate(SafeThread(), 2);
    assert(two.samples() == reference);
    Synthesizer blocks({Note(69, 0, 500, 0.5), Note(72, 17, 450, 0.7)}, 8000);
    Sine sine;
    Hybrid hybrid;
    for (const Instrument* instrument : vector<const Instrument*>{&sine, &hybrid}) {
        blocks.generate(SingleThread(), 1, *instrument);
        auto expectedBlocks = blocks.samples();
        for (int count : {2, 4, 8}) {
            blocks.generate(SafeThread(), count, *instrument);
            assert(blocks.samples() == expectedBlocks);
        }
    }
    Synthesizer empty({}, 8000);
    empty.generate(SafeThread(), 8);
    assert(empty.samples().empty());
    Synthesizer overlap({Note(69, 0, 1000, 1), Note(69, 0, 1000, 1), Note(72, 127, 900, 0.7)}, 44100);
    overlap.generate(SingleThread(), 1);
    auto exact = overlap.samples();
    for (int workers : {2, 4, 8}) {
        overlap.generate(SafeThread(), workers);
        assert(overlap.samples() == exact);
    }
    cout << "[OK] All tests passed!\n";
}


int parseInt(const string& value) {
    int result;
    auto parsed = from_chars(value.data(), value.data() + value.size(), result);
    if (parsed.ec != errc() || parsed.ptr != value.data() + value.size())
        throw invalid_argument("Invalid integer: " + value);
    return result;
}

string trim(const string& s) {
    auto first = s.find_first_not_of(" \t\r\n");
    if (first == string::npos) return "";
    return s.substr(first, s.find_last_not_of(" \t\r\n") - first + 1);
}

vector<string> loadConfig(const string& path) {
    ifstream file(path);
    if (!file) throw runtime_error("Cannot open config: " + path);
    map<string, string> values;
    string line;
    while (getline(file, line)) {
        line = trim(line);
        if (line.empty() || line[0] == '#' || line[0] == ';') continue;
        auto p = line.find('=');
        if (p == string::npos) throw invalid_argument("Invalid config line: " + line);
        auto key = trim(line.substr(0, p));
        auto value = trim(line.substr(p + 1));
        if (value.empty() || !values.emplace(key, value).second)
            throw invalid_argument("Invalid or duplicate config key: " + key);
    }
    vector<string> keys{"input", "output", "sample_rate", "mode", "threads", "sound", "normalize"};
    for (const auto& entry : values)
        if (find(keys.begin(), keys.end(), entry.first) == keys.end())
            throw invalid_argument("Unknown config key: " + entry.first);
    vector<string> args;
    for (const auto& key : keys) {
        if (values.count(key)) args.push_back(values.at(key));
        else if (key == "sound") args.push_back("1");
        else if (key == "normalize") args.push_back("0");
        else throw invalid_argument("Missing config key: " + key);
    }
    return args;
}

int main(int argc, char* argv[]) {
    try {
        if (argc == 2 && string(argv[1]) == "--test") {
            runTests();
            return 0;
        }
        if (argc == 2 && string(argv[1]) == "--help") {
            cout << "ex1 (reads config.ini) or ex1 --config FILE\n"
                 << "ex1 INPUT OUTPUT RATE MODE THREADS [SOUND] [NORMALIZE]\n"
                 << "MODE: 1 single, 2 unsafe, 3 mutex; SOUND: 1 sine (default), 2 hybrid\n"
                 << "NORMALIZE: 0 (default), 1; ex1 --test\n";
            return 0;
        }
        auto start = chrono::steady_clock::now();
        time_t startTime = time(nullptr);
        vector<string> args;
        if (argc == 1) args = loadConfig("config.ini");
        else if (argc == 3 && string(argv[1]) == "--config") args = loadConfig(argv[2]);
        else {
            if (argc < 6 || argc > 8) throw invalid_argument("Use ex1 --help");
            for (int i = 1; i < argc; ++i) args.emplace_back(argv[i]);
        }
        string input = args[0], output = args[1];
        int rate = parseInt(args[2]), mode = parseInt(args[3]), count = parseInt(args[4]);
        int soundMode = args.size() >= 6 ? parseInt(args[5]) : 1;
        int normalize = args.size() >= 7 ? parseInt(args[6]) : 0;
        if (rate <= 0 || mode < 1 || mode > 3 || count <= 0 || (mode == 1 && count != 1)
            || soundMode < 1 || soundMode > 2 || normalize < 0 || normalize > 1)
            throw invalid_argument("Invalid configuration");
        if (filesystem::exists(output) && filesystem::equivalent(input, output))
            throw invalid_argument("Input and output must differ");
        cout << setprecision(10);
        auto notes = loadNotes(input);
        Synthesizer synth(notes, rate);
        unique_ptr<Generator> generator;
        if (mode == 1) generator = make_unique<SingleThread>();
        else if (mode == 2) generator = make_unique<UnsafeThread>();
        else if (mode == 3) generator = make_unique<SafeThread>();
        else throw invalid_argument("Invalid mode");
        Sine sine;
        Hybrid hybrid;
        const Instrument& instrument = soundMode == 1
            ? static_cast<const Instrument&>(sine)
            : static_cast<const Instrument&>(hybrid);
        auto generationStart = chrono::steady_clock::now();
        synth.generate(*generator, count, instrument);
        auto generationEnd = chrono::steady_clock::now();
        vector<int64_t> wet;
        if (soundMode == 2) wet = Reverb::apply(synth.samples(), rate);
        const auto& samples = soundMode == 2 ? wet : synth.samples();
        int64_t peak = 0;
        for (int64_t v : samples) peak = max(peak, v < 0 ? -v : v);
        WavWriter::save(output, samples, rate, normalize == 1);
        auto end = chrono::steady_clock::now();
        time_t endTime = time(nullptr);
        cout << "Start: " << ctime(&startTime);
        cout << "End: " << ctime(&endTime);
        cout << "Elapsed: " << chrono::duration<double>(end - start).count() << " s\n";
        cout << "Generation: " << chrono::duration<double>(generationEnd - generationStart).count() << " s\n";
        cout << "Notes: " << notes.size() << '\n';
        cout << "Duration: " << synth.duration() << " s\n";
        cout << "Samples: " << synth.samples().size() << '\n';
        cout << "Peak before clipping: " << peak << '\n';
    } catch (const exception& e) {
        cerr << e.what() << '\n';
        return 1;
    }
    return 0;
}

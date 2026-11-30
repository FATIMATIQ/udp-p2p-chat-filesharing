// download.hpp - Multi-source download with fail-over.
//
// How a download works
//   1. The manifest (chunk hashes, whole-file hash) and the chunk map (who holds which chunk)
//      come from Storage. Chunks I already hold are read from my own store.
//   2. For every missing chunk the downloader picks one of the peers that holds it, always the
//      one with the fewest requests in flight, so several peers deliver DIFFERENT chunks in
//      PARALLEL (at most `per_peer_window` outstanding requests per peer).
//   3. A chunk arrives as CHUNK_DATA fragments; Storage reassembles it and verifies its SHA-256
//      before the downloader accepts it. A corrupt chunk is never written to the output.
//   4. FAIL-OVER: if a peer disappears (membership says it crashed/left) or does not answer within
//      `request_timeout_ms`, its in-flight chunks are re-requested from another replica and the
//      peer is avoided for a few seconds. If no alive peer holds a chunk any more, the download
//      fails after `no_replica_timeout_ms` with a clear message.
//   5. When all chunks are in, the whole file is hashed and compared with the SHA-256 in the manifest;
//      only then is the file renamed from <name>.part to <name>.
#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <functional>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <vector>

#include "membership.hpp"
#include "sha256.hpp"
#include "storage.hpp"

struct DownloadOptions {
    std::string out_dir = "downloads";
    size_t max_sources = 0;          // 0 = any peer; N = use only N peers at a time (for experiments)
    bool use_local = true;           // read chunks I already hold from my own store
    int per_peer_window = 4;         // max outstanding chunk requests per peer
    int request_timeout_ms = 1500;   // no complete answer after this long => try another replica
    int no_replica_timeout_ms = 10000;
    int stall_timeout_ms = 30000;    // no progress at all for this long => give up
    int pace_ms = 0;                 // minimum gap between two requests (slows a download down, for demos)
    std::function<void(uint32_t done, uint32_t total)> on_progress;
};

struct DownloadResult {
    bool ok = false;
    std::string error;
    std::string path;
    uint64_t bytes = 0;
    double seconds = 0;
    uint32_t chunks_total = 0;
    uint32_t chunks_local = 0;   // read from my own store
    uint32_t chunks_remote = 0;  // fetched from other peers
    uint32_t retries = 0;        // requests that timed out
    uint32_t nacks = 0;          // peers that answered "I do not have that chunk"
    uint32_t failovers = 0;      // chunks re-routed to another replica because a source failed
    double recovery_ms = -1;     // first failover -> first re-routed chunk completed (-1 = no failover)
    std::map<uint32_t, uint32_t> per_peer;  // peer id -> chunks it delivered
};

class Downloader {
public:
    using LogFn = std::function<void(const std::string&)>;

    Downloader(storage::Storage& st, Membership& ms) : st_(st), ms_(ms) {
        st_.set_chunk_listener([this](uint64_t f, uint32_t i, const std::vector<uint8_t>& d, uint32_t from) {
            on_chunk(f, i, d, from);
            });
        st_.set_nack_listener([this](uint64_t f, uint32_t i, uint32_t from) { on_nack(f, i, from); });
    }
    bool busy() const { return busy_; }

    // Blocks until the file is complete (or the download fails).
    DownloadResult download(uint64_t file_id, DownloadOptions opt = {}, LogFn log = {}) {
        namespace fs = std::filesystem;
        DownloadResult res;
        if (busy_.exchange(true)) {
            res.error = "another download is already running";
            return res;
        }
        struct Guard { std::atomic<bool>& b; ~Guard() { b = false; } } guard{ busy_ };

        auto meta = st_.meta(file_id);
        if (!meta) {
            res.error = "unknown file (no complete manifest yet)";
            return res;
        }
        const storage::FileMeta M = *meta;
        const uint32_t n = M.nchunks;
        res.chunks_total = n;

        std::error_code ec;
        fs::create_directories(opt.out_dir, ec);
        const std::string final_path = (fs::path(opt.out_dir) / sanitize(M.name)).string();
        const std::string part = final_path + ".part";
        {
            std::ofstream c(part, std::ios::binary | std::ios::trunc);
            if (!c) {
                res.error = "cannot create " + part;
                return res;
            }
        }
        fs::resize_file(part, M.size, ec);
        if (ec) {
            res.error = "cannot allocate " + part;
            return res;
        }

        auto t0 = Clock::now();
        {
            std::lock_guard<std::mutex> lk(m_);
            out_.open(part, std::ios::in | std::ios::out | std::ios::binary);
            if (!out_) {
                res.error = "cannot open " + part;
                return res;
            }
            active_ = true;
            file_ = file_id;
            chunk_size_ = M.chunk_size;
            cs_.assign(n, ChunkState{});
            done_ = 0;
            local_ = 0;
            retries_ = 0;
            failovers_ = 0;
            nacks_ = 0;
            per_peer_.clear();
            write_failed_ = false;
            last_progress_ = t0;
            t_fail_set_ = false;
            recovered_ = false;
            recovery_ms_ = -1;
            suspect_until_.clear();
            logged_at_.clear();
        }

        auto finish_failed = [&](const std::string& why) {
            {
                std::lock_guard<std::mutex> lk(m_);
                active_ = false;
                out_.close();
            }
            fs::remove(part, ec);
            res.error = why;
            res.seconds = std::chrono::duration<double>(Clock::now() - t0).count();
            snapshot(res);
            return res;
            };

        // ---- chunks I already hold ----
        if (opt.use_local) {
            for (uint32_t i = 0; i < n; ++i) {
                if (!st_.have_chunk(file_id, i)) continue;
                auto d = st_.read_chunk(file_id, i);
                if (!d) continue;  // missing or corrupt on my disk: fetch it from others
                std::lock_guard<std::mutex> lk(m_);
                mark_done_locked(i, *d, 0, true);
            }
        }

        uint32_t last_reported = ~0u;
        auto next_issue = Clock::now();
        for (;;) {
            uint32_t cur_done;
            {
                std::unique_lock<std::mutex> lk(m_);
                cur_done = done_;
                if (write_failed_) {
                    lk.unlock();
                    return finish_failed("cannot write to disk");
                }
                if (done_ == n) break;
                auto now = Clock::now();

                // who is alive
                std::set<uint32_t> alive;
                std::vector<uint32_t> alive_sorted;
                for (auto& p : ms_.peers()) {
                    alive.insert(p.id);
                    alive_sorted.push_back(p.id);
                    names_[p.id] = p.name;
                }
                std::sort(alive_sorted.begin(), alive_sorted.end());
                std::set<uint32_t> allowed(alive.begin(), alive.end());
                if (opt.max_sources > 0 && alive_sorted.size() > opt.max_sources) {
                    allowed.clear();
                    for (size_t i = 0; i < opt.max_sources; ++i) allowed.insert(alive_sorted[i]);
                }

                // 1. fail-over for requests whose peer died or timed out
                std::map<uint32_t, int> inflight;
                for (uint32_t i = 0; i < n; ++i) {
                    ChunkState& c = cs_[i];
                    if (c.done || !c.inflight) continue;
                    bool dead = !alive.count(c.peer);
                    bool timed_out = !dead && now >= c.deadline;
                    if (dead || timed_out) {
                        if (timed_out) ++retries_;
                        ++failovers_;
                        if (!t_fail_set_) {
                            t_fail_set_ = true;
                            t_fail_ = now;
                        }
                        c.tried.insert(c.peer);
                        c.inflight = false;
                        c.rerouted = true;
                        suspect_until_[c.peer] = now + std::chrono::seconds(5);
                        auto& last = logged_at_[c.peer];
                        if (last.time_since_epoch().count() == 0 || now - last > std::chrono::seconds(3)) {
                            last = now;
                            if (log)
                                log(name_of(c.peer) + (dead ? " failed" : " did not answer") +
                                    ", switching to another replica (chunk " + std::to_string(i) + ")");
                        }
                    }
                    else {
                        ++inflight[c.peer];
                    }
                }

                // 2. start new requests
                size_t total_inflight = 0;
                for (auto& kv : inflight) total_inflight += kv.second;
                const size_t max_total = std::max<size_t>(8, 2 * opt.per_peer_window * std::max<size_t>(1, alive.size()));
                for (uint32_t i = 0; i < n; ++i) {
                    ChunkState& c = cs_[i];
                    if (c.done || c.inflight) continue;
                    if (total_inflight >= max_total) break;
                    if (opt.pace_ms > 0 && now < next_issue) break;

                    auto holders = st_.holders(file_id, i);
                    std::vector<uint32_t> remote;
                    for (uint32_t h : holders)
                        if (h != st_.my_id() && alive.count(h)) remote.push_back(h);
                    if (remote.empty()) {  // nobody (else) has this chunk right now
                        if (!c.no_holder) {
                            c.no_holder = true;
                            c.no_holder_since = now;
                        }
                        else if (now - c.no_holder_since > std::chrono::milliseconds(opt.no_replica_timeout_ms)) {
                            lk.unlock();
                            return finish_failed("chunk " + std::to_string(i) +
                                " has no replica left: every peer that stored it is gone");
                        }
                        continue;
                    }
                    c.no_holder = false;

                    std::vector<uint32_t> cands;
                    for (uint32_t h : remote)
                        if (allowed.count(h) && !c.tried.count(h)) cands.push_back(h);
                    if (cands.empty()) {
                        if (std::any_of(remote.begin(), remote.end(), [&](uint32_t h) { return allowed.count(h) > 0; }))
                            c.tried.clear();  // everybody was tried once: start over
                        continue;
                    }
                    std::vector<uint32_t> good;
                    for (uint32_t h : cands) {
                        auto it = suspect_until_.find(h);
                        if (it == suspect_until_.end() || now >= it->second) good.push_back(h);
                    }
                    if (good.empty()) good = cands;

                    int best_load = 1 << 30;
                    uint32_t pick = 0;
                    bool found = false;
                    for (size_t k = 0; k < good.size(); ++k) {
                        uint32_t h = good[(k + i) % good.size()];  // rotate the start for fairness
                        int load = inflight.count(h) ? inflight[h] : 0;
                        if (load >= opt.per_peer_window) continue;
                        if (load < best_load) {
                            best_load = load;
                            pick = h;
                            found = true;
                        }
                    }
                    if (!found) continue;
                    if (!st_.request_chunk(pick, file_id, i)) {
                        c.tried.insert(pick);
                        continue;
                    }
                    c.inflight = true;
                    c.peer = pick;
                    c.deadline = now + std::chrono::milliseconds(opt.request_timeout_ms);
                    ++inflight[pick];
                    ++total_inflight;
                    if (opt.pace_ms > 0) next_issue = now + std::chrono::milliseconds(opt.pace_ms);
                }

                // 3. give up if nothing has happened for too long
                if (now - last_progress_ > std::chrono::milliseconds(opt.stall_timeout_ms)) {
                    lk.unlock();
                    return finish_failed("download stalled: no progress for " +
                        std::to_string(opt.stall_timeout_ms / 1000) + " s");
                }
                cv_.wait_for(lk, std::chrono::milliseconds(10));
            }
            if (opt.on_progress && cur_done != last_reported) {
                last_reported = cur_done;
                opt.on_progress(cur_done, n);
            }
        }
        if (opt.on_progress) opt.on_progress(n, n);

        // ---- whole-file integrity check ----
        {
            std::lock_guard<std::mutex> lk(m_);
            out_.flush();
            out_.close();
            active_ = false;
        }
        crypto::Sha256 h;
        {
            std::ifstream in(part, std::ios::binary);
            std::vector<char> buf(1 << 20);
            while (in) {
                in.read(buf.data(), static_cast<std::streamsize>(buf.size()));
                h.update(reinterpret_cast<const uint8_t*>(buf.data()), static_cast<size_t>(in.gcount()));
            }
        }
        res.seconds = std::chrono::duration<double>(Clock::now() - t0).count();
        snapshot(res);
        if (h.finish() != M.file_sha) {
            fs::remove(part, ec);
            res.error = "integrity check failed: SHA-256 of the downloaded file does not match the manifest";
            return res;
        }
        fs::remove(final_path, ec);
        fs::rename(part, final_path, ec);
        if (ec) {
            res.error = "cannot rename " + part;
            return res;
        }
        res.ok = true;
        res.path = final_path;
        res.bytes = M.size;
        return res;
    }

private:
    using Clock = std::chrono::steady_clock;

    struct ChunkState {
        bool done = false;
        bool inflight = false;
        bool rerouted = false;
        uint32_t peer = 0;
        Clock::time_point deadline;
        std::set<uint32_t> tried;
        bool no_holder = false;
        Clock::time_point no_holder_since;
    };

    static std::string sanitize(std::string s) {
        for (char& ch : s)
            if (std::string("<>:\"/\\|?*").find(ch) != std::string::npos || static_cast<unsigned char>(ch) < 32) ch = '_';
        if (s.empty() || s == "." || s == "..") s = "file.bin";
        return s;
    }
    std::string name_of(uint32_t id) const {
        auto it = names_.find(id);
        return it == names_.end() ? "peer-" + std::to_string(id) : it->second;
    }

    // m_ held
    void mark_done_locked(uint32_t idx, const std::vector<uint8_t>& d, uint32_t from, bool local) {
        out_.seekp(static_cast<std::streamoff>(uint64_t(idx) * chunk_size_));
        out_.write(reinterpret_cast<const char*>(d.data()), static_cast<std::streamsize>(d.size()));
        if (!out_) write_failed_ = true;
        cs_[idx].done = true;
        cs_[idx].inflight = false;
        ++done_;
        last_progress_ = Clock::now();
        if (local) {
            ++local_;
        }
        else {
            ++per_peer_[from];
        }
        if (cs_[idx].rerouted && t_fail_set_ && !recovered_) {
            recovered_ = true;
            recovery_ms_ = std::chrono::duration<double, std::milli>(Clock::now() - t_fail_).count();
        }
    }

    // runs on the storage worker thread for every verified CHUNK_DATA
    void on_chunk(uint64_t file, uint32_t idx, const std::vector<uint8_t>& d, uint32_t from) {
        std::lock_guard<std::mutex> lk(m_);
        if (!active_ || file != file_ || idx >= cs_.size() || cs_[idx].done) return;
        mark_done_locked(idx, d, from, false);
        cv_.notify_all();
    }

    // a peer says it does not have the chunk (e.g. its copy was damaged): ask somebody else at once
    void on_nack(uint64_t file, uint32_t idx, uint32_t from) {
        std::lock_guard<std::mutex> lk(m_);
        if (!active_ || file != file_ || idx >= cs_.size()) return;
        ChunkState& c = cs_[idx];
        if (c.done || !c.inflight || c.peer != from) return;
        c.inflight = false;
        c.tried.insert(from);
        ++nacks_;
        cv_.notify_all();
    }

    void snapshot(DownloadResult& r) {
        std::lock_guard<std::mutex> lk(m_);
        r.chunks_local = local_;
        r.chunks_remote = done_ - local_;
        r.retries = retries_;
        r.nacks = nacks_;
        r.failovers = failovers_;
        r.recovery_ms = recovery_ms_;
        r.per_peer = per_peer_;
    }

    storage::Storage& st_;
    Membership& ms_;
    std::atomic<bool> busy_{ false };

    std::mutex m_;
    std::condition_variable cv_;
    bool active_ = false;
    uint64_t file_ = 0;
    uint32_t chunk_size_ = 0;
    std::fstream out_;
    std::vector<ChunkState> cs_;
    uint32_t done_ = 0, local_ = 0, retries_ = 0, failovers_ = 0, nacks_ = 0;
    std::map<uint32_t, uint32_t> per_peer_;
    bool write_failed_ = false;
    Clock::time_point last_progress_;
    bool t_fail_set_ = false, recovered_ = false;
    Clock::time_point t_fail_;
    double recovery_ms_ = -1;
    std::map<uint32_t, Clock::time_point> suspect_until_;
    std::map<uint32_t, Clock::time_point> logged_at_;
    std::map<uint32_t, std::string> names_;
};
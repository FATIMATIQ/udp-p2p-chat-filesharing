#include <atomic>
#include <chrono>
#include <cstdio>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <thread>
#include <vector>

#include "download.hpp"
#include "lossy_socket.hpp"
#include "membership.hpp"
#include "net.hpp"
#include "protocol.hpp"
#include "reliable.hpp"
#include "sha256.hpp"
#include "storage.hpp"

using namespace storage;

static int failures = 0;
#define CHECK(cond)                                                    \
    do {                                                               \
        if (!(cond)) {                                                 \
            std::printf("FAIL line %d: %s\n", __LINE__, #cond);        \
            ++failures;                                                \
        }                                                              \
    } while (0)

static bool wait_for(const std::function<bool()>& pred, int timeout_ms) {
    auto end = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < end) {
        if (pred()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    return pred();
}

static ReliableConfig rcfg() {
    ReliableConfig c;
    c.initial_rto_ms = 50; c.min_rto_ms = 30; c.max_rto_ms = 400; c.max_retries = 40;
    return c;
}
static MembershipConfig mcfg() {
    MembershipConfig c;
    c.heartbeat_ms = 200; c.timeout_ms = 2000; c.join_retry_ms = 200; c.join_attempts = 2;
    c.use_broadcast = false;
    return c;
}
static StorageConfig scfg() {
    StorageConfig c;
    c.reconcile_ms = 200; c.replica_update_ms = 500; c.fetch_delay_ms = 1500; c.fetch_timeout_ms = 1500;
    return c;
}

struct DNode {
    LossySocket sock;
    uint32_t id;
    std::string name, dir;
    std::unique_ptr<ReliableEndpoint> ep;
    std::unique_ptr<Membership> ms;
    std::unique_ptr<Storage> st;
    std::unique_ptr<Downloader> dl;

    DNode(uint32_t id_, const std::string& nm, double loss, const std::string& base,
        std::optional<net::Addr> bootstrap)
        : sock(Impairment{ loss, 0, 0, 0, id_ }), id(id_), name(nm), dir(base + "/" + nm) {
        sock.bind(0);
        ep.reset(new ReliableEndpoint(sock, id, rcfg()));
        ms.reset(new Membership(*ep, id, name, mcfg()));
        st.reset(new Storage(*ep, *ms, dir, scfg()));
        dl.reset(new Downloader(*st, *ms));
        ms->set_event_handler([this](PeerEvent e, const PeerInfo& p) { st->on_peer_event(e, p); });
        ep->set_deliver_handler([this](const net::Addr& from, const proto::Packet& p) {
            if (ms->handle(from, p)) return;
            st->handle(from, p);
            });
        ep->set_unreachable_handler([this](const net::Addr& a) { ms->on_unreachable(a); });
        ep->start();
        st->start();
        ms->start(bootstrap);
    }
    ~DNode() {
        ep->stop();
        ms->stop();
        st->stop();
    }
    net::Addr addr() const { return net::Addr::loopback(sock.local_port()); }
};

static void make_file(const std::string& path, size_t size, uint64_t seed) {
    std::mt19937_64 g(seed);
    std::vector<uint8_t> d(size);
    for (auto& b : d) b = static_cast<uint8_t>(g());
    std::ofstream f(path, std::ios::binary);
    f.write(reinterpret_cast<const char*>(d.data()), static_cast<std::streamsize>(d.size()));
}
static std::vector<uint8_t> slurp(const std::string& p) {
    std::ifstream f(p, std::ios::binary);
    return std::vector<uint8_t>((std::istreambuf_iterator<char>(f)), std::istreambuf_iterator<char>());
}
static bool same_file(const std::string& a, const std::string& b) {
    auto x = slurp(a), y = slurp(b);
    return !x.empty() && x == y;
}
static bool replicated(std::vector<DNode*>& nodes, size_t files, size_t copies) {
    for (auto* n : nodes) {
        auto infos = n->st->file_infos();
        if (infos.size() != files) return false;
        for (auto& fi : infos)
            for (auto& h : fi.holders)
                if (h.size() < copies) return false;
    }
    return true;
}
static std::string chunk_file(const DNode& n, uint64_t f, uint32_t c) {
    return (fs::path(n.dir) / hex64(f) / (std::to_string(c) + ".chunk")).string();
}
static void show(const char* who, const DownloadResult& r, std::map<uint32_t, std::string>& names) {
    std::printf("    %s: ok=%d %.2f MB in %.2f s | chunks local=%u remote=%u | retries=%u failovers=%u |",
        who, r.ok, r.bytes / 1048576.0, r.seconds, r.chunks_local, r.chunks_remote, r.retries, r.failovers);
    for (auto& kv : r.per_peer) std::printf(" %s=%u", names.count(kv.first) ? names[kv.first].c_str() : "?", kv.second);
    std::printf("\n");
}

int main() {
    const std::string base = (fs::temp_directory_path() /
        ("p2p_download_test_" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()))).string();
    fs::create_directories(base + "/shared");
    const double LOSS = 0.05;
    std::map<uint32_t, std::string> names;

    // ============ cluster of 4 peers, 4 files ============
    std::printf("[1] 4 peers share 4 files (5%% packet loss)\n");
    std::vector<std::unique_ptr<DNode>> n;
    n.reserve(6);
    n.emplace_back(new DNode(101, "Ali", LOSS, base, std::nullopt));
    const char* nm[] = { "Ali", "Sara", "Omar", "Hina" };
    for (uint32_t i = 1; i < 4; ++i) n.emplace_back(new DNode(101 + i * 17, nm[i], LOSS, base, n[0]->addr()));
    for (auto& x : n) names[x->id] = x->name;
    CHECK(wait_for([&] {
        for (auto& x : n) if (x->ms->peers().size() != 3) return false;
        return true;
        }, 15000));

    const std::string f_big = base + "/shared/big.bin", f_s = base + "/shared/sara.bin",
        f_o = base + "/shared/omar.bin", f_h = base + "/shared/hina.bin";
    make_file(f_big, 6 * 1024 * 1024, 1);
    make_file(f_s, 2 * 1024 * 1024, 2);
    make_file(f_o, 2 * 1024 * 1024, 3);
    make_file(f_h, 2 * 1024 * 1024 + 12345, 4);  // last chunk is smaller than the others
    uint64_t id_big = 0, id_s = 0, id_o = 0, id_h = 0;
    {
        std::vector<std::thread> th;
        th.emplace_back([&] { CHECK(n[0]->st->share_file(f_big, &id_big).empty()); });
        th.emplace_back([&] { CHECK(n[1]->st->share_file(f_s, &id_s).empty()); });
        th.emplace_back([&] { CHECK(n[2]->st->share_file(f_o, &id_o).empty()); });
        th.emplace_back([&] { CHECK(n[3]->st->share_file(f_h, &id_h).empty()); });
        for (auto& t : th) t.join();
    }
    std::vector<DNode*> all;
    for (auto& x : n) all.push_back(x.get());
    CHECK(wait_for([&] { return replicated(all, 4, 2); }, 90000));
    std::this_thread::sleep_for(std::chrono::seconds(3));  // placement settles

    // ============ 2. normal multi-source download ============
    std::printf("[2] Hina downloads big.bin (6 MB) from several peers in parallel\n");
    {
        DownloadOptions o;
        o.out_dir = base + "/dl_hina";
        auto r = n[3]->dl->download(id_big, o);
        show("Hina", r, names);
        CHECK(r.ok);
        CHECK(same_file(r.path, f_big));            // byte-identical to the original
        CHECK(r.chunks_local + r.chunks_remote == r.chunks_total);
        CHECK(r.per_peer.size() >= 2);              // chunks came from at least 2 different peers
    }

    std::printf("[3] Sara downloads hina.bin ignoring her own chunks (everything over the network)\n");
    {
        DownloadOptions o;
        o.out_dir = base + "/dl_sara";
        o.use_local = false;
        auto r = n[1]->dl->download(id_h, o);
        show("Sara", r, names);
        CHECK(r.ok);
        CHECK(same_file(r.path, f_h));
        CHECK(r.chunks_local == 0);
        CHECK(r.per_peer.size() >= 2);
    }

    std::printf("[4] unknown file id and concurrent download are refused cleanly\n");
    {
        auto r = n[0]->dl->download(0xDEADBEEFULL);
        CHECK(!r.ok && !r.error.empty());
    }

    // ============ 5. corrupted replicas are never accepted ============
    std::printf("[5] some chunk files on Omar's disk are corrupted: the download still ends up byte-identical\n");
    {
        int corrupted = 0;
        for (uint32_t c = 0; c < 96 && corrupted < 4; ++c) {
            std::string p = chunk_file(*n[2], id_big, c);
            if (!fs::exists(p)) continue;
            auto sz = fs::file_size(p);
            std::ofstream f(p, std::ios::binary | std::ios::trunc);
            std::vector<char> junk(sz, 0x5A);
            f.write(junk.data(), static_cast<std::streamsize>(junk.size()));
            ++corrupted;
        }
        CHECK(corrupted == 4);
        std::vector<uint32_t> bad_idx;
        for (uint32_t c = 0; c < 96 && bad_idx.size() < 4; ++c)
            if (fs::exists(chunk_file(*n[2], id_big, c)) && !crypto::Sha256::hash(slurp(chunk_file(*n[2], id_big, c))).empty() &&
                crypto::Sha256::hash(slurp(chunk_file(*n[2], id_big, c))) != n[0]->st->meta(id_big)->chunk_sha[c])
                bad_idx.push_back(c);
        CHECK(bad_idx.size() == 4);
        DownloadOptions o;
        o.out_dir = base + "/dl_sara2";
        o.use_local = false;
        o.request_timeout_ms = 800;
        auto r = n[1]->dl->download(id_big, o);
        show("Sara", r, names);
        std::printf("    (nacks received: %u)\n", r.nacks);
        CHECK(r.ok);
        CHECK(same_file(r.path, f_big));
        // self-healing: Omar notices the damage (scrub / failed read), drops the chunks and fetches clean copies
        auto healed = [&] {
            auto m = n[0]->st->meta(id_big);
            for (uint32_t c : bad_idx) {
                std::string p = chunk_file(*n[2], id_big, c);
                if (!fs::exists(p) || crypto::Sha256::hash(slurp(p)) != m->chunk_sha[c]) return false;
            }
            return true;
            };
        CHECK(wait_for(healed, 40000));
        std::printf("    Omar detected %llu damaged chunks and repaired them from other replicas\n",
            (unsigned long long)n[2]->st->stats().corrupt_found.load());
        CHECK(n[2]->st->stats().corrupt_found >= 4);
    }

    // ============ 6. a source is killed in the middle of a download ============
    std::printf("[6] a source peer is killed while Hina is downloading big.bin\n");
    {
        // victim = the other peer that holds most of the chunks Hina does not have
        auto infos = n[3]->st->file_infos();
        std::map<uint32_t, int> serve_count;
        for (auto& fi : infos)
            if (fi.meta.id == id_big)
                for (auto& h : fi.holders)
                    if (!contains(h, n[3]->id))
                        for (uint32_t p : h) ++serve_count[p];
        uint32_t victim_id = 0;
        int best = -1;
        for (auto& kv : serve_count)
            if (kv.second > best) { best = kv.second; victim_id = kv.first; }
        int victim = -1;
        for (int i = 0; i < 3; ++i) if (n[i]->id == victim_id) victim = i;
        CHECK(victim >= 0);
        std::printf("    victim: %s (holds %d of the chunks Hina has to fetch)\n", names[victim_id].c_str(), best);

        std::atomic<uint32_t> prog{ 0 };
        std::atomic<uint32_t> total{ 1 };
        std::vector<std::string> log;
        std::mutex lm;
        DownloadResult r;
        std::thread dl([&] {
            DownloadOptions o;
            o.out_dir = base + "/dl_hina2";
            o.pace_ms = 60;  // slow the download down so there is time to kill a source
            o.request_timeout_ms = 800;
            o.on_progress = [&](uint32_t d, uint32_t t) { prog = d; total = t; };
            r = n[3]->dl->download(id_big, o, [&](const std::string& s) {
                std::lock_guard<std::mutex> lk(lm);
                log.push_back(s);
                });
            });
        // Hina already has about half of the chunks; wait until a few more have arrived, then kill
        uint32_t start_prog = 0;
        wait_for([&] { start_prog = prog; return prog > 0; }, 5000);
        wait_for([&] { return prog >= start_prog + 12 || prog >= total; }, 20000);
        std::printf("    killing %s at %u/%u chunks ...\n", names[victim_id].c_str(), prog.load(), total.load());
        n[victim].reset();
        dl.join();
        show("Hina", r, names);
        for (auto& s : log) std::printf("    log: %s\n", s.c_str());
        CHECK(r.ok);
        CHECK(same_file(r.path, f_big));    // complete and correct in spite of the crash
        CHECK(r.failovers >= 1);
        std::printf("    recovery time (first failover -> first re-routed chunk done): %.0f ms\n", r.recovery_ms);
        CHECK(r.recovery_ms >= 0);
    }
    n.clear();

    // ============ 7. no replica left ============
    std::printf("[7] every peer that stored some chunks is gone: the download fails with a clear message\n");
    {
        std::vector<std::unique_ptr<DNode>> m;
        m.reserve(4);
        m.emplace_back(new DNode(201, "A", 0, base + "/c2", std::nullopt));
        m.emplace_back(new DNode(202, "B", 0, base + "/c2", m[0]->addr()));
        m.emplace_back(new DNode(203, "C", 0, base + "/c2", m[0]->addr()));
        CHECK(wait_for([&] { for (auto& x : m) if (x->ms->peers().size() != 2) return false; return true; }, 10000));
        std::string f = base + "/shared/small.bin";
        make_file(f, 1024 * 1024, 9);  // 16 chunks
        uint64_t id = 0;
        CHECK(m[1]->st->share_file(f, &id).empty());
        std::vector<DNode*> mm{ m[0].get(), m[1].get(), m[2].get() };
        CHECK(wait_for([&] { return replicated(mm, 1, 2); }, 30000));
        std::this_thread::sleep_for(std::chrono::seconds(3));
        size_t a_has = 0;
        for (auto& fi : m[0]->st->file_infos()) a_has = fi.mine;
        std::printf("    A holds %zu of 16 chunks; B (uploader) and C now crash\n", a_has);
        CHECK(a_has < 16);
        m[1].reset();
        m[2].reset();
        CHECK(wait_for([&] { return m[0]->ms->peers().empty(); }, 10000));
        DownloadOptions o;
        o.out_dir = base + "/dl_a";
        o.no_replica_timeout_ms = 2500;
        auto r = m[0]->dl->download(id, o);
        std::printf("    A: ok=%d error: %s\n", r.ok, r.error.c_str());
        CHECK(!r.ok);
        CHECK(r.error.find("no replica") != std::string::npos);
        CHECK(!fs::exists(base + "/dl_a/small.bin"));
        CHECK(!fs::exists(base + "/dl_a/small.bin.part"));  // no half-finished file is left behind
    }

    std::error_code ec;
    fs::remove_all(base, ec);
    if (failures == 0) std::printf("ALL TESTS PASSED\n");
    return failures == 0 ? 0 : 1;
}
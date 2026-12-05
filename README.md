# UDP P2P Group Chat and Distributed File Sharing

A serverless, multi-party group communication system built **on top of raw UDP** in C++17.
Any number of peers (tested with 4 to 5) chat in real time and share files. There is no central
server and no central storage: every peer is both client and server.

> Course: [COMPUTER NETWORK] | Instructor: [DR UMAR FAROOQ] | Authors: [FATIMA ATIQ,FATIMA SOHAIL]

## 1. Quick check for the instructor (about 10 minutes)

You need a C++17 compiler and CMake 3.15 or newer (Visual Studio 2019/2022 with *Desktop development
with C++*, or g++/clang on Linux or macOS). No other libraries are needed.

### Step 1. Build

**Windows, Visual Studio:** *File > Open > Folder*, choose this repository, wait for
`CMake generation finished` in the Output window, then *Build > Build All*.
Programs are in `out\build\x64-Debug\`.

**Windows, command line** (open "x64 Native Tools Command Prompt for VS"):
```
cmake -S . -B build
cmake --build build --config Release
```
Programs are in `build\Release\`.

**Linux / macOS:**
```
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j4
```
Programs are in `build/`.

### Step 2. Run the automated tests (about 1 to 2 minutes)

Linux / macOS:
```
cd build
ctest --output-on-failure
```
Windows command line:
```
cd build
ctest -C Release --output-on-failure
```
Expected last line: `100% tests passed, 0 tests failed out of 7`.
(In Visual Studio you can instead pick a `test_*.exe` in *Select Startup Item* and press Ctrl+F5;
each prints `ALL TESTS PASSED`.)

The tests start several complete peers inside one process, talking over real UDP sockets on
localhost, with **simulated packet loss** (10 to 20%), duplicates and delay. What each one proves:

| Test program | What it checks |
|---|---|
| `test_protocol` | 20-byte header encode/decode, byte order, checksum, malformed packets are rejected |
| `test_net` | UDP wrapper; the loss/duplicate/delay simulator really does what it claims |
| `test_reliable` | 1000 messages each way with 20% loss, 10% duplicates and jitter arrive **in order, exactly once**; dead peer detection; peer restart |
| `test_membership` | 4 peers join through one bootstrap peer; crash detected; graceful leave; new peer joins later; restart on same port; malformed packets (10% loss) |
| `test_chat` | 4 peers chat at the same time under 15% loss: per-sender order, no duplicates, private messages reach only their target |
| `test_storage` | SHA-256 test vectors; placement properties; 8 files of 2 MB+ spread over 4 peers, 2 copies of every chunk, **no peer holds a complete file** (checked on disk); a 5th peer joins and takes its share; a peer crashes and the chunks are re-replicated |
| `test_download` | multi-source download is **byte-identical**; corrupted replicas are repaired; **a source is killed in the middle of a download and the download still completes**; clean error when no replica is left |

### Step 3. Run the real program (4 peers, 4 terminals)

Use an **empty working folder** so the program's folders do not mix with the source code. The
program creates `shared/`, `store/` and `downloads/` in the folder it is started from.
Below, `peer` means the executable from Step 1 (`peer.exe` on Windows; give its full path or copy it).

Open 4 terminals in that folder and run, one per terminal (start Ali first):
```
peer --name Ali  --port 5001 --first
peer --name Sara --port 5002 --bootstrap 127.0.0.1:5001
peer --name Omar --port 5003 --bootstrap 127.0.0.1:5001
peer --name Hina --port 5004 --bootstrap 127.0.0.1:5001
```
(Windows may ask to allow network access the first time: click Allow.)

Then type the following **one command per line**:

| Where | Type | You should see |
|---|---|---|
| all | `/peers` | the same 4 names in every terminal (membership, no server) |
| Ali | `hello everyone` | `[Ali] hello everyone` in the other 3 terminals (reliable group chat) |
| Ali | `/gen a.bin 3` then `/share shared/a.bin` | `Shared shared/a.bin (file id ...)` |
| Sara | `/gen s.bin 3` then `/share shared/s.bin` | `Shared shared/s.bin ...` |
| any | wait 15 s, then `/files` | both files, **`min copies=2`**, and a `held by:` line with several peers, each holding only part of the file |
| any | `/chunks 1` | for every chunk the 2 peers that hold it |
| Hina | `/download a.bin nolocal slow` | progress lines (the `slow` flag makes it take several seconds) |
| Omar | **while the download runs, close this terminal** (crash) | in Hina's terminal: `! Omar did not answer, switching to another replica ...` then `Download complete: downloads/Hina/a.bin ... (SHA-256 verified)` |
| Ali | about 15 s later `/files` | `min copies=2` again: the surviving peers re-copied the chunks Omar held |

Check that the downloaded file is identical to the original:
```
sha256sum shared/a.bin downloads/Hina/a.bin          (Linux / macOS)
certutil -hashfile shared\a.bin SHA256               (Windows, then the same for downloads\Hina\a.bin)
```
The two hashes must be equal. To see that no peer has a whole file, look in `store/Ali_5001/`,
`store/Sara_5002/`, ...: each contains only some `.chunk` files of each file.

Other things to try: `/msg Sara hi` (private message), `/stats` (retransmissions etc.), a peer started
with `--loss 0.3` (30% of everything it sends is dropped) still chats and downloads correctly,
`/quit` in a terminal (graceful leave: the others notice immediately, a crash takes about 4 s).

**Different PCs:** same procedure; start the first peer with `--first` and give every other peer
`--bootstrap <IP of first PC>:5000` (all with `--port 5000`). UDP must be allowed through the firewall
(Windows, as Administrator: `netsh advfirewall firewall add rule name="p2p-udp" dir=in action=allow protocol=UDP localport=5000-5010`).

**Troubleshooting:** if a terminal says `fatal: bind() failed on port N`, an old peer is still running on
that port: close it (Windows: `taskkill /F /IM peer.exe`). If `/files` says `(no shared files known yet)`
wait a few seconds. Always type **one command per line**.

### Requirement checklist

| Requirement | Where to look |
|---|---|
| Peer discovery and membership (join, leave, crash) | `src/membership.hpp`; `test_membership`; demo `/peers`, closing a terminal |
| Group chat, order per sender, no duplicates, under loss | `src/chat.hpp`; `test_chat`; demo chat with `--loss 0.3` |
| TCP-like reliability over UDP (no congestion control) | `src/reliable.hpp`; `test_reliable` |
| At least 2 shared files of 2 MB or more per participant | `test_storage` (every peer shares 2 files of 2 MB+); demo `/gen`, `/share` |
| Files in fixed-size chunks, no single peer holds a full file, each chunk on at least 2 peers | `src/storage.hpp`; `test_storage` disk audit; demo `/files`, `/chunks` |
| File availability at joining | `test_storage` step 4; a new peer gets the file list and its share of chunks |
| Multi-source parallel download with integrity check | `src/download.hpp`; `test_download`; demo `/download` (chunk SHA-256 and whole-file SHA-256) |
| Fault tolerance: source dies during download | `test_download` step 6; demo closing a terminal during `/download` |
| Extras | private messages, automatic re-replication after a crash, background integrity scrub and self-repair |
| Protocol specification, design description, flow diagrams, measured results with graphs | `docs/` (report) |

## 2. What it does

| Requirement | How it is solved | Code |
|---|---|---|
| Peer discovery and membership | Bootstrap peer or LAN broadcast; heartbeat every 1 s; a peer silent for 4 s is declared crashed; LEAVE on graceful exit | `src/membership.hpp` |
| Group chat, per-sender order, no duplicates | One reliable unicast stream per peer pair; message ids drop duplicates | `src/chat.hpp` |
| TCP-like reliability over UDP | Selective Repeat ARQ: sequence numbers, cumulative ACK + 64-bit selective-ACK bitmap, sliding window, RTO from measured RTT (RFC 6298), fast retransmit, checksum | `src/reliable.hpp` |
| Distributed file storage | Files cut into 64 KB chunks, every chunk stored on 2 peers chosen by rendezvous hashing; no peer holds a complete file | `src/storage.hpp` |
| File availability at joining | A new peer receives all file manifests and the chunk map, then fetches the chunks it is now responsible for | `src/storage.hpp` |
| Multi-source download | Different chunks are requested from different peers in parallel; every chunk and the whole file are verified with SHA-256 | `src/download.hpp` |
| Fault tolerance | If a source dies or stops answering, its chunks are requested from another replica; the download still completes | `src/download.hpp` |

## 3. Architecture

```mermaid
flowchart TD
    CLI[peer.cpp: command line] --> CHAT[chat.hpp]
    CLI --> DL[download.hpp]
    CLI --> ST[storage.hpp]
    CHAT --> REL[reliable.hpp]
    MEM[membership.hpp] --> REL
    ST --> REL
    DL --> ST
    DL --> MEM
    ST --> MEM
    REL --> NET[net.hpp: UDP socket]
    REL --> PROTO[protocol.hpp: 20-byte header, CRC]
    NET --> UDP((UDP))
```

Every message from the network goes through the reliable layer, then is routed by type to
membership, chat or storage. Storage and download never talk to the network directly.

## 4. Project layout

```
src/
  protocol.hpp    packet header, message types, CRC32 checksum
  net.hpp         UDP socket wrapper (Winsock on Windows, POSIX on Linux/macOS)
  codec.hpp       safe big-endian payload writer/reader
  reliable.hpp    reliable, ordered delivery over UDP
  membership.hpp  join, heartbeat, crash and leave detection
  chat.hpp        group and private messages
  sha256.hpp      SHA-256 (no external library)
  storage.hpp     chunking, placement, replication, re-replication, self-repair
  download.hpp    multi-source download with fail-over
  peer.cpp        the program (command-line interface)
tests/
  lossy_socket.hpp  UDP socket that drops/duplicates/delays packets (for tests and demos)
  test_*.cpp        automated tests, one per subsystem
docs/               report, diagrams
CMakeLists.txt
```

## 5. Usage reference

### Options
| Option | Meaning |
|---|---|
| `--name N` | display name |
| `--port P` | UDP port (default 5000) |
| `--first` | I am the first peer |
| `--bootstrap ip:port` | address of any peer already in the group |
| `--loss 0..1` | simulate packet loss on everything this peer sends |
| `--delay ms` | simulate extra send delay |
| `--window n` | sliding window size, 1 to 64 (default 32) |
| `--heartbeat ms`, `--timeout ms` | heartbeat interval (1000) and failure timeout (4000) |
| `--store dir` | chunk store folder (default `store/<name>_<port>`) |
| `--share file` | share a file at startup (repeatable) |

Without `--first` and `--bootstrap`, a peer looks for others by LAN broadcast on port 5000.

### Commands inside a peer
| Command | What it does |
|---|---|
| any text | send to the whole group |
| `/msg <name> <text>` | private message |
| `/peers` | list known peers |
| `/gen <name> <MB>` | create a random test file `shared/<name>` |
| `/share <path>` | share a file (chunk, hash, replicate) |
| `/files` | list shared files, number of copies, who holds how many chunks |
| `/chunks <n>` | which peers hold each chunk of file number n |
| `/download <n or name> [slow] [nolocal]` | download a file. `slow` slows it down for demos; `nolocal` ignores chunks I already hold |
| `/stats` | retransmissions, duplicates, chunks stored/served |
| `/quit` | leave the group |

Downloads are written to `downloads/<yourname>/`.

## 6. Protocol in short (full specification in `docs/`)

All integers are big-endian. Every datagram is at most 1200 bytes (no IP fragmentation).

**Header, 20 bytes**

| Field | Size | Meaning |
|---|---|---|
| version | 1 | protocol version, 1 |
| type | 1 | message type (below) |
| flags | 1 | bit 0 = needs ACK, bit 1 = last fragment |
| reserved | 1 | 0 |
| sender_id | 4 | random per run, never 0 |
| seq | 4 | per sender-to-receiver sequence number |
| ack | 4 | cumulative ACK (next expected seq) |
| payload_len | 2 | payload length in bytes |
| checksum | 2 | low 16 bits of CRC-32 over the whole packet (checksum field = 0) |

**Message types**

| Code | Type | Reliable | Purpose |
|---|---|---|---|
| 1 | JOIN | no | "I am new" (to bootstrap peer or broadcast) |
| 2 | JOIN_REPLY | yes | known peers |
| 3 | LEAVE | no | graceful goodbye |
| 4 | HEARTBEAT | no | "I am alive", once per second |
| 5 | CHAT | yes | group or private message |
| 6 | ACK | no | cumulative ACK + 64-bit selective-ACK bitmap |
| 7 | FILE_ANNOUNCE | yes | file name, size, chunk size, whole-file and per-chunk SHA-256 |
| 8 | CHUNK_STORE | yes | push a chunk replica to its owner (fragments) |
| 9 | CHUNK_REQUEST | yes | ask for a chunk |
| 10 | CHUNK_DATA | yes | chunk fragments |
| 11 | CHUNK_NACK | yes | "I do not have that chunk" |
| 12 | REPLICA_UPDATE | no | bitmap of the chunks a peer holds (the chunk map), repeated every second |

## 7. Design decisions (details and alternatives in the report)

- **Selective Repeat, not Go-Back-N:** one lost packet does not force re-sending the window.
  Window 32 packets by default (configurable up to 64).
- **64 KB chunks, sent as ~1164-byte fragments:** small enough to re-fetch cheaply, big enough
  to keep manifests small; fragments stay below the MTU.
- **Rendezvous (highest-random-weight) hashing for placement:** every peer computes the same
  owners from the member list with no coordination, and a join or leave moves only the
  chunks whose top-2 changes. A fix-up rule stops any peer from owning all chunks of a file.
- **Replication factor 2:** survives one crash at a cost of 2x storage. The chunk map is gossiped,
  so downloads use where chunks really are, not where they should be.
- **Eventual consistency:** peers may briefly disagree on the member list; a chunk is dropped
  only after every new owner confirmed it holds it, so copies never fall below 2.
- **Per-sender FIFO chat:** exactly what the task requires, and cheap. There is no global order
  between different senders.

## 8. Limitations

- At least **3 peers** are needed for "no peer holds a complete file" (with 2 peers and 2 copies,
  each holds everything). A file smaller than one chunk is always whole on its 2 owners.
- Two peers holding the same chunk crashing within a few seconds, before re-replication, loses
  it (if the uploader is still alive it restores the chunk from the original file).
- A peer id that was declared dead is never accepted again; a restarted peer gets a new random id
  automatically.
- A peer's chunk store is emptied at startup; chunks are re-fetched as needed.
- Sequence numbers are 32-bit without wrap-around handling. Files are limited to 2 GB.
- No congestion control (not required) and no encryption.
- Broadcast discovery works only inside one LAN segment; `--bootstrap` works anywhere reachable.

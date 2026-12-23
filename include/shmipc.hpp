// shmipc: ring buffer IPC over shared memory (header only, C++17).
//
// Linux is the real target, other POSIX falls back to the portable backend. Notes:
//  * one consumer, plus either one producer (lock-free) or many (they take turns on a file lock)
//  * data area is mapped twice back to back, so a message never wraps. no split copies ever (ﾉ◕ヮ◕)ﾉ
//  * zero-copy: write in place with reserve/commit, read in place with peek/release
//  * blocking uses futex. if nobody is sleeping we skip the syscall
//  * roles are file locks, so kill -9 frees them and the other side notices
//  * nothing is visible before commit. not consumed before release (so a crash means redelivery)
#pragma once
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <fcntl.h>
#if !defined(__linux__) && !defined(SHMIPC_PORTABLE)
#define SHMIPC_PORTABLE 1
#endif
#ifndef SHMIPC_PORTABLE
#include <linux/futex.h>
#include <sched.h>
#include <sys/syscall.h>
#else
#include <sys/file.h>
#endif
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <climits>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <new>
#include <stdexcept>
#include <string>
#include <system_error>

namespace shmipc {

constexpr uint64_t kMagic = 0x3130435049'4D4853ULL;
#ifdef SHMIPC_PORTABLE
constexpr uint32_t kVersion = 0x10002;  // different locking/wakeup, so don't let the two backends mix
#else
constexpr uint32_t kVersion = 2;
#endif
constexpr uint64_t kRecHdr = 16, kAlign = 16;

enum class Role { Producer = 0, Consumer = 1, SharedProducer = 2 };
enum class Status { Ok, Timeout, Closed };

struct Header {
  uint64_t magic;
  uint32_t version;
  uint32_t data_offset;
  uint64_t capacity;
  alignas(128) std::atomic<uint64_t> head;         // producer writes
  alignas(128) std::atomic<uint64_t> tail;         // consumer writes
  alignas(128) std::atomic<uint32_t> data_seq;     // futex: "there's data"
  std::atomic<uint32_t> consumer_waiting;
  alignas(128) std::atomic<uint32_t> space_seq;    // futex: "there's room"
  std::atomic<uint32_t> producer_waiting;
  alignas(128) std::atomic<uint32_t> attach_count[2];
};
static_assert(std::atomic<uint64_t>::is_always_lock_free, "need lock-free u64");
static_assert(std::atomic<uint32_t>::is_always_lock_free, "need lock-free u32");

struct RecordHeader { uint32_t len, tag; uint64_t reserved; };
static_assert(sizeof(RecordHeader) == kRecHdr, "record header size");

struct Message { const uint8_t* data; uint32_t len; uint32_t tag; };

[[noreturn]] inline void sys_fail(const std::string& what) {
  throw std::system_error(errno, std::generic_category(), what);
}
// a name with '/' is a path. otherwise it lives in $SHMIPC_DIR (default /dev/shm or /tmp)
inline std::string path_of(const std::string& name) {
  if (name.empty() || name.find('\0') != std::string::npos)
    throw std::invalid_argument("bad channel name");
  if (name.find('/') != std::string::npos) return name;
  const char* dir = std::getenv("SHMIPC_DIR");
#ifdef SHMIPC_PORTABLE
  if (!dir || !*dir) dir = "/tmp";
#else
  if (!dir || !*dir) dir = "/dev/shm";
#endif
  return std::string(dir) + "/shmipc." + name;
}

struct Info { uint64_t capacity, pending; bool producer_alive, consumer_alive; };

namespace detail {
// role locks. slot 0 = producer here, 1 = consumer here, 2 = write mutex for shared producers. kernel drops them on death
#ifndef SHMIPC_PORTABLE
struct Locks {
  int fd = -1;
  void open(int channel_fd, const std::string&) { fd = channel_fd; }
  bool try_lock(int slot, bool exclusive) {
    struct flock lk {};
    lk.l_type = exclusive ? F_WRLCK : F_RDLCK; lk.l_whence = SEEK_SET; lk.l_start = slot; lk.l_len = 1;
    if (fcntl(fd, F_OFD_SETLK, &lk) == 0) return true;
    if (errno == EAGAIN || errno == EACCES) return false;
    sys_fail("lock");
  }
  void unlock(int slot) {
    struct flock lk {};
    lk.l_type = F_UNLCK; lk.l_whence = SEEK_SET; lk.l_start = slot; lk.l_len = 1;
    fcntl(fd, F_OFD_SETLK, &lk);
  }
  bool held(int slot) const {  // held by somebody *else*?
    struct flock lk {};
    lk.l_type = F_WRLCK; lk.l_whence = SEEK_SET; lk.l_start = slot; lk.l_len = 1;
    return fcntl(fd, F_OFD_GETLK, &lk) == 0 && lk.l_type != F_UNLCK;
  }
  void close() {}
};
#else
struct Locks {
  int fds[3] = {-1, -1, -1};
  std::string base;
  static std::string file(const std::string& b, int slot) { return b + ".l" + std::to_string(slot); }
  void open(int, const std::string& path) {
    base = path;
    for (int i = 0; i < 3; ++i) {
      fds[i] = ::open(file(path, i).c_str(), O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW, 0600);
      if (fds[i] < 0) sys_fail("open lock file");
    }
  }
  bool try_lock(int slot, bool exclusive) {
    if (flock(fds[slot], (exclusive ? LOCK_EX : LOCK_SH) | LOCK_NB) == 0) return true;
    if (errno == EWOULDBLOCK || errno == EINTR) return false;
    sys_fail("flock");
  }
  void unlock(int slot) { flock(fds[slot], LOCK_UN); }
  bool held(int slot) const {
    const int f = ::open(file(base, slot).c_str(), O_RDWR | O_CLOEXEC);
    if (f < 0) return false;
    const bool busy = flock(f, LOCK_EX | LOCK_NB) != 0;
    ::close(f);
    return busy;
  }
  void close() { for (int& f : fds) { if (f >= 0) ::close(f); f = -1; } }
};
#endif
inline void sleep_us(int64_t us) {
  timespec ts{static_cast<time_t>(us / 1000000), static_cast<long>(us % 1000000) * 1000};
  nanosleep(&ts, nullptr);
}
}  // namespace detail

class Channel {
 public:
  // atomic create: set everything up in a temp file, then link() it into place.
  // returns false if the channel already exists
  static bool create(const std::string& name, uint64_t min_capacity) {
    if (min_capacity > (1ULL << 30)) throw std::invalid_argument("capacity > 1 GiB");
    const uint64_t page = static_cast<uint64_t>(sysconf(_SC_PAGESIZE));
    uint64_t cap = page;
    while (cap < min_capacity) cap <<= 1;
    const std::string path = path_of(name);
    std::string tmp = path + ".tmp.XXXXXX";
    int fd = mkstemp(&tmp[0]);  // mode 0600
    if (fd < 0) sys_fail("create " + tmp);
    fcntl(fd, F_SETFD, FD_CLOEXEC);
    // grab the pages now. a SIGBUS later because /dev/shm filled up is no fun (╥﹏╥)
#ifdef __linux__
    int err = posix_fallocate(fd, 0, static_cast<off_t>(page + cap));
#else
    int err = ftruncate(fd, static_cast<off_t>(page + cap)) ? errno : 0;
#endif
    void* p = MAP_FAILED;
    if (!err) {
      p = mmap(nullptr, page, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
      if (p == MAP_FAILED) err = errno;
    }
    bool created = false;
    if (!err) {
      Header* h = new (p) Header();
      h->version = kVersion;
      h->data_offset = static_cast<uint32_t>(page);
      h->capacity = cap;
      h->magic = kMagic;
      munmap(p, page);
      if (link(tmp.c_str(), path.c_str()) == 0) created = true;
      else if (errno != EEXIST) err = errno;
    }
    close(fd);
    ::unlink(tmp.c_str());
    if (err) { errno = err; sys_fail("create " + path); }
    return created;
  }

  static bool remove(const std::string& name) {
    const std::string path = path_of(name);
    const bool removed = ::unlink(path.c_str()) == 0;
#ifdef SHMIPC_PORTABLE
    if (removed) for (int i = 0; i < 3; ++i) ::unlink(detail::Locks::file(path, i).c_str());
#endif
    return removed;
  }

  // peek at channel state without taking a role
  static Info info(const std::string& name) {
    const std::string path = path_of(name);
    const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) sys_fail("open " + path);
    struct stat st {};
    const size_t page = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    void* p = MAP_FAILED;
    if (fstat(fd, &st) == 0 && static_cast<size_t>(st.st_size) > page)
      p = mmap(nullptr, page, PROT_READ, MAP_SHARED, fd, 0);
    const Header* h = static_cast<const Header*>(p);
    if (p == MAP_FAILED || h->magic != kMagic || h->version != kVersion) {
      if (p != MAP_FAILED) munmap(p, page);
      ::close(fd);
      throw std::runtime_error("not a compatible shmipc channel: " + path);
    }
    const uint64_t t = h->tail.load(), hd = h->head.load();
    Info out{h->capacity, hd - t, false, false};
    detail::Locks locks;
    try { locks.open(fd, path); out.producer_alive = locks.held(0); out.consumer_alive = locks.held(1); }
    catch (...) { locks.close(); munmap(p, page); ::close(fd); throw; }
    locks.close(); munmap(p, page); ::close(fd);
    return out;
  }

  Channel(const std::string& name, Role role) : role_(role) {
    try { open_map(path_of(name)); }
    catch (...) { cleanup(); throw; }
  }
  ~Channel() { close_channel(); }
  Channel(const Channel&) = delete;
  Channel& operator=(const Channel&) = delete;

  Role role() const { return role_; }
  uint64_t capacity() const { return cap_; }
  uint64_t max_message() const { return cap_ - kRecHdr; }
  bool is_open() const { return h_ != nullptr; }
  uint64_t pending_bytes() const {
    check_open();
    return h_->head.load(std::memory_order_acquire) - h_->tail.load(std::memory_order_acquire);
  }

  // --- producer ---
  // on success *out points at len writable bytes. timeout_us: <0 forever, 0 don't block
  Status reserve(uint64_t len, int64_t timeout_us, uint8_t** out) {
    require_producer();
    if (reserved_) throw std::logic_error("previous reservation not committed/aborted");
    if (len > max_message()) throw std::length_error("message larger than channel capacity");
    const uint64_t need = record_size(len);
    const auto start = std::chrono::steady_clock::now();
    if (role_ == Role::SharedProducer) {  // queue for the write lock, the timeout covers this wait too
      for (int64_t nap = 1; !locks_.try_lock(2, true); nap = nap < 500 ? nap * 2 : 1000) {
        if (timeout_us >= 0 && elapsed_us(start) >= timeout_us) return Status::Timeout;
        detail::sleep_us(nap);
      }
      if (timeout_us > 0) {
        const int64_t left = timeout_us - elapsed_us(start);
        timeout_us = left > 0 ? left : 0;
      }
    }
    const uint64_t head = h_->head.load(std::memory_order_acquire);
    // keep this as an addition! with several producers cached_ can be more than a lap behind and subtracting underflows (-_-;)
    auto has_space = [&] {
      if (head - cached_ + need <= cap_) return true;
      cached_ = h_->tail.load(std::memory_order_acquire);
      return head - cached_ + need <= cap_;
    };
    Status s;
    try { s = wait(has_space, h_->space_seq, h_->producer_waiting, timeout_us); }
    catch (...) { unlock_writer(); throw; }
    if (s != Status::Ok) { unlock_writer(); return s; }
    reserved_ = true;
    reserved_len_ = len;
    *out = data_ + (head & (cap_ - 1)) + kRecHdr;
    return Status::Ok;
  }
  void commit(uint64_t len, uint32_t tag) {
    require_producer();
    if (!reserved_) throw std::logic_error("nothing reserved");
    if (len > reserved_len_) throw std::length_error("commit larger than reservation");
    const uint64_t head = h_->head.load(std::memory_order_relaxed);
    RecordHeader r{static_cast<uint32_t>(len), tag, 0};
    std::memcpy(data_ + (head & (cap_ - 1)), &r, sizeof r);
    h_->head.store(head + record_size(len), std::memory_order_release);
    reserved_ = false;
    unlock_writer();
    notify(h_->data_seq, h_->consumer_waiting);
  }
  void abort() {
    if (reserved_ && h_ && getpid() == pid_) unlock_writer();
    reserved_ = false;
  }

  // --- consumer ---
  // pointer stays valid until release()
  Status peek(int64_t timeout_us, Message* out) {
    require(Role::Consumer);
    if (peeked_) throw std::logic_error("previous message not released");
    const uint64_t tail = h_->tail.load(std::memory_order_relaxed);
    auto has_data = [&] {
      if (cached_ != tail) return true;
      cached_ = h_->head.load(std::memory_order_acquire);
      return cached_ != tail;
    };
    cached_ = h_->head.load(std::memory_order_acquire);
    Status s = wait(has_data, h_->data_seq, h_->consumer_waiting, timeout_us);
    if (s != Status::Ok) return s;
    const uint8_t* p = data_ + (tail & (cap_ - 1));
    RecordHeader r;
    std::memcpy(&r, p, sizeof r);
    const uint64_t avail = cached_ - tail;
    if (avail > cap_ || r.len > max_message() || record_size(r.len) > avail)
      throw std::runtime_error("channel corrupted");
    peeked_ = true;
    peeked_size_ = record_size(r.len);
    *out = Message{p + kRecHdr, r.len, r.tag};
    return Status::Ok;
  }
  void release() {
    require(Role::Consumer);
    if (!peeked_) throw std::logic_error("nothing to release");
    h_->tail.store(h_->tail.load(std::memory_order_relaxed) + peeked_size_,
                   std::memory_order_release);
    peeked_ = false;
    notify(h_->space_seq, h_->producer_waiting);
  }
  // put it back without consuming, next peek returns the same one
  void unpeek() { peeked_ = false; }

  // just wait until readable, takes nothing. the async binding needs this
  Status wait_readable(int64_t timeout_us) {
    require(Role::Consumer);
    const uint64_t tail = h_->tail.load(std::memory_order_relaxed);
    return wait([&] { return h_->head.load(std::memory_order_acquire) != tail; },
                h_->data_seq, h_->consumer_waiting, timeout_us);
  }

  void close_channel() {
    if (!h_) return;
    if (getpid() != pid_) { cleanup(); return; }  // forked child: only drop our own mapping, don't touch the parent's stuff
    abort();
    locks_.unlock(static_cast<int>(role_ == Role::Consumer));  // drop the role lock first, THEN wake the peer so it sees we're gone
    auto& seq = role_ == Role::Consumer ? h_->space_seq : h_->data_seq;
    seq.fetch_add(1);
    wake(seq);
    cleanup();
  }

 private:
  static uint64_t record_size(uint64_t len) { return (len + kRecHdr + kAlign - 1) & ~(kAlign - 1); }
  static int64_t elapsed_us(std::chrono::steady_clock::time_point t) {
    return std::chrono::duration_cast<std::chrono::microseconds>(
               std::chrono::steady_clock::now() - t).count();
  }
  static void wake(std::atomic<uint32_t>& a) {
#ifndef SHMIPC_PORTABLE
    syscall(SYS_futex, reinterpret_cast<uint32_t*>(&a), FUTEX_WAKE, INT_MAX, nullptr, nullptr, 0);
#else
    (void)a;
#endif
  }
  // sleep until woken or timeout. no cross-process futex in portable mode, so poll with backoff (1us -> 1ms)
  static void sleep_on(std::atomic<uint32_t>& a, uint32_t expected, int64_t slice_us, int64_t& nap) {
#ifndef SHMIPC_PORTABLE
    (void)nap;
    timespec ts{static_cast<time_t>(slice_us / 1000000), static_cast<long>(slice_us % 1000000) * 1000};
    syscall(SYS_futex, reinterpret_cast<uint32_t*>(&a), FUTEX_WAIT, expected, &ts, nullptr, 0);
#else
    (void)a; (void)expected;
    detail::sleep_us(nap < slice_us ? nap : slice_us);
    nap = nap < 500 ? nap * 2 : 1000;
#endif
  }
  static void cpu_relax() {
#if defined(__x86_64__)
    __builtin_ia32_pause();
#elif defined(__aarch64__)
    asm volatile("yield");
#endif
  }
  void check_open() const {
    if (!h_) throw std::logic_error("channel closed");
    if (getpid() != pid_) throw std::logic_error("channel cannot be used across fork(); reopen it");
  }
  void require_producer() const {
    check_open();
    if (role_ == Role::Consumer) throw std::logic_error("operation not allowed for this role");
  }
  void unlock_writer() { if (role_ == Role::SharedProducer) locks_.unlock(2); }
  void require(Role r) const {
    check_open();
    if (role_ != r) throw std::logic_error("operation not allowed for this role");
  }

  void open_map(const std::string& path) {
    fd_ = ::open(path.c_str(), O_RDWR | O_CLOEXEC | O_NOFOLLOW);
    if (fd_ < 0) sys_fail("open " + path);
    pid_ = getpid();
    locks_.open(fd_, path);
    const int slot = static_cast<int>(role_ == Role::Consumer);
    // retry a bit: the portable liveness probe grabs the lock for a split second
    for (int i = 0; !locks_.try_lock(slot, role_ != Role::SharedProducer); ++i) {
      if (i == 20) throw std::runtime_error("this role is already taken on channel " + path);
      detail::sleep_us(1000);
    }
    struct stat st {};
    if (fstat(fd_, &st) != 0) sys_fail("fstat");
    const uint64_t page = static_cast<uint64_t>(sysconf(_SC_PAGESIZE));
    struct { uint64_t magic; uint32_t version, off; uint64_t cap; } pre{};
    if (pread(fd_, &pre, sizeof pre, 0) != static_cast<ssize_t>(sizeof pre) || pre.magic != kMagic ||
        pre.version != kVersion || pre.off != page || pre.cap < page || (pre.cap & (pre.cap - 1)) ||
        static_cast<uint64_t>(st.st_size) != page + pre.cap)
      throw std::runtime_error("not a compatible shmipc channel: " + path);
    cap_ = pre.cap;
    map_len_ = page + 2 * cap_;
    void* base = mmap(nullptr, map_len_, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (base == MAP_FAILED) sys_fail("mmap reserve");
    base_ = static_cast<uint8_t*>(base);
    if (mmap(base_, page + cap_, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_FIXED, fd_, 0) == MAP_FAILED ||
        mmap(base_ + page + cap_, cap_, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_FIXED, fd_,
             static_cast<off_t>(page)) == MAP_FAILED)
      sys_fail("mmap ring");
    h_ = reinterpret_cast<Header*>(base_);
    data_ = base_ + page;
    h_->attach_count[slot].fetch_add(1);
    cached_ = role_ != Role::Consumer ? h_->tail.load(std::memory_order_acquire)
                                      : h_->head.load(std::memory_order_acquire);
    // only a peer we actually saw this session can "leave". leftovers from older sessions don't count
    peer_base_ = h_->attach_count[1 - slot].load();
    peer_seen_ = locks_.held(1 - slot);
#ifndef SHMIPC_PORTABLE
    cpu_set_t set;
    spins_ = (sched_getaffinity(0, sizeof set, &set) == 0 && CPU_COUNT(&set) > 1) ? 4000 : 0;
#else
    spins_ = sysconf(_SC_NPROCESSORS_ONLN) > 1 ? 4000 : 0;
#endif
  }
  void cleanup() {
    if (base_) munmap(base_, map_len_);
    locks_.close();
    if (fd_ >= 0) ::close(fd_);
    base_ = data_ = nullptr; h_ = nullptr; fd_ = -1;
  }

  bool peer_gone() const {
    const int peer = role_ == Role::Consumer ? 0 : 1;
    if (!peer_seen_ && h_->attach_count[peer].load() == peer_base_) return false;  // nobody showed up yet, keep waiting
    return !locks_.held(peer);
  }
  // Dekker handshake. waiter: set flag, fence, recheck. notifier: publish, fence, check flag. don't reorder these (｀・ω・´)
  static void notify(std::atomic<uint32_t>& seq, std::atomic<uint32_t>& waiting) {
    std::atomic_thread_fence(std::memory_order_seq_cst);
    if (waiting.load(std::memory_order_relaxed)) {
      seq.fetch_add(1);
      wake(seq);
    }
  }
  template <class Ready>
  Status wait(Ready ready, std::atomic<uint32_t>& seq, std::atomic<uint32_t>& waiting,
              int64_t timeout_us) {
    if (ready()) return Status::Ok;
    if (timeout_us == 0) return peer_gone() ? (ready() ? Status::Ok : Status::Closed) : Status::Timeout;
    for (int i = 0; i < spins_; ++i) { cpu_relax(); if (ready()) return Status::Ok; }
    const auto start = std::chrono::steady_clock::now();
    int64_t nap = 1;
    for (;;) {
      const uint32_t s = seq.load();
      waiting.store(1);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      Status result = Status::Ok;
      bool done = true;
      if (ready()) result = Status::Ok;
      else if (peer_gone()) result = ready() ? Status::Ok : Status::Closed;
      else {
        int64_t slice = 100000;  // wake every 100ms anyway, in case the peer crashed without saying bye
        if (timeout_us > 0) {
          const int64_t left = timeout_us - elapsed_us(start);
          if (left <= 0) result = Status::Timeout;
          else if (left < slice) slice = left;
        }
        if (result != Status::Timeout) {
          sleep_on(seq, s, slice, nap);
          done = false;
        }
      }
      waiting.store(0, std::memory_order_relaxed);
      if (done) return result;
    }
  }

  Role role_;
  detail::Locks locks_;
  pid_t pid_ = 0;
  int fd_ = -1, spins_ = 0;
  uint8_t *base_ = nullptr, *data_ = nullptr;
  Header* h_ = nullptr;
  uint64_t cap_ = 0, map_len_ = 0, cached_ = 0, reserved_len_ = 0, peeked_size_ = 0;
  uint32_t peer_base_ = 0;
  bool reserved_ = false, peeked_ = false, peer_seen_ = false;
};

}  // namespace shmipc

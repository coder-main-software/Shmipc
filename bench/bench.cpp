// cross-process bench: ping-pong latency (vs unix socket) + throughput
#include <sys/socket.h>
#include <sys/wait.h>
#include <algorithm>
#include <cstdio>
#include <vector>
#include "../include/shmipc.hpp"
using namespace shmipc;
using clk = std::chrono::steady_clock;

static void put(Channel& c, size_t n) {
  uint8_t* p; if (c.reserve(n, -1, &p) != Status::Ok) _exit(2);
  p[0] = 1; c.commit(n, 0);
}
static void take(Channel& c) {
  Message m; if (c.peek(-1, &m) != Status::Ok) _exit(3);
  c.release();
}
static void report(const char* label, std::vector<double>& v) {
  std::sort(v.begin(), v.end());
  printf("%-22s RTT p50 %7.2f us   p99 %7.2f us\n", label, v[v.size() / 2], v[v.size() * 99 / 100]);
}
static void rw(int fd, char* b, size_t n, bool wr) {
  while (n) { ssize_t k = wr ? write(fd, b, n) : read(fd, b, n); if (k <= 0) _exit(4); b += k; n -= k; }
}

int main() {
  setvbuf(stdout, nullptr, _IONBF, 0);
  const int N = 20000;
  Channel::remove("bench.a"); Channel::remove("bench.b");
  Channel::create("bench.a", 64 << 20); Channel::create("bench.b", 64 << 20);
  for (size_t size : {64UL, 65536UL}) {
    printf("-- message %zu bytes --\n", size);
    if (fork() == 0) {
      Channel in("bench.a", Role::Consumer), out("bench.b", Role::Producer);
      for (int i = 0; i < N; ++i) { take(in); put(out, size); }
      _exit(0);
    }
    {
      Channel out("bench.a", Role::Producer), in("bench.b", Role::Consumer);
      std::vector<double> v;
      for (int i = 0; i < N; ++i) {
        auto t = clk::now(); put(out, size); take(in);
        v.push_back(std::chrono::duration<double, std::micro>(clk::now() - t).count());
      }
      wait(nullptr);
      report("shmipc (zero-copy)", v);
    }
    int s[2]; if (socketpair(AF_UNIX, SOCK_STREAM, 0, s)) return 1;
    std::vector<char> buf(size, 1);
    if (fork() == 0) {
      for (int i = 0; i < N; ++i) { rw(s[1], buf.data(), size, false); rw(s[1], buf.data(), size, true); }
      _exit(0);
    }
    std::vector<double> v;
    for (int i = 0; i < N; ++i) {
      auto t = clk::now(); rw(s[0], buf.data(), size, true); rw(s[0], buf.data(), size, false);
      v.push_back(std::chrono::duration<double, std::micro>(clk::now() - t).count());
    }
    wait(nullptr); close(s[0]); close(s[1]);
    report("unix socket", v);
  }
  // throughput. producer really fills the buffer, consumer really reads it, no cheating (￣ー￣)
  const size_t MB = 1 << 20; const int count = 4096;
  auto t = clk::now();
  if (fork() == 0) {
    Channel in("bench.a", Role::Consumer); uint64_t sum = 0;
    for (int i = 0; i < count; ++i) {
      Message m; if (in.peek(-1, &m) != Status::Ok) _exit(3);
      const uint64_t* q = reinterpret_cast<const uint64_t*>(m.data);
      for (size_t k = 0; k < m.len / 8; ++k) sum += q[k];
      in.release();
    }
    _exit(sum ? 0 : 1);
  }
  {
    Channel out("bench.a", Role::Producer);
    for (int i = 0; i < count; ++i) {
      uint8_t* p; if (out.reserve(MB, -1, &p) != Status::Ok) return 1;
      memset(p, 1, MB); out.commit(MB, 0);
    }
    int st; wait(&st);
    double sec = std::chrono::duration<double>(clk::now() - t).count();
    printf("-- throughput (fill + checksum, 1 MiB msgs): %.2f GiB/s\n", count / 1024.0 / sec);
  }
  Channel::remove("bench.a"); Channel::remove("bench.b");
}

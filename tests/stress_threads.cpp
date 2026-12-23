// threaded hammer test for ASan/UBSan/TSan: 1 consumer, 4 shared producers (ง •̀_•́)ง
#include <cstdio>
#include <thread>
#include <vector>
#include "../include/shmipc.hpp"
using namespace shmipc;
#define CHECK(x) do { if (!(x)) { fprintf(stderr, "FAIL line %d\n", __LINE__); std::abort(); } } while (0)
int main() {
  const std::string name = "t.san." + std::to_string(getpid());
  CHECK(Channel::create(name, 8192));
  Channel rx(name, Role::Consumer);
  const int K = 4, N = 20000;
  std::vector<std::thread> ts;
  for (int k = 0; k < K; ++k) ts.emplace_back([&, k] {
    Channel tx(name, Role::SharedProducer);
    for (int i = 0; i < N; ++i) {
      const uint32_t len = 4 + (i * 97 + k) % 4000;
      uint8_t* p;
      CHECK(tx.reserve(len, 10000000, &p) == Status::Ok);
      std::memcpy(p, &i, 4);
      std::memset(p + 4, k, len - 4);
      tx.commit(len, k);
    }
  });
  int next[K] = {};
  for (int n = 0; n < K * N; ++n) {
    Message m;
    CHECK(rx.peek(10000000, &m) == Status::Ok);
    int i; std::memcpy(&i, m.data, 4);
    CHECK(i == next[m.tag]++);
    CHECK(m.len == 4 + (i * 97 + m.tag) % 4000);
    for (uint32_t j = 4; j < m.len; ++j) CHECK(m.data[j] == m.tag);
    rx.release();
  }
  for (auto& t : ts) t.join();
  Channel::remove(name);
  puts("PASS c++ threaded stress");
}

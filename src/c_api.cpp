#include <memory>
#include "../include/shmipc.h"
#include "../include/shmipc.hpp"
using namespace shmipc;

struct shmipc_channel { std::unique_ptr<Channel> ch; };
static thread_local std::string g_error;

template <class F> static int guard(F f) {
  try { return f(); }
  catch (const std::exception& e) { g_error = e.what(); }
  catch (...) { g_error = "unknown error"; }
  return SHMIPC_ERROR;
}
extern "C" {
const char* shmipc_last_error(void) { return g_error.c_str(); }
int shmipc_create(const char* n, uint64_t cap) { return guard([&] { return Channel::create(n, cap) ? 1 : 0; }); }
int shmipc_unlink(const char* n) { return guard([&] { return Channel::remove(n) ? 1 : 0; }); }
shmipc_channel* shmipc_open(const char* n, int role) {
  shmipc_channel* out = nullptr;
  guard([&] {
    if (role < 0 || role > 2) throw std::invalid_argument("bad role");
    auto h = std::make_unique<shmipc_channel>();
    h->ch = std::make_unique<Channel>(n, static_cast<Role>(role));
    out = h.release();
    return 0;
  });
  return out;
}
void shmipc_close(shmipc_channel* c) { delete c; }
int shmipc_reserve(shmipc_channel* c, uint64_t len, int64_t t, uint8_t** out) {
  return guard([&] { return static_cast<int>(c->ch->reserve(len, t, out)); });
}
int shmipc_commit(shmipc_channel* c, uint64_t len, uint32_t tag) {
  return guard([&] { c->ch->commit(len, tag); return 0; });
}
int shmipc_abort(shmipc_channel* c) { return guard([&] { c->ch->abort(); return 0; }); }
int shmipc_peek(shmipc_channel* c, int64_t t, const uint8_t** data, uint32_t* len, uint32_t* tag) {
  return guard([&] {
    Message m{};
    const Status s = c->ch->peek(t, &m);
    if (s == Status::Ok) { *data = m.data; *len = m.len; *tag = m.tag; }
    return static_cast<int>(s);
  });
}
int shmipc_release(shmipc_channel* c) { return guard([&] { c->ch->release(); return 0; }); }
}

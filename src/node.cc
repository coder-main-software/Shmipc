// N-API binding. views only live inside the callback: we detach the ArrayBuffer on return,
// so a stashed view just has length 0 instead of reading recycled memory or segfaulting (•̀ᴗ•́)و
#include <node_api.h>
#include <string>
#include "../include/shmipc.hpp"
using namespace shmipc;

struct Obj { Channel* ch = nullptr; bool busy = false; };
#define CHECK(x) do { if ((x) != napi_ok) return nullptr; } while (0)

static napi_value fail(napi_env env, const char* code, const char* msg) {
  napi_throw_error(env, code, msg);
  return nullptr;
}
#define GUARD(...) try { __VA_ARGS__ } catch (const std::exception& e) { return fail(env, "ESHMIPC", e.what()); }

static bool get_string(napi_env env, napi_value v, std::string* out) {
  size_t n = 0;
  if (napi_get_value_string_utf8(env, v, nullptr, 0, &n) != napi_ok) return false;
  out->assign(n + 1, '\0');
  napi_get_value_string_utf8(env, v, &(*out)[0], n + 1, &n);
  out->resize(n);
  return true;
}
static int64_t to_us(napi_env env, napi_value v) {  // undefined/negative = forever
  double ms = -1;
  if (napi_get_value_double(env, v, &ms) != napi_ok || !(ms >= 0)) return -1;
  return ms > 1e12 ? -1 : static_cast<int64_t>(ms * 1000);
}
static Obj* unwrap(napi_env env, napi_value self) {
  Obj* o = nullptr;
  if (napi_unwrap(env, self, reinterpret_cast<void**>(&o)) != napi_ok || !o || !o->ch || !o->ch->is_open()) {
    fail(env, "ECLOSED", "channel closed"); return nullptr;
  }
  if (o->busy) { fail(env, "EBUSY", "channel is busy (callback or async wait in progress)"); return nullptr; }
  return o;
}
#define ARGS(n) size_t argc = n; napi_value argv[n], self; \
  CHECK(napi_get_cb_info(env, info, &argc, argv, &self, nullptr));

static napi_value Ctor(napi_env env, napi_callback_info info) {
  ARGS(2);
  std::string name, role;
  if (!get_string(env, argv[0], &name) || !get_string(env, argv[1], &role) ||
      (role != "producer" && role != "consumer" && role != "shared_producer"))
    return fail(env, "EARG", "new Channel(name, 'producer'|'shared_producer'|'consumer')");
  GUARD(
    Obj* o = new Obj();
    try {
      o->ch = new Channel(name, role == "producer" ? Role::Producer
                                : role == "consumer" ? Role::Consumer : Role::SharedProducer);
    }
    catch (...) { delete o; throw; }
    CHECK(napi_wrap(env, self, o, [](napi_env, void* p, void*) {
      Obj* x = static_cast<Obj*>(p); delete x->ch; delete x; }, nullptr, nullptr));
  )
  return self;
}

// temp view over shm, call fn(view, tag), detach right after
static bool call_with_view(napi_env env, Obj* o, napi_value fn, uint8_t* p, size_t n,
                           uint32_t tag, napi_value* result) {
  napi_value ab, view, args[2], undef;
  napi_get_undefined(env, &undef);
  if (napi_create_external_arraybuffer(env, p, n, nullptr, nullptr, &ab) != napi_ok) {
    fail(env, "EVIEW", "external ArrayBuffer not supported by this runtime");
    return false;
  }
  napi_create_typedarray(env, napi_uint8_array, n, ab, 0, &view);
  args[0] = view;
  napi_create_uint32(env, tag, &args[1]);
  o->busy = true;
  napi_status s = napi_call_function(env, undef, fn, 2, args, result);
  o->busy = false;
  bool pending = false;
  napi_is_exception_pending(env, &pending);
  napi_value exc = nullptr;
  if (pending) napi_get_and_clear_last_exception(env, &exc);
  napi_detach_arraybuffer(env, ab);
  if (exc) napi_throw(env, exc);
  if (s != napi_ok || pending) return false;
  bool is_promise = false;
  napi_is_promise(env, *result, &is_promise);
  if (is_promise) {  // an async callback would lose the view after its first await, so just refuse
    fail(env, "EARG", "callback must be synchronous");
    return false;
  }
  return true;
}
static napi_value status_error(napi_env env, Status s) {
  return s == Status::Closed ? fail(env, "EPEERCLOSED", "peer closed or died")
                             : fail(env, "ETIMEDOUT", "timed out");
}

// write(size, fill(view, tag) -> nbytes|undefined, tag=0, timeoutMs=-1)
static napi_value Write(napi_env env, napi_callback_info info) {
  ARGS(4);
  Obj* o = unwrap(env, self);
  if (!o) return nullptr;
  double size = -1; uint32_t tag = 0;
  if (argc < 2 || napi_get_value_double(env, argv[0], &size) != napi_ok || !(size >= 0 && size <= 1e10))
    return fail(env, "EARG", "write(size, fill, tag, timeoutMs)");
  if (argc > 2) napi_get_value_uint32(env, argv[2], &tag);
  const int64_t us = argc > 3 ? to_us(env, argv[3]) : -1;
  GUARD(
    uint8_t* p = nullptr;
    Status s = o->ch->reserve(static_cast<uint64_t>(size), us, &p);
    if (s != Status::Ok) return status_error(env, s);
    napi_value ret;
    if (!call_with_view(env, o, argv[1], p, static_cast<size_t>(size), tag, &ret)) {
      o->ch->abort(); return nullptr;
    }
    double used = size;
    napi_valuetype t; napi_typeof(env, ret, &t);
    if (t == napi_number) napi_get_value_double(env, ret, &used);
    if (!(used >= 0 && used <= size)) { o->ch->abort(); return fail(env, "EARG", "bad byte count"); }
    o->ch->commit(static_cast<uint64_t>(used), tag);
  )
  return nullptr;
}
// send(uint8array, tag=0, timeoutMs=-1), one copy
static napi_value Send(napi_env env, napi_callback_info info) {
  ARGS(3);
  Obj* o = unwrap(env, self);
  if (!o) return nullptr;
  napi_typedarray_type type; size_t len = 0; void* data = nullptr; uint32_t tag = 0;
  if (argc < 1 || napi_get_typedarray_info(env, argv[0], &type, &len, &data, nullptr, nullptr) != napi_ok ||
      (type != napi_uint8_array && type != napi_uint8_clamped_array))
    return fail(env, "EARG", "send(Uint8Array|Buffer, tag, timeoutMs)");
  if (argc > 1) napi_get_value_uint32(env, argv[1], &tag);
  const int64_t us = argc > 2 ? to_us(env, argv[2]) : -1;
  GUARD(
    uint8_t* p = nullptr;
    Status s = o->ch->reserve(len, us, &p);
    if (s != Status::Ok) return status_error(env, s);
    if (len) std::memcpy(p, data, len);
    o->ch->commit(len, tag);
  )
  return nullptr;
}
// read(fn(view, tag), timeoutMs=-1) returns whatever fn returns. if fn throws the message stays
static napi_value Read(napi_env env, napi_callback_info info) {
  ARGS(2);
  Obj* o = unwrap(env, self);
  if (!o) return nullptr;
  if (argc < 1) return fail(env, "EARG", "read(fn, timeoutMs)");
  const int64_t us = argc > 1 ? to_us(env, argv[1]) : -1;
  napi_value ret = nullptr;
  GUARD(
    Message m{};
    Status s = o->ch->peek(us, &m);
    if (s != Status::Ok) return status_error(env, s);
    if (!call_with_view(env, o, argv[0], const_cast<uint8_t*>(m.data), m.len, m.tag, &ret)) {
      o->ch->unpeek(); return nullptr;
    }
    o->ch->release();
  )
  return ret;
}

struct Wait {
  Obj* o; int64_t us; Status st = Status::Timeout; std::string err;
  napi_deferred def; napi_async_work work; napi_ref self;
};
// waitReadable(timeoutMs=100) -> Promise<boolean>, sleeps on the futex in a libuv worker
static napi_value WaitReadable(napi_env env, napi_callback_info info) {
  ARGS(1);
  Obj* o = unwrap(env, self);
  if (!o) return nullptr;
  if (o->ch->role() != Role::Consumer) return fail(env, "EARG", "consumer only");
  Wait* w = new Wait();
  w->o = o; w->us = argc > 0 ? to_us(env, argv[0]) : 100000;
  if (w->us < 0 || w->us > 100000) w->us = 100000;  // don't hog the threadpool
  napi_value promise, name;
  napi_create_promise(env, &w->def, &promise);
  napi_create_reference(env, self, 1, &w->self);
  napi_create_string_utf8(env, "shmipc.wait", NAPI_AUTO_LENGTH, &name);
  napi_create_async_work(env, nullptr, name,
    [](napi_env, void* d) {
      Wait* w = static_cast<Wait*>(d);
      try { w->st = w->o->ch->wait_readable(w->us); } catch (const std::exception& e) { w->err = e.what(); }
    },
    [](napi_env env, napi_status, void* d) {
      Wait* w = static_cast<Wait*>(d);
      w->o->busy = false;
      napi_value v, msg, code;
      if (w->err.empty() && w->st != Status::Closed) {
        napi_get_boolean(env, w->st == Status::Ok, &v);
        napi_resolve_deferred(env, w->def, v);
      } else {
        const bool closed = w->err.empty();
        napi_create_string_utf8(env, closed ? "peer closed or died" : w->err.c_str(), NAPI_AUTO_LENGTH, &msg);
        napi_create_string_utf8(env, closed ? "EPEERCLOSED" : "ESHMIPC", NAPI_AUTO_LENGTH, &code);
        napi_create_error(env, code, msg, &v);
        napi_reject_deferred(env, w->def, v);
      }
      napi_delete_reference(env, w->self);
      napi_delete_async_work(env, w->work);
      delete w;
    }, w, &w->work);
  o->busy = true;
  napi_queue_async_work(env, w->work);
  return promise;
}
static napi_value Close(napi_env env, napi_callback_info info) {
  ARGS(1);
  Obj* o = nullptr;
  CHECK(napi_unwrap(env, self, reinterpret_cast<void**>(&o)));
  if (o->busy) return fail(env, "EBUSY", "channel is busy");
  if (o->ch) o->ch->close_channel();
  return nullptr;
}
static napi_value Create(napi_env env, napi_callback_info info) {
  ARGS(2);
  std::string name; double cap = 64.0 * 1024 * 1024;
  if (argc < 1 || !get_string(env, argv[0], &name)) return fail(env, "EARG", "create(name, capacity)");
  if (argc > 1) napi_get_value_double(env, argv[1], &cap);
  if (!(cap >= 0 && cap <= 1e10)) return fail(env, "EARG", "bad capacity");
  napi_value r;
  GUARD(napi_get_boolean(env, Channel::create(name, static_cast<uint64_t>(cap)), &r);)
  return r;
}
static napi_value Unlink(napi_env env, napi_callback_info info) {
  ARGS(1);
  std::string name; napi_value r;
  if (argc < 1 || !get_string(env, argv[0], &name)) return fail(env, "EARG", "unlink(name)");
  GUARD(napi_get_boolean(env, Channel::remove(name), &r);)
  return r;
}

static napi_value Stat(napi_env env, napi_callback_info info) {
  ARGS(1);
  std::string name;
  if (argc < 1 || !get_string(env, argv[0], &name)) return fail(env, "EARG", "stat(name)");
  GUARD(
    const Info i = Channel::info(name);
    napi_value o, v;
    napi_create_object(env, &o);
    napi_create_double(env, static_cast<double>(i.capacity), &v); napi_set_named_property(env, o, "capacity", v);
    napi_create_double(env, static_cast<double>(i.pending), &v); napi_set_named_property(env, o, "pending", v);
    napi_get_boolean(env, i.producer_alive, &v); napi_set_named_property(env, o, "producerAlive", v);
    napi_get_boolean(env, i.consumer_alive, &v); napi_set_named_property(env, o, "consumerAlive", v);
    return o;
  )
}

NAPI_MODULE_INIT() {
#define M(n, f) {n, nullptr, f, nullptr, nullptr, nullptr, napi_default_method, nullptr}
  napi_property_descriptor methods[] = {M("write", Write), M("send", Send), M("read", Read),
    M("waitReadable", WaitReadable), M("close", Close)};
  napi_property_descriptor stat_prop = M("stat", Stat);
  CHECK(napi_define_properties(env, exports, 1, &stat_prop));
  napi_value cls;
  CHECK(napi_define_class(env, "Channel", NAPI_AUTO_LENGTH, Ctor, nullptr, 5, methods, &cls));
  napi_property_descriptor top[] = {M("create", Create), M("unlink", Unlink),
    {"Channel", nullptr, nullptr, nullptr, nullptr, cls, napi_enumerable, nullptr}};
  CHECK(napi_define_properties(env, exports, 3, top));
  return exports;
}

// CPython binding. the memory safety rules:
//  * Frame speaks the buffer protocol, so np.frombuffer / memoryview point right into shm
//  * while a view is alive, release/commit/close raise BufferError. never munmap under someone's feet (°ロ°)
#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include "../include/shmipc.hpp"
using namespace shmipc;

static PyObject* PeerClosed;

struct PyChan { PyObject_HEAD Channel* ch; Py_ssize_t exports; bool busy; };
struct PyFrame {
  PyObject_HEAD PyChan* owner; uint8_t* ptr; Py_ssize_t len; uint32_t tag;
  Py_ssize_t exports; bool writable, live;
};
static PyTypeObject ChanType = {PyVarObject_HEAD_INIT(nullptr, 0)};
static PyTypeObject FrameType = {PyVarObject_HEAD_INIT(nullptr, 0)};

static PyObject* raise_cpp() {
  try { throw; }
  catch (const std::system_error& e) {
    errno = e.code().value(); PyErr_SetFromErrno(PyExc_OSError);
  } catch (const std::length_error& e) { PyErr_SetString(PyExc_ValueError, e.what()); }
  catch (const std::invalid_argument& e) { PyErr_SetString(PyExc_ValueError, e.what()); }
  catch (const std::exception& e) { PyErr_SetString(PyExc_RuntimeError, e.what()); }
  return nullptr;
}
static bool usable(PyChan* c) {
  if (!c->ch || !c->ch->is_open()) { PyErr_SetString(PyExc_RuntimeError, "channel closed"); return false; }
  if (c->busy) { PyErr_SetString(PyExc_RuntimeError, "channel is in use by another thread"); return false; }
  return true;
}
static bool parse_timeout(PyObject* o, int64_t* us) {
  if (!o || o == Py_None) { *us = -1; return true; }
  double s = PyFloat_AsDouble(o);
  if (PyErr_Occurred()) return false;
  if (!(s >= 0 && s < 1e9)) { PyErr_SetString(PyExc_ValueError, "bad timeout"); return false; }
  *us = static_cast<int64_t>(s * 1e6);
  return true;
}
// wait in slices with the GIL released, so Ctrl-C still works
template <class Op> static bool blocking(PyChan* c, int64_t timeout_us, Op op) {
  c->busy = true;
  int64_t left = timeout_us;
  bool ok = false;
  for (;;) {
    const int64_t slice = (left < 0 || left > 100000) ? 100000 : left;
    Status st = Status::Timeout;
    std::exception_ptr ep;
    Py_BEGIN_ALLOW_THREADS
    try { st = op(slice); } catch (...) { ep = std::current_exception(); }
    Py_END_ALLOW_THREADS
    if (ep) { try { std::rethrow_exception(ep); } catch (...) { raise_cpp(); } break; }
    if (st == Status::Ok) { ok = true; break; }
    if (st == Status::Closed) { PyErr_SetString(PeerClosed, "peer closed or died"); break; }
    if (left >= 0 && (left -= slice) <= 0) { PyErr_SetString(PyExc_TimeoutError, "timed out"); break; }
    if (PyErr_CheckSignals()) break;
  }
  c->busy = false;
  return ok;
}
static PyObject* make_frame(PyChan* c, uint8_t* p, Py_ssize_t n, uint32_t tag, bool writable) {
  PyFrame* f = PyObject_New(PyFrame, &FrameType);
  if (!f) { if (writable) c->ch->abort(); else c->ch->unpeek(); return nullptr; }
  Py_INCREF(c);
  f->owner = c; f->ptr = p; f->len = n; f->tag = tag; f->exports = 0;
  f->writable = writable; f->live = true;
  return reinterpret_cast<PyObject*>(f);
}
// finish a Frame: ok=true commits/releases, false throws it away
static bool finish(PyFrame* f, bool ok, Py_ssize_t n) {
  if (!f->live) return true;
  if (ok && f->exports) {
    PyErr_SetString(PyExc_BufferError, "views of this frame are still alive (del your numpy/memoryview first)");
    return false;
  }
  if (!usable(f->owner)) return false;
  try {
    Channel* ch = f->owner->ch;
    if (f->writable) { if (ok) ch->commit(static_cast<uint64_t>(n), f->tag); else ch->abort(); }
    else { if (ok) ch->release(); else ch->unpeek(); }
  } catch (...) { raise_cpp(); return false; }
  f->live = false;
  return true;
}

static int frame_getbuffer(PyObject* o, Py_buffer* v, int flags) {
  PyFrame* f = reinterpret_cast<PyFrame*>(o);
  if (!f->live) { PyErr_SetString(PyExc_BufferError, "frame already released"); return -1; }
  if (PyBuffer_FillInfo(v, o, f->ptr, f->len, !f->writable, flags) < 0) return -1;
  f->exports++; f->owner->exports++;
  return 0;
}
static void frame_releasebuffer(PyObject* o, Py_buffer*) {
  PyFrame* f = reinterpret_cast<PyFrame*>(o);
  f->exports--; f->owner->exports--;
}
static void frame_dealloc(PyObject* o) {
  PyFrame* f = reinterpret_cast<PyFrame*>(o);
  // GC'd without being finished: discard (send not committed, recv not consumed)
  if (f->live && f->owner->ch && f->owner->ch->is_open()) {
    if (f->writable) f->owner->ch->abort(); else f->owner->ch->unpeek();
  }
  Py_DECREF(f->owner);
  PyObject_Free(o);
}
static PyObject* frame_commit(PyObject* o, PyObject* args) {
  PyFrame* f = reinterpret_cast<PyFrame*>(o);
  Py_ssize_t n = f->len;
  if (!PyArg_ParseTuple(args, "|n", &n)) return nullptr;
  if (!f->writable || n < 0 || n > f->len) { PyErr_SetString(PyExc_ValueError, "invalid commit"); return nullptr; }
  if (!finish(f, true, n)) return nullptr;
  Py_RETURN_NONE;
}
static PyObject* frame_release(PyObject* o, PyObject*) {
  PyFrame* f = reinterpret_cast<PyFrame*>(o);
  if (!finish(f, true, f->len)) return nullptr;
  Py_RETURN_NONE;
}
static PyObject* frame_enter(PyObject* o, PyObject*) { Py_INCREF(o); return o; }
static PyObject* frame_exit(PyObject* o, PyObject* args) {
  PyFrame* f = reinterpret_cast<PyFrame*>(o);
  const bool ok = PyTuple_GetItem(args, 0) == Py_None;
  if (!finish(f, ok, f->len)) return nullptr;
  Py_RETURN_FALSE;
}
static PyObject* frame_tag(PyObject* o, void*) { return PyLong_FromUnsignedLong(reinterpret_cast<PyFrame*>(o)->tag); }
static Py_ssize_t frame_len(PyObject* o) { return reinterpret_cast<PyFrame*>(o)->len; }

static int chan_init(PyObject* o, PyObject* args, PyObject* kw) {
  PyChan* c = reinterpret_cast<PyChan*>(o);
  const char *name, *role;
  static const char* kws[] = {"name", "role", nullptr};
  if (!PyArg_ParseTupleAndKeywords(args, kw, "ss", const_cast<char**>(kws), &name, &role)) return -1;
  if (c->ch) { PyErr_SetString(PyExc_RuntimeError, "already initialised"); return -1; }
  const std::string r = role;
  if (r != "producer" && r != "consumer" && r != "shared_producer") {
    PyErr_SetString(PyExc_ValueError, "role: producer|shared_producer|consumer"); return -1;
  }
  try {
    c->ch = new Channel(name, r == "producer" ? Role::Producer
                              : r == "consumer" ? Role::Consumer : Role::SharedProducer);
  }
  catch (...) { raise_cpp(); return -1; }
  return 0;
}
static void chan_dealloc(PyObject* o) {
  delete reinterpret_cast<PyChan*>(o)->ch;
  Py_TYPE(o)->tp_free(o);
}
static PyObject* chan_reserve(PyObject* o, PyObject* args, PyObject* kw) {
  PyChan* c = reinterpret_cast<PyChan*>(o);
  Py_ssize_t n; unsigned int tag = 0; PyObject* t = nullptr;
  static const char* kws[] = {"size", "tag", "timeout", nullptr};
  int64_t us;
  if (!PyArg_ParseTupleAndKeywords(args, kw, "n|IO", const_cast<char**>(kws), &n, &tag, &t)) return nullptr;
  if (!parse_timeout(t, &us) || !usable(c)) return nullptr;
  if (n < 0) { PyErr_SetString(PyExc_ValueError, "negative size"); return nullptr; }
  uint8_t* p = nullptr;
  if (!blocking(c, us, [&](int64_t s) { return c->ch->reserve(n, s, &p); })) return nullptr;
  return make_frame(c, p, n, tag, true);
}
static PyObject* chan_send(PyObject* o, PyObject* args, PyObject* kw) {
  PyChan* c = reinterpret_cast<PyChan*>(o);
  Py_buffer in; unsigned int tag = 0; PyObject* t = nullptr;
  static const char* kws[] = {"data", "tag", "timeout", nullptr};
  if (!PyArg_ParseTupleAndKeywords(args, kw, "y*|IO", const_cast<char**>(kws), &in, &tag, &t)) return nullptr;
  int64_t us; uint8_t* p = nullptr; bool ok = false;
  if (parse_timeout(t, &us) && usable(c) &&
      blocking(c, us, [&](int64_t s) { return c->ch->reserve(in.len, s, &p); })) {
    if (in.len) std::memcpy(p, in.buf, in.len);
    try { c->ch->commit(in.len, tag); ok = true; } catch (...) { raise_cpp(); }
  }
  PyBuffer_Release(&in);
  if (!ok) return nullptr;
  Py_RETURN_NONE;
}
static PyObject* chan_recv(PyObject* o, PyObject* args, PyObject* kw) {
  PyChan* c = reinterpret_cast<PyChan*>(o);
  PyObject* t = nullptr; int64_t us;
  static const char* kws[] = {"timeout", nullptr};
  if (!PyArg_ParseTupleAndKeywords(args, kw, "|O", const_cast<char**>(kws), &t)) return nullptr;
  if (!parse_timeout(t, &us) || !usable(c)) return nullptr;
  Message m{};
  if (!blocking(c, us, [&](int64_t s) { return c->ch->peek(s, &m); })) return nullptr;
  return make_frame(c, const_cast<uint8_t*>(m.data), m.len, m.tag, false);
}
static PyObject* chan_close(PyObject* o, PyObject*) {
  PyChan* c = reinterpret_cast<PyChan*>(o);
  if (c->busy) { PyErr_SetString(PyExc_RuntimeError, "channel is in use by another thread"); return nullptr; }
  if (c->exports) { PyErr_SetString(PyExc_BufferError, "cannot close: views still alive"); return nullptr; }
  if (c->ch) c->ch->close_channel();
  Py_RETURN_NONE;
}
static PyObject* chan_enter(PyObject* o, PyObject*) { Py_INCREF(o); return o; }
static PyObject* chan_exit(PyObject* o, PyObject* args) {
  PyObject* r = chan_close(o, nullptr);
  if (!r) {  // an exception is already flying, don't bury it under a BufferError
    if (PyTuple_GetItem(args, 0) == Py_None) return nullptr;
    PyErr_Clear();
  } else Py_DECREF(r);
  Py_RETURN_FALSE;
}
static PyObject* mod_create(PyObject*, PyObject* args, PyObject* kw) {
  const char* name; unsigned long long cap = 64ULL << 20;
  static const char* kws[] = {"name", "capacity", nullptr};
  if (!PyArg_ParseTupleAndKeywords(args, kw, "s|K", const_cast<char**>(kws), &name, &cap)) return nullptr;
  try { return PyBool_FromLong(Channel::create(name, cap)); } catch (...) { return raise_cpp(); }
}
static PyObject* mod_unlink(PyObject*, PyObject* args) {
  const char* name;
  if (!PyArg_ParseTuple(args, "s", &name)) return nullptr;
  try { return PyBool_FromLong(Channel::remove(name)); } catch (...) { return raise_cpp(); }
}

static PyObject* mod_stat(PyObject*, PyObject* args) {
  const char* name;
  if (!PyArg_ParseTuple(args, "s", &name)) return nullptr;
  try {
    const Info i = Channel::info(name);
    return Py_BuildValue("{s:K,s:K,s:O,s:O}", "capacity", (unsigned long long)i.capacity,
                         "pending", (unsigned long long)i.pending,
                         "producer_alive", i.producer_alive ? Py_True : Py_False,
                         "consumer_alive", i.consumer_alive ? Py_True : Py_False);
  } catch (...) { return raise_cpp(); }
}

#define KW(f) reinterpret_cast<PyCFunction>(reinterpret_cast<void*>(f)), METH_VARARGS | METH_KEYWORDS
static PyMethodDef chan_methods[] = {
  {"reserve", KW(chan_reserve), "reserve(size, tag=0, timeout=None) -> writable Frame"},
  {"send", KW(chan_send), "send(data, tag=0, timeout=None)  (one copy)"},
  {"recv", KW(chan_recv), "recv(timeout=None) -> read-only Frame"},
  {"close", chan_close, METH_NOARGS, ""},
  {"__enter__", chan_enter, METH_NOARGS, ""}, {"__exit__", chan_exit, METH_VARARGS, ""},
  {nullptr, nullptr, 0, nullptr}};
static PyMethodDef frame_methods[] = {
  {"commit", frame_commit, METH_VARARGS, "commit(nbytes=len)"},
  {"release", frame_release, METH_NOARGS, ""},
  {"__enter__", frame_enter, METH_NOARGS, ""}, {"__exit__", frame_exit, METH_VARARGS, ""},
  {nullptr, nullptr, 0, nullptr}};
static PyGetSetDef frame_getset[] = {{"tag", frame_tag, nullptr, nullptr, nullptr}, {}};
static PyBufferProcs frame_buffer = {frame_getbuffer, frame_releasebuffer};
static PySequenceMethods frame_seq = {frame_len};
static PyMethodDef mod_methods[] = {
  {"create", KW(mod_create), "create(name, capacity=64MiB) -> bool"},
  {"unlink", mod_unlink, METH_VARARGS, ""},
  {"stat", mod_stat, METH_VARARGS, "stat(name) -> dict"}, {nullptr, nullptr, 0, nullptr}};
static PyModuleDef moddef = {PyModuleDef_HEAD_INIT, "shmipc._core", nullptr, -1, mod_methods};

PyMODINIT_FUNC PyInit__core() {
  ChanType.tp_name = "shmipc.Channel"; ChanType.tp_basicsize = sizeof(PyChan);
  ChanType.tp_flags = Py_TPFLAGS_DEFAULT; ChanType.tp_new = PyType_GenericNew;
  ChanType.tp_init = chan_init; ChanType.tp_dealloc = chan_dealloc; ChanType.tp_methods = chan_methods;
  FrameType.tp_name = "shmipc.Frame"; FrameType.tp_basicsize = sizeof(PyFrame);
  FrameType.tp_flags = Py_TPFLAGS_DEFAULT; FrameType.tp_dealloc = frame_dealloc;
  FrameType.tp_methods = frame_methods; FrameType.tp_getset = frame_getset;
  FrameType.tp_as_buffer = &frame_buffer; FrameType.tp_as_sequence = &frame_seq;
  if (PyType_Ready(&ChanType) < 0 || PyType_Ready(&FrameType) < 0) return nullptr;
  PyObject* m = PyModule_Create(&moddef);
  if (!m) return nullptr;
  PeerClosed = PyErr_NewException("shmipc.PeerClosed", PyExc_ConnectionError, nullptr);
  Py_INCREF(PeerClosed); PyModule_AddObject(m, "PeerClosed", PeerClosed);
  Py_INCREF(&ChanType); PyModule_AddObject(m, "Channel", reinterpret_cast<PyObject*>(&ChanType));
  return m;
}

#include <stdio.h>
#include <string.h>
#include "../include/shmipc.h"
int main(int argc, char** argv) {
  if (argc != 2) return 2;
  shmipc_channel* c = shmipc_open(argv[1], SHMIPC_PRODUCER);
  if (!c) { fprintf(stderr, "%s\n", shmipc_last_error()); return 1; }
  for (uint32_t i = 0; i < 1000; ++i) {
    uint8_t* p;
    if (shmipc_reserve(c, 6, 1000000, &p) != SHMIPC_OK) return 1;
    memcpy(p, "from-c", 6);
    if (shmipc_commit(c, 6, i) != SHMIPC_OK) return 1;
  }
  shmipc_close(c);
  return 0;
}

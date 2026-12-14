#include "crossroad.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #x); exit(1); } } while (0)

static void Arrive(Model *m, unsigned stream, bool urgent, unsigned tick) {
  CHECK(ModelArrive(m, stream, urgent, tick * NS));
}

int main(int argc, char **argv) {
  CHECK(argc == 2);
  Config c;
  Model m;
  CHECK(ConfigLoad(&c, argv[1]) && c.streamCount == 3);
  ModelInit(&m, &c, NULL, NULL);
  Arrive(&m, 0, false, 0);
  Arrive(&m, 2, false, 0);
  ModelAdvance(&m, 0);
  CHECK(m.signals == 1 && m.flows[0].active.id == 1);
  Arrive(&m, 1, false, 1);
  Arrive(&m, 1, true, 2);
  CHECK(!ModelArrive(&m, 1, false, 2 * NS));
  ModelAdvance(&m, 2 * NS);
  CHECK(m.state == DRAIN && m.active == 1);
  ModelAdvance(&m, 3 * NS);
  CHECK(m.state == CLEARANCE && !m.active);
  ModelAdvance(&m, 4 * NS - 1);
  CHECK(m.state == CLEARANCE);
  ModelAdvance(&m, 4 * NS);
  CHECK(m.signals == 2 && m.flows[1].active.id == 3);
  ModelAdvance(&m, 6 * NS);
  CHECK(m.flows[1].active.id == 4 && m.flows[1].active.emergency);
  ModelAdvance(&m, 7 * NS);
  CHECK(m.state == DRAIN);
  ModelAdvance(&m, 8 * NS);
  ModelAdvance(&m, 9 * NS);
  CHECK(m.signals == 4 && m.flows[2].active.id == 2);
  CHECK(!ModelArrive(&m, 0, false, 10 * NS) && m.stop == PERIOD);
  CHECK(m.passed == 4 && m.flows[1].refused == 1 && m.flows[2].waitMax == 9);

  c.strategy = ADAPTIVE;
  c.target = 1;
  ModelInit(&m, &c, NULL, NULL);
  Arrive(&m, 2, false, 0);
  ModelAdvance(&m, 0);
  CHECK(m.signals == 4);
  ModelAdvance(&m, NS);
  CHECK(m.stop == TARGET && m.passed == 1);
  ModelStop(&m, SIGNAL, 2);
  CHECK(m.stop == TARGET);
  uint64_t n;
  CHECK(Number("18446744073709551615", UINT64_MAX, &n) && n == UINT64_MAX);
  CHECK(!Number("18446744073709551616", UINT64_MAX, &n) &&
        !Number("-1", 9, &n));
  return 0;
}

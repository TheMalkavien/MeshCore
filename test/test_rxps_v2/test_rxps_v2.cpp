#include <gtest/gtest.h>

// The invariants live in a standalone program so they can also be built with a bare
// compiler (see the header of that file). Here it is pulled in as a function; a broken
// invariant trips an assert(), which aborts the test binary and fails the run.
#define RXPS_V2_INVARIANTS_AS_FUNCTION
#include "../../tools/tests/rxps_v2_invariants.cpp"

TEST(RxPowerSavingV2, Invariants) {
  EXPECT_EQ(0, rxps_v2_invariants());
}

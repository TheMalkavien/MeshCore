#include <Arduino.h>
#include "target.h"

#ifdef DISPLAY_CLASS
  #if defined(HELTEC_V3_LOW_POWER_PROFILE)
    DISPLAY_CLASS display(&(board.periph_power));   // VEXT is cut while the panel is off
    MomentaryButton user_btn(PIN_USER_BTN, 1000, true, true);
  #else
    DISPLAY_CLASS display;
    MomentaryButton user_btn(PIN_USER_BTN, 1000, true);
  #endif

  UITask ui_task(&board, &display);
#endif

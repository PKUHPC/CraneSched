// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include <gtest/gtest.h>
#include <pmix.h>

#include "Pmix/Callbacks.h"

namespace {

class PmixEventHandlerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    callback_status = PMIX_SUCCESS;
    deregister_callback_status = PMIX_SUCCESS;
    acknowledgements = 0;
    deregister_calls = 0;
    last_deregister_ref = 0;
#if PMIX_VERSION_MAJOR >= 4
    submit_status = PMIX_SUCCESS;
    deregister_submit_status = PMIX_SUCCESS;
#endif
  }

 public:
  static inline pmix_status_t callback_status;
  static inline pmix_status_t deregister_callback_status;
  static inline int acknowledgements;
  static inline int deregister_calls;
  static inline size_t last_deregister_ref;
#if PMIX_VERSION_MAJOR >= 4
  static inline pmix_status_t submit_status;
  static inline pmix_status_t deregister_submit_status;
#endif
};

extern "C" {
static void EventAcknowledged(pmix_status_t status, pmix_info_t*, size_t,
                              pmix_op_cbfunc_t, void*, void*) {
  EXPECT_EQ(status, PMIX_EVENT_ACTION_COMPLETE);
  ++PmixEventHandlerTest::acknowledgements;
}
}  // extern "C"

using RegisterResult = decltype(PMIx_Register_event_handler(
    nullptr, 0, nullptr, 0, nullptr, nullptr, nullptr));
using DeregisterResult =
    decltype(PMIx_Deregister_event_handler(0, nullptr, nullptr));

}  // namespace

extern "C" RegisterResult __wrap_PMIx_Register_event_handler(
    pmix_status_t[], size_t, pmix_info_t[], size_t,
    pmix_notification_fn_t handler, pmix_hdlr_reg_cbfunc_t registered,
    void* data) {
#if PMIX_VERSION_MAJOR >= 4
  if (PmixEventHandlerTest::submit_status != PMIX_SUCCESS)
    return PmixEventHandlerTest::submit_status;
#endif
  EXPECT_NE(registered, nullptr);
  if (registered) {
    if (PmixEventHandlerTest::callback_status == PMIX_SUCCESS) {
      // OpenPMIx can deliver cached events before acknowledging registration.
      handler(0, PMIX_ERROR, nullptr, nullptr, 0, nullptr, 0, EventAcknowledged,
              nullptr);
    }
    registered(PmixEventHandlerTest::callback_status, 0, data);
  }
#if PMIX_VERSION_MAJOR >= 4
  return PMIX_SUCCESS;
#endif
}

extern "C" DeregisterResult __wrap_PMIx_Deregister_event_handler(
    size_t ref, pmix_op_cbfunc_t cbfunc, void* data) {
  ++PmixEventHandlerTest::deregister_calls;
  PmixEventHandlerTest::last_deregister_ref = ref;
#if PMIX_VERSION_MAJOR < 4
  EXPECT_NE(cbfunc, nullptr);
  if (cbfunc) cbfunc(PmixEventHandlerTest::deregister_callback_status, data);
#else
  EXPECT_EQ(cbfunc, nullptr);
  EXPECT_EQ(data, nullptr);
  return PmixEventHandlerTest::deregister_submit_status;
#endif
}

namespace {

TEST_F(PmixEventHandlerTest, AcknowledgesEarlyEventAndKeepsHandleZero) {
  auto ref = pmix::PmixServerCallbacks::RegisterErrHandler();
  ASSERT_EQ(ref, 0u);
  EXPECT_EQ(acknowledgements, 1);

  pmix::PmixServerCallbacks::DeregisterErrHandler(*ref);
  EXPECT_EQ(deregister_calls, 1);
  EXPECT_EQ(last_deregister_ref, 0u);
}

TEST_F(PmixEventHandlerTest, CallbackFailureLeavesNoHandle) {
  callback_status = PMIX_ERR_NOMEM;
  EXPECT_FALSE(pmix::PmixServerCallbacks::RegisterErrHandler().has_value());
}

#if PMIX_VERSION_MAJOR >= 4
TEST_F(PmixEventHandlerTest, ImmediateReturnWithoutCallbackLeavesNoHandle) {
  for (auto status : {PMIX_ERR_INIT, PMIX_OPERATION_SUCCEEDED}) {
    submit_status = status;
    EXPECT_FALSE(pmix::PmixServerCallbacks::RegisterErrHandler().has_value());
  }
}
#endif

}  // namespace

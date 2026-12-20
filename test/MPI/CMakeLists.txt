include(GoogleTest)

add_executable(mpi_test MpiRuntimeTest.cpp)
target_link_libraries(mpi_test PRIVATE Utility_Mpi GTest::gtest_main)
if (CRANE_ENABLE_PMIX)
    target_compile_definitions(mpi_test PRIVATE
            HAVE_PMIX
            CRANE_PMIX_PLUGIN_FILE="$<TARGET_FILE:crane_mpi_pmix>")
    add_dependencies(mpi_test crane_mpi_pmix)
endif ()
if (CRANE_ENABLE_PMI2)
    target_compile_definitions(mpi_test PRIVATE HAVE_PMI2)
endif ()
gtest_discover_tests(mpi_test PROPERTIES TIMEOUT 20)

if (CRANE_ENABLE_PMI2)
    add_executable(pmi2_test_client Pmi2TestClient.c)
    target_link_libraries(pmi2_test_client PRIVATE crane_pmi2)
    add_executable(pmi1_test_client Pmi1WireTestClient.c)
    add_executable(pmi1_api_test_client Pmi1ApiTestClient.c)
    target_link_libraries(pmi1_api_test_client PRIVATE crane_pmi1)

    add_executable(pmi_test PmiServerTest.cpp PmiClientTest.cpp)
    target_link_libraries(pmi_test PRIVATE Utility_Mpi crane_pmi_client_internal GTest::gtest_main)
    target_compile_definitions(pmi_test PRIVATE
            PMI2_TEST_CLIENT="$<TARGET_FILE:pmi2_test_client>"
            PMI1_TEST_CLIENT="$<TARGET_FILE:pmi1_test_client>"
            PMI1_API_TEST_CLIENT="$<TARGET_FILE:pmi1_api_test_client>")
    add_dependencies(pmi_test pmi2_test_client pmi1_test_client pmi1_api_test_client)
    gtest_discover_tests(pmi_test PROPERTIES TIMEOUT 20)
endif ()

if (CRANE_ENABLE_PMIX)
    add_executable(pmix_test PmixStateTest.cpp)
    target_link_libraries(pmix_test PRIVATE Utility_Pmix GTest::gtest_main)
    gtest_discover_tests(pmix_test PROPERTIES TIMEOUT 20)

    add_executable(pmix_event_handler_test PmixEventHandlerTest.cpp)
    target_link_libraries(pmix_event_handler_test PRIVATE Utility_Pmix GTest::gtest_main)
    target_link_options(pmix_event_handler_test PRIVATE
            "LINKER:--wrap=PMIx_Register_event_handler"
            "LINKER:--wrap=PMIx_Deregister_event_handler")
    gtest_discover_tests(pmix_event_handler_test PROPERTIES TIMEOUT 15)
endif ()
